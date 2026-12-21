"""Hermetic ($0, Python 3.12 stdlib unittest) suite for conformance/cohort/runner."""

from __future__ import annotations

import http.client
import http.server
import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

from conformance.cohort.runner.adapters.c12 import run_bigtable_window
from conformance.cohort.runner.catalog import (
    CATALOG_PATH_DEFAULT,
    CatalogValidationError,
    clone_pinned_repository,
    load_catalog,
    verify_license_file_on_disk,
    verify_subpaths_exist,
)
from conformance.cohort.runner.cli import (
    CANONICAL_BRIDGES,
    REPO_ROOT_DEFAULT,
    RunnerValidationError,
    build_run_context,
    parse_cohort_filter,
    redact_secrets,
    validate_expires_epoch,
    validate_run_id,
)
from conformance.cohort.runner.destroy import (
    _run_terraform_destroy,
    destroy_and_verify_zero_orphans,
    main as destroy_main,
    scan_expired_ephemeral_orphans,
    scan_run_orphans,
)
from conformance.cohort.runner.gates.gate_a import run_gate_a
from conformance.cohort.runner.gates.gate_b import (
    validate_bigtable_cell,
    validate_bilingual_native_document,
    validate_gcs_object_bytes,
    validate_pubsub_message_payload,
    validate_spanner_row,
)
from conformance.cohort.runner.gates.gate_c import detect_memory_fallback, evaluate_audit_logs
from conformance.cohort.runner.proxy import BridgeProxyPool
from conformance.cohort.runner.up import (
    DEFAULT_TF_TRANSIENT_BACKOFFS,
    _prune_docker_build_cache,
    build_docker_build_command,
    build_terraform_vars,
    declared_terraform_variables,
    is_transient_terraform_error,
    provision_cohort,
    terraform_apply,
    terraform_init,
    wait_for_eventarc_bus_ready,
    wait_for_services_ready,
)
from conformance.cohort.runner.verify import render_markdown_report, write_reports


class CatalogTests(unittest.TestCase):
    def test_live_catalog_is_valid_with_all_14_cohorts_and_15_bridges(self) -> None:
        cat = load_catalog(CATALOG_PATH_DEFAULT)
        self.assertEqual(len(cat.cohorts), 14)
        self.assertEqual(set(cat.active_bridges(None)), set(CANONICAL_BRIDGES))
        c01 = cat.select(["C-01"])[0]
        self.assertIn("gov2/dynamodb/scenarios", c01.subpaths)
        self.assertIn("gov2/workflows", c01.subpaths)
        self.assertNotIn("gov2/scenarios", c01.subpaths)

    def test_rejects_missing_or_invalid_pinned_commit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "catalog.json"
            doc = json.loads(CATALOG_PATH_DEFAULT.read_text(encoding="utf-8"))
            doc["cohortApplications"][0]["pinnedCommit"] = "INVALID_SHORT_SHA"
            p.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaises(CatalogValidationError):
                load_catalog(p)

            doc["cohortApplications"][0]["pinnedCommit"] = ""
            p.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaises(CatalogValidationError):
                load_catalog(p)

    def test_rejects_disallowed_license_and_validates_license_code_mit(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "catalog.json"
            doc = json.loads(CATALOG_PATH_DEFAULT.read_text(encoding="utf-8"))
            c12 = [a for a in doc["cohortApplications"] if a["cohortId"] == "C-12"][0]
            ef_comp = [c for c in c12["companionRepositories"] if "EntityFramework.Docs" in c["repository"]][0]
            self.assertEqual(ef_comp["spdxLicense"], "MIT")
            self.assertEqual(ef_comp["licenseFile"], "LICENSE-CODE")

            ef_comp["spdxLicense"] = "CC-BY-4.0"
            p.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaises(CatalogValidationError):
                load_catalog(p)

            ef_comp["spdxLicense"] = "AGPL-3.0"
            p.write_text(json.dumps(doc), encoding="utf-8")
            with self.assertRaises(CatalogValidationError):
                load_catalog(p)

    def test_verify_license_file_on_disk_checks_mit_text(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo_dir = Path(td)
            (repo_dir / "LICENSE-CODE").write_text("The MIT License (MIT)\nPermission is hereby granted, free of charge...", encoding="utf-8")
            verify_license_file_on_disk(repo_dir, "MIT", "LICENSE-CODE", "C-12")

            (repo_dir / "LICENSE-CODE").write_text("GNU AFFERO GENERAL PUBLIC LICENSE", encoding="utf-8")
            with self.assertRaises(CatalogValidationError):
                verify_license_file_on_disk(repo_dir, "MIT", "LICENSE-CODE", "C-12")

    def test_clone_redacts_github_token_on_failure_and_verifies_head(self) -> None:
        secret_tok = "ghp_superSecretTokenValue123456"
        sha = "a" * 40

        def _failing_git(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            cmd = args[0]
            if "fetch" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 128, "", f"fatal: Authentication failed for https://x-access-token:{secret_tok}@github.com/org/repo.git"
                )
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with tempfile.TemporaryDirectory() as td:
            with self.assertRaises(CatalogValidationError) as ctx:
                clone_pinned_repository(
                    "https://github.com/mdhedley/cloud-migration-bridges",
                    sha,
                    Path(td) / "c14",
                    github_token=secret_tok,
                    run_cmd=_failing_git,
                )
            self.assertNotIn(secret_tok, str(ctx.exception))
            self.assertIn("***", str(ctx.exception))

        # Verify subpath check on successful checkout
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "ok"

            def _ok_git(*args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
                cmd = args[0]
                if "rev-parse" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, sha + "\n", "")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            clone_pinned_repository(
                "https://github.com/org/repo",
                sha,
                dest,
                subpaths=["."],
                run_cmd=_ok_git,
            )
            with self.assertRaises(CatalogValidationError):
                verify_subpaths_exist(dest, ["missing/subpath"], "test")

    def test_clone_passes_auth_args_to_checkout_redacts_on_failure_and_recovers_via_depth1_fallback(self) -> None:
        import base64

        secret_tok = "ghp_CheckoutPromisorToken123456789"
        sha = "c" * 40
        expected_b64 = base64.b64encode(f"x-access-token:{secret_tok}".encode("utf-8")).decode("ascii")
        expected_header = f"http.https://github.com/.extraheader=AUTHORIZATION: basic {expected_b64}"

        # 1. Both fetch and checkout receive auth_args, timeout=300, and GIT_TERMINAL_PROMPT=0
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "auth-ok"
            recorded: list[tuple[list[str], dict[str, Any]]] = []

            def _ok_auth_git(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                recorded.append((list(cmd), kwargs))
                if "init" in cmd:
                    (dest / ".git").mkdir(parents=True, exist_ok=True)
                elif "rev-parse" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, sha + "\n", "")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            clone_pinned_repository(
                "https://github.com/mdhedley/cloud-migration-bridges",
                sha,
                dest,
                github_token=secret_tok,
                subpaths=["."],
                run_cmd=_ok_auth_git,
            )
            fetch_calls = [(c, kw) for c, kw in recorded if "fetch" in c]
            checkout_calls = [(c, kw) for c, kw in recorded if "checkout" in c]
            self.assertEqual(len(fetch_calls), 1)
            self.assertEqual(len(checkout_calls), 1)
            for cmd, kw in fetch_calls + checkout_calls:
                self.assertIn("-c", cmd)
                self.assertIn(expected_header, cmd)
                self.assertEqual(kw.get("timeout"), 300)
                self.assertEqual((kw.get("env") or {}).get("GIT_TERMINAL_PROMPT"), "0")

        # 2. Promisor checkout failure after blobless fetch recovers via .git reset + --no-filter --depth 1 + checkout
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "promisor-fallback"
            fetch_cmds: list[list[str]] = []
            checkout_cmds: list[list[str]] = []
            init_count = 0
            stale_config_seen_in_fallback = False
            checkout_attempts = 0

            def _promisor_recover_git(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                nonlocal checkout_attempts, init_count, stale_config_seen_in_fallback
                if "init" in cmd:
                    init_count += 1
                    (dest / ".git").mkdir(parents=True, exist_ok=True)
                    if init_count == 1:
                        (dest / ".git" / "config").write_text(
                            '[remote "origin"]\n\tpromisor = true\n\tpartialclonefilter = blob:none\n',
                            encoding="utf-8",
                        )
                elif "fetch" in cmd:
                    fetch_cmds.append(list(cmd))
                    if len(fetch_cmds) == 2 and (dest / ".git" / "config").exists():
                        stale_config_seen_in_fallback = True
                elif "checkout" in cmd:
                    checkout_cmds.append(list(cmd))
                    checkout_attempts += 1
                    if checkout_attempts == 1:
                        return subprocess.CompletedProcess(
                            cmd,
                            128,
                            "",
                            "fatal: could not fetch 9acbbade from promisor remote",
                        )
                    (dest / "README.md").write_text("recovered\n", encoding="utf-8")
                elif "rev-parse" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, sha + "\n", "")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            clone_pinned_repository(
                "https://github.com/mdhedley/cloud-migration-bridges",
                sha,
                dest,
                github_token=secret_tok,
                subpaths=["."],
                run_cmd=_promisor_recover_git,
            )
            self.assertEqual(init_count, 2)
            self.assertFalse(stale_config_seen_in_fallback)
            self.assertEqual(len(fetch_cmds), 2)
            self.assertIn("--filter=blob:none", fetch_cmds[0])
            self.assertNotIn("--filter=blob:none", fetch_cmds[1])
            self.assertIn("--no-filter", fetch_cmds[1])
            self.assertIn("--depth", fetch_cmds[1])
            self.assertEqual(len(checkout_cmds), 2)
            for ccmd in checkout_cmds:
                self.assertIn("-c", ccmd)
                self.assertIn(expected_header, ccmd)
            self.assertFalse((dest / ".git").exists())
            self.assertTrue((dest / "README.md").is_file())

        # 3. Checkout failure strips extraheader args and redacts token & basic auth
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "checkout-fail"

            def _checkout_fail_git(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                if "checkout" in cmd:
                    return subprocess.CompletedProcess(
                        cmd,
                        128,
                        "",
                        f"fatal: promisor failed; AUTHORIZATION: basic {expected_b64} token={secret_tok}",
                    )
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with self.assertRaises(CatalogValidationError) as ctx:
                clone_pinned_repository(
                    "https://github.com/mdhedley/cloud-migration-bridges",
                    sha,
                    dest,
                    github_token=secret_tok,
                    run_cmd=_checkout_fail_git,
                )
            msg = str(ctx.exception)
            self.assertNotIn(secret_tok, msg)
            self.assertNotIn(expected_b64, msg)
            self.assertNotIn("extraheader", msg)
            self.assertIn("***REDACTED***", msg)

    def test_clone_real_git_smart_http_promisor_fallback_resets_git_config(self) -> None:
        import gzip

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            work = root / "work"
            bare = root / "repos" / "org" / "repo.git"
            bare.parent.mkdir(parents=True, exist_ok=True)

            subprocess.run(["git", "init", "-q", "-b", "main", str(work)], check=True)
            (work / "app").mkdir(parents=True, exist_ok=True)
            (work / "app" / "main.py").write_text("print('smart-http-ok')\n", encoding="utf-8")
            (work / "README.md").write_text("# Cohort Fixture\n", encoding="utf-8")
            (work / "LICENSE").write_text(
                "MIT License\nPermission is hereby granted, free of charge\n",
                encoding="utf-8",
            )
            subprocess.run(["git", "-C", str(work), "add", "."], check=True)
            subprocess.run(
                [
                    "git",
                    "-C",
                    str(work),
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.com",
                    "commit",
                    "-q",
                    "-m",
                    "initial",
                ],
                check=True,
            )
            pinned_sha = subprocess.check_output(
                ["git", "-C", str(work), "rev-parse", "HEAD"], text=True
            ).strip()
            subprocess.run(["git", "clone", "-q", "--bare", str(work), str(bare)], check=True)
            subprocess.run(["git", "-C", str(bare), "config", "uploadpack.allowFilter", "true"], check=True)
            subprocess.run(["git", "-C", str(bare), "config", "uploadpack.allowAnySHA1InWant", "true"], check=True)
            subprocess.run(["git", "-C", str(bare), "config", "http.uploadpack", "true"], check=True)
            (bare / "git-daemon-export-ok").write_text("", encoding="utf-8")

            lock = threading.Lock()
            scenario_state: dict[str, Any] = {"mode": "reject_filter_fetch", "post_bodies": []}
            git_root = str(root / "repos")

            class _SmartGitHandler(http.server.BaseHTTPRequestHandler):
                def log_message(self, format: str, *args: object) -> None:
                    return

                def _handle_cgi(self) -> None:
                    path, _, query = self.path.partition("?")
                    length = int(self.headers.get("Content-Length") or "0")
                    raw_body = self.rfile.read(length) if length > 0 else b""
                    decoded_body = (
                        gzip.decompress(raw_body)
                        if self.headers.get("Content-Encoding", "").lower() == "gzip"
                        else raw_body
                    )
                    if self.command == "POST" and path.endswith("/git-upload-pack"):
                        with lock:
                            scenario_state["post_bodies"].append(decoded_body)
                            mode = scenario_state["mode"]
                        if mode == "reject_filter_fetch" and b"filter blob:none" in decoded_body:
                            msg = b"simulated server rejection of filter blob:none\n"
                            self.send_response(500)
                            self.send_header("Content-Type", "text/plain")
                            self.send_header("Content-Length", str(len(msg)))
                            self.end_headers()
                            self.wfile.write(msg)
                            return
                        if (
                            mode == "reject_promisor_checkout"
                            and b"command=fetch" in decoded_body
                            and b"want " in decoded_body
                            and b"deepen " not in decoded_body
                        ):
                            msg = b"simulated promisor blob fetch failure during checkout\n"
                            self.send_response(500)
                            self.send_header("Content-Type", "text/plain")
                            self.send_header("Content-Length", str(len(msg)))
                            self.end_headers()
                            self.wfile.write(msg)
                            return

                    env = {
                        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                        "GIT_PROJECT_ROOT": git_root,
                        "GIT_HTTP_EXPORT_ALL": "1",
                        "REQUEST_METHOD": self.command,
                        "PATH_INFO": path,
                        "QUERY_STRING": query,
                        "REMOTE_ADDR": "127.0.0.1",
                        "CONTENT_TYPE": self.headers.get("Content-Type", ""),
                        "CONTENT_LENGTH": str(len(raw_body)) if raw_body else "",
                        "HTTP_CONTENT_ENCODING": self.headers.get("Content-Encoding", ""),
                        "HTTP_GIT_PROTOCOL": self.headers.get("Git-Protocol", ""),
                    }
                    proc = subprocess.run(
                        ["git", "http-backend"],
                        input=raw_body,
                        env=env,
                        capture_output=True,
                        check=False,
                    )
                    sep = b"\r\n\r\n" if b"\r\n\r\n" in proc.stdout else b"\n\n"
                    head_bytes, _, body_bytes = proc.stdout.partition(sep)
                    status_code = 200
                    headers_out: list[tuple[str, str]] = []
                    for line in head_bytes.decode("latin1").splitlines():
                        if ":" not in line:
                            continue
                        k, v = line.split(":", 1)
                        k_clean = k.strip()
                        v_clean = v.strip()
                        if k_clean.lower() == "status":
                            status_code = int(v_clean.split()[0])
                        else:
                            headers_out.append((k_clean, v_clean))
                    self.send_response(status_code)
                    has_cl = any(k.lower() == "content-length" for k, _ in headers_out)
                    for k_clean, v_clean in headers_out:
                        self.send_header(k_clean, v_clean)
                    if not has_cl:
                        self.send_header("Content-Length", str(len(body_bytes)))
                    self.end_headers()
                    self.wfile.write(body_bytes)

                def do_GET(self) -> None:
                    self._handle_cgi()

                def do_POST(self) -> None:
                    self._handle_cgi()

            srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _SmartGitHandler)
            t = threading.Thread(target=srv.serve_forever, daemon=True)
            t.start()
            host, port = srv.server_address[:2]
            repo_url = f"http://{host}:{port}/org/repo"

            try:
                for mode in ("reject_filter_fetch", "reject_promisor_checkout"):
                    with lock:
                        scenario_state["mode"] = mode
                        scenario_state["post_bodies"] = []

                    dest = root / f"dest-{mode}"
                    failed_attempt_configs: list[str] = []
                    fallback_configs: list[str] = []
                    promisor_get_rcs: list[int] = []
                    filter_get_rcs: list[int] = []

                    def _real_git_tap(
                        cmd: list[str],
                        _failed: list[str] = failed_attempt_configs,
                        _fallback: list[str] = fallback_configs,
                        _promisor: list[int] = promisor_get_rcs,
                        _filter: list[int] = filter_get_rcs,
                        **kwargs: Any,
                    ) -> subprocess.CompletedProcess[str]:
                        proc = subprocess.run(cmd, **kwargs)
                        cwd = Path(kwargs["cwd"])
                        cfg_path = cwd / ".git" / "config"
                        if proc.returncode != 0 and cfg_path.is_file():
                            _failed.append(cfg_path.read_text(encoding="utf-8"))
                        if len(cmd) >= 2 and cmd[0] == "git" and cmd[1] == "rev-parse":
                            _fallback.append(cfg_path.read_text(encoding="utf-8"))
                            _promisor.append(
                                subprocess.run(
                                    ["git", "-C", str(cwd), "config", "--local", "--get", "remote.origin.promisor"],
                                    capture_output=True,
                                    text=True,
                                    check=False,
                                ).returncode
                            )
                            _filter.append(
                                subprocess.run(
                                    [
                                        "git",
                                        "-C",
                                        str(cwd),
                                        "config",
                                        "--local",
                                        "--get",
                                        "remote.origin.partialclonefilter",
                                    ],
                                    capture_output=True,
                                    text=True,
                                    check=False,
                                ).returncode
                            )
                        return proc

                    out_dir = clone_pinned_repository(
                        repo_url,
                        pinned_sha,
                        dest,
                        subpaths=["app", "README.md"],
                        spdx_license="MIT",
                        license_file="LICENSE",
                        label=f"real-git-{mode}",
                        run_cmd=_real_git_tap,
                    )
                    self.assertEqual(out_dir, dest)
                    self.assertFalse((dest / ".git").exists())
                    self.assertEqual(
                        (dest / "app" / "main.py").read_text(encoding="utf-8"),
                        "print('smart-http-ok')\n",
                    )

                    # Confirm the initial real-git failure actually persisted promisor state in .git/config
                    self.assertEqual(len(failed_attempt_configs), 1, mode)
                    self.assertIn("promisor = true", failed_attempt_configs[0])
                    self.assertIn("partialclonefilter = blob:none", failed_attempt_configs[0])

                    # Confirm fallback wiped .git and left zero promisor/partialclonefilter config
                    self.assertEqual(len(fallback_configs), 1, mode)
                    self.assertNotIn("promisor", fallback_configs[0])
                    self.assertNotIn("partialclonefilter", fallback_configs[0])
                    self.assertNotEqual(promisor_get_rcs, [0])
                    self.assertNotEqual(filter_get_rcs, [0])

                    with lock:
                        bodies = list(scenario_state["post_bodies"])
                    fetch_posts = [b for b in bodies if b"command=fetch" in b]
                    if mode == "reject_filter_fetch":
                        self.assertEqual(len(fetch_posts), 2, mode)
                        self.assertIn(b"filter blob:none", fetch_posts[0], mode)
                    else:
                        self.assertEqual(len(fetch_posts), 3, mode)
                        self.assertIn(b"filter blob:none", fetch_posts[0], mode)
                        self.assertIn(b"deepen 1", fetch_posts[0], mode)
                        self.assertNotIn(b"deepen ", fetch_posts[1], mode)
                    # Final fetch POST (fallback --no-filter --depth 1) must have deepen and NO filter blob:none
                    self.assertIn(b"deepen 1", fetch_posts[-1], mode)
                    self.assertNotIn(b"filter blob:none", fetch_posts[-1], mode)
            finally:
                srv.shutdown()
                srv.server_close()
                t.join(timeout=2)


class ValidationTests(unittest.TestCase):
    def test_run_id_sanitization(self) -> None:
        self.assertEqual(validate_run_id("gh-123456-1"), "gh-123456-1")
        self.assertEqual(validate_run_id("local-1732999999"), "local-1732999999")
        for bad in ("", "abc", "ABC-1234", "run_with_underscore", "-leadhyphen", "trail-", "x" * 33):
            with self.assertRaises(RunnerValidationError):
                validate_run_id(bad)

    def test_expires_epoch_rejects_iso8601_and_past_timestamps(self) -> None:
        now = 1_760_000_000
        self.assertEqual(validate_expires_epoch("1760002700", now=now), 1_760_002_700)
        self.assertEqual(validate_expires_epoch(None, ttl_seconds=1800, now=now), now + 1800)
        for bad in ("2026-11-30T22:00:00Z", "1760000000.5", "-10", str(now - 5), str(now), True):
            with self.assertRaises(RunnerValidationError):
                validate_expires_epoch(bad, now=now)

    def test_parse_cohort_filter(self) -> None:
        self.assertIsNone(parse_cohort_filter("all"))
        self.assertEqual(parse_cohort_filter("C-01, C-12,C-01"), ["C-01", "C-12"])
        with self.assertRaises(RunnerValidationError):
            parse_cohort_filter("C-999")

    def test_redact_secrets(self) -> None:
        msg = "Bearer ya29.abc123token and https://user:secretpass@github.com/org/repo"
        clean = redact_secrets(msg, extra_secrets=["secretpass"])
        self.assertNotIn("ya29.abc123token", clean)
        self.assertNotIn("secretpass", clean)

    def test_redact_secrets_standalone_token_prefixes_without_env(self) -> None:
        from unittest import mock

        tokens = (
            "AIzaSyFakeKey1234567890abcdef",
            "ya29.a0FakeStandaloneOAuthToken987654",
            "ghp_FakeToken1234567890abcdef12345",
            "github_pat_FakePatToken1234567890abcdef",
            "AKIAIOSFODNN7EXAMPLE",
        )
        # Ensure none of these secrets are present in os.environ
        clean_env = {
            k: v
            for k, v in os.environ.items()
            if not any(tok in v for tok in tokens)
        }
        with mock.patch.dict(os.environ, clean_env, clear=True):
            raw = (
                f"key={tokens[0]} "
                f"tok={tokens[1]} "
                f"gh={tokens[2]} "
                f"pat={tokens[3]} "
                f"aws={tokens[4]} "
                f"bearer=Bearer tok123"
            )
            out = redact_secrets(raw)
            for tok in tokens:
                self.assertNotIn(tok, out)
            self.assertNotIn("tok123", out)
            self.assertIn("key=***REDACTED***", out)
            self.assertIn("tok=***REDACTED***", out)
            self.assertIn("gh=***REDACTED***", out)
            self.assertIn("pat=***REDACTED***", out)
            self.assertIn("aws=***REDACTED***", out)
            self.assertIn("bearer=Bearer ***REDACTED***", out)


class ProxyTests(unittest.TestCase):
    def test_proxy_injects_serverless_auth_without_clobbering_sigv4_or_audit_headers(self) -> None:
        captured: list[dict[str, Any]] = []

        class _Upstream(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length)
                captured.append(
                    {
                        "path": self.path,
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                        "body": body,
                    }
                )
                # Simulate IAM edge 401 once if token == "stale-token"
                if self.headers.get("X-Serverless-Authorization") == "Bearer stale-token":
                    self.send_response(401)
                    self.send_header("Content-Length", "12")
                    self.end_headers()
                    self.wfile.write(b"unauthorized")
                    return
                resp = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

        srv = http.server.HTTPServer(("127.0.0.1", 0), _Upstream)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        tokens = iter(["stale-token", "fresh-id-token-xyz"])

        try:
            with BridgeProxyPool(
                {"aws-dynamodb": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: next(tokens),
            ) as pool:
                local = pool.url_for("aws-dynamodb")
                self.assertEqual(pool.sdk_env()["AWS_ENDPOINT_URL_DYNAMODB"], local)

                conn = http.client.HTTPConnection("127.0.0.1", int(local.rsplit(":", 1)[1]), timeout=5)
                sigv4 = "AWS4-HMAC-SHA256 Credential=ASIA123/20261130/us-east-1/dynamodb/aws4_request"
                reason = "actor=alice@corp.com;src=DynamoDB.PutItem;trace=run1"
                conn.request(
                    "POST",
                    "/",
                    body=b'{"TableName":"orders"}',
                    headers={
                        "Authorization": sigv4,
                        "X-Amz-Target": "DynamoDB_20120810.PutItem",
                        "X-Goog-Request-Reason": reason,
                        "x-goog-custom-audit-actor": "alice@corp.com",
                        "Content-Type": "application/x-amz-json-1.0",
                    },
                )
                resp = conn.getresponse()
                resp_body = resp.read()
                conn.close()

                self.assertEqual(resp.status, 200)
                self.assertEqual(resp_body, b'{"ok":true}')
                self.assertEqual(len(captured), 2)
                last_hdrs = captured[-1]["headers"]
                self.assertEqual(last_hdrs["x-serverless-authorization"], "Bearer fresh-id-token-xyz")
                self.assertEqual(last_hdrs["authorization"], sigv4)
                self.assertEqual(last_hdrs["x-goog-request-reason"], reason)
                self.assertEqual(last_hdrs["x-goog-custom-audit-actor"], "alice@corp.com")
                self.assertEqual(captured[-1]["body"], b'{"TableName":"orders"}')
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)


class UpCommandTests(unittest.TestCase):
    def test_docker_build_passes_nosql_multi_backend_only_for_ddb_and_cosmos(self) -> None:
        for bridge in CANONICAL_BRIDGES:
            cmd = build_docker_build_command(
                bridge=bridge,
                image_ref=f"us-central1-docker.pkg.dev/p/r/{bridge}:abc",
                repo_root=REPO_ROOT_DEFAULT,
            )
            if bridge in ("aws-dynamodb", "azure-cosmos-nosql"):
                self.assertIn("GO_TAGS=nosql_multi_backend", cmd)
            else:
                self.assertIn("GO_TAGS=", cmd)
                self.assertNotIn("GO_TAGS=nosql_multi_backend", cmd)

    def test_provision_cohort_writes_state_file(self) -> None:
        calls: list[list[str]] = []

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            calls.append(list(cmd))
            if cmd[:2] == ["terraform", ] or (cmd[0] == "terraform" and "output" in cmd):
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    json.dumps(
                        {
                            "service_urls": {"value": {"aws-dynamodb": "https://ddb.example.run.app"}},
                            "firestore_database_id": {"value": "cohort-test-1234"},
                        }
                    ),
                    "",
                )
            return subprocess.CompletedProcess(cmd, 0, "", "")

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="test-1234",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-05",
            repo_root=REPO_ROOT_DEFAULT,
        )
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "state.json"
            state = provision_cohort(
                ctx=ctx,
                image_tag="a" * 40,
                skip_build=True,
                skip_ready_wait=True,
                state_file=state_path,
                run_cmd=_fake_cmd,
            )
            self.assertTrue(state_path.is_file())
            self.assertEqual(state["run_id"], "test-1234")
            self.assertEqual(state["active_bridges"], ["aws-kinesis", "aws-dynamodb"])
            self.assertTrue(any("init" in c for c in calls))
            self.assertTrue(any("apply" in c for c in calls))

    def test_terraform_vars_match_declared_cohort_variables_tf(self) -> None:
        declared = declared_terraform_variables(REPO_ROOT_DEFAULT / "conformance" / "cohort" / "terraform")
        if declared:
            ctx = build_run_context(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id="test-1234",
                expires_epoch=int(time.time()) + 2700,
                cohort_ids="all",
                repo_root=REPO_ROOT_DEFAULT,
            )
            tf_vars = build_terraform_vars(
                ctx=ctx,
                active_bridges=list(CANONICAL_BRIDGES),
                image_tag="a" * 40,
                enable_bigtable=False,
                nosql_backend_profile="SPANNER",
            )
            self.assertTrue(set(tf_vars.keys()).issubset(declared))
            self.assertEqual(tf_vars["nosql_backend_profile"], "SPANNER")

    def test_terraform_apply_failure_preserves_redacted_stdout_tail_and_stderr(self) -> None:
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="tf-fail-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )
        stdout_lines = [f"apply-line-{i:03d}: google_cloud_run_v2_service.bridge[{i}]: Creation complete" for i in range(1, 121)]
        stdout_lines[118] = "apply-line-119: Authorization: Bearer ya29.superSecretStdoutToken999"
        stderr_text = "Error: Error waiting to create Service azure-eventgrid token=ghp_superSecretStderrToken888"

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "terraform" and "apply" in cmd:
                return subprocess.CompletedProcess(cmd, 1, "\n".join(stdout_lines), stderr_text)
            return subprocess.CompletedProcess(cmd, 1, "", "gcloud offline")

        os.environ["GITHUB_TOKEN"] = "ghp_superSecretStderrToken888"
        try:
            with self.assertRaises(RuntimeError) as exc_ctx:
                terraform_apply(ctx=ctx, tf_vars={"project_id": ctx.project_id}, run_cmd=_fake_cmd)
            msg = str(exc_ctx.exception)
            self.assertIn("Error: Error waiting to create Service azure-eventgrid", msg)
            self.assertNotIn("ghp_superSecretStderrToken888", msg)
            self.assertNotIn("ya29.superSecretStdoutToken999", msg)
            self.assertIn("***REDACTED***", msg)
            # Only the last 80 lines of stdout are preserved
            self.assertNotIn("apply-line-040:", msg)
            self.assertIn("apply-line-041:", msg)
            self.assertIn("apply-line-120:", msg)
        finally:
            os.environ.pop("GITHUB_TOKEN", None)

    def test_terraform_apply_failure_collects_bounded_redacted_cloud_run_logs_and_artifact(self) -> None:
        import contextlib
        import io
        from unittest import mock

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="cr-logs-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )
        seen_gcloud_calls: list[tuple[list[str], Any]] = []
        log_entries = [
            {
                "timestamp": "2026-12-01T02:30:01Z",
                "severity": "INFO",
                "resource": {
                    "labels": {
                        "service_name": "aws-dynamodb-cr-logs-1",
                        "revision_name": "aws-dynamodb-cr-logs-1-00001-abc",
                    }
                },
                "jsonPayload": {
                    "msg": "listening on 0.0.0.0:8081",
                    "auth": "Bearer ya29.jsonPayloadSecret111",
                },
            },
            {
                "timestamp": "2026-12-01T02:30:02Z",
                "severity": "ERROR",
                "resource": {
                    "labels": {
                        "service_name": "azure-eventgrid-cr-logs-1",
                        "revision_name": "azure-eventgrid-cr-logs-1-00001-dvd",
                    }
                },
                "textPayload": "fatal startup seed error with token ghp_textPayloadSecret222",
            },
        ]

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "terraform" and "apply" in cmd:
                return subprocess.CompletedProcess(
                    cmd,
                    1,
                    'google_cloud_run_v2_service.bridge["aws-dynamodb"]: Creation complete after 12s\n',
                    "Error: container failed startup probe",
                )
            if cmd[:3] == ["gcloud", "logging", "read"]:
                seen_gcloud_calls.append((list(cmd), kwargs.get("timeout")))
                return subprocess.CompletedProcess(cmd, 0, json.dumps(log_entries), "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with tempfile.TemporaryDirectory() as td:
            runner_temp = Path(td) / "runner-temp"
            stderr_buf = io.StringIO()
            with (
                mock.patch.dict(
                    os.environ,
                    {
                        "RUNNER_TEMP": str(runner_temp),
                        "GITHUB_TOKEN": "ghp_textPayloadSecret222",
                    },
                    clear=False,
                ),
                contextlib.redirect_stderr(stderr_buf),
            ):
                os.environ.pop("REPORT_DIR", None)
                with self.assertRaises(RuntimeError) as exc_ctx:
                    terraform_apply(ctx=ctx, tf_vars={"project_id": ctx.project_id}, run_cmd=_fake_cmd)

            self.assertIn("Creation complete after 12s", str(exc_ctx.exception))
            self.assertEqual(len(seen_gcloud_calls), 1)
            gcloud_cmd, gcloud_timeout = seen_gcloud_calls[0]
            self.assertEqual(gcloud_timeout, 30)
            self.assertIn("--project=gcp-migration-bridges-ci", gcloud_cmd)
            self.assertIn("--freshness=30m", gcloud_cmd)
            self.assertIn("--limit=300", gcloud_cmd)
            self.assertIn("--order=desc", gcloud_cmd)
            self.assertIn("--format=json", gcloud_cmd)
            self.assertIn(
                'resource.type="cloud_run_revision" AND '
                'resource.labels.location="us-central1" AND '
                'resource.labels.service_name:"-cr-logs-1"',
                gcloud_cmd,
            )

            artifact_path = runner_temp / "cohort-reports" / "cloud-run-failure-logs.txt"
            self.assertTrue(artifact_path.is_file())
            artifact_text = artifact_path.read_text(encoding="utf-8")
            for rendered in (artifact_text, stderr_buf.getvalue()):
                self.assertIn("2026-12-01T02:30:01Z", rendered)
                self.assertIn("aws-dynamodb-cr-logs-1/aws-dynamodb-cr-logs-1-00001-abc", rendered)
                self.assertIn("azure-eventgrid-cr-logs-1/azure-eventgrid-cr-logs-1-00001-dvd", rendered)
                self.assertIn("ERROR", rendered)
                self.assertIn("fatal startup seed error", rendered)
                self.assertNotIn("ya29.jsonPayloadSecret111", rendered)
                self.assertNotIn("ghp_textPayloadSecret222", rendered)
                self.assertIn("***REDACTED***", rendered)

    def test_failure_log_collection_never_masks_terraform_or_ready_wait_errors(self) -> None:
        import contextlib
        import io

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="mask-test-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )

        # Case 1: missing gcloud binary during terraform_apply failure must not mask RuntimeError
        def _missing_gcloud(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "terraform" and "apply" in cmd:
                return subprocess.CompletedProcess(cmd, 1, "tf stdout line", "tf stderr failure")
            raise FileNotFoundError("gcloud not installed")

        stderr_buf = io.StringIO()
        with contextlib.redirect_stderr(stderr_buf):
            with self.assertRaises(RuntimeError) as exc_ctx:
                terraform_apply(ctx=ctx, tf_vars={"project_id": ctx.project_id}, run_cmd=_missing_gcloud)
        self.assertIn("tf stderr failure", str(exc_ctx.exception))
        self.assertIn("tf stdout line", str(exc_ctx.exception))
        self.assertIn("WARNING: failed to collect Cloud Run failure logs", stderr_buf.getvalue())

        # Case 2: wait_for_services_ready timeout invokes log collector & preserves TimeoutError even if gcloud fails,
        # and writes cloud-run-failure-logs.txt to report_dir when gcloud succeeds.
        class _Always503(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_GET(self) -> None:
                self.send_response(503)
                self.send_header("Content-Length", "0")
                self.end_headers()

        srv = http.server.HTTPServer(("127.0.0.1", 0), _Always503)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            url = f"http://{host}:{port}"

            # 2a: gcloud returns rc=1 -> TimeoutError still raised
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(TimeoutError):
                    wait_for_services_ready(
                        {"azure-eventgrid": url},
                        timeout_seconds=0.05,
                        poll_interval=0.01,
                        token_fetcher=lambda _aud: "id-tok",
                        ctx=ctx,
                        run_cmd=lambda cmd, **kw: subprocess.CompletedProcess(cmd, 1, "", "permission denied"),
                    )

            # 2b: gcloud succeeds -> writes cloud-run-failure-logs.txt to report_dir and still raises TimeoutError
            with tempfile.TemporaryDirectory() as td:
                rep_dir = Path(td) / "reports"
                entry = [
                    {
                        "timestamp": "2026-12-01T02:35:00Z",
                        "severity": "WARNING",
                        "resource": {
                            "labels": {
                                "service_name": "azure-eventgrid-mask-test-1",
                                "revision_name": "azure-eventgrid-mask-test-1-00001-xyz",
                            }
                        },
                        "textPayload": "still warming up",
                    }
                ]
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(TimeoutError):
                        wait_for_services_ready(
                            {"azure-eventgrid": url},
                            timeout_seconds=0.05,
                            poll_interval=0.01,
                            token_fetcher=lambda _aud: "id-tok",
                            ctx=ctx,
                            report_dir=rep_dir,
                            run_cmd=lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, json.dumps(entry), ""),
                        )
                log_file = rep_dir / "cloud-run-failure-logs.txt"
                self.assertTrue(log_file.is_file())
                self.assertIn("still warming up", log_file.read_text(encoding="utf-8"))
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_terraform_apply_and_ready_wait_failures_redact_standalone_tokens_without_env(self) -> None:
        import contextlib
        import io
        from unittest import mock

        tf_aiza = "AIzaSyFakeTfKey1234567890abcdef"
        tf_ya29 = "ya29.a0FakeTfStandaloneOAuth987654"
        json_aiza = "AIzaSyFakeJsonKey1234567890abcd"
        json_ya29 = "ya29.a0FakeJsonStandaloneOAuth1234"
        text_aiza = "AIzaSyFakeTextKey1234567890abcd"
        text_ya29 = "ya29.a0FakeTextStandaloneOAuth5678"
        all_secrets = (tf_aiza, tf_ya29, json_aiza, json_ya29, text_aiza, text_ya29)

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="manual-long-run-id-1234567890ab",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )
        log_entries = [
            {
                "timestamp": "2026-12-01T03:00:01Z",
                "severity": "INFO",
                "resource": {
                    "labels": {
                        "service_name": "serverless-runtime-shims-manual-long-run-id-12345",
                        "revision_name": "rev-00001-abc",
                    }
                },
                "jsonPayload": {
                    "msg": "json payload diagnostic",
                    "apiKey": json_aiza,
                    "accessToken": json_ya29,
                },
            },
            {
                "timestamp": "2026-12-01T03:00:02Z",
                "severity": "ERROR",
                "resource": {
                    "labels": {
                        "service_name": "aws-dynamodb-manual-long-run-id-1234567890ab",
                        "revision_name": "rev-00001-def",
                    }
                },
                "textPayload": f"text payload diagnostic apiKey={text_aiza} token={text_ya29}",
            },
        ]
        seen_filters: list[str] = []

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "terraform" and "apply" in cmd:
                return subprocess.CompletedProcess(
                    cmd,
                    1,
                    f"applying resource api_key={tf_aiza} token={tf_ya29}\n",
                    "Error: container startup failed",
                )
            if cmd[:3] == ["gcloud", "logging", "read"]:
                seen_filters.append(cmd[3])
                return subprocess.CompletedProcess(cmd, 0, json.dumps(log_entries), "")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        class _Always503(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_GET(self) -> None:
                self.send_response(503)
                self.send_header("Content-Length", "0")
                self.end_headers()

        srv = http.server.HTTPServer(("127.0.0.1", 0), _Always503)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            with tempfile.TemporaryDirectory() as td:
                tf_runner_temp = Path(td) / "tf-runner-temp"
                wait_runner_temp = Path(td) / "wait-runner-temp"
                base_env = {
                    k: v
                    for k, v in os.environ.items()
                    if k != "REPORT_DIR" and not any(sec in v for sec in all_secrets)
                }

                # 1. terraform_apply failure path without secrets in os.environ
                tf_stderr = io.StringIO()
                with (
                    mock.patch.dict(os.environ, {**base_env, "RUNNER_TEMP": str(tf_runner_temp)}, clear=True),
                    contextlib.redirect_stderr(tf_stderr),
                ):
                    with self.assertRaises(RuntimeError) as exc_ctx:
                        terraform_apply(ctx=ctx, tf_vars={"project_id": ctx.project_id}, run_cmd=_fake_cmd)

                tf_err_msg = str(exc_ctx.exception)
                tf_log_file = tf_runner_temp / "cohort-reports" / "cloud-run-failure-logs.txt"
                self.assertTrue(tf_log_file.is_file())
                tf_log_text = tf_log_file.read_text(encoding="utf-8")

                for surface in (tf_err_msg, tf_stderr.getvalue(), tf_log_text):
                    for sec in all_secrets:
                        self.assertNotIn(sec, surface)
                    self.assertIn("***REDACTED***", surface)
                self.assertIn("json payload diagnostic", tf_log_text)
                self.assertIn("text payload diagnostic", tf_log_text)

                # Verify >20-char run_id filter uses truncated 20-char substring match
                self.assertEqual(len(seen_filters), 1)
                self.assertIn('resource.labels.service_name:"-manual-long-run-id-1"', seen_filters[0])
                self.assertNotIn('$', seen_filters[0])

                # 2. wait_for_services_ready failure path without secrets in os.environ
                wait_stderr = io.StringIO()
                with (
                    mock.patch.dict(os.environ, {**base_env, "RUNNER_TEMP": str(wait_runner_temp)}, clear=True),
                    contextlib.redirect_stderr(wait_stderr),
                ):
                    with self.assertRaises(TimeoutError):
                        wait_for_services_ready(
                            {"azure-eventgrid": f"http://{host}:{port}"},
                            timeout_seconds=0.05,
                            poll_interval=0.01,
                            token_fetcher=lambda _aud: "id-tok",
                            ctx=ctx,
                            run_cmd=_fake_cmd,
                        )

                wait_log_file = wait_runner_temp / "cohort-reports" / "cloud-run-failure-logs.txt"
                self.assertTrue(wait_log_file.is_file())
                wait_log_text = wait_log_file.read_text(encoding="utf-8")
                for surface in (wait_stderr.getvalue(), wait_log_text):
                    for sec in all_secrets:
                        self.assertNotIn(sec, surface)
                    self.assertIn("***REDACTED***", surface)
                self.assertIn("json payload diagnostic", wait_log_text)
                self.assertIn("text payload diagnostic", wait_log_text)
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)


class BigtableTryFinallyTests(unittest.TestCase):
    def test_c12_bigtable_destroys_on_workload_exception_and_timeout(self) -> None:
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c12-test-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-12",
            repo_root=REPO_ROOT_DEFAULT,
        )

        # Case 1: Exception inside workload -> enable_bigtable=false MUST still run
        apply_states: list[bool] = []

        def _fake_apply(tf_vars: dict[str, Any]) -> dict[str, Any]:
            apply_states.append(bool(tf_vars["enable_bigtable"]))
            return {"bigtable_instance_name": "bt-1", "service_urls": {}}

        def _boom(_: dict[str, Any]) -> dict[str, Any]:
            raise RuntimeError("simulated Bigtable write failure")

        with self.assertRaises(RuntimeError):
            run_bigtable_window(
                run_ctx=ctx,
                active_bridges=["aws-dynamodb", "azure-cosmos-nosql"],
                image_tag="a" * 40,
                image_registry=None,
                tf_apply_fn=_fake_apply,
                ready_wait_fn=lambda _: {},
                workload_fn=_boom,
            )
        self.assertEqual(apply_states, [True, False])

        # Case 2: Timeout inside workload -> enable_bigtable=false MUST still run
        apply_states.clear()

        def _slow(_: dict[str, Any]) -> dict[str, Any]:
            time.sleep(0.5)
            return {}

        with self.assertRaises(TimeoutError):
            run_bigtable_window(
                run_ctx=ctx,
                active_bridges=["aws-dynamodb", "azure-cosmos-nosql"],
                image_tag="a" * 40,
                image_registry=None,
                timeout_seconds=0.05,
                tf_apply_fn=_fake_apply,
                ready_wait_fn=lambda _: {},
                workload_fn=_slow,
            )
        self.assertEqual(apply_states, [True, False])


class GateBAndGateCTests(unittest.TestCase):
    def test_gate_b_validates_bilingual_native_and_rejects_opaque_wrappers(self) -> None:
        validate_bilingual_native_document(
            {"PK": "p1", "SK": "s1", "qty": 42, "ok": True},
            {"PK": "p1", "qty": 42, "ok": True},
            "firestore:test",
        )
        with self.assertRaises(AssertionError):
            validate_bilingual_native_document(
                {"PK": "p1", "_ddb_raw": "{\"Item\":{}}"},
                {"PK": "p1"},
                "strict-envelope-leak",
            )
        validate_spanner_row('{"id":"d1","cohort":"C-12"}', {"id": "d1"}, "spanner:d1")
        validate_bigtable_cell(b'{"PK":"bt1","profile":"BIGTABLE"}', {"profile": "BIGTABLE"}, "bt:1")
        payload = b"hello-gcs"
        import hashlib

        validate_gcs_object_bytes(payload, hashlib.sha256(payload).hexdigest(), len(payload), "gcs:obj")
        validate_pubsub_message_payload(b'{"tag":"abc"}', "abc", "pubsub:1")

    def test_gate_c_rejects_memory_fallback_and_validates_audit_records(self) -> None:
        data_access = [{"protoPayload": {"serviceName": "spanner.googleapis.com"}}]
        bridge_audits = [
            {
                "jsonPayload": {
                    "schemaVersion": "bridge.audit.v1",
                    "reason": "actor=c06-user@corp.com;src=Cosmos.CreateItem;trace=run1",
                    "sourcePrincipal": {"federatedSubject": "c06-user@corp.com"},
                    "gcpIdentity": {
                        "type": "WORKLOAD_FEDERATION",
                        "delegationInfo": [{"principalSubject": "c06-user@corp.com"}],
                    },
                }
            }
        ]
        clean_logs = [{"jsonPayload": {"msg": "started nosqlstore driver=firestore"}}]
        ok_res = evaluate_audit_logs(
            data_access_entries=data_access,
            bridge_audit_entries=bridge_audits,
            bridge_runtime_logs=clean_logs,
            require_federated_subject=True,
            expected_actors=["c06-user@corp.com"],
        )
        self.assertTrue(ok_res["passed"])

        # Anti-cheat: memory driver fallback in Cloud Run logs MUST fail unconditionally
        bad_logs = [
            {
                "resource": {"labels": {"service_name": "cohort-run1-aws-sqs-sns"}},
                "jsonPayload": {"msg": "NewMemoryDriver initialized: falling back to memory"},
            }
        ]
        self.assertTrue(detect_memory_fallback(bad_logs))
        fail_res = evaluate_audit_logs(
            data_access_entries=data_access,
            bridge_audit_entries=bridge_audits,
            bridge_runtime_logs=bad_logs,
            require_federated_subject=True,
        )
        self.assertFalse(fail_res["passed"])
        self.assertTrue(any("ANTI-CHEAT" in e for e in fail_res["errors"]))


class DestroyOrphanScannerTests(unittest.TestCase):
    def test_zero_orphan_scanner_purges_stragglers_and_hard_fails_if_remaining(self) -> None:
        run_id = "gh-9999-1"
        deleted_cmds: list[list[str]] = []
        persist_orphan = False

        def _fake_gcloud(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[:3] == ["gcloud", "spanner", "instances"] and "list" in cmd:
                if not deleted_cmds or persist_orphan:
                    return subprocess.CompletedProcess(
                        cmd,
                        0,
                        json.dumps(
                            [
                                {
                                    "name": f"projects/p/instances/cohort-{run_id}-sp",
                                    "labels": {"ci_ephemeral": "true", "run_id": run_id},
                                }
                            ]
                        ),
                        "",
                    )
                return subprocess.CompletedProcess(cmd, 0, "[]", "")
            if cmd[:3] == ["gcloud", "storage", "buckets"] and "list" in cmd:
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    json.dumps([{"name": "gcp-migration-bridges-ci-tfstate", "labels": {}}]),
                    "",
                )
            if cmd[:3] == ["gcloud", "firestore", "databases"] and "list" in cmd:
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    json.dumps([{"name": "projects/p/databases/(default)", "labels": {}}]),
                    "",
                )
            if cmd[0] == "gcloud" and "delete" in cmd:
                deleted_cmds.append(cmd)
                return subprocess.CompletedProcess(cmd, 0, "", "")
            return subprocess.CompletedProcess(cmd, 0, "[]", "")

        orphans = scan_run_orphans(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id=run_id,
            run_cmd=_fake_gcloud,
        )
        self.assertEqual(len(orphans), 1)
        self.assertEqual(orphans[0].resource_type, "spanner_instance")

        summary = destroy_and_verify_zero_orphans(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id=run_id,
            skip_terraform=True,
            settle_seconds=0.0,
            run_cmd=_fake_gcloud,
        )
        self.assertEqual(summary["remaining_orphans"], [])
        self.assertEqual(len(summary["stragglers_deleted"]), 1)

        # Now simulate an undeletable straggler -> MUST hard-fail
        deleted_cmds.clear()
        persist_orphan = True
        with self.assertRaises(RuntimeError):
            destroy_and_verify_zero_orphans(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id=run_id,
                skip_terraform=True,
                settle_seconds=0.0,
                run_cmd=_fake_gcloud,
            )

    def test_report_redacts_secrets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            os.environ["GITHUB_TOKEN"] = "ghp_secret_leak_check_999"
            try:
                report = {
                    "run_id": "test-1234",
                    "project_id": "gcp-migration-bridges-ci",
                    "region": "us-central1",
                    "image_tag": "a" * 40,
                    "passed": False,
                    "gate_a": {"passed": False, "total": 1, "passed_count": 0, "results": [{"cohort_id": "C-14", "status": "FAIL", "error": "ghp_secret_leak_check_999"}]},
                    "gate_b": {"passed": True, "total_verified": 1},
                    "gate_c": {"passed": True, "data_access_count": 1, "bridge_audit_count": 1},
                }
                md_p, json_p = write_reports(report, reports_dir=Path(td))
                self.assertNotIn("ghp_secret_leak_check_999", md_p.read_text(encoding="utf-8"))
                self.assertNotIn("ghp_secret_leak_check_999", json_p.read_text(encoding="utf-8"))
                self.assertIn("Layer 3 Live-GCP Cohort Report", render_markdown_report(report))
            finally:
                os.environ.pop("GITHUB_TOKEN", None)

    def test_adapter_context_resolves_terraform_outputs_schema(self) -> None:
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="gh-42-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )
        cat = load_catalog(CATALOG_PATH_DEFAULT)
        entry = cat.select(["C-01"])[0]
        state = {
            "terraform_outputs": {
                "firestore_database_id": "cohort-gh-42-1",
                "spanner_instance_name": "cohort-gh-42-1",
                "spanner_ddb_database": "bridge_documents",
                "gcs_bucket_name": "gcp-migration-bridges-ci-cohort-gh-42-1",
                "secret_name": "projects/123/secrets/cohort-gh-42-1-secret",
                "bigtable_instance_name": "bt-gh-42-1",
            }
        }
        actx = AdapterContext(
            run_ctx=ctx,
            entry=entry,
            checkout=ClonedCohortCheckout("C-01", REPO_ROOT_DEFAULT),
            proxies=BridgeProxyPool({}),
            state=state,
            evidence=GateEvidence(),
        )
        self.assertEqual(actx.firestore_database_id(), "cohort-gh-42-1")
        self.assertEqual(actx.spanner_instance_id(), "cohort-gh-42-1")
        self.assertEqual(actx.spanner_database_id("ddb"), "bridge_documents")
        self.assertEqual(actx.s3_bucket(), "gcp-migration-bridges-ci-cohort-gh-42-1")
        self.assertEqual(actx.azblob_container(), "gcp-migration-bridges-ci-cohort-gh-42-1")
        self.assertEqual(actx.secret_id(), "cohort-gh-42-1-secret")
        self.assertEqual(actx.bigtable_instance_id(), "bt-gh-42-1")
        self.assertEqual(actx.sqs_queue(), "e2e-orders")
        self.assertEqual(actx.sb_queue(), "e2e-orders")
        self.assertEqual(actx.kinesis_stream(), "e2e-stream")
        self.assertEqual(actx.eventhub_name(), "e2e-eh")
        self.assertEqual(actx.eg_topic(), "orders-topic")


class RemediationAndAuthTests(unittest.TestCase):
    def test_all_adapter_http_request_calls_use_bridge_method_path_order(self) -> None:
        import ast

        adapters_dir = REPO_ROOT_DEFAULT / "conformance" / "cohort" / "runner" / "adapters"
        http_methods = {"GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"}
        checked = 0
        for py_file in sorted(adapters_dir.glob("c*.py")):
            tree = ast.parse(py_file.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if (
                    isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "http_request"
                ):
                    checked += 1
                    self.assertGreaterEqual(len(node.args), 2, f"{py_file.name}:{node.lineno}")
                    bridge_arg = node.args[0]
                    method_arg = node.args[1]
                    if isinstance(bridge_arg, ast.Constant) and isinstance(bridge_arg.value, str):
                        self.assertIn(
                            bridge_arg.value,
                            CANONICAL_BRIDGES,
                            f"{py_file.name}:{node.lineno} arg0 must be canonical bridge, got {bridge_arg.value!r}",
                        )
                    if isinstance(method_arg, ast.Constant) and isinstance(method_arg.value, str):
                        self.assertIn(
                            method_arg.value.upper(),
                            http_methods,
                            f"{py_file.name}:{node.lineno} arg1 must be HTTP method, got {method_arg.value!r}",
                        )
        self.assertGreater(checked, 20)

    def test_c01_sts_http_request_arg_order_runtime(self) -> None:
        from conformance.cohort.runner.adapters import c01
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="c01-test-kid")
        captured_sts: list[tuple[str, str]] = []

        class _MockDDBHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length).decode("utf-8", errors="replace")
                if "AssumeRoleWithWebIdentity" in raw:
                    captured_sts.append((self.path, raw))
                    xml = (
                        '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                        "<AssumeRoleWithWebIdentityResult><Credentials>"
                        "<AccessKeyId>ASIATEST1234567890</AccessKeyId>"
                        "<SecretAccessKey>secret-sts-key</SecretAccessKey>"
                        "<SessionToken>sealed-sts-tok</SessionToken>"
                        "</Credentials></AssumeRoleWithWebIdentityResult>"
                        "</AssumeRoleWithWebIdentityResponse>"
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "text/xml")
                    self.send_header("Content-Length", str(len(xml)))
                    self.end_headers()
                    self.wfile.write(xml)
                    return
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _MockDDBHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            with BridgeProxyPool(
                {"aws-dynamodb": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                ctx = build_run_context(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="c01-sts-1",
                    expires_epoch=int(time.time()) + 2700,
                    cohort_ids="C-01",
                    repo_root=REPO_ROOT_DEFAULT,
                )
                cat = load_catalog(CATALOG_PATH_DEFAULT)
                entry = cat.select(["C-01"])[0]
                actx = AdapterContext(
                    run_ctx=ctx,
                    entry=entry,
                    checkout=ClonedCohortCheckout("C-01", REPO_ROOT_DEFAULT),
                    proxies=pool,
                    state={
                        "oidc": {
                            "kid": "c01-test-kid",
                            "issuer": "https://issuer.e2e.local",
                            "audience": "cloud-migration-bridges",
                            "jwks": jwks_doc,
                            "jwks_json": json.dumps(jwks_doc),
                            "private_key_pem": priv_pem,
                        }
                    },
                    evidence=GateEvidence(),
                )
                # Exercise the exact STS call pattern used by c01.py:158 and AdapterContext
                creds = actx.assume_sts_credentials("aws-dynamodb", actor="c01-user@corp.com")
                self.assertEqual(creds, ("ASIATEST1234567890", "secret-sts-key", "sealed-sts-tok"))
                # Also verify c01 source invokes ("aws-dynamodb", "POST", "/")
                c01_src = Path(c01.__file__).read_text(encoding="utf-8")
                self.assertIn('ctx.http_request(\n        "aws-dynamodb",\n        "POST",\n        "/",', c01_src)
                self.assertEqual(len(captured_sts), 1)
                self.assertEqual(captured_sts[0][0], "/")
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_assume_sts_credentials_per_bridge_cache_isolation(self) -> None:
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="sts-isolation-kid")
        bridge_calls: dict[str, list[str]] = {"aws-dynamodb": [], "aws-s3-advanced": []}

        def _make_sts_server(bridge_name: str, ak_prefix: str, sk_prefix: str, st_prefix: str) -> tuple[http.server.HTTPServer, threading.Thread]:
            class _StsHandler(http.server.BaseHTTPRequestHandler):
                def log_message(self, format: str, *args: object) -> None:
                    return

                def do_POST(self) -> None:
                    length = int(self.headers.get("Content-Length") or "0")
                    raw = self.rfile.read(length).decode("utf-8", errors="replace")
                    if "AssumeRoleWithWebIdentity" in raw:
                        bridge_calls[bridge_name].append(raw)
                        seq = len(bridge_calls[bridge_name])
                        xml = (
                            '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                            "<AssumeRoleWithWebIdentityResult><Credentials>"
                            f"<AccessKeyId>{ak_prefix}{seq}</AccessKeyId>"
                            f"<SecretAccessKey>{sk_prefix}-{seq}</SecretAccessKey>"
                            f"<SessionToken>{st_prefix}-{seq}</SessionToken>"
                            "</Credentials></AssumeRoleWithWebIdentityResult>"
                            "</AssumeRoleWithWebIdentityResponse>"
                        ).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "text/xml")
                        self.send_header("Content-Length", str(len(xml)))
                        self.end_headers()
                        self.wfile.write(xml)
                        return
                    self.send_response(400)
                    self.send_header("Content-Length", "0")
                    self.end_headers()

            srv = http.server.HTTPServer(("127.0.0.1", 0), _StsHandler)
            th = threading.Thread(target=srv.serve_forever, daemon=True)
            th.start()
            return srv, th

        ddb_srv, ddb_t = _make_sts_server("aws-dynamodb", "ASIADDB11111111111", "ddb-secret", "ddb-sess")
        s3_srv, s3_t = _make_sts_server("aws-s3-advanced", "ASIAS322222222222", "s3-secret", "s3-sess")
        try:
            ddb_host, ddb_port = ddb_srv.server_address[:2]
            s3_host, s3_port = s3_srv.server_address[:2]
            with BridgeProxyPool(
                {
                    "aws-dynamodb": f"http://{ddb_host}:{ddb_port}",
                    "aws-s3-advanced": f"http://{s3_host}:{s3_port}",
                },
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                ctx = build_run_context(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="c13-sts-iso-1",
                    expires_epoch=int(time.time()) + 2700,
                    cohort_ids="C-13",
                    repo_root=REPO_ROOT_DEFAULT,
                )
                cat = load_catalog(CATALOG_PATH_DEFAULT)
                entry = cat.select(["C-13"])[0]
                actx = AdapterContext(
                    run_ctx=ctx,
                    entry=entry,
                    checkout=ClonedCohortCheckout("C-13", REPO_ROOT_DEFAULT),
                    proxies=pool,
                    state={
                        "oidc": {
                            "kid": "sts-isolation-kid",
                            "issuer": "https://issuer.e2e.local",
                            "audience": "cloud-migration-bridges",
                            "jwks": jwks_doc,
                            "jwks_json": json.dumps(jwks_doc),
                            "private_key_pem": priv_pem,
                        }
                    },
                    evidence=GateEvidence(),
                )

                # First call per bridge mints distinct credentials via AssumeRoleWithWebIdentity
                ddb_creds_1 = actx.assume_sts_credentials("aws-dynamodb", actor="c13-user@corp.com")
                self.assertEqual(ddb_creds_1, ("ASIADDB111111111111", "ddb-secret-1", "ddb-sess-1"))
                self.assertEqual(len(bridge_calls["aws-dynamodb"]), 1)
                self.assertEqual(len(bridge_calls["aws-s3-advanced"]), 0)

                s3_creds_1 = actx.assume_sts_credentials("aws-s3-advanced", actor="c13-user@corp.com")
                self.assertEqual(s3_creds_1, ("ASIAS3222222222221", "s3-secret-1", "s3-sess-1"))
                self.assertNotEqual(s3_creds_1, ddb_creds_1)
                self.assertEqual(len(bridge_calls["aws-dynamodb"]), 1)
                self.assertEqual(len(bridge_calls["aws-s3-advanced"]), 1)

                # Repeated calls for either bridge hit the per-bridge cache without extra STS calls
                ddb_creds_2 = actx.assume_sts_credentials("aws-dynamodb", actor="c13-user@corp.com")
                s3_creds_2 = actx.assume_sts_credentials("aws-s3-advanced", actor="c13-user@corp.com")
                self.assertEqual(ddb_creds_2, ddb_creds_1)
                self.assertEqual(s3_creds_2, s3_creds_1)
                self.assertEqual(len(bridge_calls["aws-dynamodb"]), 1)
                self.assertEqual(len(bridge_calls["aws-s3-advanced"]), 1)

                # force_refresh=True refreshes only the requested bridge
                s3_creds_3 = actx.assume_sts_credentials("aws-s3-advanced", actor="c13-user@corp.com", force_refresh=True)
                self.assertEqual(s3_creds_3, ("ASIAS3222222222222", "s3-secret-2", "s3-sess-2"))
                self.assertEqual(len(bridge_calls["aws-s3-advanced"]), 2)
                self.assertEqual(len(bridge_calls["aws-dynamodb"]), 1)
                self.assertEqual(actx.assume_sts_credentials("aws-dynamodb"), ddb_creds_1)
        finally:
            ddb_srv.shutdown()
            ddb_srv.server_close()
            ddb_t.join(timeout=2)
            s3_srv.shutdown()
            s3_srv.server_close()
            s3_t.join(timeout=2)

    def test_oidc_rsa2048_jwks_rs256_jwt_and_up_state_permissions(self) -> None:
        import base64
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair, mint_rs256_jwt

        priv_pem, jwks = generate_ephemeral_oidc_keypair(kid="kid-unit-1")
        self.assertIn("BEGIN", priv_pem)
        self.assertEqual(len(jwks["keys"]), 1)
        jwk = jwks["keys"][0]
        self.assertEqual(jwk["kty"], "RSA")
        self.assertEqual(jwk["alg"], "RS256")
        self.assertEqual(jwk["kid"], "kid-unit-1")
        n_bytes = base64.urlsafe_b64decode(jwk["n"] + "==")
        self.assertEqual(len(n_bytes), 256)  # 2048-bit RSA modulus

        tok = mint_rs256_jwt(
            priv_pem,
            kid="kid-unit-1",
            subject="c06-user@corp.com",
            oid="11111111-2222-3333-4444-555555555555",
        )
        parts = tok.split(".")
        self.assertEqual(len(parts), 3)
        hdr = json.loads(base64.urlsafe_b64decode(parts[0] + "=="))
        claims = json.loads(base64.urlsafe_b64decode(parts[1] + "=="))
        self.assertEqual(hdr["alg"], "RS256")
        self.assertEqual(hdr["kid"], "kid-unit-1")
        self.assertEqual(claims["sub"], "c06-user@corp.com")
        self.assertEqual(claims["oid"], "11111111-2222-3333-4444-555555555555")

        # Verify cryptographic signature via cryptography (and openssl CLI fallback path)
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding, rsa
        from conformance.cohort.runner.oidc import _generate_with_openssl, _sign_rs256_with_openssl

        pub_key = serialization.load_pem_private_key(priv_pem.encode("utf-8"), password=None).public_key()
        self.assertIsInstance(pub_key, rsa.RSAPublicKey)
        assert isinstance(pub_key, rsa.RSAPublicKey)
        sig = base64.urlsafe_b64decode(parts[2] + "==")
        pub_key.verify(sig, f"{parts[0]}.{parts[1]}".encode("ascii"), padding.PKCS1v15(), hashes.SHA256())

        ossl_pem, ossl_jwks = _generate_with_openssl("ossl-kid-1")
        self.assertEqual(len(base64.urlsafe_b64decode(ossl_jwks["keys"][0]["n"] + "==")), 256)
        ossl_sig = _sign_rs256_with_openssl(ossl_pem, b"hello-oidc")
        ossl_pub = serialization.load_pem_private_key(ossl_pem.encode("utf-8"), password=None).public_key()
        self.assertIsInstance(ossl_pub, rsa.RSAPublicKey)
        assert isinstance(ossl_pub, rsa.RSAPublicKey)
        ossl_pub.verify(ossl_sig, b"hello-oidc", padding.PKCS1v15(), hashes.SHA256())

        # Verify provision_cohort passes TF_VAR_oidc_jwks_json, writes oidc state, and sets 0o600
        seen_envs: list[dict[str, str]] = []

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if kwargs.get("env"):
                seen_envs.append(dict(kwargs["env"]))
            if cmd[0] == "terraform" and "output" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 0, json.dumps({"service_urls": {"value": {"aws-dynamodb": "https://d.run.app"}}}), ""
                )
            return subprocess.CompletedProcess(cmd, 0, "", "")

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="oidc-up-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "state.json"
            state = provision_cohort(
                ctx=ctx,
                image_tag="a" * 40,
                skip_build=True,
                skip_ready_wait=True,
                state_file=state_path,
                run_cmd=_fake_cmd,
            )
            self.assertEqual(state_path.stat().st_mode & 0o777, 0o600)
            self.assertIn("oidc", state)
            self.assertIn("private_key_pem", state["oidc"])
            self.assertTrue(any("TF_VAR_oidc_jwks_json" in e for e in seen_envs))
            self.assertNotIn("BEGIN", redact_secrets(f"leak: {priv_pem}"))

    def test_proxy_optional_default_auth_header_preserves_explicit_and_401_when_none(self) -> None:
        seen_auth: list[str | None] = []

        class _AuthEcho(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_GET(self) -> None:
                seen_auth.append(self.headers.get("Authorization"))
                status = 200 if self.headers.get("Authorization") else 401
                self.send_response(status)
                if status == 401:
                    self.send_header("X-Bridge-Error-Origin", "bridge-auth")
                self.send_header("Content-Length", "0")
                self.end_headers()

        srv = http.server.HTTPServer(("127.0.0.1", 0), _AuthEcho)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            # Default None preserves unauthenticated 401 challenge
            with BridgeProxyPool(
                {"secrets-config-kms": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool_none:
                p = pool_none.url_for("secrets-config-kms")
                conn = http.client.HTTPConnection("127.0.0.1", int(p.rsplit(":", 1)[1]), timeout=5)
                conn.request("GET", "/secrets/k1")
                r0 = conn.getresponse()
                r0.read()
                self.assertEqual(r0.status, 401)
                conn.close()

            # Optional default_auth_header injects only when Authorization absent
            with BridgeProxyPool(
                {"secrets-config-kms": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
                default_auth_header="Bearer default-rs256",
            ) as pool_def:
                p = pool_def.url_for("secrets-config-kms")
                conn = http.client.HTTPConnection("127.0.0.1", int(p.rsplit(":", 1)[1]), timeout=5)
                conn.request("GET", "/secrets/k1")
                r1 = conn.getresponse()
                r1.read()
                self.assertEqual(r1.status, 200)
                conn.request("GET", "/secrets/k1", headers={"Authorization": "Bearer explicit-jwt"})
                r2 = conn.getresponse()
                r2.read()
                self.assertEqual(r2.status, 200)
                conn.close()
            self.assertEqual(seen_auth, [None, "Bearer default-rs256", "Bearer explicit-jwt"])
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_adapter_provisioning_helpers_and_sdk_env_sts(self) -> None:
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="prov-kid")
        cosmos_calls: list[tuple[str, str, dict[str, Any]]] = []

        class _ProvServer(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length).decode("utf-8", errors="replace")
                if "AssumeRoleWithWebIdentity" in raw:
                    xml = (
                        '<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
                        "<AssumeRoleWithWebIdentityResult><Credentials>"
                        "<AccessKeyId>ASIASTS999</AccessKeyId>"
                        "<SecretAccessKey>sk-999</SecretAccessKey>"
                        "<SessionToken>st-999</SessionToken>"
                        "</Credentials></AssumeRoleWithWebIdentityResult>"
                        "</AssumeRoleWithWebIdentityResponse>"
                    ).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(xml)))
                    self.end_headers()
                    self.wfile.write(xml)
                    return
                cosmos_calls.append((self.path, self.headers.get("Authorization", ""), json.loads(raw)))
                self.send_response(201)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _ProvServer)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            with BridgeProxyPool(
                {
                    "aws-dynamodb": f"http://{host}:{port}",
                    "azure-cosmos-nosql": f"http://{host}:{port}",
                },
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                ctx = build_run_context(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="prov-test-1",
                    expires_epoch=int(time.time()) + 2700,
                    cohort_ids="C-06",
                    repo_root=REPO_ROOT_DEFAULT,
                )
                cat = load_catalog(CATALOG_PATH_DEFAULT)
                entry = cat.select(["C-06"])[0]
                actx = AdapterContext(
                    run_ctx=ctx,
                    entry=entry,
                    checkout=ClonedCohortCheckout("C-06", REPO_ROOT_DEFAULT),
                    proxies=pool,
                    state={
                        "oidc": {
                            "kid": "prov-kid",
                            "issuer": "https://issuer.e2e.local",
                            "audience": "cloud-migration-bridges",
                            "jwks": jwks_doc,
                            "jwks_json": json.dumps(jwks_doc),
                            "private_key_pem": priv_pem,
                        }
                    },
                    evidence=GateEvidence(),
                )
                db, coll = actx.ensure_cosmos_container(actor="c06@corp.com")
                self.assertEqual((db, coll), ("cohortdb", "orders"))
                self.assertEqual([c[0] for c in cosmos_calls], ["/dbs", "/dbs/cohortdb/colls"])
                self.assertTrue(all(c[1].startswith("Bearer ") for c in cosmos_calls))

                env = actx.sdk_env()
                self.assertEqual(env["AWS_ACCESS_KEY_ID"], "ASIASTS999")
                self.assertEqual(env["AWS_SESSION_TOKEN"], "st-999")
                self.assertTrue(env["BRIDGE_LIVE_BEARER_TOKEN"].count(".") == 2)

                # Test ensure_ddb_table and ensure_secret_seeded with lightweight fake clients
                ddb_ops: list[tuple[str, dict[str, Any]]] = []

                class _FakeDDB:
                    def describe_table(self, **kw: Any) -> dict[str, Any]:
                        ddb_ops.append(("describe_table", kw))
                        raise RuntimeError("ResourceNotFoundException: Table not found")

                    def create_table(self, **kw: Any) -> dict[str, Any]:
                        ddb_ops.append(("create_table", kw))
                        return {"TableDescription": {"TableName": kw["TableName"]}}

                tbl = actx.ensure_ddb_table(_FakeDDB())
                self.assertEqual(tbl, "cohort_orders_prov_test_1")
                self.assertEqual([op for op, _ in ddb_ops], ["describe_table", "create_table"])

                sm_ops: list[str] = []

                class _FakeSM:
                    def __init__(self) -> None:
                        self.val = ""

                    def get_secret_value(self, **kw: Any) -> dict[str, Any]:
                        sm_ops.append("get")
                        if not self.val:
                            raise RuntimeError("ResourceNotFoundException")
                        return {"SecretString": self.val}

                    def put_secret_value(self, **kw: Any) -> dict[str, Any]:
                        sm_ops.append("put")
                        self.val = kw["SecretString"]
                        return {"VersionId": "v1"}

                got_sec = actx.ensure_secret_seeded(_FakeSM(), seed_value="seeded-v1")
                self.assertEqual(got_sec, "seeded-v1")
                self.assertEqual(sm_ops, ["get", "put", "get"])
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_c06_and_c08_record_cosmos_composite_doc_id_and_kind_load(self) -> None:
        from unittest import mock
        from conformance.cohort.runner.adapters import c06, c08
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence, ddb_composite_doc_id
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="cos-kid")

        class _CosmosAndAzureHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_PUT(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(length)
                status = 412 if self.headers.get("If-Match") == '"stale-etag"' else 200
                if "/e2e/" in self.path:
                    status = 201
                self.send_response(status)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(length)
                self.send_response(201)
                self.send_header("etag", '"etag-v1"')
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def do_GET(self) -> None:
                self.send_response(200)
                self.send_header("Content-Length", "12")
                self.end_headers()
                self.wfile.write(b'{"value":[]}')

        srv = http.server.HTTPServer(("127.0.0.1", 0), _CosmosAndAzureHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        base_url = f"http://{host}:{port}"

        try:
            with BridgeProxyPool(
                {
                    "secrets-config-kms": base_url,
                    "azure-cosmos-nosql": base_url,
                    "azure-blob-storage": base_url,
                    "azure-servicebus-queues": base_url,
                },
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                state = {
                    "images": {"azure-cosmos-nosql": "us-central1-docker.pkg.dev/p/r/azure-cosmos-nosql:sha123"},
                    "oidc": {
                        "kid": "cos-kid",
                        "issuer": "https://issuer.e2e.local",
                        "audience": "cloud-migration-bridges",
                        "jwks": jwks_doc,
                        "jwks_json": json.dumps(jwks_doc),
                        "private_key_pem": priv_pem,
                    },
                }

                # 1. Test C-06 kind docker pull + kind load docker-image + CosmosDocID
                cmds_c06: list[list[str]] = []

                def _fake_c06_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                    cmds_c06.append(list(cmd))
                    return subprocess.CompletedProcess(cmd, 0, "", "")

                with tempfile.TemporaryDirectory() as td:
                    c06_dir = Path(td)
                    (c06_dir / "src").mkdir()
                    cat = load_catalog(CATALOG_PATH_DEFAULT)
                    ctx6 = build_run_context(
                        project_id="gcp-migration-bridges-ci",
                        region="us-central1",
                        run_id="c06-kind-1",
                        expires_epoch=int(time.time()) + 2700,
                        cohort_ids="C-06",
                        repo_root=REPO_ROOT_DEFAULT,
                    )
                    ev6 = GateEvidence()
                    actx6 = AdapterContext(
                        run_ctx=ctx6,
                        entry=cat.select(["C-06"])[0],
                        checkout=ClonedCohortCheckout("C-06", c06_dir),
                        proxies=pool,
                        state=state,
                        evidence=ev6,
                        run_cmd=_fake_c06_cmd,
                    )
                    with mock.patch("shutil.which", side_effect=lambda name: f"/usr/bin/{name}"):
                        res6 = c06.run(actx6)
                    self.assertEqual(res6.status, "PASS", res6.error)
                    pull_idx = next(i for i, c in enumerate(cmds_c06) if c[:2] == ["docker", "pull"])
                    load_idx = next(i for i, c in enumerate(cmds_c06) if c[:3] == ["kind", "load", "docker-image"])
                    apply_idx = next(i for i, c in enumerate(cmds_c06) if c[0] == "kubectl" and "apply" in c)
                    self.assertLess(pull_idx, load_idx)
                    self.assertLess(load_idx, apply_idx)
                    self.assertEqual(
                        cmds_c06[load_idx],
                        [
                            "kind",
                            "load",
                            "docker-image",
                            "us-central1-docker.pkg.dev/p/r/azure-cosmos-nosql:sha123",
                            "--name",
                            "cohort-c06-kind-1",
                        ],
                    )
                    self.assertEqual(len(ev6.firestore_docs), 1)
                    doc_id_6 = ev6.firestore_docs[0]["expected_fields"]["id"]
                    pk_6 = ev6.firestore_docs[0]["expected_fields"]["pk"]
                    self.assertEqual(ev6.firestore_docs[0]["doc_id"], ddb_composite_doc_id(pk_6, doc_id_6))

                # 2. Test C-08 CosmosDocID
                with tempfile.TemporaryDirectory() as td:
                    c08_dir = Path(td)
                    (c08_dir / "src").mkdir()
                    cat = load_catalog(CATALOG_PATH_DEFAULT)
                    entry8 = cat.select(["C-08"])[0]
                    comp_dirs8: dict[str, Path] = {}
                    for comp in entry8.companions:
                        cdir = c08_dir / "comp" / comp.repository.replace("/", "_")
                        cdir.mkdir(parents=True, exist_ok=True)
                        for sp in comp.subpaths:
                            (cdir / sp).mkdir(parents=True, exist_ok=True)
                        comp_dirs8[comp.repository] = cdir
                    ctx8 = build_run_context(
                        project_id="gcp-migration-bridges-ci",
                        region="us-central1",
                        run_id="c08-doc-1",
                        expires_epoch=int(time.time()) + 2700,
                        cohort_ids="C-08",
                        repo_root=REPO_ROOT_DEFAULT,
                    )
                    ev8 = GateEvidence()
                    actx8 = AdapterContext(
                        run_ctx=ctx8,
                        entry=entry8,
                        checkout=ClonedCohortCheckout("C-08", c08_dir, comp_dirs8),
                        proxies=pool,
                        state=state,
                        evidence=ev8,
                        run_cmd=lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, "", ""),
                    )
                    with mock.patch("shutil.which", return_value=None):
                        res8 = c08.run(actx8)
                    self.assertEqual(res8.status, "PASS", res8.error)
                    self.assertEqual(len(ev8.firestore_docs), 1)
                    doc_id_8 = ev8.firestore_docs[0]["expected_fields"]["id"]
                    pk_8 = ev8.firestore_docs[0]["expected_fields"]["pk"]
                    self.assertEqual(ev8.firestore_docs[0]["doc_id"], ddb_composite_doc_id(pk_8, doc_id_8))
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_destroy_scans_and_deletes_cloud_workflows_orphans(self) -> None:
        run_id = "gh-7777-1"
        deleted_cmds: list[list[str]] = []

        def _fake_gcloud(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[:3] == ["gcloud", "workflows", "list"]:
                if not deleted_cmds:
                    return subprocess.CompletedProcess(
                        cmd,
                        0,
                        json.dumps(
                            [
                                {"name": f"projects/p/locations/us-central1/workflows/cohort-{run_id}-c11-abcd"},
                                {"name": "projects/p/locations/us-central1/workflows/unrelated-wf"},
                            ]
                        ),
                        "",
                    )
                return subprocess.CompletedProcess(cmd, 0, "[]", "")
            if cmd[0] == "gcloud" and "delete" in cmd:
                deleted_cmds.append(cmd)
                return subprocess.CompletedProcess(cmd, 0, "", "")
            return subprocess.CompletedProcess(cmd, 0, "[]", "")

        orphans = scan_run_orphans(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id=run_id,
            run_cmd=_fake_gcloud,
        )
        self.assertEqual(len(orphans), 1)
        self.assertEqual(orphans[0].resource_type, "cloud_workflow")
        self.assertEqual(orphans[0].identifier, f"cohort-{run_id}-c11-abcd")

        summary = destroy_and_verify_zero_orphans(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id=run_id,
            skip_terraform=True,
            settle_seconds=0.0,
            run_cmd=_fake_gcloud,
        )
        self.assertEqual(summary["remaining_orphans"], [])
        self.assertEqual(summary["stragglers_deleted"], [f"cloud_workflow:cohort-{run_id}-c11-abcd"])
        self.assertEqual(
            deleted_cmds[0],
            [
                "gcloud",
                "workflows",
                "delete",
                f"cohort-{run_id}-c11-abcd",
                "--project=gcp-migration-bridges-ci",
                "--location=us-central1",
                "--quiet",
            ],
        )

    def test_destroy_scans_and_deletes_eventarc_message_bus_orphans(self) -> None:
        run_id = "gh-46552121938-1"
        deleted_cmds: list[list[str]] = []

        def _fake_gcloud(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[:3] == ["gcloud", "eventarc", "message-buses"] and "list" in cmd:
                if not deleted_cmds:
                    return subprocess.CompletedProcess(
                        cmd,
                        0,
                        json.dumps(
                            [
                                {
                                    "name": f"projects/p/locations/us-central1/messageBuses/cohort-{run_id}-bus",
                                    "labels": {"ci_ephemeral": "true", "run_id": run_id},
                                },
                                {
                                    "name": "projects/p/locations/us-central1/messageBuses/unrelated-bus",
                                    "labels": {"ci_ephemeral": "false"},
                                },
                            ]
                        ),
                        "",
                    )
                return subprocess.CompletedProcess(cmd, 0, "[]", "")
            if cmd[0] == "gcloud" and "delete" in cmd:
                deleted_cmds.append(cmd)
                return subprocess.CompletedProcess(cmd, 0, "", "")
            return subprocess.CompletedProcess(cmd, 0, "[]", "")

        orphans = scan_run_orphans(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id=run_id,
            run_cmd=_fake_gcloud,
        )
        self.assertEqual(len(orphans), 1)
        self.assertEqual(orphans[0].resource_type, "eventarc_message_bus")
        self.assertEqual(orphans[0].identifier, f"cohort-{run_id}-bus")

        summary = destroy_and_verify_zero_orphans(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id=run_id,
            skip_terraform=True,
            settle_seconds=0.0,
            run_cmd=_fake_gcloud,
        )
        self.assertEqual(summary["remaining_orphans"], [])
        self.assertEqual(summary["stragglers_deleted"], [f"eventarc_message_bus:cohort-{run_id}-bus"])
        self.assertEqual(
            deleted_cmds[0],
            [
                "gcloud",
                "eventarc",
                "message-buses",
                "delete",
                f"cohort-{run_id}-bus",
                "--project=gcp-migration-bridges-ci",
                "--location=us-central1",
                "--quiet",
            ],
        )

    def test_c14_invokes_run_e2e_with_live_gcp_only_and_sts_bearer_env(self) -> None:
        import base64
        from conformance.cohort.runner.adapters import c14
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="c14-kid")
        invoked_cmds: list[list[str]] = []
        invoked_envs: list[dict[str, str]] = []
        ep_payloads: list[dict[str, Any]] = []

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            invoked_cmds.append(list(cmd))
            invoked_envs.append(dict(kwargs.get("env") or {}))
            if "--help" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 0, "usage: run_e2e.py [--live-endpoints-json PATH] [--live-gcp-only]", ""
                )
            if "--live-endpoints-json" in cmd:
                idx = cmd.index("--live-endpoints-json")
                ep_payloads.append(json.loads(Path(cmd[idx + 1]).read_text(encoding="utf-8")))
            return subprocess.CompletedProcess(cmd, 0, "PASS", "")

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c14-live-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-14",
            repo_root=REPO_ROOT_DEFAULT,
        )
        cat = load_catalog(CATALOG_PATH_DEFAULT)
        actx = AdapterContext(
            run_ctx=ctx,
            entry=cat.select(["C-14"])[0],
            checkout=ClonedCohortCheckout("C-14", REPO_ROOT_DEFAULT),
            proxies=BridgeProxyPool({}),
            state={
                "oidc": {
                    "kid": "c14-kid",
                    "issuer": "https://issuer.e2e.local",
                    "audience": "cloud-migration-bridges",
                    "jwks": jwks_doc,
                    "jwks_json": json.dumps(jwks_doc),
                    "private_key_pem": priv_pem,
                }
            },
            evidence=GateEvidence(),
            run_cmd=_fake_cmd,
        )
        checks: list[str] = []
        res = c14._run_e2e_live_probes(actx, checks)
        self.assertEqual(res["mode"], "live-gcp-only")
        self.assertIn("run_e2e_tier3_tier4_live_gcp_only", checks)
        tier_indices = [i for i, c in enumerate(invoked_cmds) if "--tier" in c]
        self.assertEqual(len(tier_indices), 2)
        ep_token = ep_payloads[0]["env"]["BRIDGE_LIVE_BEARER_TOKEN"]
        self.assertEqual(ep_token.count("."), 2)
        hdr = json.loads(base64.urlsafe_b64decode(ep_token.split(".")[0] + "=="))
        self.assertEqual(hdr["alg"], "RS256")
        for idx in tier_indices:
            cmd = invoked_cmds[idx]
            self.assertIn("--live-gcp-only", cmd)
            self.assertNotIn("--exclude-mockgcp-debug", cmd)
            self.assertEqual(invoked_envs[idx].get("BRIDGE_LIVE_BEARER_TOKEN"), ep_token)

    def test_c14_fallback_list_excludes_incompatible_tests_and_propagates_bearer(self) -> None:
        from conformance.cohort.runner.adapters import c14
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        combined = set(c14.LIVE_GCP_FALLBACK_TIER3_IDS) | set(c14.LIVE_GCP_FALLBACK_TIER4_IDS)
        must_exclude = {
            "E2E-T4-07",  # WebSocket incompatible with HTTP-only proxy
            "E2E-T3-16",  # _lambda_roundtrip (:9001)
            "E2E-T3-17",  # _lambda_roundtrip (:9001)
            "E2E-T3-24",  # _lambda_roundtrip (:9001)
            "E2E-T4-02",  # _lambda_roundtrip (:9001)
            "E2E-T4-04",  # _lambda_roundtrip (:9001)
            "E2E-T4-03",  # AUTO_PROVISION_DEV=false denial assertion
            "E2E-T3-18",  # unwired EventBridge->SQS 127.0.0.1
            "E2E-T3-19",  # unwired EventGrid->ServiceBus 127.0.0.1
            "E2E-T4-09",  # unwired AppConfig->ServiceBus/EventGrid
            "E2E-T3-27",  # pre-seeded e2e-workflow + mockgcp CallbackID
            "E2E-T4-12",  # pre-seeded e2e-workflow + mockgcp CallbackID
            "E2E-T3-34",  # WebSocket upgrade
        }
        self.assertTrue(combined.isdisjoint(must_exclude), f"Unexpected excluded IDs present: {combined & must_exclude}")
        self.assertEqual(
            c14.LIVE_GCP_FALLBACK_TIER3_IDS,
            (
                "E2E-T3-14",
                "E2E-T3-15",
                "E2E-T3-20",
                "E2E-T3-21",
                "E2E-T3-22",
                "E2E-T3-25",
                "E2E-T3-26",
                "E2E-T3-32",
                "E2E-T3-33",
            ),
        )
        self.assertEqual(
            c14.LIVE_GCP_FALLBACK_TIER4_IDS,
            ("E2E-T4-05", "E2E-T4-08", "E2E-T4-10"),
        )

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="c14-fb-kid")
        invoked_cmds: list[list[str]] = []
        invoked_envs: list[dict[str, str]] = []
        ep_payloads: list[dict[str, Any]] = []

        def _fake_fallback_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            invoked_cmds.append(list(cmd))
            invoked_envs.append(dict(kwargs.get("env") or {}))
            if "--help" in cmd:
                return subprocess.CompletedProcess(cmd, 0, "usage: run_e2e.py [--live-endpoints-json PATH]", "")
            if "--live-endpoints-json" in cmd:
                idx = cmd.index("--live-endpoints-json")
                ep_payloads.append(json.loads(Path(cmd[idx + 1]).read_text(encoding="utf-8")))
            return subprocess.CompletedProcess(cmd, 0, "PASS", "")

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c14-fb-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-14",
            repo_root=REPO_ROOT_DEFAULT,
        )
        cat = load_catalog(CATALOG_PATH_DEFAULT)
        actx = AdapterContext(
            run_ctx=ctx,
            entry=cat.select(["C-14"])[0],
            checkout=ClonedCohortCheckout("C-14", REPO_ROOT_DEFAULT),
            proxies=BridgeProxyPool({}),
            state={
                "oidc": {
                    "kid": "c14-fb-kid",
                    "issuer": "https://issuer.e2e.local",
                    "audience": "cloud-migration-bridges",
                    "jwks": jwks_doc,
                    "jwks_json": json.dumps(jwks_doc),
                    "private_key_pem": priv_pem,
                }
            },
            evidence=GateEvidence(),
            run_cmd=_fake_fallback_cmd,
        )
        checks: list[str] = []
        res = c14._run_e2e_live_probes(actx, checks)
        self.assertEqual(res["mode"], "env-ids")
        self.assertEqual(res["ids"], [*c14.LIVE_GCP_FALLBACK_TIER3_IDS, *c14.LIVE_GCP_FALLBACK_TIER4_IDS])
        ep_tok = ep_payloads[0]["env"]["BRIDGE_LIVE_BEARER_TOKEN"]
        self.assertEqual(invoked_envs[1].get("BRIDGE_LIVE_BEARER_TOKEN"), ep_tok)

    def test_proxy_preserves_caller_host_as_x_bridge_forwarded_host(self) -> None:
        captured: list[dict[str, str]] = []

        class _HostEcho(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                _ = self.rfile.read(length)
                captured.append(
                    {
                        "host": self.headers.get("Host", ""),
                        "forwarded_host": self.headers.get("X-Bridge-Forwarded-Host", ""),
                    }
                )
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _HostEcho)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        upstream_netloc = f"{host}:{port}"
        try:
            with BridgeProxyPool(
                {"aws-dynamodb": f"http://{upstream_netloc}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                local_url = pool.url_for("aws-dynamodb")
                proxy_netloc = local_url.removeprefix("http://")
                proxy_host, proxy_port_s = proxy_netloc.rsplit(":", 1)

                conn = http.client.HTTPConnection(proxy_host, int(proxy_port_s), timeout=5)
                conn.request("POST", "/", body=b"{}")
                r1 = conn.getresponse()
                r1.read()
                self.assertEqual(r1.status, 200)

                conn.request(
                    "POST",
                    "/",
                    body=b"{}",
                    headers={
                        "Host": "caller-signed.local:8443",
                        "X-Bridge-Forwarded-Host": "spoofed.invalid",
                    },
                )
                r2 = conn.getresponse()
                r2.read()
                self.assertEqual(r2.status, 200)
                conn.close()

            self.assertEqual(len(captured), 2)
            self.assertEqual(captured[0]["host"], upstream_netloc)
            self.assertEqual(captured[0]["forwarded_host"], proxy_netloc)
            self.assertEqual(captured[1]["host"], upstream_netloc)
            self.assertEqual(captured[1]["forwarded_host"], "caller-signed.local:8443")
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_oidc_sign_user_delegation_sas_matches_azure_sas_go_canonical_lines(self) -> None:
        import base64
        import hashlib
        import hmac
        import urllib.parse
        from conformance.cohort.runner.oidc import sign_user_delegation_sas

        delegation_key = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
        qs_str = sign_user_delegation_sas(
            account_name="CohortAcct",
            container_name="cohort-container",
            permissions="racwdl",
            start="2026-11-30T22:00:00Z",
            expiry="2026-11-30T23:00:00Z",
            skoid="11111111-1111-1111-1111-111111111111",
            sktid="22222222-2222-2222-2222-222222222222",
            skt="2026-11-30T21:55:00Z",
            ske="2026-12-01T00:00:00Z",
            sks="b",
            skv="2024-11-04",
            delegation_key_b64=delegation_key,
            sv="2024-11-04",
            sr="c",
        )
        params = urllib.parse.parse_qs(qs_str, keep_blank_values=True)
        # Exact 24-line canonical string per bridges/pkg/bridgecore/auth/azure_sas.go:629-680 for sv="2024-11-04"
        expected_lines = [
            "racwdl",
            "2026-11-30T22:00:00Z",
            "2026-11-30T23:00:00Z",
            "/blob/cohortacct/cohort-container",
            "11111111-1111-1111-1111-111111111111",
            "22222222-2222-2222-2222-222222222222",
            "2026-11-30T21:55:00Z",
            "2026-12-01T00:00:00Z",
            "b",
            "2024-11-04",
            "",  # saoid (sv >= 2020-02-10)
            "",  # suoid (sv >= 2020-02-10)
            "",  # scid (sv >= 2020-02-10)
            "",  # sip
            "",  # spr
            "2024-11-04",
            "c",
            "",  # snapshot
            "",  # ses (sv >= 2020-12-06)
            "",  # rscc
            "",  # rscd
            "",  # rsce
            "",  # rscl
            "",  # rsct
        ]
        self.assertEqual(len(expected_lines), 24)
        key = base64.b64decode(delegation_key)
        expected_sig = base64.b64encode(
            hmac.new(key, "\n".join(expected_lines).encode("utf-8"), hashlib.sha256).digest()
        ).decode("ascii")
        self.assertEqual(params["sig"][0], expected_sig)

        # Ensure it does NOT match the legacy single-sdd 22-line string-to-sign
        legacy_lines = expected_lines[:10] + [""] + expected_lines[13:]
        legacy_sig = base64.b64encode(
            hmac.new(key, "\n".join(legacy_lines).encode("utf-8"), hashlib.sha256).digest()
        ).decode("ascii")
        self.assertNotEqual(params["sig"][0], legacy_sig)

    def test_c11_before_signin_sends_top_level_uid_and_user_record(self) -> None:
        from conformance.cohort.runner.adapters import c11
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="c11-kid")
        before_signin_payloads: list[dict[str, Any]] = []
        genai_paths: list[str] = []

        class _C11Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_GET(self) -> None:
                if "openid-configuration" in self.path:
                    body = json.dumps({"jwks_uri": "https://issuer.e2e.local/jwks"}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length).decode("utf-8", errors="replace")
                target = self.headers.get("X-Amz-Target", "")
                if self.path.startswith("/model/") or self.path.startswith("/openai/"):
                    genai_paths.append(self.path)
                if "/model/amazon.nova-pro-v1:0/converse" in self.path:
                    body = json.dumps({"message": "unsupported model; set MODEL_ROUTING_MAP"}).encode("utf-8")
                    self.send_response(400)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("X-Bridge-Error-Origin", "bridge-semantic-strict")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if "/openai/deployments/my-unmapped-deployment/" in self.path:
                    body = json.dumps({"error": {"code": "DeploymentNotFound", "message": "unsupported"}}).encode("utf-8")
                    self.send_response(404)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("X-Bridge-Error-Origin", "bridge-semantic-strict")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path == "/_blocking/beforeSignIn":
                    payload = json.loads(raw)
                    before_signin_payloads.append(payload)
                    body = json.dumps(
                        {"sessionClaims": {"claims_overflow": True}, "customClaims": {"claims_overflow": True}}
                    ).encode("utf-8")
                elif "CreateStateMachine" in target:
                    body = json.dumps({"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:sm1"}).encode("utf-8")
                elif "StartExecution" in target:
                    body = json.dumps({"executionArn": "arn:aws:states:us-east-1:000000000000:execution:sm1:ex1"}).encode("utf-8")
                elif "DescribeExecution" in target:
                    body = json.dumps({"status": "SUCCEEDED"}).encode("utf-8")
                elif "DeleteStateMachine" in target:
                    body = b"{}"
                else:
                    body = b'{"ok":true}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = http.server.HTTPServer(("127.0.0.1", 0), _C11Handler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        base_url = f"http://{host}:{port}"
        try:
            with BridgeProxyPool(
                {
                    "genai-bedrock-aoai": base_url,
                    "workflows-stepfunctions": base_url,
                    "identity-cognito-entra": base_url,
                },
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                with tempfile.TemporaryDirectory() as td:
                    root = Path(td)
                    (root / "sample.asl.json").write_text('{"StartAt":"Done","States":{}}', encoding="utf-8")
                    cat = load_catalog(CATALOG_PATH_DEFAULT)
                    entry = cat.select(["C-11"])[0]
                    comp_dirs: dict[str, Path] = {}
                    for comp in entry.companions:
                        cdir = root / "comp" / comp.repository.replace("/", "_")
                        if "openai-python" in comp.repository:
                            (cdir / "src" / "openai").mkdir(parents=True, exist_ok=True)
                        else:
                            cdir.mkdir(parents=True, exist_ok=True)
                            (cdir / "package.json").write_text("{}", encoding="utf-8")
                        comp_dirs[comp.repository] = cdir
                    ctx = build_run_context(
                        project_id="gcp-migration-bridges-ci",
                        region="us-central1",
                        run_id="c11-uid-1",
                        expires_epoch=int(time.time()) + 2700,
                        cohort_ids="C-11",
                        repo_root=REPO_ROOT_DEFAULT,
                    )
                    actx = AdapterContext(
                        run_ctx=ctx,
                        entry=entry,
                        checkout=ClonedCohortCheckout("C-11", root, comp_dirs),
                        proxies=pool,
                        state={
                            "oidc": {
                                "kid": "c11-kid",
                                "issuer": "https://issuer.e2e.local",
                                "audience": "cloud-migration-bridges",
                                "jwks": jwks_doc,
                                "jwks_json": json.dumps(jwks_doc),
                                "private_key_pem": priv_pem,
                            }
                        },
                        evidence=GateEvidence(),
                    )
                    res = c11.run(actx)
                    self.assertEqual(res.status, "PASS", res.error)
                    self.assertEqual(len(before_signin_payloads), 1)
                    p = before_signin_payloads[0]
                    self.assertEqual(p.get("uid"), "c11-c11-uid-1")
                    self.assertEqual(
                        p.get("userRecord"),
                        {"uid": "c11-c11-uid-1", "email": "c11-c11-uid-1@example.com"},
                    )
                    self.assertEqual(p.get("customClaims"), {"bulk": "x" * 1500})
                    self.assertNotIn("data", p)
                    self.assertEqual(
                        genai_paths,
                        [
                            "/model/global.anthropic.claude-sonnet-4-6/converse",
                            "/openai/deployments/gpt-6-luna/chat/completions?api-version=2024-10-21",
                            "/openai/v1/responses",
                            "/openai/deployments/gemini-4-hydrogen/chat/completions?api-version=2024-10-21",
                            "/model/amazon.nova-pro-v1:0/converse",
                            "/openai/deployments/my-unmapped-deployment/chat/completions?api-version=2024-10-21",
                        ],
                    )
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_c11_soft_skips_third_party_gcp_quota_429_and_enforces_strict_failures(self) -> None:
        from conformance.cohort.runner.adapters import c11
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="c11-quota-kid")
        cases: list[tuple[str, dict[str, tuple[int, dict[str, str], dict[str, Any]]], str]] = [
            (
                "third_party_gcp_quota_429",
                {
                    "/model/global.anthropic.claude-sonnet-4-6/converse": (
                        429,
                        {"X-Bridge-Error-Origin": "gcp-quota"},
                        {"__type": "ThrottlingException", "message": "Quota exceeded"},
                    ),
                    "/openai/deployments/gpt-6-luna/chat/completions?api-version=2024-10-21": (
                        429,
                        {"X-Bridge-Error-Origin": "gcp-quota"},
                        {"error": {"code": "RateLimitReached", "message": "Quota exceeded"}},
                    ),
                    "/openai/v1/responses": (
                        429,
                        {"X-Bridge-Error-Origin": "gcp-quota"},
                        {"error": {"code": "RateLimitReached", "message": "Quota exceeded"}},
                    ),
                },
                "PASS",
            ),
            (
                "third_party_non_quota_404",
                {
                    "/model/global.anthropic.claude-sonnet-4-6/converse": (
                        404,
                        {"X-Bridge-Error-Origin": "gcp-backend"},
                        {"__type": "ResourceNotFoundException", "message": "Model not found"},
                    ),
                },
                "FAIL",
            ),
            (
                "third_party_429_without_gcp_quota_origin",
                {
                    "/model/global.anthropic.claude-sonnet-4-6/converse": (
                        429,
                        {},
                        {"__type": "ThrottlingException", "message": "Throttled"},
                    ),
                },
                "FAIL",
            ),
            (
                "first_party_gemini_gcp_quota_429",
                {
                    "/openai/deployments/gemini-4-hydrogen/chat/completions?api-version=2024-10-21": (
                        429,
                        {"X-Bridge-Error-Origin": "gcp-quota"},
                        {"error": {"code": "RateLimitReached", "message": "Quota exceeded"}},
                    ),
                },
                "FAIL",
            ),
        ]

        for idx, (case_name, overrides, expected_status) in enumerate(cases):
            with self.subTest(case=case_name):
                genai_paths: list[str] = []

                def _make_handler(
                    paths: list[str],
                    case_overrides: dict[str, tuple[int, dict[str, str], dict[str, Any]]],
                ) -> type[http.server.BaseHTTPRequestHandler]:
                    class _C11QuotaHandler(http.server.BaseHTTPRequestHandler):
                        def log_message(self, format: str, *args: object) -> None:
                            return

                        def do_GET(self) -> None:
                            if "openid-configuration" in self.path:
                                body = json.dumps({"jwks_uri": "https://issuer.e2e.local/jwks"}).encode("utf-8")
                                self.send_response(200)
                                self.send_header("Content-Type", "application/json")
                                self.send_header("Content-Length", str(len(body)))
                                self.end_headers()
                                self.wfile.write(body)
                                return
                            self.send_response(404)
                            self.send_header("Content-Length", "0")
                            self.end_headers()

                        def do_POST(self) -> None:
                            length = int(self.headers.get("Content-Length") or "0")
                            _ = self.rfile.read(length)
                            target = self.headers.get("X-Amz-Target", "")
                            if self.path.startswith("/model/") or self.path.startswith("/openai/"):
                                paths.append(self.path)
                            if self.path in case_overrides:
                                status, extra_headers, payload = case_overrides[self.path]
                                body = json.dumps(payload).encode("utf-8")
                                self.send_response(status)
                                self.send_header("Content-Type", "application/json")
                                for hk, hv in extra_headers.items():
                                    self.send_header(hk, hv)
                                self.send_header("Content-Length", str(len(body)))
                                self.end_headers()
                                self.wfile.write(body)
                                return
                            if "/model/amazon.nova-pro-v1:0/converse" in self.path:
                                body = json.dumps({"message": "unsupported model; set MODEL_ROUTING_MAP"}).encode("utf-8")
                                self.send_response(400)
                                self.send_header("Content-Type", "application/json")
                                self.send_header("X-Bridge-Error-Origin", "bridge-semantic-strict")
                                self.send_header("Content-Length", str(len(body)))
                                self.end_headers()
                                self.wfile.write(body)
                                return
                            if "/openai/deployments/my-unmapped-deployment/" in self.path:
                                body = json.dumps(
                                    {"error": {"code": "DeploymentNotFound", "message": "unsupported"}}
                                ).encode("utf-8")
                                self.send_response(404)
                                self.send_header("Content-Type", "application/json")
                                self.send_header("X-Bridge-Error-Origin", "bridge-semantic-strict")
                                self.send_header("Content-Length", str(len(body)))
                                self.end_headers()
                                self.wfile.write(body)
                                return
                            if self.path == "/_blocking/beforeSignIn":
                                body = json.dumps(
                                    {"sessionClaims": {"claims_overflow": True}, "customClaims": {"claims_overflow": True}}
                                ).encode("utf-8")
                            elif "CreateStateMachine" in target:
                                body = json.dumps(
                                    {"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:sm1"}
                                ).encode("utf-8")
                            elif "StartExecution" in target:
                                body = json.dumps(
                                    {"executionArn": "arn:aws:states:us-east-1:000000000000:execution:sm1:ex1"}
                                ).encode("utf-8")
                            elif "DescribeExecution" in target:
                                body = json.dumps({"status": "SUCCEEDED"}).encode("utf-8")
                            elif "DeleteStateMachine" in target:
                                body = b"{}"
                            else:
                                body = b'{"ok":true}'
                            self.send_response(200)
                            self.send_header("Content-Type", "application/json")
                            self.send_header("Content-Length", str(len(body)))
                            self.end_headers()
                            self.wfile.write(body)

                    return _C11QuotaHandler

                srv = http.server.HTTPServer(("127.0.0.1", 0), _make_handler(genai_paths, overrides))
                t = threading.Thread(target=srv.serve_forever, daemon=True)
                t.start()
                host, port = srv.server_address[:2]
                base_url = f"http://{host}:{port}"
                try:
                    with BridgeProxyPool(
                        {
                            "genai-bedrock-aoai": base_url,
                            "workflows-stepfunctions": base_url,
                            "identity-cognito-entra": base_url,
                        },
                        token_fetcher=lambda _aud: "id-tok",
                    ) as pool:
                        with tempfile.TemporaryDirectory() as td:
                            root = Path(td)
                            (root / "sample.asl.json").write_text('{"StartAt":"Done","States":{}}', encoding="utf-8")
                            cat = load_catalog(CATALOG_PATH_DEFAULT)
                            entry = cat.select(["C-11"])[0]
                            comp_dirs: dict[str, Path] = {}
                            for comp in entry.companions:
                                cdir = root / "comp" / comp.repository.replace("/", "_")
                                if "openai-python" in comp.repository:
                                    (cdir / "src" / "openai").mkdir(parents=True, exist_ok=True)
                                else:
                                    cdir.mkdir(parents=True, exist_ok=True)
                                    (cdir / "package.json").write_text("{}", encoding="utf-8")
                                comp_dirs[comp.repository] = cdir
                            ctx = build_run_context(
                                project_id="gcp-migration-bridges-ci",
                                region="us-central1",
                                run_id=f"c11-quota-{idx}",
                                expires_epoch=int(time.time()) + 2700,
                                cohort_ids="C-11",
                                repo_root=REPO_ROOT_DEFAULT,
                            )
                            actx = AdapterContext(
                                run_ctx=ctx,
                                entry=entry,
                                checkout=ClonedCohortCheckout("C-11", root, comp_dirs),
                                proxies=pool,
                                state={
                                    "oidc": {
                                        "kid": "c11-quota-kid",
                                        "issuer": "https://issuer.e2e.local",
                                        "audience": "cloud-migration-bridges",
                                        "jwks": jwks_doc,
                                        "jwks_json": json.dumps(jwks_doc),
                                        "private_key_pem": priv_pem,
                                    }
                                },
                                evidence=GateEvidence(),
                            )
                            res = c11.run(actx)
                            self.assertEqual(res.status, expected_status, f"{case_name}: {res.error}")
                            if expected_status == "PASS":
                                self.assertEqual(
                                    genai_paths,
                                    [
                                        "/model/global.anthropic.claude-sonnet-4-6/converse",
                                        "/openai/deployments/gpt-6-luna/chat/completions?api-version=2024-10-21",
                                        "/openai/v1/responses",
                                        "/openai/deployments/gemini-4-hydrogen/chat/completions?api-version=2024-10-21",
                                        "/model/amazon.nova-pro-v1:0/converse",
                                        "/openai/deployments/my-unmapped-deployment/chat/completions?api-version=2024-10-21",
                                    ],
                                )
                                for expected_check in (
                                    "genai_bedrock_anthropic_quota_429_skipped",
                                    "genai_aoai_openai_chat_quota_429_skipped",
                                    "genai_aoai_openai_responses_quota_429_skipped",
                                    "genai_bedrock_aoai_live",
                                    "workflows_stepfunctions_asl_live",
                                    "identity_cognito_entra_oidc_and_claims_overflow",
                                ):
                                    self.assertIn(expected_check, res.checks)
                finally:
                    srv.shutdown()
                    srv.server_close()
                    t.join(timeout=2)

    def test_fetch_google_id_token_wif_external_account_single_hop(self) -> None:
        import sys
        import types
        from unittest import mock
        from conformance.cohort.runner.proxy import fetch_google_id_token

        from_info_calls: list[tuple[dict[str, Any], list[str] | None]] = []
        default_calls: list[dict[str, Any]] = []
        impersonated_calls: list[dict[str, Any]] = []
        id_token_calls: list[dict[str, Any]] = []
        refresh_reqs: list[Any] = []
        target_sa = "ci-train-runner@gcp-migration-bridges-ci.iam.gserviceaccount.com"
        audience = "https://aws-dynamodb-gh-123-1.a.run.app"

        class _FakeExternalCreds:
            def __init__(self, info: dict[str, Any], service_account_email: str | None = None) -> None:
                self._info = dict(info)
                self.service_account_email = service_account_email

            @property
            def info(self) -> dict[str, Any]:
                return dict(self._info)

            @classmethod
            def from_info(cls, info: dict[str, Any], scopes: list[str] | None = None) -> "_FakeExternalCreds":
                from_info_calls.append((dict(info), scopes))
                return cls(info, service_account_email=None)

        class _FakeImpersonatedCreds:
            def __init__(
                self,
                *,
                source_credentials: Any,
                target_principal: str,
                target_scopes: list[str],
            ) -> None:
                impersonated_calls.append(
                    {
                        "source_credentials": source_credentials,
                        "target_principal": target_principal,
                        "target_scopes": target_scopes,
                    }
                )

        class _FakeIDTokenCreds:
            def __init__(
                self,
                *,
                target_credentials: Any,
                target_audience: str,
                include_email: bool = False,
            ) -> None:
                id_token_calls.append(
                    {
                        "target_credentials": target_credentials,
                        "target_audience": target_audience,
                        "include_email": include_email,
                    }
                )
                self.token = ""

            def refresh(self, req: Any) -> None:
                refresh_reqs.append(req)
                self.token = "wif-single-hop-id-token"

        class _FakeRequest:
            pass

        orig_info = {
            "type": "external_account",
            "audience": "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/github-actions-ci-pool/providers/github-oidc",
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
            "token_url": "https://sts.googleapis.com/v1/token",
            "service_account_impersonation_url": f"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{target_sa}:generateAccessToken",
            "service_account_impersonation": {"token_lifetime_seconds": 3600},
        }
        fake_creds = _FakeExternalCreds(orig_info, service_account_email=target_sa)

        google_mod = types.ModuleType("google")
        auth_mod = types.ModuleType("google.auth")

        def _fake_default(scopes: list[str] | None = None) -> tuple[_FakeExternalCreds, str]:
            default_calls.append({"scopes": scopes})
            if scopes:
                raise AssertionError(
                    f"google.auth.default() must be called without scopes before stripping impersonation, got {scopes!r}"
                )
            return fake_creds, "gcp-migration-bridges-ci"

        auth_mod.default = _fake_default  # type: ignore[attr-defined]
        transport_mod = types.ModuleType("google.auth.transport")
        requests_mod = types.ModuleType("google.auth.transport.requests")
        requests_mod.Request = _FakeRequest  # type: ignore[attr-defined]
        ext_mod = types.ModuleType("google.auth.external_account")
        ext_mod.Credentials = _FakeExternalCreds  # type: ignore[attr-defined]
        imp_mod = types.ModuleType("google.auth.impersonated_credentials")
        imp_mod.Credentials = _FakeImpersonatedCreds  # type: ignore[attr-defined]
        imp_mod.IDTokenCredentials = _FakeIDTokenCreds  # type: ignore[attr-defined]
        oauth2_mod = types.ModuleType("google.oauth2")
        id_token_mod = types.ModuleType("google.oauth2.id_token")

        def _fail_fetch_id_token(_req: Any, _aud: str) -> str:
            raise RuntimeError("DefaultCredentialsError: external_account not supported")

        id_token_mod.fetch_id_token = _fail_fetch_id_token  # type: ignore[attr-defined]

        google_mod.auth = auth_mod  # type: ignore[attr-defined]
        google_mod.oauth2 = oauth2_mod  # type: ignore[attr-defined]
        auth_mod.transport = transport_mod  # type: ignore[attr-defined]
        auth_mod.external_account = ext_mod  # type: ignore[attr-defined]
        auth_mod.impersonated_credentials = imp_mod  # type: ignore[attr-defined]
        transport_mod.requests = requests_mod  # type: ignore[attr-defined]
        oauth2_mod.id_token = id_token_mod  # type: ignore[attr-defined]

        stub_modules = {
            "google": google_mod,
            "google.auth": auth_mod,
            "google.auth.transport": transport_mod,
            "google.auth.transport.requests": requests_mod,
            "google.auth.external_account": ext_mod,
            "google.auth.impersonated_credentials": imp_mod,
            "google.oauth2": oauth2_mod,
            "google.oauth2.id_token": id_token_mod,
        }

        with (
            mock.patch.dict(sys.modules, stub_modules),
            mock.patch("subprocess.run", side_effect=AssertionError("gcloud fallback must not run")) as sub_mock,
        ):
            tok = fetch_google_id_token(audience)

        self.assertEqual(tok, "wif-single-hop-id-token")
        sub_mock.assert_not_called()
        self.assertEqual(default_calls, [{"scopes": None}])
        self.assertEqual(len(from_info_calls), 1)
        stripped_info, scopes = from_info_calls[0]
        self.assertNotIn("service_account_impersonation_url", stripped_info)
        self.assertNotIn("service_account_impersonation", stripped_info)
        self.assertEqual(stripped_info["type"], "external_account")
        self.assertEqual(scopes, ["https://www.googleapis.com/auth/cloud-platform"])
        self.assertEqual(len(impersonated_calls), 1)
        self.assertEqual(impersonated_calls[0]["target_principal"], target_sa)
        self.assertIsInstance(impersonated_calls[0]["source_credentials"], _FakeExternalCreds)
        self.assertEqual(len(id_token_calls), 1)
        self.assertEqual(id_token_calls[0]["target_audience"], audience)
        self.assertTrue(id_token_calls[0]["include_email"])
        self.assertEqual(len(refresh_reqs), 1)

    def test_fetch_google_id_token_gcloud_fallback_with_wif_external_account_json(self) -> None:
        import stat
        import sys
        import types
        from unittest import mock
        from conformance.cohort.runner.proxy import fetch_google_id_token

        target_sa = "ci-train-runner@gcp-migration-bridges-ci.iam.gserviceaccount.com"
        audience = "https://aws-sqs-sns-gh-123-1.a.run.app"
        orig_info = {
            "type": "external_account",
            "audience": "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/github-actions-ci-pool/providers/github-oidc",
            "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
            "token_url": "https://sts.googleapis.com/v1/token",
            "service_account_impersonation_url": f"https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{target_sa}:generateAccessToken",
            "service_account_impersonation": {"token_lifetime_seconds": 3600},
        }

        observed_calls: list[dict[str, Any]] = []

        def _fake_gcloud(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            env = kwargs.get("env") or {}
            override_path = Path(env["CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE"])
            mode = stat.S_IMODE(override_path.stat().st_mode)
            content = json.loads(override_path.read_text(encoding="utf-8"))
            observed_calls.append(
                {
                    "cmd": list(cmd),
                    "override_path": override_path,
                    "mode": mode,
                    "content": content,
                }
            )
            return subprocess.CompletedProcess(cmd, 0, "gcloud-wif-id-token\n", "")

        failing_google = types.ModuleType("google")
        with tempfile.TemporaryDirectory() as td:
            orig_cred = Path(td) / "gha-creds.json"
            orig_cred.write_text(json.dumps(orig_info), encoding="utf-8")

            with (
                mock.patch.dict(os.environ, {"CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE": str(orig_cred)}),
                mock.patch.dict(sys.modules, {"google": failing_google, "google.auth": None, "google.oauth2": None}),
                mock.patch("subprocess.run", side_effect=_fake_gcloud),
            ):
                tok = fetch_google_id_token(audience)

            self.assertEqual(tok, "gcloud-wif-id-token")
            self.assertEqual(len(observed_calls), 1)
            call = observed_calls[0]
            self.assertEqual(
                call["cmd"],
                [
                    "gcloud",
                    "auth",
                    "print-identity-token",
                    f"--impersonate-service-account={target_sa}",
                    f"--audiences={audience}",
                ],
            )
            self.assertEqual(call["mode"], 0o600)
            self.assertNotIn("service_account_impersonation_url", call["content"])
            self.assertNotIn("service_account_impersonation", call["content"])
            self.assertEqual(call["content"]["type"], "external_account")
            self.assertFalse(call["override_path"].exists())

            # Failure case surfaces both redacted py_err and redacted gcloud output, and cleans up temp file.
            observed_calls.clear()

            def _failing_gcloud(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                env = kwargs.get("env") or {}
                override_path = Path(env["CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE"])
                observed_calls.append({"override_path": override_path})
                return subprocess.CompletedProcess(cmd, 1, "", "ERROR: denied ya29.gcloudSecret999")

            class _BoomOAuth:
                @staticmethod
                def fetch_id_token(_req: Any, _aud: str) -> str:
                    raise RuntimeError("boom ya29.pySecret888")

            google_mod = types.ModuleType("google")
            auth_mod = types.ModuleType("google.auth")
            auth_mod.default = lambda scopes=None: (object(), "p")  # type: ignore[attr-defined]
            transport_mod = types.ModuleType("google.auth.transport")
            requests_mod = types.ModuleType("google.auth.transport.requests")
            requests_mod.Request = lambda: object()  # type: ignore[attr-defined]
            ext_mod = types.ModuleType("google.auth.external_account")
            ext_mod.Credentials = type("Ext", (), {})  # type: ignore[attr-defined]
            imp_mod = types.ModuleType("google.auth.impersonated_credentials")
            imp_mod.Credentials = type("Imp", (), {})  # type: ignore[attr-defined]
            oauth2_mod = types.ModuleType("google.oauth2")
            oauth2_mod.id_token = _BoomOAuth  # type: ignore[attr-defined]

            with (
                mock.patch.dict(os.environ, {"CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE": str(orig_cred)}),
                mock.patch.dict(
                    sys.modules,
                    {
                        "google": google_mod,
                        "google.auth": auth_mod,
                        "google.auth.transport": transport_mod,
                        "google.auth.transport.requests": requests_mod,
                        "google.auth.external_account": ext_mod,
                        "google.auth.impersonated_credentials": imp_mod,
                        "google.oauth2": oauth2_mod,
                        "google.oauth2.id_token": _BoomOAuth,
                    },
                ),
                mock.patch("subprocess.run", side_effect=_failing_gcloud),
            ):
                with self.assertRaises(RuntimeError) as exc_ctx:
                    fetch_google_id_token(audience)
            msg = str(exc_ctx.exception)
            self.assertNotIn("ya29.pySecret888", msg)
            self.assertNotIn("ya29.gcloudSecret999", msg)
            self.assertIn("***REDACTED***", msg)
            self.assertIn("py_err=", msg)
            self.assertIn("gcloud=", msg)
            self.assertFalse(observed_calls[0]["override_path"].exists())

    def test_wait_for_services_ready_surfaces_redacted_exception_in_timeout(self) -> None:
        def _boom_fetcher(_aud: str) -> str:
            raise RuntimeError("boom ya29.secretWaitToken12345")

        with self.assertRaises(TimeoutError) as exc_ctx:
            wait_for_services_ready(
                {"aws-dynamodb": "https://ddb.example.run.app"},
                timeout_seconds=0.05,
                poll_interval=0.01,
                token_fetcher=_boom_fetcher,
            )
        msg = str(exc_ctx.exception)
        self.assertTrue(msg.startswith("Timed out after 0.05s waiting for Cloud Run /healthz/ready:"))
        self.assertNotIn("ya29.secretWaitToken12345", msg)
        self.assertIn("RuntimeError: boom ***REDACTED***", msg)
        self.assertIn("errors=", msg)

    def test_proxy_strips_expect_header_and_sets_bridge_forwarded_proto(self) -> None:
        captured: list[dict[str, Any]] = []

        class _CaptureHeaders(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length)
                captured.append(
                    {
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                        "body": body,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _CaptureHeaders)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            with BridgeProxyPool(
                {"aws-sqs-sns": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                local = pool.url_for("aws-sqs-sns")
                proxy_host, proxy_port = local.removeprefix("http://").rsplit(":", 1)
                conn = http.client.HTTPConnection(proxy_host, int(proxy_port), timeout=5)
                conn.request(
                    "POST",
                    "/",
                    body=b'{"QueueName":"orders"}',
                    headers={
                        "Expect": "100-continue",
                        "X-Bridge-Forwarded-Proto": "https",
                        "Content-Type": "application/x-amz-json-1.0",
                    },
                )
                resp = conn.getresponse()
                resp.read()
                conn.close()
                self.assertEqual(resp.status, 200)
            self.assertEqual(len(captured), 1)
            self.assertNotIn("expect", captured[0]["headers"])
            self.assertEqual(captured[0]["headers"].get("x-bridge-forwarded-proto"), "http")
            self.assertEqual(captured[0]["body"], b'{"QueueName":"orders"}')
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_proxy_strips_spoofed_bridge_forwarded_headers_when_host_omitted(self) -> None:
        import socket

        captured: list[dict[str, Any]] = []

        class _CaptureHeaders(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length)
                captured.append(
                    {
                        "headers": {k.lower(): v for k, v in self.headers.items()},
                        "body": body,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _CaptureHeaders)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            with BridgeProxyPool(
                {"aws-sqs-sns": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                local = pool.url_for("aws-sqs-sns")
                proxy_host, proxy_port = local.removeprefix("http://").rsplit(":", 1)
                with socket.create_connection((proxy_host, int(proxy_port)), timeout=5) as sock:
                    raw_req = (
                        b"POST / HTTP/1.0\r\n"
                        b"X-Bridge-Forwarded-Host: evil.com\r\n"
                        b"X-Bridge-Forwarded-Proto: https\r\n"
                        b"Content-Length: 2\r\n"
                        b"\r\n"
                        b"{}"
                    )
                    sock.sendall(raw_req)
                    raw_resp = b""
                    while True:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        raw_resp += chunk
                self.assertTrue(raw_resp.startswith(b"HTTP/1.1 200 "), raw_resp[:80])
            self.assertEqual(len(captured), 1)
            self.assertNotIn("x-bridge-forwarded-host", captured[0]["headers"])
            self.assertNotIn("x-bridge-forwarded-proto", captured[0]["headers"])
            self.assertEqual(captured[0]["headers"].get("host"), f"{host}:{port}")
            self.assertEqual(captured[0]["body"], b"{}")
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_c14_isolates_e2e_sb_queue_and_passes_sys_executable_and_timeout_30(self) -> None:
        import sys
        from conformance.cohort.runner.adapters import c14
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        sb_requests: list[tuple[str, str, str]] = []

        class _MockSBHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_PUT(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length).decode("utf-8", errors="replace")
                sb_requests.append(("PUT", self.path, body))
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

            def do_DELETE(self) -> None:
                sb_requests.append(("DELETE", self.path, ""))
                self.send_response(403)
                self.send_header("X-Bridge-Error-Origin", "bridge-cpguard")
                self.send_header("Content-Length", "0")
                self.end_headers()

        srv = http.server.HTTPServer(("127.0.0.1", 0), _MockSBHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="c14-iso-kid")
        invoked_cmds: list[list[str]] = []
        invoked_envs: list[dict[str, str]] = []
        ep_payloads: list[dict[str, Any]] = []

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            invoked_cmds.append(list(cmd))
            invoked_envs.append(dict(kwargs.get("env") or {}))
            if "--help" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 0, "usage: run_e2e.py [--live-endpoints-json PATH] [--live-gcp-only]", ""
                )
            if "--live-endpoints-json" in cmd:
                idx = cmd.index("--live-endpoints-json")
                ep_payloads.append(json.loads(Path(cmd[idx + 1]).read_text(encoding="utf-8")))
            return subprocess.CompletedProcess(cmd, 0, "PASS", "")

        try:
            with BridgeProxyPool(
                {"azure-servicebus-queues": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                ctx = build_run_context(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="c14-iso-1",
                    expires_epoch=int(time.time()) + 2700,
                    cohort_ids="C-14",
                    repo_root=REPO_ROOT_DEFAULT,
                )
                cat = load_catalog(CATALOG_PATH_DEFAULT)
                actx = AdapterContext(
                    run_ctx=ctx,
                    entry=cat.select(["C-14"])[0],
                    checkout=ClonedCohortCheckout("C-14", REPO_ROOT_DEFAULT),
                    proxies=pool,
                    state={
                        "oidc": {
                            "kid": "c14-iso-kid",
                            "issuer": "https://issuer.e2e.local",
                            "audience": "cloud-migration-bridges",
                            "jwks": jwks_doc,
                            "jwks_json": json.dumps(jwks_doc),
                            "private_key_pem": priv_pem,
                        }
                    },
                    evidence=GateEvidence(),
                    run_cmd=_fake_cmd,
                )
                checks: list[str] = []
                res = c14._run_e2e_live_probes(actx, checks)

            self.assertEqual(res["mode"], "live-gcp-only")
            self.assertEqual(
                [(m, p) for m, p, _ in sb_requests],
                [
                    ("PUT", "/cohort-c14-iso-1-sb-c14?api-version=2021-05"),
                    ("DELETE", "/cohort-c14-iso-1-sb-c14?api-version=2021-05"),
                ],
            )
            self.assertIn("QueueDescription", sb_requests[0][2])
            self.assertEqual(ep_payloads[0]["env"]["E2E_SB_QUEUE"], "cohort-c14-iso-1-sb-c14")
            tier_cmds = [c for c in invoked_cmds if "--tier" in c]
            self.assertEqual(len(tier_cmds), 2)
            for idx, cmd in enumerate(invoked_cmds):
                self.assertEqual(cmd[0], sys.executable)
                if "--tier" in cmd:
                    t_idx = cmd.index("--timeout")
                    self.assertEqual(cmd[t_idx + 1], "30")
                    self.assertEqual(invoked_envs[idx]["E2E_SB_QUEUE"], "cohort-c14-iso-1-sb-c14")
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)


class DiskBudgetAndExpiredSweeperTests(unittest.TestCase):
    def test_catalog_blobless_fetch_fallback_and_strips_git_after_verification(self) -> None:
        sha = "b" * 40

        # Case 1: --filter=blob:none succeeds, timeout=300 passed, .git removed after subpath & license checks
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "blobless-ok"
            seen_cmds: list[tuple[list[str], int | None]] = []

            def _git_blobless_ok(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                seen_cmds.append((list(cmd), kwargs.get("timeout")))
                if "init" in cmd:
                    (dest / ".git").mkdir(parents=True, exist_ok=True)
                    (dest / ".git" / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
                elif "checkout" in cmd:
                    (dest / "sub").mkdir(parents=True, exist_ok=True)
                    (dest / "sub" / "main.py").write_text("print('ok')\n", encoding="utf-8")
                    (dest / "LICENSE").write_text("MIT License\nPermission is hereby granted, free of charge", encoding="utf-8")
                elif "rev-parse" in cmd:
                    self.assertTrue((dest / ".git").is_dir())
                    return subprocess.CompletedProcess(cmd, 0, sha + "\n", "")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            clone_pinned_repository(
                "https://github.com/org/repo",
                sha,
                dest,
                subpaths=["sub"],
                spdx_license="MIT",
                license_file="LICENSE",
                run_cmd=_git_blobless_ok,
            )
            self.assertFalse((dest / ".git").exists())
            self.assertTrue((dest / "sub" / "main.py").is_file())
            fetch_calls = [(c, t) for c, t in seen_cmds if "fetch" in c]
            self.assertEqual(len(fetch_calls), 1)
            self.assertIn("--filter=blob:none", fetch_calls[0][0])
            self.assertEqual(fetch_calls[0][1], 300)

        # Case 2: --filter=blob:none fails -> resets .git and falls back to --no-filter --depth 1
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "fallback-ok"
            fetch_cmds: list[list[str]] = []
            init_count = 0
            sentinel_present_at_second_init = False

            def _git_fallback(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                nonlocal init_count, sentinel_present_at_second_init
                if "init" in cmd:
                    init_count += 1
                    if init_count == 2 and (dest / ".git" / "stale-promisor").exists():
                        sentinel_present_at_second_init = True
                    (dest / ".git").mkdir(parents=True, exist_ok=True)
                    if init_count == 1:
                        (dest / ".git" / "stale-promisor").write_text("promisor=true\n", encoding="utf-8")
                elif "fetch" in cmd:
                    fetch_cmds.append(list(cmd))
                    if "--filter=blob:none" in cmd:
                        return subprocess.CompletedProcess(cmd, 128, "", "fatal: filtering not recognized by server")
                    return subprocess.CompletedProcess(cmd, 0, "", "")
                elif "checkout" in cmd:
                    (dest / "README.md").write_text("hi\n", encoding="utf-8")
                elif "rev-parse" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, sha + "\n", "")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            clone_pinned_repository(
                "https://github.com/org/repo",
                sha,
                dest,
                subpaths=["."],
                run_cmd=_git_fallback,
            )
            self.assertEqual(init_count, 2)
            self.assertFalse(sentinel_present_at_second_init)
            self.assertEqual(len(fetch_cmds), 2)
            self.assertIn("--filter=blob:none", fetch_cmds[0])
            self.assertNotIn("--filter=blob:none", fetch_cmds[1])
            self.assertIn("--no-filter", fetch_cmds[1])
            self.assertIn("--depth", fetch_cmds[1])
            self.assertFalse((dest / ".git").exists())

    def test_gate_a_cleans_per_cohort_checkout_on_success_and_exception_preserving_evidence(self) -> None:
        from unittest import mock
        from conformance.cohort.runner.adapters import ADAPTERS
        from conformance.cohort.runner.adapters.base import AdapterContext, AdapterResult
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        with tempfile.TemporaryDirectory() as td:
            runner_temp = Path(td) / "runner-temp"
            reports_dir = runner_temp / "cohort-reports"
            reports_dir.mkdir(parents=True, exist_ok=True)
            sentinel_report = reports_dir / "preexisting.txt"
            sentinel_report.write_text("keep-me", encoding="utf-8")

            ctx = build_run_context(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id="gatea-clean-1",
                expires_epoch=int(time.time()) + 2700,
                cohort_ids="C-01,C-02",
                repo_root=REPO_ROOT_DEFAULT,
            )
            cat = load_catalog(CATALOG_PATH_DEFAULT)
            seen_exists_during_run: dict[str, bool] = {}

            def _fake_clone(entry: Any, work_dir: Path, **_: Any) -> ClonedCohortCheckout:
                cdir = work_dir / entry.cohort_id
                pdir = cdir / "primary"
                pdir.mkdir(parents=True, exist_ok=True)
                (pdir / "payload.bin").write_bytes(b"x" * 64)
                return ClonedCohortCheckout(entry.cohort_id, pdir)

            def _fake_c01(actx: AdapterContext) -> AdapterResult:
                seen_exists_during_run["C-01"] = (actx.checkout.primary_dir / "payload.bin").is_file()
                actx.evidence.record_gcs(
                    bucket="bkt",
                    object_name="obj-c01",
                    data=b"hello-c01",
                    bridge="aws-s3-advanced",
                )
                return AdapterResult(cohort_id="C-01", status="PASS", duration_seconds=0.01, checks=["ok"])

            def _boom_c02(actx: AdapterContext) -> AdapterResult:
                seen_exists_during_run["C-02"] = (actx.checkout.primary_dir / "payload.bin").is_file()
                # C-01 directory MUST already have been deleted before C-02 starts!
                c01_dir = actx.checkout.primary_dir.parents[1] / "C-01"
                self.assertFalse(c01_dir.exists())
                raise RuntimeError("boom in C-02")

            with (
                mock.patch.dict(os.environ, {"RUNNER_TEMP": str(runner_temp)}, clear=False),
                mock.patch.dict(ADAPTERS, {"C-01": _fake_c01, "C-02": _boom_c02}, clear=False),
            ):
                with self.assertRaises(RuntimeError):
                    run_gate_a(
                        run_ctx=ctx,
                        catalog=cat,
                        state={},
                        proxies=BridgeProxyPool({}),
                        clone_fn=_fake_clone,
                    )

            self.assertEqual(seen_exists_during_run, {"C-01": True, "C-02": True})
            work_dir = runner_temp / f"cohort-checkouts-{ctx.run_id}"
            self.assertFalse(work_dir.exists())
            self.assertTrue(sentinel_report.is_file())

            # Also verify evidence survives on normal completion and checkout_root is preserved if supplied
            explicit_root = Path(td) / "explicit-root"
            explicit_root.mkdir(parents=True, exist_ok=True)
            ctx_ok = build_run_context(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id="gatea-clean-2",
                expires_epoch=int(time.time()) + 2700,
                cohort_ids="C-01",
                repo_root=REPO_ROOT_DEFAULT,
            )
            with mock.patch.dict(ADAPTERS, {"C-01": _fake_c01}, clear=False):
                summary, ev = run_gate_a(
                    run_ctx=ctx_ok,
                    catalog=cat,
                    state={},
                    proxies=BridgeProxyPool({}),
                    checkout_root=explicit_root,
                    clone_fn=_fake_clone,
                )
            self.assertTrue(summary["passed"])
            self.assertEqual(len(ev.gcs_objects), 1)
            self.assertEqual(ev.gcs_objects[0]["object_name"], "obj-c01")
            self.assertFalse((explicit_root / "C-01").exists())
            self.assertTrue(explicit_root.is_dir())

    def test_up_prune_docker_build_cache_invokes_buildx_and_system_prune(self) -> None:
        from unittest import mock

        prune_cmds: list[tuple[list[str], int | None]] = []

        def _fake_prune(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            prune_cmds.append((list(cmd), kwargs.get("timeout")))
            # Simulate non-zero on first cmd to verify best-effort continuation
            rc = 1 if "buildx" in cmd else 0
            return subprocess.CompletedProcess(cmd, rc, "", "warn" if rc else "")

        with mock.patch("shutil.which", return_value="/usr/bin/docker"):
            _prune_docker_build_cache(run_cmd=_fake_prune)

        self.assertEqual(
            prune_cmds,
            [
                (["docker", "buildx", "prune", "-af"], 120),
                (["docker", "system", "prune", "-af"], 120),
            ],
        )

        # Verify provision_cohort calls _prune_docker_build_cache after build_and_push_images when run_cmd is None
        call_order: list[str] = []
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="up-prune-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-05",
            repo_root=REPO_ROOT_DEFAULT,
        )
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "state.json"
            with (
                mock.patch("conformance.cohort.runner.up.build_and_push_images", side_effect=lambda **kw: (call_order.append("build"), {"aws-kinesis": "img"})[1]),
                mock.patch("conformance.cohort.runner.up._prune_docker_build_cache", side_effect=lambda **kw: call_order.append("prune")),
                mock.patch("conformance.cohort.runner.up.terraform_init", side_effect=lambda **kw: call_order.append("tf_init")),
                mock.patch("conformance.cohort.runner.up.terraform_apply", side_effect=lambda **kw: (call_order.append("tf_apply"), {"service_urls": {}})[1]),
            ):
                provision_cohort(
                    ctx=ctx,
                    image_tag="a" * 40,
                    skip_build=False,
                    skip_ready_wait=True,
                    state_file=state_path,
                    run_cmd=None,
                )
        self.assertEqual(call_order, ["build", "prune", "tf_init", "tf_apply"])

    def test_c06_prunes_docker_after_kind_delete_on_success_and_failure(self) -> None:
        from unittest import mock
        from conformance.cohort.runner.adapters import c06
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        # 1. Success path: kind delete cluster precedes docker system prune -af --volumes
        cmds_ok: list[list[str]] = []

        class _OkServer(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_PUT(self) -> None:
                _ = self.rfile.read(int(self.headers.get("Content-Length") or "0"))
                self.send_response(201 if "/e2e/" in self.path else 200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def do_POST(self) -> None:
                _ = self.rfile.read(int(self.headers.get("Content-Length") or "0"))
                self.send_response(201)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _OkServer)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        base_url = f"http://{host}:{port}"
        try:
            with (
                BridgeProxyPool(
                    {
                        "secrets-config-kms": base_url,
                        "azure-cosmos-nosql": base_url,
                        "azure-blob-storage": base_url,
                        "azure-servicebus-queues": base_url,
                    },
                    token_fetcher=lambda _aud: "id-tok",
                ) as pool,
                tempfile.TemporaryDirectory() as td,
            ):
                c06_dir = Path(td)
                (c06_dir / "src").mkdir()
                cat = load_catalog(CATALOG_PATH_DEFAULT)
                ctx = build_run_context(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="c06-prune-1",
                    expires_epoch=int(time.time()) + 2700,
                    cohort_ids="C-06",
                    repo_root=REPO_ROOT_DEFAULT,
                )
                actx = AdapterContext(
                    run_ctx=ctx,
                    entry=cat.select(["C-06"])[0],
                    checkout=ClonedCohortCheckout("C-06", c06_dir),
                    proxies=pool,
                    state={"images": {"azure-cosmos-nosql": "us-central1-docker.pkg.dev/p/r/azure-cosmos-nosql:sha123"}},
                    evidence=GateEvidence(),
                    run_cmd=lambda cmd, **kw: (cmds_ok.append(list(cmd)), subprocess.CompletedProcess(cmd, 0, "", ""))[1],
                )
                with mock.patch("shutil.which", side_effect=lambda name: f"/usr/bin/{name}"):
                    res = c06.run(actx)
                self.assertEqual(res.status, "PASS", res.error)
                del_idx = cmds_ok.index(["kind", "delete", "cluster", "--name", "cohort-c06-prune-1"])
                prune_idx = cmds_ok.index(["docker", "system", "prune", "-af", "--volumes"])
                self.assertLess(del_idx, prune_idx)

                # 2. Failure path (e.g. HTTP 500 after kind cluster created): finally STILL prunes
                cmds_fail: list[list[str]] = []
                actx_fail = AdapterContext(
                    run_ctx=ctx,
                    entry=cat.select(["C-06"])[0],
                    checkout=ClonedCohortCheckout("C-06", c06_dir),
                    proxies=BridgeProxyPool({"secrets-config-kms": "http://127.0.0.1:1"}, token_fetcher=lambda _: "t"),
                    state={"images": {"azure-cosmos-nosql": "us-central1-docker.pkg.dev/p/r/azure-cosmos-nosql:sha123"}},
                    evidence=GateEvidence(),
                    run_cmd=lambda cmd, **kw: (cmds_fail.append(list(cmd)), subprocess.CompletedProcess(cmd, 0, "", ""))[1],
                )
                with mock.patch("shutil.which", side_effect=lambda name: f"/usr/bin/{name}"):
                    res_fail = c06.run(actx_fail)
                self.assertEqual(res_fail.status, "FAIL")
                del_idx_f = cmds_fail.index(["kind", "delete", "cluster", "--name", "cohort-c06-prune-1"])
                prune_idx_f = cmds_fail.index(["docker", "system", "prune", "-af", "--volumes"])
                self.assertLess(del_idx_f, prune_idx_f)
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_destroy_expired_sweeper_purges_gh_46580873083_1_and_preserves_protected_and_unexpired(self) -> None:
        from unittest import mock

        now_epoch = 1_764_570_000
        expired_rid = "gh-46580873083-1"
        active_rid = "gh-46590000000-1"
        unexpired_rid = "gh-46589999999-1"

        deleted_items: list[tuple[str, str]] = []
        deleted_cmds: list[list[str]] = []

        def _is_deleted(rtype: str, ident: str) -> bool:
            return (rtype, ident) in deleted_items

        def _fake_gcloud(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[:3] == ["gcloud", "eventarc", "triggers"] and "list" in cmd:
                items = []
                if not _is_deleted("eventarc_trigger", f"cohort-{expired_rid}-trig"):
                    items.append(
                        {
                            "name": f"projects/p/locations/us-central1/triggers/cohort-{expired_rid}-trig",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "eventarc", "channels"] and "list" in cmd:
                items = []
                if not _is_deleted("eventarc_channel", f"cohort-{expired_rid}-chan"):
                    items.append(
                        {
                            "name": f"projects/p/locations/us-central1/channels/cohort-{expired_rid}-chan",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "eventarc", "message-buses"] and "list" in cmd:
                items = [
                    {
                        "name": f"projects/p/locations/us-central1/messageBuses/cohort-{unexpired_rid}-bus",
                        "labels": {"ci_ephemeral": "true", "run_id": unexpired_rid, "expires_epoch": str(now_epoch + 1800)},
                    }
                ]
                if not _is_deleted("eventarc_message_bus", f"cohort-{expired_rid}-bus"):
                    items.append(
                        {
                            "name": f"projects/p/locations/us-central1/messageBuses/cohort-{expired_rid}-bus",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "run", "services"] and "list" in cmd:
                items = []
                if not _is_deleted("cloud_run_service", f"aws-dynamodb-{active_rid}"):
                    items.append(
                        {
                            "metadata": {
                                "name": f"aws-dynamodb-{active_rid}",
                                "labels": {"ci_ephemeral": "true", "run_id": active_rid, "expires_epoch": str(now_epoch - 5)},
                            }
                        }
                    )
                if not _is_deleted("cloud_run_service", f"aws-dynamodb-{expired_rid}"):
                    items.append(
                        {
                            "metadata": {
                                "name": f"aws-dynamodb-{expired_rid}",
                                "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                            }
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "pubsub", "subscriptions"] and "list" in cmd:
                items = []
                if not _is_deleted("pubsub_subscription", f"cohort-{expired_rid}-sub"):
                    items.append(
                        {
                            "name": f"projects/p/subscriptions/cohort-{expired_rid}-sub",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "pubsub", "topics"] and "list" in cmd:
                items = []
                if not _is_deleted("pubsub_topic", f"cohort-{expired_rid}-topic"):
                    items.append(
                        {
                            "name": f"projects/p/topics/cohort-{expired_rid}-topic",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "spanner", "instances"] and "list" in cmd:
                items = []
                if not _is_deleted("spanner_instance", f"cohort-{expired_rid}"):
                    items.append(
                        {
                            "name": f"projects/p/instances/cohort-{expired_rid}",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "storage", "buckets"] and "list" in cmd:
                items = [
                    {
                        "name": "gcp-migration-bridges-ci-tfstate",
                        "labels": {"ci_ephemeral": "true", "expires_epoch": "1"},
                    }
                ]
                if not _is_deleted("gcs_bucket", f"gcp-migration-bridges-ci-cohort-{expired_rid}"):
                    items.append(
                        {
                            "name": f"gcp-migration-bridges-ci-cohort-{expired_rid}",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "secrets", "list"]:
                items = []
                if not _is_deleted("secret_manager_secret", f"cohort-{expired_rid}-secret"):
                    items.append(
                        {
                            "name": f"projects/1/secrets/cohort-{expired_rid}-secret",
                            "labels": {"ci_ephemeral": "true", "run_id": expired_rid, "expires_epoch": str(now_epoch - 100)},
                        }
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "firestore", "databases"] and "list" in cmd:
                aged_ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_epoch - 7200))
                fresh_ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_epoch - 300))
                items = [
                    {"name": "projects/p/databases/(default)", "createTime": aged_ts},
                    {"name": f"projects/p/databases/cohort-{unexpired_rid}", "createTime": fresh_ts},
                ]
                if not _is_deleted("firestore_database", f"cohort-{expired_rid}"):
                    items.append({"name": f"projects/p/databases/cohort-{expired_rid}", "createTime": fresh_ts})
                if not _is_deleted("firestore_database", "cohort-gh-agedcrashed-1"):
                    items.append({"name": "projects/p/databases/cohort-gh-agedcrashed-1", "createTime": aged_ts})
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "tasks", "queues"] and "list" in cmd:
                items = [{"name": f"projects/p/locations/us-central1/queues/cohort-{unexpired_rid}-tasks"}]
                if not _is_deleted("cloud_tasks_queue", f"cohort-{expired_rid}-tasks"):
                    items.append({"name": f"projects/p/locations/us-central1/queues/cohort-{expired_rid}-tasks"})
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            if cmd[:3] == ["gcloud", "workflows", "list"]:
                aged_ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_epoch - 7200))
                fresh_ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_epoch - 300))
                items = [
                    {"name": f"projects/p/locations/us-central1/workflows/cohort-{unexpired_rid}-c11-abcd", "createTime": fresh_ts},
                ]
                if not _is_deleted("cloud_workflow", "cohort-gh-agedcrashed-1-c11-9999"):
                    items.append(
                        {"name": "projects/p/locations/us-central1/workflows/cohort-gh-agedcrashed-1-c11-9999", "createTime": aged_ts}
                    )
                return subprocess.CompletedProcess(cmd, 0, json.dumps(items), "")

            # Delete dispatch
            deleted_cmds.append(list(cmd))
            if cmd[:3] == ["gcloud", "eventarc", "triggers"] and "delete" in cmd:
                deleted_items.append(("eventarc_trigger", cmd[4]))
            elif cmd[:3] == ["gcloud", "eventarc", "channels"] and "delete" in cmd:
                deleted_items.append(("eventarc_channel", cmd[4]))
            elif cmd[:3] == ["gcloud", "eventarc", "message-buses"] and "delete" in cmd:
                deleted_items.append(("eventarc_message_bus", cmd[4]))
            elif cmd[:3] == ["gcloud", "run", "services"] and "delete" in cmd:
                deleted_items.append(("cloud_run_service", cmd[4]))
            elif cmd[:3] == ["gcloud", "pubsub", "subscriptions"] and "delete" in cmd:
                deleted_items.append(("pubsub_subscription", cmd[4]))
            elif cmd[:3] == ["gcloud", "pubsub", "topics"] and "delete" in cmd:
                deleted_items.append(("pubsub_topic", cmd[4]))
            elif cmd[:3] == ["gcloud", "spanner", "instances"] and "delete" in cmd:
                deleted_items.append(("spanner_instance", cmd[4]))
            elif cmd[:3] == ["gcloud", "storage", "rm"]:
                deleted_items.append(("gcs_bucket", cmd[4].removeprefix("gs://")))
            elif cmd[:3] == ["gcloud", "secrets", "delete"]:
                deleted_items.append(("secret_manager_secret", cmd[3]))
            elif cmd[:3] == ["gcloud", "firestore", "databases"] and "delete" in cmd:
                db = next(a.split("=", 1)[1] for a in cmd if a.startswith("--database="))
                deleted_items.append(("firestore_database", db))
            elif cmd[:3] == ["gcloud", "tasks", "queues"] and "delete" in cmd:
                deleted_items.append(("cloud_tasks_queue", cmd[4]))
            elif cmd[:3] == ["gcloud", "workflows", "delete"]:
                deleted_items.append(("cloud_workflow", cmd[3]))
            return subprocess.CompletedProcess(cmd, 0, "", "")

        # 1. Verify scan_expired_ephemeral_orphans detects all expired & aged resources and excludes protected/unexpired/active
        found = scan_expired_ephemeral_orphans(
            "gcp-migration-bridges-ci",
            "us-central1",
            now=now_epoch,
            exclude_run_id=active_rid,
            run_cmd=_fake_gcloud,
        )
        found_keys = [(r.resource_type, r.identifier) for r in found]
        self.assertIn(("eventarc_trigger", f"cohort-{expired_rid}-trig"), found_keys)
        self.assertIn(("eventarc_channel", f"cohort-{expired_rid}-chan"), found_keys)
        self.assertIn(("eventarc_message_bus", f"cohort-{expired_rid}-bus"), found_keys)
        self.assertIn(("cloud_run_service", f"aws-dynamodb-{expired_rid}"), found_keys)
        self.assertIn(("pubsub_subscription", f"cohort-{expired_rid}-sub"), found_keys)
        self.assertIn(("pubsub_topic", f"cohort-{expired_rid}-topic"), found_keys)
        self.assertIn(("firestore_database", f"cohort-{expired_rid}"), found_keys)
        self.assertIn(("firestore_database", "cohort-gh-agedcrashed-1"), found_keys)
        self.assertIn(("spanner_instance", f"cohort-{expired_rid}"), found_keys)
        self.assertIn(("gcs_bucket", f"gcp-migration-bridges-ci-cohort-{expired_rid}"), found_keys)
        self.assertIn(("secret_manager_secret", f"cohort-{expired_rid}-secret"), found_keys)
        self.assertIn(("cloud_tasks_queue", f"cohort-{expired_rid}-tasks"), found_keys)
        self.assertIn(("cloud_workflow", "cohort-gh-agedcrashed-1-c11-9999"), found_keys)

        # Protected & unexpired & excluded run MUST NOT be present
        for _, ident in found_keys:
            self.assertNotIn("tfstate", ident)
            self.assertNotEqual(ident, "(default)")
            self.assertNotIn(unexpired_rid, ident)
            self.assertNotIn(active_rid, ident)

        # Dependency order: triggers & channels before message-buses; subscriptions before topics
        self.assertLess(
            found_keys.index(("eventarc_trigger", f"cohort-{expired_rid}-trig")),
            found_keys.index(("eventarc_message_bus", f"cohort-{expired_rid}-bus")),
        )
        self.assertLess(
            found_keys.index(("eventarc_channel", f"cohort-{expired_rid}-chan")),
            found_keys.index(("eventarc_message_bus", f"cohort-{expired_rid}-bus")),
        )
        self.assertLess(
            found_keys.index(("pubsub_subscription", f"cohort-{expired_rid}-sub")),
            found_keys.index(("pubsub_topic", f"cohort-{expired_rid}-topic")),
        )

        # 2. Verify destroy_and_verify_zero_orphans(sweep_expired_only=True) purges all of them cleanly
        summary = destroy_and_verify_zero_orphans(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id=active_rid,
            sweep_expired_only=True,
            now=now_epoch,
            settle_seconds=0.0,
            run_cmd=_fake_gcloud,
        )
        self.assertEqual(summary["remaining_orphans"], [])
        self.assertEqual(len(summary["stragglers_deleted"]), len(found_keys))
        self.assertEqual(len(summary["stragglers_found"]), len(found_keys))

        # 3. Verify CLI --sweep-expired-only & SWEEP_EXPIRED=true wiring in destroy.main()
        deleted_items.clear()
        deleted_cmds.clear()
        with (
            mock.patch("subprocess.run", side_effect=_fake_gcloud),
            mock.patch("time.sleep"),
            mock.patch("time.time", return_value=float(now_epoch)),
        ):
            rc = destroy_main(
                [
                    "--project-id",
                    "gcp-migration-bridges-ci",
                    "--region",
                    "us-central1",
                    "--run-id",
                    active_rid,
                    "--sweep-expired-only",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertEqual(len(deleted_items), len(found_keys))

        # 4. Verify SWEEP_EXPIRED=true with sweep_expired=True during teardown
        deleted_items.clear()
        deleted_cmds.clear()
        with (
            mock.patch.dict(os.environ, {"SWEEP_EXPIRED": "true"}, clear=False),
            mock.patch("subprocess.run", side_effect=_fake_gcloud),
            mock.patch("time.sleep"),
            mock.patch("time.time", return_value=float(now_epoch)),
        ):
            rc2 = destroy_main(
                [
                    "--project-id",
                    "gcp-migration-bridges-ci",
                    "--region",
                    "us-central1",
                    "--run-id",
                    active_rid,
                    "--skip-terraform",
                ]
            )
        self.assertEqual(rc2, 0)
        # Active run's Cloud Run service + all expired items from gh-46580873083-1 / aged runs purged
        self.assertIn(("cloud_run_service", f"aws-dynamodb-{active_rid}"), deleted_items)
        self.assertIn(("spanner_instance", f"cohort-{expired_rid}"), deleted_items)


class GateObservabilityAndPartialReportTests(unittest.TestCase):
    def test_run_gate_a_captures_cloner_catalog_error_as_fail_and_continues(self) -> None:
        import contextlib
        import io
        from unittest import mock
        from conformance.cohort.runner.adapters import ADAPTERS
        from conformance.cohort.runner.adapters.base import AdapterContext, AdapterResult, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        with tempfile.TemporaryDirectory() as td:
            work_dir = Path(td) / "work"
            ctx = build_run_context(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id="gatea-clonefail-1",
                expires_epoch=int(time.time()) + 2700,
                cohort_ids="C-01,C-02,C-03",
                repo_root=REPO_ROOT_DEFAULT,
            )
            cat = load_catalog(CATALOG_PATH_DEFAULT)
            completed_events: list[str] = []
            results_out: list[AdapterResult] = []
            ev = GateEvidence()

            def _fake_clone(entry: Any, root: Path, **_: Any) -> ClonedCohortCheckout:
                cdir = root / entry.cohort_id / "primary"
                cdir.mkdir(parents=True, exist_ok=True)
                if entry.cohort_id == "C-02":
                    raise CatalogValidationError("promisor fetch failed with ghp_SecretTokenLeak999999")
                return ClonedCohortCheckout(entry.cohort_id, cdir)

            def _pass_adapter(actx: AdapterContext) -> AdapterResult:
                if actx.entry.cohort_id == "C-01":
                    actx.evidence.record_gcs(
                        bucket="bkt",
                        object_name="obj-c01",
                        data=b"abc",
                        bridge="aws-s3-advanced",
                    )
                return AdapterResult(
                    cohort_id=actx.entry.cohort_id,
                    status="PASS",
                    duration_seconds=0.02,
                    checks=["live"],
                )

            buf = io.StringIO()
            with (
                contextlib.redirect_stdout(buf),
                mock.patch.dict(
                    ADAPTERS,
                    {"C-01": _pass_adapter, "C-02": _pass_adapter, "C-03": _pass_adapter},
                    clear=False,
                ),
            ):
                summary, out_ev = run_gate_a(
                    run_ctx=ctx,
                    catalog=cat,
                    state={},
                    proxies=BridgeProxyPool({}),
                    checkout_root=work_dir,
                    clone_fn=_fake_clone,
                    evidence=ev,
                    results_out=results_out,
                    on_cohort_complete=lambda latest, _all, _ev: completed_events.append(
                        f"{latest.cohort_id}:{latest.status}"
                    ),
                )

            self.assertIs(out_ev, ev)
            self.assertFalse(summary["passed"])
            self.assertEqual(summary["status"], "FAIL")
            self.assertEqual(summary["total"], 3)
            self.assertEqual(summary["passed_count"], 2)
            self.assertEqual(summary["failed_count"], 1)
            self.assertEqual(completed_events, ["C-01:PASS", "C-02:FAIL", "C-03:PASS"])
            self.assertEqual([r.cohort_id for r in results_out], ["C-01", "C-02", "C-03"])
            c02_err = summary["results"][1]["error"]
            self.assertNotIn("ghp_SecretTokenLeak999999", c02_err)
            self.assertIn("***REDACTED***", c02_err)
            self.assertFalse((work_dir / "C-02").exists())

            stdout = buf.getvalue()
            self.assertIn("[gate-a] Result C-01: PASS", stdout)
            self.assertIn("[gate-a] Result C-02: FAIL", stdout)
            self.assertIn("[gate-a] Result C-03: PASS", stdout)
            self.assertNotIn("ghp_SecretTokenLeak999999", stdout)

    def test_run_gate_b_handles_client_init_failure_with_redacted_structured_result(self) -> None:
        import contextlib
        import io
        import sys as _sys
        import types
        from unittest import mock
        from conformance.cohort.runner.adapters.base import GateEvidence
        from conformance.cohort.runner.gates.gate_b import run_gate_b, verify_bigtable_rows

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="gateb-initfail-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )
        ev = GateEvidence()
        ev.record_firestore(
            database_id="cohort-db",
            collection="col",
            doc_id="doc1",
            expected_fields={"ok": True},
            bridge="aws-dynamodb",
        )
        ev.record_spanner(
            instance_id="inst",
            database_id="db",
            collection="col",
            doc_id="doc2",
            expected_fields={"ok": True},
            bridge="aws-dynamodb",
        )
        payload = b"native-gcs-payload"
        ev.record_gcs(bucket="bkt", object_name="obj1", data=payload, bridge="aws-s3-advanced")
        ev.record_pubsub(
            topic="t1",
            subscription="sub1",
            message_id="m1",
            expected_body="hello",
            bridge="aws-sqs-sns",
        )

        # Mock google.cloud.* packages: firestore/spanner/pubsub/bigtable fail on Client(), GCS succeeds
        fake_google = types.ModuleType("google")
        fake_cloud = types.ModuleType("google.cloud")

        fake_fs = types.ModuleType("google.cloud.firestore")
        fake_fs.Client = lambda **_: (_ for _ in ()).throw(  # type: ignore[attr-defined]
            RuntimeError("ADC failed Bearer ya29.secretFirestoreToken999")
        )
        fake_sp = types.ModuleType("google.cloud.spanner")
        fake_sp.Client = lambda **_: (_ for _ in ()).throw(  # type: ignore[attr-defined]
            RuntimeError("spanner init failed ghp_SpannerSecretToken999")
        )
        fake_ps = types.ModuleType("google.cloud.pubsub_v1")
        fake_ps.PublisherClient = lambda **_: (_ for _ in ()).throw(  # type: ignore[attr-defined]
            RuntimeError("pubsub init failed")
        )
        fake_ps.SubscriberClient = lambda **_: None  # type: ignore[attr-defined]
        fake_bt = types.ModuleType("google.cloud.bigtable")
        fake_bt.Client = lambda **_: (_ for _ in ()).throw(  # type: ignore[attr-defined]
            RuntimeError("bigtable init failed Bearer ya29.secretBtToken999")
        )

        class _FakeBlob:
            def exists(self) -> bool:
                return True

            def download_as_bytes(self) -> bytes:
                return payload

        class _FakeBucket:
            def blob(self, _name: str) -> _FakeBlob:
                return _FakeBlob()

        class _FakeStorageClient:
            def __init__(self, **_kwargs: Any) -> None:
                pass

            def bucket(self, _name: str) -> _FakeBucket:
                return _FakeBucket()

        fake_st = types.ModuleType("google.cloud.storage")
        fake_st.Client = _FakeStorageClient  # type: ignore[attr-defined]

        fake_cloud.firestore = fake_fs  # type: ignore[attr-defined]
        fake_cloud.spanner = fake_sp  # type: ignore[attr-defined]
        fake_cloud.storage = fake_st  # type: ignore[attr-defined]
        fake_cloud.pubsub_v1 = fake_ps  # type: ignore[attr-defined]
        fake_cloud.bigtable = fake_bt  # type: ignore[attr-defined]
        fake_google.cloud = fake_cloud  # type: ignore[attr-defined]

        patched_mods = {
            "google": fake_google,
            "google.cloud": fake_cloud,
            "google.cloud.firestore": fake_fs,
            "google.cloud.spanner": fake_sp,
            "google.cloud.storage": fake_st,
            "google.cloud.pubsub_v1": fake_ps,
            "google.cloud.bigtable": fake_bt,
        }
        buf = io.StringIO()
        with mock.patch.dict(_sys.modules, patched_mods), contextlib.redirect_stdout(buf):
            bt_res = verify_bigtable_rows(
                project_id=ctx.project_id,
                rows=[{"instance_id": "inst", "collection": "c", "doc_id": "d", "expected_fields": {"k": "v"}}],
            )
            res = run_gate_b(run_ctx=ctx, state={}, evidence=ev)

        self.assertFalse(bt_res["passed"])
        self.assertEqual(bt_res["checked"], 0)
        self.assertNotIn("ya29.secretBtToken999", "\n".join(bt_res["errors"]))
        self.assertIn("***REDACTED***", "\n".join(bt_res["errors"]))

        self.assertFalse(res["passed"])
        self.assertEqual(res["status"], "FAIL")
        self.assertEqual(res["verified_counts"]["gcs"], 1)
        self.assertEqual(res["total_verified"], 1)
        joined_errs = "\n".join(res["errors"])
        self.assertNotIn("ya29.secretFirestoreToken999", joined_errs)
        self.assertNotIn("ghp_SpannerSecretToken999", joined_errs)
        self.assertIn("firestore", joined_errs)
        self.assertIn("spanner_init", joined_errs)
        self.assertIn("pubsub_init", joined_errs)
        stdout = buf.getvalue()
        self.assertIn("[gate-b] Starting native GCP readback", stdout)
        self.assertIn("[gate-b] gcs: verified=1 errors=0", stdout)
        self.assertIn("[gate-b] Result: FAIL", stdout)

    def test_run_gate_c_handles_gcloud_failure_with_retry_and_redacted_structured_result(self) -> None:
        import contextlib
        import io
        from conformance.cohort.runner.adapters.base import GateEvidence
        from conformance.cohort.runner.gates.gate_c import run_gate_c

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="gatec-fail-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )
        calls = 0

        def _failing_gcloud(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
            nonlocal calls
            calls += 1
            return subprocess.CompletedProcess(
                cmd,
                1,
                "",
                "ERROR: (gcloud.logging.read) PERMISSION_DENIED token=ghp_GcloudSecretToken1234567890",
            )

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            res = run_gate_c(
                run_ctx=ctx,
                state={"started_at_epoch": int(time.time()) - 10},
                evidence=GateEvidence(),
                max_wait_seconds=0.05,
                poll_interval=0.01,
                run_cmd=_failing_gcloud,
            )

        self.assertGreaterEqual(calls, 2)
        self.assertEqual(res["gate"], "C")
        self.assertEqual(res["status"], "FAIL")
        self.assertFalse(res["passed"])
        self.assertEqual(len(res["errors"]), 1)
        self.assertNotIn("ghp_GcloudSecretToken1234567890", res["errors"][0])
        self.assertIn("***REDACTED***", res["errors"][0])
        stdout = buf.getvalue()
        self.assertIn("[gate-c] Starting Cloud Audit verification", stdout)
        self.assertIn("[gate-c] Poll #1 error:", stdout)
        self.assertIn("[gate-c] Result: FAIL", stdout)
        self.assertNotIn("ghp_GcloudSecretToken1234567890", stdout)

    def test_verify_cohort_and_main_write_redacted_reports_on_cloner_gate_b_and_gate_c_failures(self) -> None:
        import contextlib
        import io
        from unittest import mock
        from conformance.cohort.runner import verify as verify_mod
        from conformance.cohort.runner.adapters import ADAPTERS
        from conformance.cohort.runner.adapters.base import AdapterContext, AdapterResult
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            state_path = root / "state.json"
            reports_dir = root / "reports"
            runner_temp = root / "runner-temp"
            runner_temp.mkdir(parents=True, exist_ok=True)
            state_path.write_text(
                json.dumps(
                    {
                        "run_id": "verify-fail-1",
                        "image_tag": "a" * 40,
                        "service_urls": {"aws-s3-advanced": "http://127.0.0.1:19999"},
                    }
                ),
                encoding="utf-8",
            )

            def _fake_clone(entry: Any, work_dir: Path, **_: Any) -> ClonedCohortCheckout:
                cdir = work_dir / entry.cohort_id / "primary"
                cdir.mkdir(parents=True, exist_ok=True)
                if entry.cohort_id == "C-02":
                    # Incremental report from C-01 MUST already exist before C-02 starts!
                    inc_json = reports_dir / "cohort-report-verify-fail-1.json"
                    self.assertTrue(inc_json.is_file())
                    inc_doc = json.loads(inc_json.read_text(encoding="utf-8"))
                    self.assertEqual([r["cohort_id"] for r in inc_doc["gate_a"]["results"]], ["C-01"])
                    raise CatalogValidationError("clone failed ghp_CloneSecretLeak1234567890")
                return ClonedCohortCheckout(entry.cohort_id, cdir)

            def _fake_c01(actx: AdapterContext) -> AdapterResult:
                actx.evidence.record_gcs(
                    bucket="bkt",
                    object_name="obj-c01",
                    data=b"hello",
                    bridge="aws-s3-advanced",
                )
                return AdapterResult(cohort_id="C-01", status="PASS", duration_seconds=0.01, checks=["s3"])

            out_buf = io.StringIO()
            with (
                mock.patch.dict(os.environ, {"RUNNER_TEMP": str(runner_temp)}, clear=False),
                mock.patch.dict(ADAPTERS, {"C-01": _fake_c01}, clear=False),
                mock.patch("conformance.cohort.runner.gates.gate_a.clone_cohort_entry", side_effect=_fake_clone),
                mock.patch(
                    "conformance.cohort.runner.verify.run_gate_b",
                    side_effect=RuntimeError("gate b boom Bearer ya29.GateBSecretToken12345"),
                ),
                mock.patch(
                    "conformance.cohort.runner.verify.run_gate_c",
                    side_effect=RuntimeError("gate c boom ghp_GateCSecretToken1234567890"),
                ),
                mock.patch(
                    "conformance.cohort.runner.verify.collect_cloud_run_failure_logs",
                    return_value=None,
                ) as mock_collect_logs,
                contextlib.redirect_stdout(out_buf),
            ):
                rc = verify_mod.main(
                    [
                        "--project-id",
                        "gcp-migration-bridges-ci",
                        "--region",
                        "us-central1",
                        "--run-id",
                        "verify-fail-1",
                        "--cohorts",
                        "C-01,C-02",
                        "--state-file",
                        str(state_path),
                        "--reports-dir",
                        str(reports_dir),
                    ]
                )

            self.assertEqual(rc, 1)
            mock_collect_logs.assert_called_once()
            json_report = reports_dir / "cohort-report-verify-fail-1.json"
            md_report = reports_dir / "cohort-report-verify-fail-1.md"
            self.assertTrue(json_report.is_file())
            self.assertTrue(md_report.is_file())

            json_text = json_report.read_text(encoding="utf-8")
            md_text = md_report.read_text(encoding="utf-8")
            for secret in (
                "ghp_CloneSecretLeak1234567890",
                "ya29.GateBSecretToken12345",
                "ghp_GateCSecretToken1234567890",
            ):
                self.assertNotIn(secret, json_text)
                self.assertNotIn(secret, md_text)
                self.assertNotIn(secret, out_buf.getvalue())

            doc = json.loads(json_text)
            self.assertFalse(doc["passed"])
            self.assertEqual([r["status"] for r in doc["gate_a"]["results"]], ["PASS", "FAIL"])
            self.assertEqual(doc["gate_b"]["status"], "ABORTED")
            self.assertEqual(doc["gate_c"]["status"], "ABORTED")
            self.assertIn("## Runner Error", md_text)
            self.assertIn("`ABORTED`", md_text)

            # Pre-flight missing state file still raises cleanly
            ctx_missing = build_run_context(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id="missing-state-1",
                expires_epoch=int(time.time()) + 2700,
                cohort_ids="C-01",
                repo_root=REPO_ROOT_DEFAULT,
            )
            with self.assertRaises(FileNotFoundError):
                verify_mod.verify_cohort(
                    run_ctx=ctx_missing,
                    state_file=root / "does-not-exist.json",
                    reports_dir=reports_dir,
                )


class CohortIteration14RegressionTests(unittest.TestCase):
    def test_c05_uses_put_record_shard_id_and_polls_get_records(self) -> None:
        from unittest import mock
        from conformance.cohort.runner.adapters import c05
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        kin_calls: list[tuple[str, dict[str, Any]]] = []
        ddb_calls: list[tuple[str, dict[str, Any]]] = []
        written_payload: list[bytes] = []

        class _FakeKinesis:
            def list_shards(self, **kw: Any) -> dict[str, Any]:
                kin_calls.append(("list_shards", kw))
                return {
                    "Shards": [
                        {"ShardId": "shardId-000000000000"},
                        {"ShardId": "shardId-000000000001"},
                        {"ShardId": "shardId-000000000002"},
                        {"ShardId": "shardId-000000000003"},
                    ]
                }

            def put_record(self, **kw: Any) -> dict[str, Any]:
                kin_calls.append(("put_record", kw))
                written_payload.append(kw["Data"])
                return {
                    "ShardId": "shardId-000000000002",
                    "SequenceNumber": "49658200000000000020000000000001",
                }

            def get_shard_iterator(self, **kw: Any) -> dict[str, Any]:
                kin_calls.append(("get_shard_iterator", kw))
                return {"ShardIterator": "iter-1"}

            def get_records(self, **kw: Any) -> dict[str, Any]:
                kin_calls.append(("get_records", kw))
                if kw["ShardIterator"] == "iter-1":
                    return {"Records": [], "NextShardIterator": "iter-2"}
                return {
                    "Records": [{"Data": written_payload[0], "SequenceNumber": "49658200000000000020000000000001"}],
                    "NextShardIterator": "iter-3",
                }

        class _FakeDDB:
            def put_item(self, **kw: Any) -> dict[str, Any]:
                ddb_calls.append(("put_item", kw))
                return {}

        with tempfile.TemporaryDirectory() as td:
            c05_dir = Path(td)
            (c05_dir / "pom.xml").write_text("<project/>", encoding="utf-8")
            cat = load_catalog(CATALOG_PATH_DEFAULT)
            ctx = build_run_context(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id="c05-poll-1",
                expires_epoch=int(time.time()) + 2700,
                cohort_ids="C-05",
                repo_root=REPO_ROOT_DEFAULT,
            )
            ev = GateEvidence()
            actx = AdapterContext(
                run_ctx=ctx,
                entry=cat.select(["C-05"])[0],
                checkout=ClonedCohortCheckout("C-05", c05_dir),
                proxies=BridgeProxyPool({}),
                state={},
                evidence=ev,
            )

            def _fake_make_client(service: str, bridge: str, **_: Any) -> Any:
                if service == "kinesis":
                    return _FakeKinesis()
                if service == "dynamodb":
                    return _FakeDDB()
                raise AssertionError(f"Unexpected service {service} ({bridge})")

            with (
                mock.patch.object(actx, "make_boto3_client", side_effect=_fake_make_client),
                mock.patch.object(actx, "ensure_ddb_table", return_value="cohort_orders_c05"),
                mock.patch("conformance.cohort.runner.adapters.c05.time.sleep") as sleep_mock,
            ):
                res = c05.run(actx)

        self.assertEqual(res.status, "PASS", res.error)
        self.assertEqual(res.details["shard_id"], "shardId-000000000002")
        iter_calls = [kw for op, kw in kin_calls if op == "get_shard_iterator"]
        self.assertEqual(len(iter_calls), 1)
        self.assertEqual(iter_calls[0]["ShardId"], "shardId-000000000002")
        rec_calls = [kw for op, kw in kin_calls if op == "get_records"]
        self.assertEqual([c["ShardIterator"] for c in rec_calls], ["iter-1", "iter-2"])
        sleep_mock.assert_called_once_with(0.5)
        self.assertEqual(ddb_calls[0][1]["Item"]["SK"]["S"], "shardId-000000000002")
        self.assertEqual(ev.firestore_docs[0]["expected_fields"]["SK"], "shardId-000000000002")

    def test_c06_sidecar_manifest_binds_all_interfaces_with_passthrough_override_and_checks_apply(self) -> None:
        from unittest import mock
        from conformance.cohort.runner.adapters import c06
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        captured_manifests: list[dict[str, Any]] = []

        class _OkServer(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_PUT(self) -> None:
                _ = self.rfile.read(int(self.headers.get("Content-Length") or "0"))
                self.send_response(201 if "/e2e/" in self.path else 200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

            def do_POST(self) -> None:
                _ = self.rfile.read(int(self.headers.get("Content-Length") or "0"))
                self.send_response(201)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _OkServer)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        base_url = f"http://{host}:{port}"

        def _fake_cmd_ok(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if cmd[0] == "kubectl" and "apply" in cmd:
                manifest_path = Path(cmd[cmd.index("-f") + 1])
                captured_manifests.append(json.loads(manifest_path.read_text(encoding="utf-8")))
            return subprocess.CompletedProcess(cmd, 0, "", "")

        try:
            with (
                BridgeProxyPool(
                    {
                        "secrets-config-kms": base_url,
                        "azure-cosmos-nosql": base_url,
                        "azure-blob-storage": base_url,
                        "azure-servicebus-queues": base_url,
                    },
                    token_fetcher=lambda _aud: "id-tok",
                ) as pool,
                tempfile.TemporaryDirectory() as td,
            ):
                c06_dir = Path(td)
                (c06_dir / "src").mkdir()
                cat = load_catalog(CATALOG_PATH_DEFAULT)
                ctx = build_run_context(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="c06-bind-1",
                    expires_epoch=int(time.time()) + 2700,
                    cohort_ids="C-06",
                    repo_root=REPO_ROOT_DEFAULT,
                )
                actx = AdapterContext(
                    run_ctx=ctx,
                    entry=cat.select(["C-06"])[0],
                    checkout=ClonedCohortCheckout("C-06", c06_dir),
                    proxies=pool,
                    state={"images": {"azure-cosmos-nosql": "us-central1-docker.pkg.dev/p/r/azure-cosmos-nosql:sha123"}},
                    evidence=GateEvidence(),
                    run_cmd=_fake_cmd_ok,
                )
                with mock.patch("shutil.which", side_effect=lambda name: f"/usr/bin/{name}"):
                    res = c06.run(actx)
                self.assertEqual(res.status, "PASS", res.error)
                self.assertEqual(len(captured_manifests), 1)
                sidecar = captured_manifests[0]["spec"]["initContainers"][0]
                env_map = {e["name"]: e["value"] for e in sidecar["env"]}
                self.assertEqual(env_map["BRIDGE_LISTEN_ADDR"], "0.0.0.0:8082")
                self.assertEqual(env_map["AUTH_MODE"], "WORKLOAD_PASSTHROUGH")
                self.assertEqual(env_map["BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH"], "true")

                # kubectl apply failure must raise immediately before kubectl wait
                cmds_apply_fail: list[list[str]] = []

                def _fake_cmd_apply_fail(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                    cmds_apply_fail.append(list(cmd))
                    if cmd[0] == "kubectl" and "apply" in cmd:
                        return subprocess.CompletedProcess(cmd, 1, "", "The Pod is invalid: forbidden")
                    return subprocess.CompletedProcess(cmd, 0, "", "")

                actx_fail = AdapterContext(
                    run_ctx=ctx,
                    entry=cat.select(["C-06"])[0],
                    checkout=ClonedCohortCheckout("C-06", c06_dir),
                    proxies=pool,
                    state={"images": {"azure-cosmos-nosql": "us-central1-docker.pkg.dev/p/r/azure-cosmos-nosql:sha123"}},
                    evidence=GateEvidence(),
                    run_cmd=_fake_cmd_apply_fail,
                )
                with mock.patch("shutil.which", side_effect=lambda name: f"/usr/bin/{name}"):
                    res_fail = c06.run(actx_fail)
                self.assertEqual(res_fail.status, "FAIL")
                self.assertIn("kubectl apply failed", res_fail.error)
                self.assertIn("The Pod is invalid", res_fail.error)
                self.assertFalse(any(c[0] == "kubectl" and "wait" in c for c in cmds_apply_fail))
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_proxy_preserves_head_content_length_and_sends_100_continue(self) -> None:
        import socket

        upstream_puts: list[bytes] = []

        class _HeadAndPutHandler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_HEAD(self) -> None:
                self.send_response(200)
                if self.path == "/omit-cl":
                    self.end_headers()
                    return
                self.send_header("Content-Length", "39")
                self.send_header("Content-Type", "application/octet-stream")
                self.end_headers()

            def do_PUT(self) -> None:
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(length)
                upstream_puts.append(body)
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"ok")

        srv = http.server.HTTPServer(("127.0.0.1", 0), _HeadAndPutHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            with BridgeProxyPool(
                {"aws-s3-advanced": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                local = pool.url_for("aws-s3-advanced")
                proxy_host, proxy_port = local.removeprefix("http://").rsplit(":", 1)

                # 1. HEAD preserves upstream Content-Length: 39 with 0 body bytes
                with socket.create_connection((proxy_host, int(proxy_port)), timeout=5) as sock:
                    sock.sendall(b"HEAD /obj39 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    raw_head = b""
                    while True:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        raw_head += chunk
                hdr_part, _, body_part = raw_head.partition(b"\r\n\r\n")
                self.assertIn(b"Content-Length: 39", hdr_part)
                self.assertEqual(body_part, b"")

                # 2. HEAD emits Content-Length: 0 only when upstream omits it
                conn = http.client.HTTPConnection(proxy_host, int(proxy_port), timeout=5)
                conn.request("HEAD", "/omit-cl")
                resp_omit = conn.getresponse()
                omit_body = resp_omit.read()
                self.assertEqual(resp_omit.status, 200)
                self.assertEqual(resp_omit.getheader("Content-Length"), "0")
                self.assertEqual(omit_body, b"")
                conn.close()

                # 3. PUT with Expect: 100-continue receives 100 Continue BEFORE sending body
                with socket.create_connection((proxy_host, int(proxy_port)), timeout=5) as sock:
                    sock.sendall(
                        b"PUT /upload HTTP/1.1\r\n"
                        b"Host: localhost\r\n"
                        b"Expect: 100-continue\r\n"
                        b"Content-Length: 11\r\n"
                        b"Connection: close\r\n"
                        b"\r\n"
                    )
                    interim = b""
                    while b"\r\n\r\n" not in interim:
                        chunk = sock.recv(4096)
                        self.assertTrue(chunk, "Proxy closed before sending 100 Continue")
                        interim += chunk
                    self.assertTrue(interim.startswith(b"HTTP/1.1 100 Continue\r\n\r\n"), interim)
                    sock.sendall(b"hello-world")
                    final_raw = interim[len(b"HTTP/1.1 100 Continue\r\n\r\n") :]
                    while True:
                        chunk = sock.recv(4096)
                        if not chunk:
                            break
                        final_raw += chunk
                self.assertTrue(final_raw.startswith(b"HTTP/1.1 200 "), final_raw[:80])
                self.assertEqual(upstream_puts, [b"hello-world"])
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_proxy_head_204_and_304_omit_content_length(self) -> None:
        import socket

        class _Head204304Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                return

            def do_HEAD(self) -> None:
                if self.path == "/no-content":
                    self.send_response(204)
                    self.end_headers()
                    return
                if self.path == "/no-content-with-cl":
                    self.send_response(204)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                if self.path == "/not-modified":
                    self.send_response(304)
                    self.send_header("ETag", '"v1"')
                    self.end_headers()
                    return
                if self.path == "/not-modified-with-cl":
                    self.send_response(304)
                    self.send_header("ETag", '"v1"')
                    self.send_header("Content-Length", "12")
                    self.end_headers()
                    return
                self.send_response(404)
                self.end_headers()

        srv = http.server.HTTPServer(("127.0.0.1", 0), _Head204304Handler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        host, port = srv.server_address[:2]
        try:
            with BridgeProxyPool(
                {"aws-s3-advanced": f"http://{host}:{port}"},
                token_fetcher=lambda _aud: "id-tok",
            ) as pool:
                local = pool.url_for("aws-s3-advanced")
                proxy_host, proxy_port = local.removeprefix("http://").rsplit(":", 1)

                for path, expected_status in (
                    ("/no-content", b"HTTP/1.1 204 "),
                    ("/no-content-with-cl", b"HTTP/1.1 204 "),
                    ("/not-modified", b"HTTP/1.1 304 "),
                    ("/not-modified-with-cl", b"HTTP/1.1 304 "),
                ):
                    with socket.create_connection((proxy_host, int(proxy_port)), timeout=5) as sock:
                        sock.sendall(
                            f"HEAD {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode("ascii")
                        )
                        raw = b""
                        while True:
                            chunk = sock.recv(4096)
                            if not chunk:
                                break
                            raw += chunk
                    hdr_part, _, body_part = raw.partition(b"\r\n\r\n")
                    self.assertTrue(hdr_part.startswith(expected_status), (path, hdr_part))
                    self.assertNotIn(b"content-length:", hdr_part.lower(), (path, hdr_part))
                    self.assertEqual(body_part, b"", (path, body_part))
        finally:
            srv.shutdown()
            srv.server_close()
            t.join(timeout=2)

    def test_c14_parses_json_report_and_surfaces_all_failures_without_truncation(self) -> None:
        from conformance.cohort.runner.adapters import c14
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout
        from conformance.cohort.runner.oidc import generate_ephemeral_oidc_keypair

        priv_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid="c14-fail-kid")

        def _fake_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            if "--help" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 0, "usage: run_e2e.py [--live-endpoints-json PATH] [--live-gcp-only] [--json-report PATH]", ""
                )
            if "--json-report" in cmd:
                jp = Path(cmd[cmd.index("--json-report") + 1])
                jp.write_text(
                    json.dumps(
                        {
                            "schemaVersion": "e2e.report.v1",
                            "summary": {"total": 9, "passed": 6, "failed": 3, "errored": 0},
                            "results": [
                                {"id": "E2E-T3-25", "status": "FAIL", "message": "304 change feed empty"},
                                {"id": "E2E-T3-26", "status": "PASS", "message": ""},
                                {"id": "E2E-T3-20", "status": "FAIL", "message": "404 appconfig kv missing"},
                                {"id": "E2E-T3-21", "status": "PASS", "message": ""},
                                {"id": "E2E-T3-22", "status": "PASS", "message": ""},
                                {"id": "E2E-T3-33", "status": "PASS", "message": ""},
                                {"id": "E2E-T3-14", "status": "PASS", "message": ""},
                                {"id": "E2E-T3-15", "status": "FAIL", "message": "x-ms-meta-offset missing"},
                                {"id": "E2E-T3-32", "status": "PASS", "message": ""},
                            ],
                        }
                    ),
                    encoding="utf-8",
                )
            return subprocess.CompletedProcess(cmd, 1, "Summary: total=9 passed=6 failed=3\n" + ("x" * 2000), "")

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c14-json-fail-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-14",
            repo_root=REPO_ROOT_DEFAULT,
        )
        cat = load_catalog(CATALOG_PATH_DEFAULT)
        actx = AdapterContext(
            run_ctx=ctx,
            entry=cat.select(["C-14"])[0],
            checkout=ClonedCohortCheckout("C-14", REPO_ROOT_DEFAULT),
            proxies=BridgeProxyPool({}),
            state={
                "oidc": {
                    "kid": "c14-fail-kid",
                    "issuer": "https://issuer.e2e.local",
                    "audience": "cloud-migration-bridges",
                    "jwks": jwks_doc,
                    "jwks_json": json.dumps(jwks_doc),
                    "private_key_pem": priv_pem,
                }
            },
            evidence=GateEvidence(),
            run_cmd=_fake_cmd,
        )
        with self.assertRaises(RuntimeError) as exc_ctx:
            c14._run_e2e_live_probes(actx, [])

        err_msg = str(exc_ctx.exception)
        for tid in ("E2E-T3-25", "E2E-T3-20", "E2E-T3-15"):
            self.assertIn(tid, err_msg)
        self.assertIn("304 change feed empty", err_msg)
        self.assertIn("404 appconfig kv missing", err_msg)
        self.assertIn("x-ms-meta-offset missing", err_msg)
        self.assertIn("total=9 passed=6 failed=3", err_msg)

        md = render_markdown_report(
            {
                "run_id": ctx.run_id,
                "project_id": ctx.project_id,
                "region": ctx.region,
                "image_tag": "a" * 40,
                "passed": False,
                "gate_a": {
                    "passed": False,
                    "passed_count": 0,
                    "total": 1,
                    "results": [
                        {
                            "cohort_id": "C-14",
                            "status": "FAIL",
                            "duration_seconds": 1.0,
                            "checks": [],
                            "error": err_msg,
                        }
                    ],
                },
                "gate_b": {"passed": False, "total_verified": 0},
                "gate_c": {"passed": False, "data_access_count": 0, "bridge_audit_count": 0},
            }
        )
        for tid in ("E2E-T3-25", "E2E-T3-20", "E2E-T3-15"):
            self.assertIn(tid, md)


class CohortIteration16Tests(unittest.TestCase):
    def test_verify_cohort_collects_cloud_run_failure_logs_on_gate_a_failure(self) -> None:
        import contextlib
        import io
        from unittest import mock
        from conformance.cohort.runner import verify as verify_mod
        from conformance.cohort.runner.adapters.base import GateEvidence

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            state_path = root / "state.json"
            reports_dir = root / "reports"
            state_path.write_text(
                json.dumps(
                    {
                        "run_id": "verify-ga-long-run-id-99999",
                        "image_tag": "a" * 40,
                        "service_urls": {"aws-dynamodb": "http://127.0.0.1:19999"},
                    }
                ),
                encoding="utf-8",
            )
            ctx = build_run_context(
                project_id="gcp-migration-bridges-ci",
                region="us-central1",
                run_id="verify-ga-long-run-id-99999",
                expires_epoch=int(time.time()) + 2700,
                cohort_ids="C-14",
                repo_root=REPO_ROOT_DEFAULT,
            )

            seen_gcloud_cmds: list[list[str]] = []
            sample_entries = [
                {
                    "timestamp": "2026-12-01T10:15:00Z",
                    "severity": "ERROR",
                    "resource": {
                        "labels": {
                            "service_name": "aws-dynamodb-verify-ga-long-run-id-99999",
                            "revision_name": "aws-dynamodb-00001-xyz",
                        }
                    },
                    "textPayload": "Table cohort_orders not found; bearer=ya29.LeakSecretInLog1234",
                }
            ]

            def _fake_subproc_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                seen_gcloud_cmds.append(list(cmd))
                return subprocess.CompletedProcess(cmd, 0, json.dumps(sample_entries), "")

            failed_gate_a = {
                "gate": "A",
                "status": "FAIL",
                "passed": False,
                "total": 1,
                "passed_count": 0,
                "failed_count": 1,
                "results": [
                    {
                        "cohort_id": "C-14",
                        "status": "FAIL",
                        "duration_seconds": 1.2,
                        "checks": [],
                        "error": "E2E-T3-26 failed",
                    }
                ],
            }

            with (
                mock.patch("conformance.cohort.runner.verify.BridgeProxyPool") as mock_pool,
                mock.patch(
                    "conformance.cohort.runner.verify.run_gate_a",
                    return_value=(failed_gate_a, GateEvidence()),
                ),
                mock.patch("conformance.cohort.runner.up.subprocess.run", side_effect=_fake_subproc_run),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                mock_pool.return_value.__enter__.return_value = mock.MagicMock()
                report = verify_mod.verify_cohort(
                    run_ctx=ctx,
                    state_file=state_path,
                    reports_dir=reports_dir,
                )

            self.assertFalse(report["passed"])
            self.assertEqual(len(seen_gcloud_cmds), 1)
            gcloud_cmd = seen_gcloud_cmds[0]
            self.assertIn("--limit=300", gcloud_cmd)
            self.assertIn("--order=desc", gcloud_cmd)
            self.assertIn('resource.labels.service_name:"-verify-ga-long-run-i"', " ".join(gcloud_cmd))

            log_file = reports_dir / "cloud-run-failure-logs.txt"
            self.assertTrue(log_file.is_file())
            log_text = log_file.read_text(encoding="utf-8")
            self.assertIn("Table cohort_orders not found", log_text)
            self.assertNotIn("ya29.LeakSecretInLog1234", log_text)
            self.assertIn("***REDACTED***", log_text)

            # Non-fatal when gcloud fails/missing, and NOT invoked when all gates pass
            reports_dir_ok = root / "reports-ok"
            passed_gate_a = {
                "gate": "A",
                "status": "PASS",
                "passed": True,
                "total": 1,
                "passed_count": 1,
                "failed_count": 0,
                "results": [{"cohort_id": "C-14", "status": "PASS", "duration_seconds": 1.0, "checks": ["ok"]}],
            }
            with (
                mock.patch("conformance.cohort.runner.verify.BridgeProxyPool") as mock_pool,
                mock.patch(
                    "conformance.cohort.runner.verify.run_gate_a",
                    return_value=(passed_gate_a, GateEvidence()),
                ),
                mock.patch("conformance.cohort.runner.verify.run_gate_b", return_value={"gate": "B", "status": "PASS", "passed": True, "total_verified": 1, "errors": []}),
                mock.patch("conformance.cohort.runner.verify.run_gate_c", return_value={"gate": "C", "status": "PASS", "passed": True, "data_access_count": 1, "bridge_audit_count": 1, "errors": []}),
                mock.patch("conformance.cohort.runner.verify.collect_cloud_run_failure_logs") as mock_collect_ok,
            ):
                mock_pool.return_value.__enter__.return_value = mock.MagicMock()
                ok_report = verify_mod.verify_cohort(
                    run_ctx=ctx,
                    state_file=state_path,
                    reports_dir=reports_dir_ok,
                )
            self.assertTrue(ok_report["passed"])
            mock_collect_ok.assert_not_called()
            self.assertFalse((reports_dir_ok / "cloud-run-failure-logs.txt").exists())

            # Non-fatal if collect_cloud_run_failure_logs raises unexpectedly
            reports_dir_exc = root / "reports-exc"
            with (
                mock.patch("conformance.cohort.runner.verify.BridgeProxyPool") as mock_pool,
                mock.patch(
                    "conformance.cohort.runner.verify.run_gate_a",
                    return_value=(failed_gate_a, GateEvidence()),
                ),
                mock.patch(
                    "conformance.cohort.runner.verify.collect_cloud_run_failure_logs",
                    side_effect=OSError("gcloud unavailable"),
                ),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                mock_pool.return_value.__enter__.return_value = mock.MagicMock()
                err_report = verify_mod.verify_cohort(
                    run_ctx=ctx,
                    state_file=state_path,
                    reports_dir=reports_dir_exc,
                )
            self.assertFalse(err_report["passed"])
            self.assertTrue((reports_dir_exc / f"cohort-report-{ctx.run_id}.json").is_file())

    def test_c12_bigtable_window_waits_for_dynamodb_and_cosmos_ready_after_teardown(self) -> None:
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c12-wait-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-12",
            repo_root=REPO_ROOT_DEFAULT,
        )

        events: list[tuple[str, Any]] = []
        service_urls = {
            "aws-dynamodb": "https://ddb.example.run.app",
            "azure-cosmos-nosql": "https://cosmos.example.run.app",
            "aws-s3-advanced": "https://s3.example.run.app",
        }
        expected_wait_urls = {
            "aws-dynamodb": "https://ddb.example.run.app",
            "azure-cosmos-nosql": "https://cosmos.example.run.app",
        }

        def _fake_apply(tf_vars: dict[str, Any]) -> dict[str, Any]:
            events.append(("apply", bool(tf_vars["enable_bigtable"])))
            return {"bigtable_instance_name": "bt-c12-wait-1", "service_urls": dict(service_urls)}

        def _fake_wait(urls: dict[str, str]) -> dict[str, int]:
            events.append(("wait", dict(urls)))
            return {b: 200 for b in urls}

        def _ok_workload(_: dict[str, Any]) -> dict[str, Any]:
            events.append(("workload", None))
            return {"ok": True}

        run_bigtable_window(
            run_ctx=ctx,
            active_bridges=["aws-dynamodb", "azure-cosmos-nosql", "aws-s3-advanced"],
            image_tag="a" * 40,
            image_registry=None,
            tf_apply_fn=_fake_apply,
            ready_wait_fn=_fake_wait,
            workload_fn=_ok_workload,
        )
        self.assertEqual(
            events,
            [
                ("apply", True),
                ("wait", expected_wait_urls),
                ("workload", None),
                ("apply", False),
                ("wait", expected_wait_urls),
            ],
        )

        # Also waits after bt_vars_off even when workload_fn raises
        events.clear()

        def _failing_workload(_: dict[str, Any]) -> dict[str, Any]:
            events.append(("workload_fail", None))
            raise RuntimeError("boom during bt workload")

        with self.assertRaises(RuntimeError):
            run_bigtable_window(
                run_ctx=ctx,
                active_bridges=["aws-dynamodb", "azure-cosmos-nosql"],
                image_tag="a" * 40,
                image_registry=None,
                tf_apply_fn=_fake_apply,
                ready_wait_fn=_fake_wait,
                workload_fn=_failing_workload,
            )
        self.assertEqual(
            events,
            [
                ("apply", True),
                ("wait", expected_wait_urls),
                ("workload_fail", None),
                ("apply", False),
                ("wait", expected_wait_urls),
            ],
        )

    def test_c14_re_ensures_ddb_table_after_rolling_drain_before_e2e_probes(self) -> None:
        from unittest import mock
        from conformance.cohort.runner.adapters import c14
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        tables: set[str] = set()
        timeline: list[str] = []

        class _FakeDDB:
            def describe_table(self, *, TableName: str) -> dict[str, Any]:
                timeline.append(f"describe:{TableName}")
                if TableName not in tables:
                    raise RuntimeError(f"ResourceNotFoundException: Table: {TableName} not found")
                return {"Table": {"TableName": TableName, "TableStatus": "ACTIVE"}}

            def create_table(self, *, TableName: str, **_: Any) -> dict[str, Any]:
                timeline.append(f"create:{TableName}")
                tables.add(TableName)
                return {"TableDescription": {"TableName": TableName}}

            def put_item(self, *, TableName: str, **_: Any) -> dict[str, Any]:
                timeline.append(f"put_item:{TableName}")
                if TableName not in tables:
                    raise RuntimeError(f"ResourceNotFoundException: Table: {TableName} not found")
                return {}

        fake_ddb = _FakeDDB()
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c14-ddb-order-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-14",
            repo_root=REPO_ROOT_DEFAULT,
        )
        cat = load_catalog(CATALOG_PATH_DEFAULT)
        actx = AdapterContext(
            run_ctx=ctx,
            entry=cat.select(["C-14"])[0],
            checkout=ClonedCohortCheckout("C-14", REPO_ROOT_DEFAULT),
            proxies=BridgeProxyPool({}),
            state={},
            evidence=GateEvidence(),
        )
        expected_table = actx.ddb_table()

        def _fake_drain(_ctx: AdapterContext, _tag: str) -> dict[str, Any]:
            timeline.append("rolling_drain")
            # Simulate aws-dynamodb scaling to zero / losing in-memory catalog during ~30s drain
            tables.clear()
            return {"service": "aws-sqs-sns", "messages_sent_during_rollout": 3}

        def _fake_e2e(_ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
            timeline.append(f"e2e_probes:table_exists={expected_table in tables}")
            self.assertIn(expected_table, tables)
            checks.append("run_e2e_tier3_tier4_live_gcp_only")
            return {"mode": "live-gcp-only", "tiers": ["3", "4"]}

        with (
            mock.patch.object(actx, "make_boto3_client", return_value=fake_ddb),
            mock.patch.object(actx, "audit_headers", return_value={}),
            mock.patch("conformance.cohort.runner.adapters.c14._rolling_drain_check", side_effect=_fake_drain),
            mock.patch("conformance.cohort.runner.adapters.c14._run_e2e_live_probes", side_effect=_fake_e2e),
        ):
            checks: list[str] = []
            c14._execute(actx, checks)

        self.assertEqual(
            timeline,
            [
                f"describe:{expected_table}",
                f"create:{expected_table}",
                "rolling_drain",
                f"describe:{expected_table}",
                f"create:{expected_table}",
                "e2e_probes:table_exists=True",
                f"put_item:{expected_table}",
            ],
        )

    def test_c13_rclone_azcopy_terraform_duckdb_uses_container_sas_and_records_both_bridges(self) -> None:
        import base64
        import sys
        import types
        import urllib.parse
        from unittest import mock
        from conformance.cohort.runner.adapters import c13
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence, HttpReply
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        cat = load_catalog(CATALOG_PATH_DEFAULT)
        entry = cat.select(["C-13"])[0]
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c13-iter19-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-13",
            repo_root=REPO_ROOT_DEFAULT,
        )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            primary_dir = root / "rclone"
            primary_dir.mkdir(parents=True, exist_ok=True)
            (primary_dir / "rclone.go").write_text("package main\n", encoding="utf-8")
            companion_dirs: dict[str, Path] = {}
            for idx, comp in enumerate(entry.companions):
                cdir = root / f"comp-{idx}"
                cdir.mkdir(parents=True, exist_ok=True)
                (cdir / "README.md").write_text("ok\n", encoding="utf-8")
                companion_dirs[comp.repository] = cdir

            ev = GateEvidence()
            proxies = BridgeProxyPool({})
            proxies._local_urls = {
                "aws-s3-advanced": "http://127.0.0.1:19001",
                "azure-blob-storage": "http://127.0.0.1:19002",
                "aws-dynamodb": "http://127.0.0.1:19003",
            }
            actx = AdapterContext(
                run_ctx=ctx,
                entry=entry,
                checkout=ClonedCohortCheckout("C-13", primary_dir, companion_dirs),
                proxies=proxies,
                state={"terraform_outputs": {"gcs_bucket_name": "gcp-migration-bridges-ci-cohort-c13-iter19-1"}},
                evidence=ev,
            )

            del_key_b64 = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
            udk_xml = (
                '<?xml version="1.0" encoding="utf-8"?>'
                "<UserDelegationKey>"
                "<SignedOid>11111111-1111-1111-1111-111111111111</SignedOid>"
                "<SignedTid>22222222-2222-2222-2222-222222222222</SignedTid>"
                "<SignedStart>2026-12-01T11:00:00Z</SignedStart>"
                "<SignedExpiry>2026-12-01T14:00:00Z</SignedExpiry>"
                "<SignedService>b</SignedService>"
                "<SignedVersion>2024-11-04</SignedVersion>"
                f"<Value>{del_key_b64}</Value>"
                "</UserDelegationKey>"
            ).encode("utf-8")

            def _fake_http(bridge: str, method: str, path: str = "/", **_: Any) -> HttpReply:
                if bridge == "azure-blob-storage" and method == "POST" and "comp=userdelegationkey" in path:
                    return HttpReply(status=200, headers={"content-type": "application/xml"}, body=udk_xml)
                raise AssertionError(f"Unexpected http_request: {bridge} {method} {path}")

            cmd_records: list[tuple[list[str], Path | None, dict[str, str]]] = []
            uploaded_azcopy_blobs: dict[str, bytes] = {}

            def _fake_run_cmd(
                cmd: list[str],
                *,
                cwd: Path | None = None,
                env: dict[str, str] | None = None,
                timeout: float = 180.0,
            ) -> subprocess.CompletedProcess[str]:
                _ = timeout
                eff_env = dict(env or {})
                cmd_records.append((list(cmd), cwd, eff_env))
                exe = Path(cmd[0]).name
                if exe == "azcopy" and len(cmd) >= 4 and cmd[1] == "copy":
                    src, dst = cmd[2], cmd[3]
                    if not src.startswith("http") and dst.startswith("http"):
                        uploaded_azcopy_blobs[dst] = Path(src).read_bytes()
                    elif src.startswith("http") and not dst.startswith("http"):
                        Path(dst).write_bytes(uploaded_azcopy_blobs[src])
                return subprocess.CompletedProcess(cmd, 0, "ok", "")

            duck_sqls: list[str] = []

            class _FakeDuckResult:
                def fetchone(self) -> tuple[int, int]:
                    return (1000, 500500)

            class _FakeDuckConn:
                def execute(self, sql: str) -> _FakeDuckResult:
                    duck_sqls.append(sql)
                    return _FakeDuckResult()

                def close(self) -> None:
                    return None

            fake_duckdb = types.ModuleType("duckdb")
            fake_duckdb.connect = lambda *_a, **_kw: _FakeDuckConn()  # type: ignore[attr-defined]

            def _fake_which(name: str) -> str | None:
                if name in ("rclone", "azcopy", "terraform"):
                    return f"/usr/local/bin/{name}"
                return None

            with (
                mock.patch.object(actx, "verify_upstream_checkout", wraps=actx.verify_upstream_checkout) as spy_verify,
                mock.patch.object(actx, "make_boto3_client", return_value=mock.MagicMock()),
                mock.patch.object(actx, "ensure_ddb_table", return_value="ok"),
                mock.patch.object(actx, "assume_sts_credentials", return_value=("ASIAKEY", "SECRETKEY", "SESS")),
                mock.patch.object(actx, "http_request", side_effect=_fake_http),
                mock.patch.object(actx, "run_cmd", side_effect=_fake_run_cmd),
                mock.patch("conformance.cohort.runner.adapters.c13.shutil.which", side_effect=_fake_which),
                mock.patch.dict(sys.modules, {"duckdb": fake_duckdb}),
            ):
                res = c13.run(actx)

        self.assertEqual(res.status, "PASS", res.error)
        self.assertGreaterEqual(spy_verify.call_count, 2)  # run_adapter + c13._execute
        self.assertEqual(
            res.checks,
            [
                "pinned_checkout_verified",
                "rclone_azcopy_duckdb_pins_present",
                "rclone_s3_azblob_sync_and_check",
                "azcopy_blob_roundtrip",
                "terraform_s3_ddb_state_locking",
                "duckdb_parquet_s3_roundtrip",
            ],
        )

        az_container = "gcp-migration-bridges-ci-cohort-c13-iter19-1"
        rclone_calls = [(c, e) for c, _, e in cmd_records if Path(c[0]).name == "rclone"]
        self.assertEqual([c[1] for c, _ in rclone_calls], ["copy", "sync", "check"])
        for cmd, env in rclone_calls:
            sas_url = env.get("RCLONE_CONFIG_AZBRIDGE_SAS_URL", "")
            self.assertTrue(
                sas_url.startswith(f"http://127.0.0.1:19002/e2e/{az_container}?"),
                f"Unexpected RCLONE_CONFIG_AZBRIDGE_SAS_URL: {sas_url!r}",
            )
            qparams = urllib.parse.parse_qs(urllib.parse.urlparse(sas_url).query)
            self.assertEqual(qparams.get("sr"), ["c"])
            self.assertIn("sig", qparams)
            if cmd[1] in ("sync", "check"):
                s3_remote, az_remote = cmd[2], cmd[3]
                self.assertTrue(s3_remote.startswith(f"S3BRIDGE:{az_container}/cohort/c13-iter19-1/rclone-"))
                self.assertTrue(az_remote.startswith(f"AZBRIDGE:{az_container}/cohort/c13-iter19-1/rclone-az-"))
                self.assertFalse(az_remote.startswith("AZBRIDGE:cohort/"))

        azcopy_calls = [(c, e) for c, _, e in cmd_records if Path(c[0]).name == "azcopy"]
        self.assertEqual(len(azcopy_calls), 2)
        up_cmd, up_env = azcopy_calls[0]
        dl_cmd, _ = azcopy_calls[1]
        self.assertEqual(up_cmd[1], "copy")
        self.assertIn("--from-to=LocalBlob", up_cmd)
        self.assertIn("--put-md5", up_cmd)
        self.assertIn("--check-length=true", up_cmd)
        self.assertEqual(dl_cmd[1], "copy")
        self.assertIn("--from-to=BlobLocal", dl_cmd)
        self.assertIn("--check-md5=FailIfDifferent", dl_cmd)
        azcopy_url = up_cmd[3]
        self.assertEqual(dl_cmd[2], azcopy_url)
        self.assertTrue(
            azcopy_url.startswith(f"http://127.0.0.1:19002/e2e/{az_container}/cohort/c13-iter19-1/azcopy-"),
            f"Unexpected azcopy URL: {azcopy_url!r}",
        )
        self.assertIn("sig=", azcopy_url)
        self.assertIn("AZCOPY_LOG_LOCATION", up_env)
        self.assertIn("AZCOPY_JOB_PLAN_LOCATION", up_env)
        self.assertEqual(up_env.get("NO_PROXY"), "127.0.0.1,localhost")
        self.assertEqual(up_env.get("HTTP_PROXY"), "")
        self.assertEqual(up_env.get("HTTPS_PROXY"), "")

        self.assertTrue(any("INSTALL httpfs; LOAD httpfs;" in s for s in duck_sqls))
        self.assertEqual(len(ev.gcs_objects), 3)
        self.assertEqual(
            [o["bridge"] for o in ev.gcs_objects],
            ["aws-s3-advanced", "azure-blob-storage", "azure-blob-storage"],
        )
        self.assertIn("/rclone-", ev.gcs_objects[0]["object_name"])
        self.assertIn("/rclone-az-", ev.gcs_objects[1]["object_name"])
        self.assertIn("/azcopy-", ev.gcs_objects[2]["object_name"])
        self.assertTrue(all(len(o["expected_sha256"]) == 64 and o["expected_size"] > 0 for o in ev.gcs_objects))

    def test_c13_missing_udk_sas_fails_without_sharedkey_fallback_and_azcopy_edges(self) -> None:
        import base64
        import urllib.parse
        from unittest import mock
        from conformance.cohort.runner.adapters import c13
        from conformance.cohort.runner.adapters.base import AdapterContext, GateEvidence, HttpReply
        from conformance.cohort.runner.catalog import ClonedCohortCheckout

        cat = load_catalog(CATALOG_PATH_DEFAULT)
        entry = cat.select(["C-13"])[0]
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c13-edge-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-13",
            repo_root=REPO_ROOT_DEFAULT,
        )

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            primary_dir = root / "rclone"
            primary_dir.mkdir(parents=True, exist_ok=True)
            (primary_dir / "rclone.go").write_text("package main\n", encoding="utf-8")
            companion_dirs = {}
            for idx, comp in enumerate(entry.companions):
                cdir = root / f"comp-{idx}"
                cdir.mkdir(parents=True, exist_ok=True)
                (cdir / "README.md").write_text("ok\n", encoding="utf-8")
                companion_dirs[comp.repository] = cdir

            proxies = BridgeProxyPool({})
            proxies._local_urls = {
                "aws-s3-advanced": "http://127.0.0.1:19001",
                "azure-blob-storage": "http://127.0.0.1:19002",
                "aws-dynamodb": "http://127.0.0.1:19003",
            }
            actx = AdapterContext(
                run_ctx=ctx,
                entry=entry,
                checkout=ClonedCohortCheckout("C-13", primary_dir, companion_dirs),
                proxies=proxies,
                state={"terraform_outputs": {"gcs_bucket_name": "bucket-c13-edge"}},
                evidence=GateEvidence(),
            )

            # 1. Missing OIDC User-Delegation SAS (udk_qs is None) must fail immediately without SharedKey fallback.
            with (
                mock.patch.object(actx, "make_boto3_client", return_value=mock.MagicMock()),
                mock.patch.object(actx, "ensure_ddb_table", return_value="ok"),
                mock.patch.object(actx, "assume_sts_credentials", return_value=None),
                mock.patch.object(
                    actx,
                    "http_request",
                    return_value=HttpReply(status=401, headers={}, body=b"no-oidc"),
                ),
                mock.patch.object(
                    actx,
                    "run_cmd",
                    side_effect=AssertionError("rclone/azcopy must not run when udk_qs is missing"),
                ),
                mock.patch(
                    "conformance.cohort.runner.adapters.c13.shutil.which",
                    return_value="/usr/local/bin/rclone",
                ),
            ):
                res_no_udk = c13.run(actx)
            self.assertEqual(res_no_udk.status, "FAIL")
            self.assertIn("udk_qs missing", res_no_udk.error)
            self.assertFalse(hasattr(c13, "_mint_azblob_service_sas_fallback"))

            del_key_b64 = base64.b64encode(b"0123456789abcdef0123456789abcdef").decode("ascii")
            udk_xml = (
                '<?xml version="1.0" encoding="utf-8"?>'
                "<UserDelegationKey>"
                "<SignedOid>11111111-1111-1111-1111-111111111111</SignedOid>"
                "<SignedTid>22222222-2222-2222-2222-222222222222</SignedTid>"
                "<SignedStart>2026-12-01T11:00:00Z</SignedStart>"
                "<SignedExpiry>2026-12-01T14:00:00Z</SignedExpiry>"
                "<SignedService>b</SignedService>"
                "<SignedVersion>2024-11-04</SignedVersion>"
                f"<Value>{del_key_b64}</Value>"
                "</UserDelegationKey>"
            ).encode("utf-8")
            udk_reply = HttpReply(status=200, headers={"content-type": "application/xml"}, body=udk_xml)

            # 2. Missing azcopy binary fails closed cleanly even when UDK SAS succeeds.
            with (
                mock.patch.object(actx, "make_boto3_client", return_value=mock.MagicMock()),
                mock.patch.object(actx, "ensure_ddb_table", return_value="ok"),
                mock.patch.object(actx, "assume_sts_credentials", return_value=None),
                mock.patch.object(actx, "http_request", return_value=udk_reply),
                mock.patch.object(
                    actx,
                    "run_cmd",
                    return_value=subprocess.CompletedProcess(["rclone"], 0, "", ""),
                ),
                mock.patch(
                    "conformance.cohort.runner.adapters.c13.shutil.which",
                    side_effect=lambda name: "/usr/local/bin/rclone" if name == "rclone" else None,
                ),
            ):
                res_missing = c13.run(actx)
            self.assertEqual(res_missing.status, "FAIL")
            self.assertIn("azcopy", res_missing.error)

            # 3. Valid UDK SAS uses RCLONE_CONFIG_AZBRIDGE_SAS_URL and fails if downloaded azcopy payload bytes differ.
            seen_cmds: list[tuple[list[str], dict[str, str]]] = []

            def _corrupt_azcopy_run(
                cmd: list[str],
                *,
                cwd: Path | None = None,
                env: dict[str, str] | None = None,
                timeout: float = 180.0,
            ) -> subprocess.CompletedProcess[str]:
                _ = cwd, timeout
                seen_cmds.append((list(cmd), dict(env or {})))
                if Path(cmd[0]).name == "azcopy" and cmd[2].startswith("http"):
                    Path(cmd[3]).write_bytes(b"corrupted-payload")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                mock.patch.object(actx, "make_boto3_client", return_value=mock.MagicMock()),
                mock.patch.object(actx, "ensure_ddb_table", return_value="ok"),
                mock.patch.object(actx, "assume_sts_credentials", return_value=None),
                mock.patch.object(actx, "http_request", return_value=udk_reply),
                mock.patch.object(actx, "run_cmd", side_effect=_corrupt_azcopy_run),
                mock.patch(
                    "conformance.cohort.runner.adapters.c13.shutil.which",
                    side_effect=lambda name: f"/usr/local/bin/{name}" if name in ("rclone", "azcopy") else None,
                ),
            ):
                res_corrupt = c13.run(actx)

            self.assertEqual(res_corrupt.status, "FAIL")
            self.assertIn("mismatch", res_corrupt.error)
            rclone_sync_cmd, rclone_sync_env = seen_cmds[1]
            self.assertIn("RCLONE_CONFIG_AZBRIDGE_SAS_URL", rclone_sync_env)
            self.assertNotIn("RCLONE_CONFIG_AZBRIDGE_KEY", rclone_sync_env)
            self.assertTrue(rclone_sync_cmd[3].startswith("AZBRIDGE:bucket-c13-edge/cohort/c13-edge-1/rclone-az-"))
            azcopy_up_cmd = seen_cmds[3][0]
            azcopy_dl_cmd = seen_cmds[4][0]
            self.assertIn("--from-to=LocalBlob", azcopy_up_cmd)
            self.assertIn("--from-to=BlobLocal", azcopy_dl_cmd)
            parsed_sas = urllib.parse.parse_qs(urllib.parse.urlparse(azcopy_up_cmd[3]).query)
            self.assertEqual(parsed_sas.get("sr"), ["c"])
            self.assertEqual(parsed_sas.get("sp"), ["racwdl"])
            self.assertIn("skoid", parsed_sas)
            self.assertIn("sig", parsed_sas)


class Iteration22ResilienceTests(unittest.TestCase):
    ATTEMPT11_WIF_504 = (
        'Error: error loading state: Failed to open state file at '
        'gs://gcp-migration-bridges-ci-tfstate/layer3-train/gh-46659802545-1/default.tfstate: '
        'Get "https://storage.googleapis.com/gcp-migration-bridges-ci-tfstate/layer3-train/'
        'gh-46659802545-1/default.tfstate": oauth2/google: unable to generate access token: '
        'Post "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/'
        'ci-train-runner@gcp-migration-bridges-ci.iam.gserviceaccount.com:generateAccessToken": '
        'oauth2/google/externalaccount: status code 504: upstream request timeout'
    )

    def test_wait_for_eventarc_bus_ready_retries_404_and_fails_on_403_or_timeout(self) -> None:
        import contextlib
        import io
        import urllib.error
        from unittest import mock

        # 1. Retries 404 -> 503 -> 200
        responses = iter([(404, "bus not found"), (503, "backend unavailable"), (200, "")])
        sleeps: list[float] = []
        status = wait_for_eventarc_bus_ready(
            "gcp-migration-bridges-ci",
            "us-central1",
            "cohort-run1-bus",
            timeout_seconds=30.0,
            poll_interval=5.0,
            probe_fn=lambda: next(responses),
            sleep_fn=sleeps.append,
        )
        self.assertEqual(status, 200)
        self.assertEqual(sleeps, [5.0, 5.0])

        # 2. Fails immediately on 403 (non-transient) without sleeping
        sleeps.clear()
        calls = 0

        def _forbidden_probe() -> tuple[int, str]:
            nonlocal calls
            calls += 1
            return 403, "PERMISSION_DENIED"

        with self.assertRaises(RuntimeError) as exc_403:
            wait_for_eventarc_bus_ready(
                "gcp-migration-bridges-ci",
                "us-central1",
                "cohort-run1-bus",
                timeout_seconds=30.0,
                poll_interval=5.0,
                probe_fn=_forbidden_probe,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(calls, 1)
        self.assertEqual(sleeps, [])
        self.assertIn("non-transient status=403", str(exc_403.exception))

        # 3. Fails cleanly on timeout when 404 persists
        sleeps.clear()
        with self.assertRaises(RuntimeError) as exc_to:
            wait_for_eventarc_bus_ready(
                "gcp-migration-bridges-ci",
                "us-central1",
                "cohort-run1-bus",
                timeout_seconds=10.0,
                poll_interval=5.0,
                probe_fn=lambda: (404, "not propagated"),
                sleep_fn=sleeps.append,
            )
        self.assertEqual(sleeps, [5.0, 5.0])
        self.assertIn("Timed out after 10.0s", str(exc_to.exception))
        self.assertIn("last_status=404", str(exc_to.exception))

        # 4. Default probe posts exact Eventarc :publish CloudEvent JSON without logging bearer token
        seen_reqs: list[tuple[str, dict[str, str], dict[str, Any]]] = []
        fake_secret_tok = "ya29.fakeEventarcProbeTokenXYZ"
        attempt_counter = 0

        class _FakeResp:
            status = 200

            def __enter__(self) -> "_FakeResp":
                return self

            def __exit__(self, *_: object) -> None:
                return None

        def _fake_urlopen(req: Any, timeout: float = 0, context: Any = None) -> _FakeResp:
            nonlocal attempt_counter
            _ = timeout, context
            attempt_counter += 1
            hdrs = {k.lower(): v for k, v in req.header_items()}
            body = json.loads(req.data.decode("utf-8"))
            seen_reqs.append((req.full_url, hdrs, body))
            if attempt_counter == 1:
                raise urllib.error.HTTPError(
                    req.full_url,
                    404,
                    "Not Found",
                    hdrs={},  # type: ignore[arg-type]
                    fp=io.BytesIO(b'{"error":{"message":"Bus not found"}}'),
                )
            return _FakeResp()

        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with (
            mock.patch(
                "conformance.cohort.runner.up._fetch_gcp_access_token",
                return_value=fake_secret_tok,
            ),
            mock.patch("conformance.cohort.runner.up.urllib.request.urlopen", side_effect=_fake_urlopen),
            contextlib.redirect_stdout(out_buf),
            contextlib.redirect_stderr(err_buf),
        ):
            sleeps.clear()
            res = wait_for_eventarc_bus_ready(
                "gcp-migration-bridges-ci",
                "us-central1",
                "cohort-gh-1-bus",
                timeout_seconds=30.0,
                poll_interval=2.0,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(res, 200)
        self.assertEqual(sleeps, [2.0])
        self.assertEqual(len(seen_reqs), 2)
        url, hdrs, outer_body = seen_reqs[0]
        self.assertEqual(
            url,
            "https://eventarcpublishing.googleapis.com/v1/projects/gcp-migration-bridges-ci"
            "/locations/us-central1/messageBuses/cohort-gh-1-bus:publish",
        )
        self.assertEqual(hdrs.get("authorization"), f"Bearer {fake_secret_tok}")
        self.assertEqual(hdrs.get("content-type"), "application/json")
        ce = json.loads(outer_body["jsonMessage"])
        self.assertEqual(ce["specversion"], "1.0")
        self.assertEqual(ce["source"], "bridge.readiness")
        self.assertEqual(ce["type"], "bridge.readiness.ping")
        self.assertNotIn(fake_secret_tok, out_buf.getvalue())
        self.assertNotIn(fake_secret_tok, err_buf.getvalue())

    def test_provision_cohort_invokes_eventarc_readiness_only_when_bus_and_bridge_present(self) -> None:
        from unittest import mock

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="eb-ready-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-01",
            repo_root=REPO_ROOT_DEFAULT,
        )

        # Case 1: aws-eventbridge + eventarc_message_bus_id present -> calls wait_for_eventarc_bus_ready
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "state1.json"
            with (
                mock.patch("conformance.cohort.runner.up.terraform_init"),
                mock.patch(
                    "conformance.cohort.runner.up.terraform_apply",
                    return_value={
                        "service_urls": {"aws-eventbridge": "https://eb.example.run.app"},
                        "eventarc_message_bus_id": "cohort-eb-ready-1-bus",
                    },
                ),
                mock.patch(
                    "conformance.cohort.runner.up.wait_for_services_ready",
                    return_value={"aws-eventbridge": 200},
                ),
                mock.patch(
                    "conformance.cohort.runner.up.wait_for_eventarc_bus_ready",
                    return_value=200,
                ) as mock_eb_wait,
            ):
                provision_cohort(
                    ctx=ctx,
                    image_tag="a" * 40,
                    skip_build=True,
                    skip_ready_wait=False,
                    state_file=state_path,
                )
            mock_eb_wait.assert_called_once_with(
                "gcp-migration-bridges-ci",
                "us-central1",
                "cohort-eb-ready-1-bus",
            )

        # Case 2: aws-eventbridge absent -> skipped
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "state2.json"
            with (
                mock.patch("conformance.cohort.runner.up.terraform_init"),
                mock.patch(
                    "conformance.cohort.runner.up.terraform_apply",
                    return_value={
                        "service_urls": {"aws-dynamodb": "https://ddb.example.run.app"},
                        "eventarc_message_bus_id": "cohort-eb-ready-1-bus",
                    },
                ),
                mock.patch(
                    "conformance.cohort.runner.up.wait_for_services_ready",
                    return_value={"aws-dynamodb": 200},
                ),
                mock.patch("conformance.cohort.runner.up.wait_for_eventarc_bus_ready") as mock_eb_wait,
            ):
                provision_cohort(
                    ctx=ctx,
                    image_tag="a" * 40,
                    skip_build=True,
                    skip_ready_wait=False,
                    state_file=state_path,
                )
            mock_eb_wait.assert_not_called()

        # Case 3: eventarc_message_bus_id absent -> skipped
        with tempfile.TemporaryDirectory() as td:
            state_path = Path(td) / "state3.json"
            with (
                mock.patch("conformance.cohort.runner.up.terraform_init"),
                mock.patch(
                    "conformance.cohort.runner.up.terraform_apply",
                    return_value={
                        "service_urls": {"aws-eventbridge": "https://eb.example.run.app"},
                    },
                ),
                mock.patch(
                    "conformance.cohort.runner.up.wait_for_services_ready",
                    return_value={"aws-eventbridge": 200},
                ),
                mock.patch("conformance.cohort.runner.up.wait_for_eventarc_bus_ready") as mock_eb_wait,
            ):
                provision_cohort(
                    ctx=ctx,
                    image_tag="a" * 40,
                    skip_build=True,
                    skip_ready_wait=False,
                    state_file=state_path,
                )
            mock_eb_wait.assert_not_called()

    def test_is_transient_terraform_error_and_up_retries(self) -> None:
        import contextlib
        import io
        from unittest import mock

        self.assertTrue(is_transient_terraform_error(self.ATTEMPT11_WIF_504))
        self.assertTrue(
            is_transient_terraform_error(
                "Error: Error acquiring the state lock: PreconditionFailed"
            )
        )
        self.assertTrue(
            is_transient_terraform_error(
                'Post "https://sts.googleapis.com/v1/token": status code 503 unavailable'
            )
        )
        self.assertTrue(
            is_transient_terraform_error(
                'Get "https://storage.googleapis.com/bucket/o": 429 rateLimitExceeded'
            )
        )
        self.assertFalse(is_transient_terraform_error(""))
        self.assertFalse(
            is_transient_terraform_error(
                "Error: googleapi: Error 403: Permission denied, PERMISSION_DENIED"
            )
        )
        self.assertFalse(
            is_transient_terraform_error("Error: Error waiting to create Service azure-eventgrid")
        )
        self.assertFalse(
            is_transient_terraform_error("Error: container failed startup probe")
        )
        self.assertFalse(is_transient_terraform_error("Error: Unsupported argument"))

        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="wif-retry-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-12",
            repo_root=REPO_ROOT_DEFAULT,
        )

        # terraform_apply retries Attempt 11 WIF 504 twice, succeeds on 3rd attempt, never collects CR logs
        apply_attempts = 0
        output_attempts = 0
        sleeps: list[float] = []

        def _transient_apply_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            nonlocal apply_attempts, output_attempts
            _ = kwargs
            if cmd[0] == "terraform" and "apply" in cmd:
                apply_attempts += 1
                if apply_attempts <= 2:
                    return subprocess.CompletedProcess(cmd, 1, "", self.ATTEMPT11_WIF_504)
                return subprocess.CompletedProcess(cmd, 0, "Apply complete!", "")
            if cmd[0] == "terraform" and "output" in cmd:
                output_attempts += 1
                if output_attempts == 1:
                    return subprocess.CompletedProcess(cmd, 1, "", self.ATTEMPT11_WIF_504)
                return subprocess.CompletedProcess(
                    cmd, 0, json.dumps({"service_urls": {"value": {"aws-dynamodb": "https://d.run.app"}}}), ""
                )
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with (
            mock.patch("conformance.cohort.runner.up.collect_cloud_run_failure_logs") as mock_logs,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            outs = terraform_apply(
                ctx=ctx,
                tf_vars={"project_id": ctx.project_id},
                run_cmd=_transient_apply_cmd,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(outs["service_urls"], {"aws-dynamodb": "https://d.run.app"})
        self.assertEqual(apply_attempts, 3)
        self.assertEqual(output_attempts, 2)
        self.assertEqual(sleeps, [5.0, 10.0, 5.0])
        mock_logs.assert_not_called()

        # Non-transient PERMISSION_DENIED fails fast (1 attempt, 0 sleeps, collects CR logs once)
        fail_attempts = 0
        sleeps.clear()

        def _perm_denied_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            nonlocal fail_attempts
            _ = kwargs
            if cmd[0] == "terraform" and "apply" in cmd:
                fail_attempts += 1
                return subprocess.CompletedProcess(
                    cmd, 1, "", "Error: googleapi: Error 403: PERMISSION_DENIED"
                )
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with (
            mock.patch("conformance.cohort.runner.up.collect_cloud_run_failure_logs") as mock_logs,
            self.assertRaises(RuntimeError),
        ):
            terraform_apply(
                ctx=ctx,
                tf_vars={"project_id": ctx.project_id},
                run_cmd=_perm_denied_cmd,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(fail_attempts, 1)
        self.assertEqual(sleeps, [])
        mock_logs.assert_called_once()

        # Exhausted transient retries collect CR logs once on final failure
        exhaust_attempts = 0
        sleeps.clear()

        def _always_wif_504(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            nonlocal exhaust_attempts
            _ = kwargs
            if cmd[0] == "terraform" and "apply" in cmd:
                exhaust_attempts += 1
                return subprocess.CompletedProcess(cmd, 1, "", self.ATTEMPT11_WIF_504)
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with (
            mock.patch("conformance.cohort.runner.up.collect_cloud_run_failure_logs") as mock_logs,
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(RuntimeError),
        ):
            terraform_apply(
                ctx=ctx,
                tf_vars={"project_id": ctx.project_id},
                run_cmd=_always_wif_504,
                sleep_fn=sleeps.append,
            )
        self.assertEqual(exhaust_attempts, 4)
        self.assertEqual(sleeps, list(DEFAULT_TF_TRANSIENT_BACKOFFS))
        mock_logs.assert_called_once()

        # terraform_init retries transient WIF 504
        init_attempts = 0
        sleeps.clear()

        def _init_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            nonlocal init_attempts
            _ = cmd, kwargs
            init_attempts += 1
            if init_attempts <= 2:
                return subprocess.CompletedProcess(cmd, 1, "", self.ATTEMPT11_WIF_504)
            return subprocess.CompletedProcess(cmd, 0, "Initialized!", "")

        with contextlib.redirect_stderr(io.StringIO()):
            terraform_init(ctx=ctx, run_cmd=_init_cmd, sleep_fn=sleeps.append)
        self.assertEqual(init_attempts, 3)
        self.assertEqual(sleeps, [5.0, 10.0])

    def test_c12_bigtable_finally_retries_transient_wif_504_and_fails_fast_on_non_transient(self) -> None:
        ctx = build_run_context(
            project_id="gcp-migration-bridges-ci",
            region="us-central1",
            run_id="c12-wif-1",
            expires_epoch=int(time.time()) + 2700,
            cohort_ids="C-12",
            repo_root=REPO_ROOT_DEFAULT,
        )

        # Case 1: Injected tf_apply_fn fails twice on bt_vars_off with WIF 504, succeeds on 3rd attempt
        off_attempts = 0
        waited: list[dict[str, str]] = []
        sleeps: list[float] = []

        def _transient_apply(tf_vars: dict[str, Any]) -> dict[str, Any]:
            nonlocal off_attempts
            if not tf_vars["enable_bigtable"]:
                off_attempts += 1
                if off_attempts <= 2:
                    raise RuntimeError(f"terraform apply failed: {self.ATTEMPT11_WIF_504}")
            return {
                "bigtable_instance_name": "bt-c12-wif-1",
                "service_urls": {"aws-dynamodb": "https://ddb.example.run.app"},
            }

        res = run_bigtable_window(
            run_ctx=ctx,
            active_bridges=["aws-dynamodb", "azure-cosmos-nosql"],
            image_tag="a" * 40,
            image_registry=None,
            tf_apply_fn=_transient_apply,
            ready_wait_fn=lambda urls: (waited.append(dict(urls)), {b: 200 for b in urls})[1],
            workload_fn=lambda _: {"ok": True},
            sleep_fn=sleeps.append,
        )
        self.assertEqual(res["workload"], {"ok": True})
        self.assertEqual(off_attempts, 3)
        self.assertEqual(sleeps, [5.0, 10.0])
        self.assertEqual(len(waited), 2)

        # Case 2: Non-transient error in finally fails fast on attempt 1 with 0 sleeps
        off_attempts = 0
        sleeps.clear()

        def _non_transient_apply(tf_vars: dict[str, Any]) -> dict[str, Any]:
            nonlocal off_attempts
            if not tf_vars["enable_bigtable"]:
                off_attempts += 1
                raise RuntimeError("terraform apply failed: Error: 403 PERMISSION_DENIED")
            return {"bigtable_instance_name": "bt-c12-wif-1", "service_urls": {}}

        with self.assertRaises(RuntimeError) as exc_bt:
            run_bigtable_window(
                run_ctx=ctx,
                active_bridges=["aws-dynamodb", "azure-cosmos-nosql"],
                image_tag="a" * 40,
                image_registry=None,
                tf_apply_fn=_non_transient_apply,
                ready_wait_fn=lambda urls: {b: 200 for b in urls},
                workload_fn=lambda _: {"ok": True},
                sleep_fn=sleeps.append,
            )
        self.assertEqual(off_attempts, 1)
        self.assertEqual(sleeps, [])
        self.assertIn("CRITICAL: Bigtable teardown (enable_bigtable=false) failed in finally", str(exc_bt.exception))

        # Case 3: When tf_apply_fn is None (real terraform_apply path), no 4x4 stacking (max 4 attempts)
        import contextlib
        import io
        from unittest import mock

        real_apply_calls = 0
        sleeps.clear()

        def _fake_real_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
            nonlocal real_apply_calls
            _ = kwargs
            if cmd[0] == "terraform" and "apply" in cmd:
                real_apply_calls += 1
                if real_apply_calls == 1:
                    return subprocess.CompletedProcess(cmd, 0, "Apply on", "")
                return subprocess.CompletedProcess(cmd, 1, "", self.ATTEMPT11_WIF_504)
            if cmd[0] == "terraform" and "output" in cmd:
                return subprocess.CompletedProcess(
                    cmd, 0, json.dumps({"bigtable_instance_name": {"value": "bt-1"}, "service_urls": {"value": {}}}), ""
                )
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with (
            mock.patch("conformance.cohort.runner.up.collect_cloud_run_failure_logs"),
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(RuntimeError),
        ):
            run_bigtable_window(
                run_ctx=ctx,
                active_bridges=["aws-dynamodb", "azure-cosmos-nosql"],
                image_tag="a" * 40,
                image_registry=None,
                ready_wait_fn=lambda urls: {b: 200 for b in urls},
                workload_fn=lambda _: {"ok": True},
                run_cmd=_fake_real_cmd,
                sleep_fn=sleeps.append,
            )
        # 1 call for enable_bigtable=true + 4 calls (not 16) for enable_bigtable=false
        self.assertEqual(real_apply_calls, 5)
        self.assertEqual(sleeps, list(DEFAULT_TF_TRANSIENT_BACKOFFS))

    def test_destroy_run_terraform_destroy_retries_transient_wif_504(self) -> None:
        import contextlib
        import io

        with tempfile.TemporaryDirectory() as td:
            tf_dir = Path(td) / "tf"
            tf_dir.mkdir(parents=True, exist_ok=True)
            (tf_dir / "variables.tf").write_text('variable "project_id" { type = string }\n', encoding="utf-8")

            init_attempts = 0
            destroy_attempts = 0
            sleeps: list[float] = []

            def _fake_destroy_cmd(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                nonlocal init_attempts, destroy_attempts
                _ = kwargs
                if cmd[0] == "terraform" and "init" in cmd:
                    init_attempts += 1
                    if init_attempts == 1:
                        return subprocess.CompletedProcess(cmd, 1, "", self.ATTEMPT11_WIF_504)
                    return subprocess.CompletedProcess(cmd, 0, "Initialized", "")
                if cmd[0] == "terraform" and "destroy" in cmd:
                    destroy_attempts += 1
                    if destroy_attempts <= 2:
                        return subprocess.CompletedProcess(cmd, 1, "", self.ATTEMPT11_WIF_504)
                    return subprocess.CompletedProcess(cmd, 0, "Destroy complete!", "")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with contextlib.redirect_stderr(io.StringIO()):
                _run_terraform_destroy(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="destroy-wif-1",
                    expires_epoch=int(time.time()) + 2700,
                    image_tag="a" * 40,
                    active_bridges=["aws-dynamodb"],
                    terraform_dir=tf_dir,
                    run_cmd=_fake_destroy_cmd,
                    sleep_fn=sleeps.append,
                )
            self.assertEqual(init_attempts, 2)
            self.assertEqual(destroy_attempts, 3)
            self.assertEqual(sleeps, [5.0, 5.0, 10.0])

            # Non-transient destroy error fails fast on attempt 1
            destroy_attempts = 0
            sleeps.clear()

            def _non_transient_destroy(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
                nonlocal destroy_attempts
                _ = kwargs
                if cmd[0] == "terraform" and "init" in cmd:
                    return subprocess.CompletedProcess(cmd, 0, "Initialized", "")
                if cmd[0] == "terraform" and "destroy" in cmd:
                    destroy_attempts += 1
                    return subprocess.CompletedProcess(
                        cmd, 1, "", "Error: 403 PERMISSION_DENIED on resource"
                    )
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with self.assertRaises(RuntimeError):
                _run_terraform_destroy(
                    project_id="gcp-migration-bridges-ci",
                    region="us-central1",
                    run_id="destroy-perm-1",
                    expires_epoch=int(time.time()) + 2700,
                    image_tag="a" * 40,
                    active_bridges=["aws-dynamodb"],
                    terraform_dir=tf_dir,
                    run_cmd=_non_transient_destroy,
                    sleep_fn=sleeps.append,
                )
            self.assertEqual(destroy_attempts, 1)
            self.assertEqual(sleeps, [])


if __name__ == "__main__":
    unittest.main()

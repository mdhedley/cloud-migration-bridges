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
    destroy_and_verify_zero_orphans,
    scan_run_orphans,
)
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
    build_docker_build_command,
    build_terraform_vars,
    declared_terraform_variables,
    provision_cohort,
    terraform_apply,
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
                    "https://github.com/mdhedley/gcp-migration-bridges",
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
            self.assertIn("--limit=100", gcloud_cmd)
            self.assertIn("--order=asc", gcloud_cmd)
            self.assertIn("--format=json", gcloud_cmd)
            self.assertIn(
                'resource.type="cloud_run_revision" AND '
                'resource.labels.location="us-central1" AND '
                'resource.labels.service_name=~"-cr-logs-1$"',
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

                # Verify >24-char run_id filter uses prefix without trailing '$'
                self.assertEqual(len(seen_filters), 1)
                self.assertIn('resource.labels.service_name=~"-manual-long-run-id-12345"', seen_filters[0])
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

        with self.assertRaises(Exception):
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
                            "audience": "gcp-migration-bridges",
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
        from cryptography.hazmat.primitives import hashes, serialization  # type: ignore[import-untyped]
        from cryptography.hazmat.primitives.asymmetric import padding  # type: ignore[import-untyped]
        from conformance.cohort.runner.oidc import _generate_with_openssl, _sign_rs256_with_openssl

        pub_key = serialization.load_pem_private_key(priv_pem.encode("utf-8"), password=None).public_key()
        sig = base64.urlsafe_b64decode(parts[2] + "==")
        pub_key.verify(sig, f"{parts[0]}.{parts[1]}".encode("ascii"), padding.PKCS1v15(), hashes.SHA256())

        ossl_pem, ossl_jwks = _generate_with_openssl("ossl-kid-1")
        self.assertEqual(len(base64.urlsafe_b64decode(ossl_jwks["keys"][0]["n"] + "==")), 256)
        ossl_sig = _sign_rs256_with_openssl(ossl_pem, b"hello-oidc")
        ossl_pub = serialization.load_pem_private_key(ossl_pem.encode("utf-8"), password=None).public_key()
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
                            "audience": "gcp-migration-bridges",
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
                        "audience": "gcp-migration-bridges",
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
                    "audience": "gcp-migration-bridges",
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
                    "audience": "gcp-migration-bridges",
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
                                "audience": "gcp-migration-bridges",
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
            "audience": "//iam.googleapis.com/projects/828643019387/locations/global/workloadIdentityPools/github-actions-ci-pool/providers/github-oidc",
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
            "audience": "//iam.googleapis.com/projects/828643019387/locations/global/workloadIdentityPools/github-actions-ci-pool/providers/github-oidc",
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
                            "audience": "gcp-migration-bridges",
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


if __name__ == "__main__":
    unittest.main()

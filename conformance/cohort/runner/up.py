"""Layer 3 ephemeral stack provisioning (`up.py`).

1. Validates GCP_PROJECT_ID, GCP_REGION, RUN_ID, numeric EXPIRES_EPOCH, COHORT_IDS.
2. Builds & pushes Distroless images from bridges/Dockerfile.bridge for active bridges
   (passing GO_TAGS=nosql_multi_backend for aws-dynamodb & azure-cosmos-nosql only).
3. Runs terraform init -reconfigure & terraform apply -auto-approve (enable_bigtable=false).
4. Polls /healthz/ready on all deployed Cloud Run bridge services via IAM ID tokens.
5. Writes live state JSON to ${RUNNER_TEMP:-/tmp}/cohort-state-${RUN_ID}.json.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import re
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any, Callable, Sequence

from .catalog import load_catalog
from .cli import (
    NOSQL_MULTI_BACKEND_BRIDGES,
    REPO_ROOT_DEFAULT,
    RunContext,
    RunnerValidationError,
    build_run_context,
    parse_cohort_filter,
    redact_secrets,
    resolve_state_file,
    runner_temp_dir,
)
from .oidc import (
    OIDC_AUDIENCE_DEFAULT,
    OIDC_ISSUER_DEFAULT,
    generate_ephemeral_oidc_keypair,
)
from .proxy import IdentityTokenCache

sys.dont_write_bytecode = True


def resolve_git_sha(repo_root: Path = REPO_ROOT_DEFAULT) -> str:
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"git rev-parse HEAD failed: {proc.stderr.strip()}")
    sha = proc.stdout.strip()
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise RuntimeError(f"Unexpected git SHA from rev-parse HEAD: {sha!r}")
    return sha


def build_docker_build_command(
    *,
    bridge: str,
    image_ref: str,
    repo_root: Path = REPO_ROOT_DEFAULT,
    platform: str = "linux/amd64",
    push: bool = True,
) -> list[str]:
    """Construct docker buildx command with conditional GO_TAGS=nosql_multi_backend."""
    go_tags = "nosql_multi_backend" if bridge in NOSQL_MULTI_BACKEND_BRIDGES else ""
    cmd = [
        "docker",
        "buildx",
        "build",
        "--platform",
        platform,
        "-f",
        str(repo_root / "bridges" / "Dockerfile.bridge"),
        "--build-arg",
        f"BRIDGE={bridge}",
        "--build-arg",
        f"GO_TAGS={go_tags}",
        "-t",
        image_ref,
    ]
    if push:
        cmd.append("--push")
    cmd.append(str(repo_root / "bridges"))
    return cmd


def image_ref_for_bridge(
    *,
    project_id: str,
    region: str,
    bridge: str,
    image_tag: str,
    registry: str | None = None,
) -> str:
    reg = (registry or f"{region}-docker.pkg.dev/{project_id}/bridge-ci-images").rstrip("/")
    return f"{reg}/{bridge}:{image_tag}"


def _prune_docker_build_cache(
    *,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> None:
    """Best-effort prune of Docker Buildx & engine caches after pushing images."""
    if not shutil.which("docker"):
        return
    exec_fn = run_cmd or subprocess.run
    probe_dir = runner_temp_dir()
    if not probe_dir.exists():
        probe_dir = Path("/")
    try:
        free_before_gb = shutil.disk_usage(probe_dir).free / (1024**3)
    except OSError:
        free_before_gb = -1.0

    for cmd in (
        ["docker", "buildx", "prune", "-af"],
        ["docker", "system", "prune", "-af"],
    ):
        try:
            proc = exec_fn(cmd, capture_output=True, text=True, timeout=120, check=False)
            if proc.returncode != 0:
                detail = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()
                sys.stderr.write(
                    redact_secrets(
                        f"[cohort-up] WARNING: {' '.join(cmd)} returned rc={proc.returncode}: {detail}\n"
                    )
                )
        except Exception as exc:
            sys.stderr.write(
                redact_secrets(f"[cohort-up] WARNING: {' '.join(cmd)} failed: {exc}\n")
            )

    try:
        free_after_gb = shutil.disk_usage(probe_dir).free / (1024**3)
    except OSError:
        free_after_gb = -1.0
    if free_before_gb >= 0 and free_after_gb >= 0:
        print(
            f"[cohort-up] Pruned Docker Buildx/system caches "
            f"(free disk at {probe_dir}: {free_before_gb:.2f} GiB -> {free_after_gb:.2f} GiB)"
        )


def build_and_push_images(
    *,
    bridges: Sequence[str],
    ctx: RunContext,
    image_tag: str,
    image_registry: str | None = None,
    max_workers: int = 4,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> dict[str, str]:
    exec_fn = run_cmd or subprocess.run
    images: dict[str, str] = {}

    def _build_one(bridge: str) -> tuple[str, str]:
        ref = image_ref_for_bridge(
            project_id=ctx.project_id,
            region=ctx.region,
            bridge=bridge,
            image_tag=image_tag,
            registry=image_registry,
        )
        cmd = build_docker_build_command(
            bridge=bridge,
            image_ref=ref,
            repo_root=ctx.repo_root,
            push=True,
        )
        proc = exec_fn(
            cmd,
            cwd=str(ctx.repo_root),
            capture_output=True,
            text=True,
            timeout=600,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(
                redact_secrets(
                    f"Docker build/push failed for {bridge} ({ref}): "
                    f"{proc.stderr[-1200:] or proc.stdout[-1200:]}"
                )
            )
        return bridge, ref

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(bridges) or 1))) as pool:
        futs = [pool.submit(_build_one, b) for b in bridges]
        for fut in concurrent.futures.as_completed(futs):
            b, ref = fut.result()
            images[b] = ref
    return images


def declared_terraform_variables(terraform_dir: Path) -> set[str]:
    """Parse declared variable names from *.tf files in terraform_dir."""
    declared: set[str] = set()
    if not terraform_dir.is_dir():
        return declared
    var_re = re.compile(r'^\s*variable\s+"([A-Za-z0-9_-]+)"\s*\{', re.MULTILINE)
    for tf_file in sorted(terraform_dir.glob("*.tf")):
        text = tf_file.read_text(encoding="utf-8", errors="replace")
        declared.update(var_re.findall(text))
    return declared


def build_terraform_vars(
    *,
    ctx: RunContext,
    active_bridges: Sequence[str],
    image_tag: str,
    image_registry: str | None = None,
    enable_bigtable: bool = False,
    enable_tier2_resources: bool | None = None,
    nosql_backend_profile: str | None = None,
    oidc_jwks_json: str | None = None,
) -> dict[str, Any]:
    reg = (image_registry or f"{ctx.region}-docker.pkg.dev/{ctx.project_id}/bridge-ci-images").rstrip("/")
    candidate: dict[str, Any] = {
        "project_id": ctx.project_id,
        "region": ctx.region,
        "run_id": ctx.run_id,
        "expires_epoch": int(ctx.expires_epoch),
        "image_tag": image_tag,
        "image_registry": reg,
        "active_bridges": list(active_bridges),
        "enable_bigtable": bool(enable_bigtable),
    }
    if oidc_jwks_json is not None:
        candidate["oidc_jwks_json"] = oidc_jwks_json

    sa_email = os.environ.get("GCP_CI_TRAIN_SA", "").strip()
    if sa_email:
        candidate["ci_train_sa_email"] = sa_email
    sts_kms = os.environ.get("GCP_STS_KMS_KEY_ID", "").strip()
    if sts_kms:
        candidate["sts_session_kms_key_id"] = sts_kms
    cohort_kms = os.environ.get("GCP_COHORT_TEST_KMS_KEY_ID", "").strip()
    if cohort_kms:
        candidate["cohort_test_kms_key_id"] = cohort_kms
    fed_pool = os.environ.get("GCP_FEDERATED_TEST_POOL", "").strip()
    if fed_pool:
        candidate["federated_pool_id"] = fed_pool

    if enable_tier2_resources is not None:
        candidate["enable_tier2_resources"] = bool(enable_tier2_resources)
    elif os.environ.get("ENABLE_TIER2_RESOURCES", "").strip():
        candidate["enable_tier2_resources"] = (
            os.environ.get("ENABLE_TIER2_RESOURCES", "").strip().lower() in ("1", "true", "yes")
        )
    if nosql_backend_profile is not None:
        candidate["nosql_backend_profile"] = nosql_backend_profile

    declared = declared_terraform_variables(ctx.terraform_dir)
    if declared:
        return {k: v for k, v in candidate.items() if k in declared}
    return candidate


DEFAULT_TF_TRANSIENT_BACKOFFS: tuple[float, ...] = (5.0, 10.0, 20.0)

_TRANSIENT_TF_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(
        r"oauth2/google/externalaccount.*?(?:status code 50[0234]|timeout|unavailable|eof|connection reset)",
        re.I | re.S,
    ),
    re.compile(
        r"iamcredentials\.googleapis\.com.*?(?:50[0234]|timeout|unavailable|eof|connection reset)",
        re.I | re.S,
    ),
    re.compile(
        r"sts\.googleapis\.com.*?(?:50[0234]|timeout|unavailable|eof|connection reset)",
        re.I | re.S,
    ),
    re.compile(
        r"unable to generate access token.*?(?:status code 50[0234]|timeout|unavailable|eof|connection reset)",
        re.I | re.S,
    ),
    re.compile(
        r"error acquiring the state lock|lockinfo|preconditionfailed",
        re.I,
    ),
    re.compile(
        r"storage\.googleapis\.com.*?(?:429|50[0234]|ratelimitexceeded|backenderror|timeout|eof|connection reset)",
        re.I | re.S,
    ),
    re.compile(
        r"upstream request timeout|tls handshake timeout|i/o timeout|connection reset by peer|unexpected eof|504 gateway timeout",
        re.I,
    ),
)


def is_transient_terraform_error(detail: str) -> bool:
    """Return True only for genuine transient WIF/IAM/STS/GCS/network errors."""
    text = (detail or "").strip()
    if not text:
        return False
    return any(pat.search(text) for pat in _TRANSIENT_TF_PATTERNS)


def terraform_init(
    *,
    ctx: RunContext,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    max_transient_attempts: int = 4,
    transient_backoffs: Sequence[float] = DEFAULT_TF_TRANSIENT_BACKOFFS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    exec_fn = run_cmd or subprocess.run
    cmd = [
        "terraform",
        f"-chdir={ctx.terraform_dir}",
        "init",
        "-reconfigure",
        "-input=false",
        "-no-color",
        f"-backend-config=bucket={ctx.project_id}-tfstate",
        f"-backend-config=prefix=layer3-train/{ctx.run_id}",
    ]
    attempts = max(1, int(max_transient_attempts))
    for attempt in range(attempts):
        proc = exec_fn(
            cmd,
            cwd=str(ctx.repo_root),
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
        if proc.returncode == 0:
            return
        detail = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()
        if is_transient_terraform_error(detail) and attempt + 1 < attempts:
            delay = (
                float(transient_backoffs[min(attempt, len(transient_backoffs) - 1)])
                if transient_backoffs
                else 0.0
            )
            sys.stderr.write(
                redact_secrets(
                    f"[cohort-up] WARNING: transient terraform init error "
                    f"(attempt {attempt + 1}/{attempts}), retrying in {delay:g}s: "
                    f"{detail[:300]}\n"
                )
            )
            sleep_fn(delay)
            continue
        raise RuntimeError(
            redact_secrets(f"terraform init failed: {proc.stderr or proc.stdout}")
        )


def _tail_lines(text: str, max_lines: int = 80) -> str:
    lines = (text or "").splitlines()
    if not lines:
        return ""
    if len(lines) > max_lines:
        return "\n".join(lines[-max_lines:])
    return "\n".join(lines)


def _resolve_failure_report_dir(report_dir: Path | None = None) -> Path | None:
    if report_dir is not None and str(report_dir).strip():
        return Path(report_dir)
    env_report_dir = os.environ.get("REPORT_DIR", "").strip()
    if env_report_dir:
        return Path(env_report_dir)
    runner_temp = os.environ.get("RUNNER_TEMP", "").strip()
    if runner_temp:
        return Path(runner_temp) / "cohort-reports"
    return None


def _format_cloud_run_log_entry(entry: dict[str, Any]) -> str:
    ts = str(entry.get("timestamp") or entry.get("receiveTimestamp") or "").strip() or "-"
    severity = str(entry.get("severity") or "DEFAULT").strip()
    resource = entry.get("resource")
    labels = resource.get("labels") if isinstance(resource, dict) else {}
    if not isinstance(labels, dict):
        labels = {}
    service_name = str(labels.get("service_name") or "unknown-service").strip()
    revision_name = str(labels.get("revision_name") or "unknown-revision").strip()

    if entry.get("textPayload") is not None:
        payload = str(entry.get("textPayload")).rstrip()
    elif entry.get("jsonPayload") is not None:
        jp = entry.get("jsonPayload")
        payload = json.dumps(jp, sort_keys=True) if isinstance(jp, (dict, list)) else str(jp)
    elif entry.get("protoPayload") is not None:
        pp = entry.get("protoPayload")
        payload = json.dumps(pp, sort_keys=True) if isinstance(pp, (dict, list)) else str(pp)
    else:
        payload = ""

    return f"[{ts}] {severity} {service_name}/{revision_name}: {payload}"


def collect_cloud_run_failure_logs(
    *,
    ctx: RunContext,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    report_dir: Path | None = None,
    max_entries: int = 300,
) -> str | None:
    """Best-effort bounded gcloud logging read for Cloud Run revisions on failure.

    Never raises so that logging diagnostics cannot mask the primary failure.
    """
    exec_fn = run_cmd or subprocess.run
    service_name_substr = f"-{ctx.run_id[:20]}"
    filter_expr = (
        f'resource.type="cloud_run_revision" AND '
        f'resource.labels.location="{ctx.region}" AND '
        f'resource.labels.service_name:"{service_name_substr}"'
    )
    cmd = [
        "gcloud",
        "logging",
        "read",
        filter_expr,
        f"--project={ctx.project_id}",
        "--freshness=30m",
        f"--limit={max_entries}",
        "--order=desc",
        "--format=json",
    ]
    try:
        proc = exec_fn(
            cmd,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        if proc.returncode != 0:
            err_detail = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
            sys.stderr.write(
                redact_secrets(
                    f"[cohort-up] WARNING: gcloud logging read failed (rc={proc.returncode}): {err_detail}\n"
                )
            )
            return None

        raw = (proc.stdout or "").strip()
        parsed = json.loads(raw) if raw else []
        entries = [e for e in parsed if isinstance(e, dict)] if isinstance(parsed, list) else []

        lines = [
            f"# Cloud Run failure logs (project={ctx.project_id}, region={ctx.region}, run_id={ctx.run_id})"
        ]
        if entries:
            lines.extend(_format_cloud_run_log_entry(e) for e in entries)
        else:
            lines.append("(no cloud_run_revision log entries found)")

        redacted = redact_secrets("\n".join(lines) + "\n")
        sys.stderr.write(redacted)

        target_dir = _resolve_failure_report_dir(report_dir)
        if target_dir is not None:
            target_dir.mkdir(parents=True, exist_ok=True)
            out_path = target_dir / "cloud-run-failure-logs.txt"
            out_path.write_text(redacted, encoding="utf-8")
        return redacted
    except Exception as exc:
        try:
            sys.stderr.write(
                redact_secrets(
                    f"[cohort-up] WARNING: failed to collect Cloud Run failure logs: {exc}\n"
                )
            )
        except Exception:
            pass
        return None


def terraform_apply(
    *,
    ctx: RunContext,
    tf_vars: dict[str, Any],
    extra_env: dict[str, str] | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    report_dir: Path | None = None,
    max_transient_attempts: int = 4,
    transient_backoffs: Sequence[float] = DEFAULT_TF_TRANSIENT_BACKOFFS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    exec_fn = run_cmd or subprocess.run
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".tfvars.json", encoding="utf-8", delete=False
    ) as tmp:
        json.dump(tf_vars, tmp, indent=2)
        tmp_path = Path(tmp.name)

    cmd_kwargs: dict[str, Any] = {
        "cwd": str(ctx.repo_root),
        "capture_output": True,
        "text": True,
        "timeout": 900,
        "check": False,
    }
    merged_extra: dict[str, str] = {}
    if tf_vars.get("oidc_jwks_json"):
        merged_extra["TF_VAR_oidc_jwks_json"] = str(tf_vars["oidc_jwks_json"])
    if extra_env:
        merged_extra.update(extra_env)
    if merged_extra:
        eff_env = dict(os.environ)
        eff_env.update(merged_extra)
        cmd_kwargs["env"] = eff_env

    attempts = max(1, int(max_transient_attempts))
    try:
        apply_cmd = [
            "terraform",
            f"-chdir={ctx.terraform_dir}",
            "apply",
            "-auto-approve",
            "-input=false",
            "-no-color",
            f"-var-file={tmp_path}",
        ]
        for attempt in range(attempts):
            proc = exec_fn(apply_cmd, **cmd_kwargs)
            if proc.returncode == 0:
                break
            stderr_text = (proc.stderr or "").strip()
            stdout_tail = _tail_lines(proc.stdout or "", max_lines=80).strip()
            parts: list[str] = []
            if stderr_text:
                parts.append(stderr_text)
            if stdout_tail:
                parts.append(f"--- terraform stdout tail (last <=80 lines) ---\n{stdout_tail}")
            detail = "\n".join(parts) if parts else "(no stdout or stderr)"
            if is_transient_terraform_error(detail) and attempt + 1 < attempts:
                delay = (
                    float(transient_backoffs[min(attempt, len(transient_backoffs) - 1)])
                    if transient_backoffs
                    else 0.0
                )
                sys.stderr.write(
                    redact_secrets(
                        f"[cohort-up] WARNING: transient terraform apply error "
                        f"(attempt {attempt + 1}/{attempts}), retrying in {delay:g}s: "
                        f"{(stderr_text or detail)[:300]}\n"
                    )
                )
                sleep_fn(delay)
                continue
            collect_cloud_run_failure_logs(
                ctx=ctx,
                run_cmd=exec_fn,
                report_dir=report_dir,
            )
            raise RuntimeError(redact_secrets(f"terraform apply failed: {detail}"))
    finally:
        tmp_path.unlink(missing_ok=True)

    out_cmd = [
        "terraform",
        f"-chdir={ctx.terraform_dir}",
        "output",
        "-json",
    ]
    out_proc: subprocess.CompletedProcess[str] | None = None
    for attempt in range(attempts):
        out_proc = exec_fn(
            out_cmd, cwd=str(ctx.repo_root), capture_output=True, text=True, timeout=120, check=False
        )
        if out_proc.returncode == 0:
            break
        out_detail = (out_proc.stderr or out_proc.stdout or f"rc={out_proc.returncode}").strip()
        if is_transient_terraform_error(out_detail) and attempt + 1 < attempts:
            delay = (
                float(transient_backoffs[min(attempt, len(transient_backoffs) - 1)])
                if transient_backoffs
                else 0.0
            )
            sys.stderr.write(
                redact_secrets(
                    f"[cohort-up] WARNING: transient terraform output error "
                    f"(attempt {attempt + 1}/{attempts}), retrying in {delay:g}s: "
                    f"{out_detail[:300]}\n"
                )
            )
            sleep_fn(delay)
            continue
        raise RuntimeError(
            redact_secrets(f"terraform output failed: {out_proc.stderr or out_proc.stdout}")
        )
    raw_outputs = json.loads((out_proc.stdout if out_proc else "") or "{}")
    return {
        k: (v.get("value") if isinstance(v, dict) and "value" in v else v)
        for k, v in raw_outputs.items()
    }


def wait_for_services_ready(
    service_urls: dict[str, str],
    *,
    timeout_seconds: float = 180.0,
    poll_interval: float = 3.0,
    token_fetcher: Callable[[str], str] | None = None,
    ctx: RunContext | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    report_dir: Path | None = None,
) -> dict[str, int]:
    """Poll /healthz/ready on every Cloud Run service using X-Serverless-Authorization."""
    cache = IdentityTokenCache(fetcher=token_fetcher)
    deadline = time.monotonic() + timeout_seconds
    statuses: dict[str, int] = {}
    last_errors: dict[str, str] = {}
    pending = {b: u.rstrip("/") for b, u in service_urls.items() if u}
    tls_ctx = ssl.create_default_context()

    while pending:
        for bridge, base_url in list(pending.items()):
            url = f"{base_url}/healthz/ready"
            try:
                tok = cache.get(base_url)
                req = urllib.request.Request(
                    url,
                    method="GET",
                    headers={"X-Serverless-Authorization": f"Bearer {tok}"},
                )
                with urllib.request.urlopen(
                    req, timeout=10, context=tls_ctx if url.startswith("https://") else None
                ) as resp:
                    statuses[bridge] = int(resp.status)
                    if resp.status == 200:
                        last_errors.pop(bridge, None)
                        pending.pop(bridge, None)
                    else:
                        last_errors[bridge] = f"HTTP {int(resp.status)}"
            except urllib.error.HTTPError as exc:
                statuses[bridge] = int(exc.code)
                last_errors[bridge] = redact_secrets(f"HTTPError {int(exc.code)}: {exc.reason}")
                if exc.code in (401, 403):
                    try:
                        cache.get(base_url, force_refresh=True)
                    except Exception as refresh_exc:
                        last_errors[bridge] = redact_secrets(
                            f"{type(refresh_exc).__name__}: {refresh_exc}"
                        )
            except Exception as exc:
                statuses[bridge] = 0
                last_errors[bridge] = redact_secrets(f"{type(exc).__name__}: {exc}")

        if not pending:
            break
        if time.monotonic() >= deadline:
            not_ready = {b: statuses.get(b, 0) for b in sorted(pending)}
            err_summary = {b: last_errors[b] for b in sorted(pending) if b in last_errors}
            if ctx is not None:
                collect_cloud_run_failure_logs(
                    ctx=ctx,
                    run_cmd=run_cmd,
                    report_dir=report_dir,
                )
            msg = f"Timed out after {timeout_seconds}s waiting for Cloud Run /healthz/ready: {not_ready}"
            if err_summary:
                msg += f"; errors={err_summary}"
            raise TimeoutError(msg)
        time.sleep(poll_interval)

    return statuses


def _fetch_gcp_access_token(
    *,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str:
    """Obtain a GCP OAuth2 access token via google.auth ADC or gcloud CLI (never logs tokens)."""
    py_errs: list[str] = []
    try:
        import google.auth  # type: ignore[import-untyped]
        from google.auth.transport.requests import Request  # type: ignore[import-untyped]

        creds, _ = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        creds.refresh(Request())
        tok = str(getattr(creds, "token", "") or "").strip()
        if tok:
            return tok
    except Exception as exc:
        py_errs.append(f"{type(exc).__name__}: {exc}")

    exec_fn = run_cmd or subprocess.run
    proc = exec_fn(
        ["gcloud", "auth", "print-access-token"],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    tok = (proc.stdout or "").strip()
    if proc.returncode == 0 and tok:
        return tok

    py_detail = "; ".join(py_errs) if py_errs else "none"
    gcloud_detail = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()
    raise RuntimeError(
        redact_secrets(
            f"Failed to acquire GCP access token for Eventarc readiness probe: "
            f"py_err=[{py_detail}]; gcloud=[{gcloud_detail}]"
        )
    )


def wait_for_eventarc_bus_ready(
    project_id: str,
    region: str,
    bus_id: str,
    *,
    timeout_seconds: float = 150.0,
    poll_interval: float = 5.0,
    probe_fn: Callable[[], tuple[int, str]] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> int:
    """Poll Eventarc Publishing data-plane :publish until messageBus propagation completes."""
    bus_ref = bus_id.strip()
    if not bus_ref:
        raise ValueError("bus_id must be non-empty")

    if bus_ref.startswith("projects/"):
        endpoint = f"https://eventarcpublishing.googleapis.com/v1/{bus_ref.lstrip('/')}:publish"
    else:
        endpoint = (
            f"https://eventarcpublishing.googleapis.com/v1/projects/{project_id}"
            f"/locations/{region}/messageBuses/{bus_ref}:publish"
        )
    tls_ctx = ssl.create_default_context()
    cached_token: dict[str, str] = {}

    def _default_probe() -> tuple[int, str]:
        if not cached_token.get("tok"):
            try:
                cached_token["tok"] = _fetch_gcp_access_token()
            except Exception as exc:
                msg = redact_secrets(str(exc))
                if is_transient_terraform_error(msg) or isinstance(
                    exc, (urllib.error.URLError, TimeoutError, OSError)
                ):
                    return 503, msg
                raise
        ce_doc = {
            "specversion": "1.0",
            "id": f"readiness-{uuid.uuid4().hex}",
            "source": "bridge.readiness",
            "type": "bridge.readiness.ping",
            "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "datacontenttype": "application/json",
            "data": {"readiness": True},
        }
        payload = json.dumps({"jsonMessage": json.dumps(ce_doc)}).encode("utf-8")
        req = urllib.request.Request(
            endpoint,
            data=payload,
            method="POST",
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {cached_token['tok']}",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=10, context=tls_ctx) as resp:
                return int(resp.status), ""
        except urllib.error.HTTPError as exc:
            body = ""
            try:
                body = exc.read(4096).decode("utf-8", errors="replace").strip()
            except Exception:
                body = ""
            if int(exc.code) == 401:
                cached_token.pop("tok", None)
            detail_text = body or str(exc.reason or "")
            return int(exc.code), redact_secrets(f"HTTP {int(exc.code)}: {detail_text}")
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            return 0, redact_secrets(f"{type(exc).__name__}: {exc}")

    probe = probe_fn or _default_probe
    start_mono = time.monotonic()
    simulated_slept = 0.0
    attempts = 0
    while True:
        attempts += 1
        try:
            status_raw, detail_raw = probe()
            last_status = int(status_raw)
            last_detail = redact_secrets(str(detail_raw or ""))
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_status = 0
            last_detail = redact_secrets(f"{type(exc).__name__}: {exc}")

        if 200 <= last_status < 300:
            print(
                f"[cohort-up] Eventarc messageBus {bus_ref} data plane ready "
                f"(status={last_status}, attempts={attempts})"
            )
            return last_status

        is_transient = (
            last_status == 404
            or last_status == 429
            or 500 <= last_status < 600
            or last_status == 0
        )
        if not is_transient:
            raise RuntimeError(
                redact_secrets(
                    f"Eventarc messageBus {bus_ref} readiness probe failed with non-transient "
                    f"status={last_status}: {last_detail}"
                )
            )

        elapsed = max(time.monotonic() - start_mono, simulated_slept)
        remaining = timeout_seconds - elapsed
        if remaining <= 0:
            raise RuntimeError(
                redact_secrets(
                    f"Timed out after {timeout_seconds}s waiting for Eventarc messageBus "
                    f"{bus_ref} data-plane readiness (attempts={attempts}, "
                    f"last_status={last_status}, detail={last_detail})"
                )
            )
        sleep_dt = min(poll_interval, remaining) if poll_interval > 0 else 0.0
        sleep_fn(sleep_dt)
        simulated_slept += sleep_dt


def provision_cohort(
    *,
    ctx: RunContext,
    image_tag: str | None = None,
    image_registry: str | None = None,
    skip_build: bool = False,
    skip_ready_wait: bool = False,
    state_file: Path | None = None,
    report_dir: Path | None = None,
    run_cmd: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    token_fetcher: Callable[[str], str] | None = None,
) -> dict[str, Any]:
    selected_ids = parse_cohort_filter(ctx.cohort_ids_raw)
    catalog = load_catalog(ctx.catalog_path, cohort_filter=ctx.cohort_ids_raw)
    selected_entries = catalog.select(selected_ids)
    active_bridges = catalog.active_bridges(selected_ids)

    tag = image_tag or resolve_git_sha(ctx.repo_root)
    built_images: dict[str, str] = {}
    if not skip_build:
        built_images = build_and_push_images(
            bridges=active_bridges,
            ctx=ctx,
            image_tag=tag,
            image_registry=image_registry,
            run_cmd=run_cmd,
        )
        if run_cmd is None:
            _prune_docker_build_cache()
    else:
        built_images = {
            b: image_ref_for_bridge(
                project_id=ctx.project_id,
                region=ctx.region,
                bridge=b,
                image_tag=tag,
                registry=image_registry,
            )
            for b in active_bridges
        }

    oidc_kid = f"cohort-{ctx.run_id}-rs256"
    private_key_pem, jwks_doc = generate_ephemeral_oidc_keypair(kid=oidc_kid)
    jwks_json_str = json.dumps(jwks_doc, separators=(",", ":"))

    terraform_init(ctx=ctx, run_cmd=run_cmd)
    tf_vars = build_terraform_vars(
        ctx=ctx,
        active_bridges=active_bridges,
        image_tag=tag,
        image_registry=image_registry,
        enable_bigtable=False,
        oidc_jwks_json=jwks_json_str,
    )
    tf_outputs = terraform_apply(
        ctx=ctx,
        tf_vars=tf_vars,
        extra_env={"TF_VAR_oidc_jwks_json": jwks_json_str},
        run_cmd=run_cmd,
        report_dir=report_dir,
    )
    service_urls = dict(tf_outputs.get("service_urls") or {})

    readiness: dict[str, int] = {}
    if not skip_ready_wait and service_urls:
        readiness = wait_for_services_ready(
            service_urls,
            token_fetcher=token_fetcher,
            ctx=ctx,
            run_cmd=run_cmd,
            report_dir=report_dir,
        )
        eventarc_bus_id = str(tf_outputs.get("eventarc_message_bus_id") or "").strip()
        if "aws-eventbridge" in service_urls and eventarc_bus_id:
            wait_for_eventarc_bus_ready(
                ctx.project_id,
                ctx.region,
                eventarc_bus_id,
            )

    now_epoch = int(time.time())
    state_doc: dict[str, Any] = {
        "schemaVersion": "1.0",
        "run_id": ctx.run_id,
        "project_id": ctx.project_id,
        "region": ctx.region,
        "expires_epoch": ctx.expires_epoch,
        "ttl_seconds": ctx.ttl_seconds,
        "started_at_epoch": now_epoch,
        "started_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_epoch)),
        "image_tag": tag,
        "image_registry": tf_vars.get("image_registry", ""),
        "cohort_ids": [e.cohort_id for e in selected_entries],
        "cohort_filter": ctx.cohort_ids_raw,
        "active_bridges": active_bridges,
        "images": built_images,
        "service_urls": service_urls,
        "readiness": readiness,
        "terraform_outputs": tf_outputs,
        "terraform_dir": str(ctx.terraform_dir),
        "oidc": {
            "kid": oidc_kid,
            "issuer": OIDC_ISSUER_DEFAULT,
            "audience": OIDC_AUDIENCE_DEFAULT,
            "jwks": jwks_doc,
            "jwks_json": jwks_json_str,
            "private_key_pem": private_key_pem,
        },
    }

    target_state = resolve_state_file(ctx.run_id, state_file)
    target_state.parent.mkdir(parents=True, exist_ok=True)
    target_state.write_text(json.dumps(state_doc, indent=2), encoding="utf-8")
    os.chmod(target_state, 0o600)
    return state_doc


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cohort-up",
        description="Build/push Distroless bridge images and deploy Layer 3 cohort Terraform stack.",
    )
    parser.add_argument("--project-id", default=None)
    parser.add_argument("--region", default=None)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--expires-epoch", default=None)
    parser.add_argument("--ttl-seconds", default=None)
    parser.add_argument("--cohorts", default=None)
    parser.add_argument("--image-tag", default=None)
    parser.add_argument("--image-registry", default=None)
    parser.add_argument("--state-file", type=Path, default=None)
    parser.add_argument("--reports-dir", "--report-dir", dest="report_dir", type=Path, default=None)
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--skip-ready-wait", action="store_true")
    args = parser.parse_args(list(argv) if argv is not None else None)

    try:
        ctx = build_run_context(
            project_id=args.project_id,
            region=args.region,
            run_id=args.run_id,
            expires_epoch=args.expires_epoch,
            ttl_seconds=args.ttl_seconds,
            cohort_ids=args.cohorts,
        )
        state = provision_cohort(
            ctx=ctx,
            image_tag=args.image_tag,
            image_registry=args.image_registry,
            skip_build=args.skip_build,
            skip_ready_wait=args.skip_ready_wait,
            state_file=args.state_file,
            report_dir=args.report_dir,
        )
    except (RunnerValidationError, RuntimeError, TimeoutError, ValueError) as exc:
        sys.stderr.write(f"ERROR: {redact_secrets(str(exc))}\n")
        return 1

    print(
        f"[cohort-up] RUN_ID={state['run_id']} deployed {len(state['service_urls'])} "
        f"Cloud Run service(s); state={resolve_state_file(state['run_id'], args.state_file)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

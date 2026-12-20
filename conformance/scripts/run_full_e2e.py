#!/usr/bin/env python3
"""Full 328-Test Opaque-Box E2E Suite Orchestrator.

Invoked by `make test-e2e`.
Ensures non-colliding Firestore (:18080), Pub/Sub (:18085), and GCS (:14443)
emulators are running (failing closed when CI=true if unset or unreachable,
or auto-starting/tearing down via Docker Compose locally when all 3 env vars
are unset), builds mockgcp, bridge-compass, bridge-asl-transpiler, and all 15
bridges into an ephemeral TemporaryDirectory, boots mockgcp + identity + all
remaining bridges, waits for HTTP /healthz/ready and AMQP/Lambda TCP ports,
executes `conformance/e2e/run_e2e.py --tier all`, and guarantees clean
process/container teardown in `finally`.
"""

from __future__ import annotations

import argparse
import contextlib
import http.client
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from typing import Any
from urllib.parse import urlsplit

REPO_ROOT = Path(__file__).resolve().parents[2]
BRIDGES_DIR = REPO_ROOT / "bridges"
MOCKGCP_DIR = REPO_ROOT / "conformance" / "mockgcp"
COMPASS_DIR = REPO_ROOT / "tools" / "bridge-compass"
COMPOSE_FILE = REPO_ROOT / "conformance" / "emulators" / "docker-compose.emulators.yml"
E2E_RUNNER = REPO_ROOT / "conformance" / "e2e" / "run_e2e.py"

DEFAULT_FIRESTORE_PORT = 18080
DEFAULT_PUBSUB_PORT = 18085
DEFAULT_GCS_PORT = 14443

BRIDGE_SPECS: tuple[tuple[str, int], ...] = (
    ("identity-cognito-entra", 8094),
    ("serverless-runtime-shims", 8080),
    ("aws-dynamodb", 8081),
    ("azure-cosmos-nosql", 8082),
    ("aws-sqs-sns", 8083),
    ("azure-servicebus-queues", 8084),
    ("aws-eventbridge", 8085),
    ("azure-eventgrid", 8086),
    ("aws-kinesis", 8087),
    ("azure-eventhubs", 8088),
    ("azure-blob-storage", 8089),
    ("aws-s3-advanced", 8090),
    ("secrets-config-kms", 8091),
    ("genai-bedrock-aoai", 8092),
    ("workflows-stepfunctions", 8093),
)

MOCKGCP_PORT = 8099

EXTRA_TCP_PORTS: tuple[tuple[str, int], ...] = (
    ("azure-servicebus-queues AMQP", 5672),
    ("azure-eventhubs AMQP", 5673),
    ("serverless-runtime-shims Lambda Runtime API", 9001),
)

RESERVED_PORTS = set(range(8080, 8100)) | {5672, 5673, 9001}


def _is_truthy(val: str | None) -> bool:
    return (val or "").strip().lower() in ("1", "true", "yes")


def _normalize_http_base(raw: str) -> str:
    val = raw.strip()
    if not val.startswith("http://") and not val.startswith("https://"):
        val = "http://" + val
    return val.rstrip("/")


def _extract_port(env_name: str, raw: str) -> int:
    base = _normalize_http_base(raw)
    parts = urlsplit(base)
    if parts.port is not None:
        return int(parts.port)
    if parts.scheme == "https":
        return 443
    if parts.scheme == "http":
        return 80
    raise RuntimeError(f"{env_name}={raw!r} does not specify a valid host:port")


def _validate_non_colliding_ports(fs_raw: str, ps_raw: str, gcs_raw: str) -> None:
    fs_port = _extract_port("FIRESTORE_EMULATOR_HOST", fs_raw)
    ps_port = _extract_port("PUBSUB_EMULATOR_HOST", ps_raw)
    gcs_port = _extract_port("STORAGE_EMULATOR_HOST", gcs_raw)

    if fs_port == 8080 or fs_port in RESERVED_PORTS:
        raise RuntimeError(
            f"FIRESTORE_EMULATOR_HOST ({fs_raw!r}) port {fs_port} collides with local bridge/mockgcp ports "
            "(8080..8099, 5672, 5673, 9001). Use a non-colliding port such as 127.0.0.1:18080."
        )
    if ps_port == 8085 or ps_port in RESERVED_PORTS:
        raise RuntimeError(
            f"PUBSUB_EMULATOR_HOST ({ps_raw!r}) port {ps_port} collides with local bridge/mockgcp ports "
            "(8080..8099, 5672, 5673, 9001). Use a non-colliding port such as 127.0.0.1:18085."
        )
    if gcs_port in RESERVED_PORTS:
        raise RuntimeError(
            f"STORAGE_EMULATOR_HOST ({gcs_raw!r}) port {gcs_port} collides with local bridge/mockgcp ports "
            "(8080..8099, 5672, 5673, 9001). Use a non-colliding port such as 127.0.0.1:14443."
        )


def _probe_http(url: str, timeout_s: float = 5.0) -> tuple[bool, str]:
    parts = urlsplit(url)
    host = parts.hostname
    if not host:
        return False, f"invalid URL (missing hostname): {url!r}"
    deadline = time.monotonic() + timeout_s
    last_err = "unknown error"
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection(host, parts.port, timeout=1.5)
            path = parts.path or "/"
            if parts.query:
                path += "?" + parts.query
            conn.request("GET", path)
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if 200 <= resp.status < 400:
                return True, f"HTTP {resp.status}"
            last_err = f"HTTP {resp.status}"
        except OSError as exc:
            last_err = str(exc)
        time.sleep(0.25)
    return False, last_err


def _ensure_emulators(require_emulators: bool) -> tuple[dict[str, str], bool]:
    fs_raw = os.environ.get("FIRESTORE_EMULATOR_HOST", "").strip()
    ps_raw = os.environ.get("PUBSUB_EMULATOR_HOST", "").strip()
    gcs_raw = os.environ.get("STORAGE_EMULATOR_HOST", "").strip()

    present = {
        "FIRESTORE_EMULATOR_HOST": fs_raw,
        "PUBSUB_EMULATOR_HOST": ps_raw,
        "STORAGE_EMULATOR_HOST": gcs_raw,
    }
    missing = [k for k, v in present.items() if not v]

    started_compose = False
    if missing:
        if require_emulators or len(missing) < 3:
            raise RuntimeError(
                "Fail-closed emulator check: missing required emulator env var(s): "
                + ", ".join(missing)
                + ". Set FIRESTORE_EMULATOR_HOST=127.0.0.1:18080, "
                "PUBSUB_EMULATOR_HOST=127.0.0.1:18085, STORAGE_EMULATOR_HOST=127.0.0.1:14443."
            )

        compose_env = os.environ.copy()
        compose_env["GCP_PROJECT_ID"] = os.environ.get("GCP_PROJECT_ID", "demo-project")
        compose_env["FIRESTORE_EMULATOR_PORT"] = str(DEFAULT_FIRESTORE_PORT)
        compose_env["PUBSUB_EMULATOR_PORT"] = str(DEFAULT_PUBSUB_PORT)
        compose_env["GCS_EMULATOR_PORT"] = str(DEFAULT_GCS_PORT)
        print(
            "==> Starting Firestore (:18080), Pub/Sub (:18085), and GCS (:14443) emulators via Docker Compose...",
            flush=True,
        )
        subprocess.run(
            [
                "docker",
                "compose",
                "-f",
                str(COMPOSE_FILE),
                "up",
                "-d",
                "firestore",
                "pubsub",
                "fake-gcs-server",
            ],
            cwd=REPO_ROOT,
            env=compose_env,
            check=True,
        )
        started_compose = True
        fs_raw = f"127.0.0.1:{DEFAULT_FIRESTORE_PORT}"
        ps_raw = f"127.0.0.1:{DEFAULT_PUBSUB_PORT}"
        gcs_raw = f"127.0.0.1:{DEFAULT_GCS_PORT}"

    try:
        _validate_non_colliding_ports(fs_raw, ps_raw, gcs_raw)

        fs_base = _normalize_http_base(fs_raw)
        ps_base = _normalize_http_base(ps_raw)
        gcs_base = _normalize_http_base(gcs_raw)

        probe_timeout = 40.0 if started_compose else 5.0
        for name, probe_url in (
            ("FIRESTORE_EMULATOR_HOST", f"{fs_base}/"),
            ("PUBSUB_EMULATOR_HOST", f"{ps_base}/"),
            ("STORAGE_EMULATOR_HOST", f"{gcs_base}/storage/v1/b"),
        ):
            ok, detail = _probe_http(probe_url, timeout_s=probe_timeout)
            if not ok:
                raise RuntimeError(f"{name} ({probe_url}) is unreachable: {detail}")
    except Exception:
        if started_compose:
            _teardown_compose()
        raise

    return (
        {
            "FIRESTORE_EMULATOR_HOST": fs_raw,
            "PUBSUB_EMULATOR_HOST": ps_raw,
            "STORAGE_EMULATOR_HOST": gcs_raw,
        },
        started_compose,
    )


def _teardown_compose() -> None:
    print("==> Tearing down Docker Compose emulators...", flush=True)
    subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_FILE), "down", "-v"],
        cwd=REPO_ROOT,
        check=False,
    )


def _build_binaries(bin_dir: Path, env: dict[str, str]) -> dict[str, Path]:
    bins: dict[str, Path] = {}

    def _go_build(name: str, cwd: Path, pkg: str, tags: str | None = None) -> None:
        out = bin_dir / name
        print(f"==> Building {name}...", flush=True)
        cmd = ["go", "build"]
        if tags:
            cmd.extend(["-tags", tags])
        cmd.extend(["-o", str(out), pkg])
        subprocess.run(
            cmd,
            cwd=cwd,
            env=env,
            check=True,
        )
        bins[name] = out

    _go_build("mockgcp", MOCKGCP_DIR, "./cmd/mockgcp")
    _go_build("bridge-compass", COMPASS_DIR, "./cmd/bridge-compass")
    _go_build("bridge-asl-transpiler", BRIDGES_DIR, "./cmd/bridge-asl-transpiler")
    for slug, _port in BRIDGE_SPECS:
        _go_build(slug, BRIDGES_DIR, f"./cmd/{slug}", tags="e2etest")

    return bins


def _wait_http_ready(
    proc: subprocess.Popen[str],
    name: str,
    url: str,
    log_path: Path,
    timeout_s: float = 25.0,
) -> None:
    parts = urlsplit(url)
    host = parts.hostname
    if not host:
        raise ValueError(f"{name} URL missing hostname: {url!r}")
    deadline = time.monotonic() + timeout_s
    last_err = "unknown error"
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-1500:] if log_path.is_file() else ""
            raise RuntimeError(f"{name} exited prematurely with code {proc.returncode}:\n{tail}")
        try:
            conn = http.client.HTTPConnection(host, parts.port, timeout=1.5)
            conn.request("GET", parts.path or "/healthz/ready")
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if resp.status == 200:
                return
            last_err = f"HTTP {resp.status}"
        except OSError as exc:
            last_err = str(exc)
        time.sleep(0.15)
    tail = log_path.read_text(encoding="utf-8", errors="replace")[-1500:] if log_path.is_file() else ""
    raise RuntimeError(f"{name} at {url} failed readiness within {timeout_s}s ({last_err}):\n{tail}")


def _wait_tcp_ready(label: str, host: str, port: int, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_err = "unknown error"
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1.0):
                return
        except OSError as exc:
            last_err = str(exc)
        time.sleep(0.15)
    raise RuntimeError(f"{label} TCP {host}:{port} failed readiness within {timeout_s}s ({last_err})")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run full 328-test opaque-box E2E conformance suite")
    parser.add_argument("--tier", default="all", help="E2E tier to run (default: all)")
    parser.add_argument("--json-report", type=Path, default=None, help="Optional e2e.report.v1 JSON output path")
    parser.add_argument("--timeout", type=float, default=None, help="Per-test timeout in seconds")
    parser.add_argument("--require-emulators", action="store_true", help="Fail closed if emulators are unset/unreachable")
    args = parser.parse_args()

    is_ci = _is_truthy(os.environ.get("CI"))
    require_emulators = args.require_emulators or is_ci
    emu_env, started_compose = _ensure_emulators(require_emulators)

    build_env = os.environ.copy()
    build_env["GOTOOLCHAIN"] = "local"
    build_env.setdefault("GOWORK", "off")
    build_env["PYTHONDONTWRITEBYTECODE"] = "1"

    go_build_env = build_env.copy()
    go_build_env["CGO_ENABLED"] = "0"

    procs: list[tuple[str, subprocess.Popen[str]]] = []
    log_handles: list[Any] = []

    try:
        with tempfile.TemporaryDirectory(prefix="full-e2e-") as tmp_str:
            tmp_dir = Path(tmp_str)
            bin_dir = tmp_dir / "bin"
            logs_dir = tmp_dir / "logs"
            bin_dir.mkdir(parents=True, exist_ok=True)
            logs_dir.mkdir(parents=True, exist_ok=True)

            bins = _build_binaries(bin_dir, go_build_env)

            gcp_project = os.environ.get("GCP_PROJECT_ID", "demo-project")
            mockgcp_endpoint = f"http://127.0.0.1:{MOCKGCP_PORT}"

            shared_env = build_env.copy()
            shared_env.update(emu_env)
            shared_env.update(
                {
                    "GCP_PROJECT_ID": gcp_project,
                    "MOCKGCP_ENDPOINT": mockgcp_endpoint,
                    "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                    "AUTO_PROVISION_DEV": "false",
                    "BRIDGE_SEMANTIC_MODE": "strict",
                    "ENABLE_PAGEBLOB_PROFILE": "true",
                    "BRIDGE_SEED_E2E_TOPOLOGY": "true",
                    "OIDC_JWKS_URI": "http://127.0.0.1:8094/jwks.json",
                    "BRIDGE_E2E_TEST_JWT_SECRET": "e2e-test-hmac-secret-0123456789abcdef",
                }
            )

            try:
                # 1. Start mockgcp (:8099).
                mock_log = logs_dir / "mockgcp.log"
                mock_lf = open(mock_log, "w", encoding="utf-8")
                log_handles.append(mock_lf)
                mock_proc = subprocess.Popen(
                    [str(bins["mockgcp"]), "--listen", f"127.0.0.1:{MOCKGCP_PORT}"],
                    cwd=REPO_ROOT,
                    env=shared_env,
                    stdout=mock_lf,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                procs.append(("mockgcp", mock_proc))
                _wait_http_ready(mock_proc, "mockgcp", f"{mockgcp_endpoint}/healthz/ready", mock_log)
                print(f"==> Ready: mockgcp on 127.0.0.1:{MOCKGCP_PORT}", flush=True)

                # 2. Start identity-cognito-entra (:8094) before remaining bridges so OIDC_JWKS_URI is live.
                id_slug, id_port = BRIDGE_SPECS[0]
                id_env = shared_env.copy()
                id_env["BRIDGE_LISTEN_ADDR"] = f"127.0.0.1:{id_port}"
                id_env["BRIDGE_PUBLIC_ENDPOINT"] = f"http://127.0.0.1:{id_port}"
                id_log = logs_dir / f"{id_slug}.log"
                id_lf = open(id_log, "w", encoding="utf-8")
                log_handles.append(id_lf)
                id_proc = subprocess.Popen(
                    [str(bins[id_slug])],
                    cwd=REPO_ROOT,
                    env=id_env,
                    stdout=id_lf,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                procs.append((id_slug, id_proc))
                _wait_http_ready(id_proc, id_slug, f"http://127.0.0.1:{id_port}/healthz/ready", id_log)
                print(f"==> Ready: {id_slug} on 127.0.0.1:{id_port}", flush=True)

                # 3. Start remaining 14 bridges (8080..8093) and poll all readiness endpoints.
                remaining_specs: list[tuple[str, int, subprocess.Popen[str], Path]] = []
                for slug, port in BRIDGE_SPECS[1:]:
                    b_env = shared_env.copy()
                    b_env["BRIDGE_LISTEN_ADDR"] = f"127.0.0.1:{port}"
                    b_env["BRIDGE_PUBLIC_ENDPOINT"] = f"http://127.0.0.1:{port}"
                    if slug == "azure-blob-storage":
                        b_env["AZURE_STORAGE_ACCOUNT"] = "e2e"
                    b_log = logs_dir / f"{slug}.log"
                    b_lf = open(b_log, "w", encoding="utf-8")
                    log_handles.append(b_lf)
                    b_proc = subprocess.Popen(
                        [str(bins[slug])],
                        cwd=REPO_ROOT,
                        env=b_env,
                        stdout=b_lf,
                        stderr=subprocess.STDOUT,
                        text=True,
                    )
                    procs.append((slug, b_proc))
                    remaining_specs.append((slug, port, b_proc, b_log))

                for slug, port, b_proc, b_log in remaining_specs:
                    _wait_http_ready(b_proc, slug, f"http://127.0.0.1:{port}/healthz/ready", b_log)
                    print(f"==> Ready: {slug} on 127.0.0.1:{port}", flush=True)

                for label, tcp_port in EXTRA_TCP_PORTS:
                    _wait_tcp_ready(label, "127.0.0.1", tcp_port)
                    print(f"==> Ready: {label} TCP on 127.0.0.1:{tcp_port}", flush=True)

                # 4. Run opaque-box E2E suite.
                e2e_env = shared_env.copy()
                e2e_env["BRIDGE_COMPASS_BIN"] = str(bins["bridge-compass"])
                e2e_env["BRIDGE_ASL_TRANSPILER_BIN"] = str(bins["bridge-asl-transpiler"])
                for slug, _port in BRIDGE_SPECS:
                    env_key = f"E2E_BIN_{slug.upper().replace('-', '_')}"
                    e2e_env[env_key] = str(bins[slug])

                cmd = [sys.executable, str(E2E_RUNNER), "--tier", str(args.tier), "--repo-root", str(REPO_ROOT)]
                if args.json_report is not None:
                    cmd.extend(["--json-report", str(args.json_report)])
                if args.timeout is not None:
                    cmd.extend(["--timeout", str(args.timeout)])

                print(f"\n==> Running full opaque-box E2E suite: {' '.join(cmd)}", flush=True)
                subprocess.run(cmd, cwd=REPO_ROOT, env=e2e_env, check=True)
            finally:
                for _name, proc in reversed(procs):
                    if proc.poll() is None:
                        proc.terminate()
                for _name, proc in reversed(procs):
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=5)
                for lf in log_handles:
                    with contextlib.suppress(OSError):
                        lf.close()
    finally:
        if started_compose:
            _teardown_compose()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

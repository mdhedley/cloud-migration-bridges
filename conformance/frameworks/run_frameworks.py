#!/usr/bin/env python3
"""Polyglot ORM & Framework Conformance Runner (F34).

Builds and starts mockgcp + the 6 Stage 1 Go bridges on ephemeral loopback ports
(in memory mode or against GCP emulator endpoints), runs unmodified ORM, message
bus, serverless, and strict semantic guard suites across 5 languages (Python,
TypeScript, Java, .NET, Go), asserts 100% pass, cleans up all processes, and
writes a Markdown conformance report.
"""

from __future__ import annotations

import argparse
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.parse import urlsplit
import xml.etree.ElementTree as ET

REPO_ROOT = Path(__file__).resolve().parents[2]
FRAMEWORKS_DIR = Path(__file__).resolve().parent

BRIDGE_NAMES = [
    "aws-dynamodb",
    "azure-cosmos-nosql",
    "aws-sqs-sns",
    "aws-s3-advanced",
    "azure-blob-storage",
    "azure-servicebus-queues",
    "secrets-config-kms",
]

LANGUAGES = ["python", "typescript", "java", "dotnet", "go"]

REQUIRED_FRAMEWORK_EMULATORS = (
    "FIRESTORE_EMULATOR_HOST",
    "PUBSUB_EMULATOR_HOST",
    "STORAGE_EMULATOR_HOST",
)

EMULATOR_ENV_VARS = (
    "FIRESTORE_EMULATOR_HOST",
    "PUBSUB_EMULATOR_HOST",
    "STORAGE_EMULATOR_HOST",
    "SPANNER_EMULATOR_HOST",
    "BIGTABLE_EMULATOR_HOST",
)

# Well-known local emulator credentials (not real cloud secrets).
COSMOS_EMULATOR_KEY = (
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
)
AZURITE_ACCOUNT_NAME = "devstoreaccount1"
AZURITE_ACCOUNT_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
SB_SAS_KEY_NAME = "RootManageSharedAccessKey"
SB_SAS_KEY_VALUE = "SAS_KEY_VALUE"

HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
}


def allocate_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_for_ready(url: str, timeout_s: float = 20.0) -> None:
    parts = urlsplit(url)
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while time.monotonic() < deadline:
        try:
            host = parts.hostname or "127.0.0.1"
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
    raise RuntimeError(f"Service at {url} did not become ready within {timeout_s}s ({last_err})")


def _read_chunked_http_body(rfile: Any) -> bytes:
    chunks: list[bytes] = []
    while True:
        line = rfile.readline()
        if not line:
            break
        size_token = line.strip().split(b";", 1)[0]
        chunk_size = int(size_token, 16)
        if chunk_size == 0:
            while True:
                tline = rfile.readline()
                if not tline or tline in (b"\r\n", b"\n"):
                    break
            break
        chunks.append(rfile.read(chunk_size))
        rfile.read(2)
    return b"".join(chunks)


class _TLSForwardServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        handler_cls: type[BaseHTTPRequestHandler],
        backend_port: int,
    ) -> None:
        self.backend_port = backend_port
        super().__init__(server_address, handler_cls)


class _TLSForwardHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _forward(self) -> None:
        srv: _TLSForwardServer = self.server  # type: ignore[assignment]
        raw_headers = list(self.headers.items())
        lower_hdrs = {k.lower(): v for k, v in raw_headers}
        if "chunked" in lower_hdrs.get("transfer-encoding", "").lower():
            req_body = _read_chunked_http_body(self.rfile)
        elif "content-length" in lower_hdrs:
            length = int(lower_hdrs["content-length"])
            req_body = self.rfile.read(length) if length > 0 else b""
        else:
            req_body = b""

        fwd_headers = {
            k: v
            for k, v in raw_headers
            if k.lower() not in HOP_BY_HOP_HEADERS and k.lower() not in ("expect", "content-length")
        }
        fwd_headers["Content-Length"] = str(len(req_body))
        fwd_headers["Connection"] = "close"
        fwd_headers["X-Forwarded-Proto"] = "https"

        conn = http.client.HTTPConnection("127.0.0.1", srv.backend_port, timeout=30)
        try:
            conn.request(self.command, self.path, body=req_body, headers=fwd_headers)
            resp = conn.getresponse()
            resp_headers = resp.getheaders()
            resp_body = b"" if (self.command == "HEAD" or resp.status in (204, 304)) else resp.read()
            status = resp.status
            reason = resp.reason
        finally:
            conn.close()

        self.send_response(status, reason)
        for k, v in resp_headers:
            kl = k.lower()
            if kl in HOP_BY_HOP_HEADERS or (kl == "content-length" and self.command != "HEAD"):
                continue
            safe_k = k.replace("\r", "").replace("\n", "")
            safe_v = v.replace("\r", "").replace("\n", "")
            self.send_header(safe_k, safe_v)
        if self.command != "HEAD" and status not in (204, 304):
            self.send_header("Content-Length", str(len(resp_body)))
        self.send_header("Connection", "close")
        self.end_headers()
        if self.command != "HEAD" and status not in (204, 304) and resp_body:
            self.wfile.write(resp_body)
        self.close_connection = True

    def do_GET(self) -> None:
        self._forward()

    def do_HEAD(self) -> None:
        self._forward()

    def do_POST(self) -> None:
        self._forward()

    def do_PUT(self) -> None:
        self._forward()

    def do_DELETE(self) -> None:
        self._forward()

    def do_PATCH(self) -> None:
        self._forward()


class _CosmosTLSProxy:
    def __init__(self, backend_port: int, certfile: Path, keyfile: Path) -> None:
        self._srv = _TLSForwardServer(("127.0.0.1", 0), _TLSForwardHandler, backend_port)
        ssl_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ssl_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ssl_ctx.load_cert_chain(certfile=str(certfile), keyfile=str(keyfile))
        self._srv.socket = ssl_ctx.wrap_socket(self._srv.socket, server_side=True)
        self.listen_port = self._srv.server_address[1]
        self._thread = threading.Thread(
            target=self._srv.serve_forever, name="cosmos-tls-proxy", daemon=True
        )

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._srv.shutdown()
        self._srv.server_close()
        self._thread.join(timeout=5)


def _is_truthy_env(val: str | None) -> bool:
    return (val or "").strip().lower() in ("1", "true", "yes")


def _resolve_mode(requested_mode: str) -> str:
    if requested_mode == "auto":
        if _is_truthy_env(os.environ.get("CI")):
            missing = [
                var for var in REQUIRED_FRAMEWORK_EMULATORS if not os.environ.get(var, "").strip()
            ]
            if missing:
                raise RuntimeError(
                    "CI is enabled and --mode=auto refuses to fall back to memory mode; "
                    f"missing required emulator env var(s): {', '.join(missing)}"
                )
            return "emulator"
        has_emulator = any(bool(os.environ.get(var, "").strip()) for var in EMULATOR_ENV_VARS)
        return "emulator" if has_emulator else "memory"
    if requested_mode == "emulator":
        missing = [
            var for var in REQUIRED_FRAMEWORK_EMULATORS if not os.environ.get(var, "").strip()
        ]
        if missing:
            raise RuntimeError(
                "--mode=emulator requires all framework emulator env vars "
                f"({', '.join(REQUIRED_FRAMEWORK_EMULATORS)}); missing: {', '.join(missing)}"
            )
    return requested_mode


def _build_binaries(bin_dir: Path) -> dict[str, Path]:
    env = os.environ.copy()
    env["GOTOOLCHAIN"] = "local"
    env.setdefault("GOWORK", "off")

    built: dict[str, Path] = {}
    mock_bin = bin_dir / "mockgcp"
    subprocess.run(
        ["go", "build", "-o", str(mock_bin), "./cmd/mockgcp"],
        cwd=REPO_ROOT / "conformance" / "mockgcp",
        env=env,
        check=True,
    )
    built["mockgcp"] = mock_bin

    for bridge in BRIDGE_NAMES:
        out_bin = bin_dir / bridge
        subprocess.run(
            ["go", "build", "-o", str(out_bin), f"./cmd/{bridge}"],
            cwd=REPO_ROOT / "bridges",
            env=env,
            check=True,
        )
        built[bridge] = out_bin
    return built


def _run_with_process_group_timeout(
    cmd: list[str],
    cwd: Path,
    env: dict[str, str],
    timeout_s: int,
) -> subprocess.CompletedProcess[str]:
    proc = subprocess.Popen(
        cmd,
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired as exc:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        stdout, stderr = proc.communicate()
        raise subprocess.TimeoutExpired(cmd=cmd, timeout=timeout_s, output=stdout, stderr=stderr) from exc
    return subprocess.CompletedProcess(
        args=cmd, returncode=proc.returncode, stdout=stdout, stderr=stderr
    )


def _parse_junit_xml(xml_paths: list[Path]) -> tuple[int, int, list[dict[str, Any]]]:
    passed = 0
    failed = 0
    tests: list[dict[str, Any]] = []
    for p in xml_paths:
        if not p.is_file():
            continue
        tree = ET.parse(p)
        root = tree.getroot()
        for tc in root.iter("testcase"):
            name = tc.attrib.get("name", "unknown")
            dur_ms = int(round(float(tc.attrib.get("time", "0")) * 1000))
            fail_node = tc.find("failure")
            if fail_node is None:
                fail_node = tc.find("error")
            if fail_node is not None:
                failed += 1
                tests.append(
                    {
                        "name": name,
                        "status": "fail",
                        "durationMs": dur_ms,
                        "error": (fail_node.attrib.get("message") or fail_node.text or "")[:400],
                    }
                )
            else:
                passed += 1
                tests.append({"name": name, "status": "pass", "durationMs": dur_ms})
    return passed, failed, tests


def _parse_last_json_line(stdout: str) -> dict[str, Any] | None:
    for ln in reversed([x.strip() for x in stdout.splitlines() if x.strip()]):
        if ln.startswith("{") and ln.endswith("}"):
            try:
                return json.loads(ln)
            except json.JSONDecodeError:
                continue
    return None


def _run_language(
    lang: str,
    scratch_dir: Path,
    base_env: dict[str, str],
    timeout_s: int,
) -> dict[str, Any]:
    src_dir = FRAMEWORKS_DIR / lang
    env = base_env.copy()
    env["FRAMEWORKS_LANG"] = lang
    env["FRAMEWORKS_SB_QUEUE"] = f"fw-{lang}"
    env["FRAMEWORKS_RUN_ID"] = f"f-{lang[:2]}-{int(time.time()) % 100000}"

    t0 = time.monotonic()
    try:
        if lang == "python":
            venv_dir = scratch_dir / "py-venv"
            junit_xml = scratch_dir / "pytest-results.xml"
            env["UV_PROJECT_ENVIRONMENT"] = str(venv_dir)
            env["PYTHONDONTWRITEBYTECODE"] = "1"
            subprocess.run(
                ["uv", "sync", "--frozen"],
                cwd=src_dir,
                env=env,
                check=True,
                capture_output=True,
                text=True,
            )
            proc = _run_with_process_group_timeout(
                [
                    "uv",
                    "run",
                    "--frozen",
                    "pytest",
                    "-v",
                    "-o",
                    f"cache_dir={scratch_dir / 'pytest-cache'}",
                    f"--junitxml={junit_xml}",
                    "test_frameworks.py",
                ],
                cwd=src_dir,
                env=env,
                timeout_s=timeout_s,
            )
            elapsed = round(time.monotonic() - t0, 3)
            passed, failed, tests = _parse_junit_xml([junit_xml])
            ok = proc.returncode == 0 and passed > 0 and failed == 0
            return {
                "language": "python",
                "status": "pass" if ok else "fail",
                "passed": passed,
                "failed": failed,
                "total": passed + failed,
                "durationSec": elapsed,
                "tests": tests,
                "error": "" if ok else ((proc.stderr or "") + "\n" + (proc.stdout or ""))[-2500:],
            }

        if lang == "typescript":
            proj = scratch_dir / "ts-proj"
            shutil.copytree(
                src_dir,
                proj,
                ignore=shutil.ignore_patterns("node_modules", "dist"),
            )
            subprocess.run(
                ["pnpm", "install", "--frozen-lockfile"],
                cwd=proj,
                env=env,
                check=True,
                capture_output=True,
                text=True,
            )
            subprocess.run(
                ["pnpm", "exec", "tsc", "--noEmit"],
                cwd=proj,
                env=env,
                check=True,
                capture_output=True,
                text=True,
            )
            proc = _run_with_process_group_timeout(
                ["pnpm", "exec", "tsx", "frameworks.ts"],
                cwd=proj,
                env=env,
                timeout_s=timeout_s,
            )
            elapsed = round(time.monotonic() - t0, 3)
            parsed = _parse_last_json_line(proc.stdout)
            if proc.returncode != 0 or parsed is None:
                return {
                    "language": "typescript",
                    "status": "fail",
                    "passed": parsed.get("passed", 0) if parsed else 0,
                    "failed": parsed.get("failed", 1) if parsed else 1,
                    "total": parsed.get("total", 0) if parsed else 0,
                    "durationSec": elapsed,
                    "tests": parsed.get("tests", []) if parsed else [],
                    "error": ((proc.stderr or "") + "\n" + (proc.stdout or ""))[-2500:],
                }
            parsed["durationSec"] = elapsed
            return parsed

        if lang == "java":
            proj = scratch_dir / "java-proj"
            target_dir = scratch_dir / "java-target"
            shutil.copytree(src_dir, proj, ignore=shutil.ignore_patterns("target"))
            mvn_cmd = ["mvn", "-B", f"-Dframeworks.build.dir={target_dir}"]
            arg_line = env.pop("FRAMEWORKS_JAVA_ARGLINE", "").strip()
            if arg_line:
                mvn_cmd.append(f"-DargLine={arg_line}")
            mvn_cmd.append("test")
            proc = _run_with_process_group_timeout(
                mvn_cmd,
                cwd=proj,
                env=env,
                timeout_s=timeout_s,
            )
            elapsed = round(time.monotonic() - t0, 3)
            xmls = sorted((target_dir / "surefire-reports").glob("TEST-*.xml"))
            passed, failed, tests = _parse_junit_xml(xmls)
            ok = proc.returncode == 0 and passed > 0 and failed == 0
            return {
                "language": "java",
                "status": "pass" if ok else "fail",
                "passed": passed,
                "failed": failed,
                "total": passed + failed,
                "durationSec": elapsed,
                "tests": tests,
                "error": "" if ok else ((proc.stderr or "") + "\n" + (proc.stdout or ""))[-2500:],
            }

        if lang == "dotnet":
            proj = scratch_dir / "dotnet-proj"
            shutil.copytree(src_dir, proj, ignore=shutil.ignore_patterns("bin", "obj"))
            subprocess.run(
                ["dotnet", "build", str(proj / "Frameworks.csproj"), "--nologo", "-v", "q"],
                cwd=proj,
                env=env,
                check=True,
                capture_output=True,
                text=True,
            )
            proc = _run_with_process_group_timeout(
                ["dotnet", "run", "--no-build", "--project", str(proj / "Frameworks.csproj")],
                cwd=proj,
                env=env,
                timeout_s=timeout_s,
            )
            elapsed = round(time.monotonic() - t0, 3)
            parsed = _parse_last_json_line(proc.stdout)
            if proc.returncode != 0 or parsed is None:
                return {
                    "language": "dotnet",
                    "status": "fail",
                    "passed": parsed.get("passed", 0) if parsed else 0,
                    "failed": parsed.get("failed", 1) if parsed else 1,
                    "total": parsed.get("total", 0) if parsed else 0,
                    "durationSec": elapsed,
                    "tests": parsed.get("tests", []) if parsed else [],
                    "error": ((proc.stderr or "") + "\n" + (proc.stdout or ""))[-2500:],
                }
            parsed["durationSec"] = elapsed
            return parsed

        if lang == "go":
            env["GOTOOLCHAIN"] = "local"
            env["GOWORK"] = "off"
            proc = _run_with_process_group_timeout(
                ["go", "test", "-v", "-count=1", "."],
                cwd=src_dir,
                env=env,
                timeout_s=timeout_s,
            )
            elapsed = round(time.monotonic() - t0, 3)
            tests: list[dict[str, Any]] = []
            passed = 0
            failed = 0
            for ln in proc.stdout.splitlines():
                m = re.match(r"^---\s+(PASS|FAIL):\s+(\S+)\s+\(([0-9.]+)s\)", ln.strip())
                if m:
                    st = "pass" if m.group(1) == "PASS" else "fail"
                    if st == "pass":
                        passed += 1
                    else:
                        failed += 1
                    tests.append(
                        {
                            "name": m.group(2),
                            "status": st,
                            "durationMs": int(round(float(m.group(3)) * 1000)),
                        }
                    )
            ok = proc.returncode == 0 and passed > 0 and failed == 0
            return {
                "language": "go",
                "status": "pass" if ok else "fail",
                "passed": passed,
                "failed": failed,
                "total": passed + failed,
                "durationSec": elapsed,
                "tests": tests,
                "error": "" if ok else ((proc.stderr or "") + "\n" + (proc.stdout or ""))[-2500:],
            }

        raise ValueError(f"Unsupported language: {lang}")
    except subprocess.TimeoutExpired as exc:
        elapsed = round(time.monotonic() - t0, 3)
        stderr_txt = (
            exc.stderr.decode("utf-8", errors="replace")
            if isinstance(exc.stderr, bytes)
            else (exc.stderr or "")
        )
        return {
            "language": lang,
            "status": "fail",
            "passed": 0,
            "failed": 1,
            "total": 1,
            "durationSec": elapsed,
            "tests": [],
            "error": f"timeout after {timeout_s}s; stderr={stderr_txt.strip()[-1000:]}",
        }
    except subprocess.CalledProcessError as exc:
        elapsed = round(time.monotonic() - t0, 3)
        combined = (exc.stderr or "") + "\n" + (exc.stdout or "")
        return {
            "language": lang,
            "status": "fail",
            "passed": 0,
            "failed": 1,
            "total": 1,
            "durationSec": elapsed,
            "tests": [],
            "error": f"command {exc.cmd} exited {exc.returncode}: {combined.strip()[-2000:]}",
        }


def _http_call(
    port: int,
    method: str,
    path: str,
    headers: dict[str, str] | None = None,
    body: bytes | str | None = None,
) -> tuple[int, dict[str, str], bytes]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        payload = body.encode("utf-8") if isinstance(body, str) else body
        conn.request(method, path, body=payload, headers=headers or {})
        resp = conn.getresponse()
        resp_body = resp.read()
        resp_hdrs = {k.lower(): v for k, v in resp.getheaders()}
        return resp.status, resp_hdrs, resp_body
    finally:
        conn.close()


def _run_cpguard_discovery_check(
    resolved_mode: str,
    bins: dict[str, Path],
    logs_dir: Path,
    mockgcp_port: int,
    rw_bridge_ports: dict[str, int],
) -> dict[str, Any]:
    """Verify Gap (c): AUTO_PROVISION_DEV=false boot-time discovery & cpguard DDL denial."""
    t0 = time.monotonic()
    ro_procs: list[subprocess.Popen[str]] = []
    ro_logs: list[Any] = []
    tests: list[dict[str, Any]] = []
    passed = 0
    failed = 0

    def record(name: str, fn: Any) -> None:
        nonlocal passed, failed
        c0 = time.monotonic()
        try:
            fn()
            passed += 1
            tests.append(
                {
                    "name": name,
                    "status": "pass",
                    "durationMs": int(round((time.monotonic() - c0) * 1000)),
                }
            )
        except Exception as exc:  # noqa: BLE001 — test runner records arbitrary check failures
            failed += 1
            tests.append(
                {
                    "name": name,
                    "status": "fail",
                    "durationMs": int(round((time.monotonic() - c0) * 1000)),
                    "error": str(exc)[:400],
                }
            )

    try:
        # 1. Pre-seed queue and bucket via running AUTO_PROVISION_DEV=true bridges
        #    (persisted in Pub/Sub and fake-gcs-server in emulator mode).
        st_q, _, body_q = _http_call(
            rw_bridge_ports["aws-sqs-sns"],
            "POST",
            "/",
            headers={
                "Content-Type": "application/x-amz-json-1.0",
                "X-Amz-Target": "AmazonSQS.CreateQueue",
                "X-Amzn-Query-Mode": "true",
            },
            body=json.dumps({"QueueName": "fw-cpguard-seeded-q"}),
        )
        if st_q != 200:
            raise RuntimeError(
                f"Pre-seed SQS CreateQueue failed: status={st_q} body={body_q.decode('utf-8', 'replace')}"
            )

        st_b, _, body_b = _http_call(
            rw_bridge_ports["aws-s3-advanced"],
            "PUT",
            "/fw-cpguard-seeded-bkt",
        )
        if st_b not in (200, 409):
            raise RuntimeError(
                f"Pre-seed S3 CreateBucket failed: status={st_b} body={body_b.decode('utf-8', 'replace')}"
            )

        # 2. Launch fresh AUTO_PROVISION_DEV=false instances on free ports.
        ro_targets = ("aws-dynamodb", "aws-sqs-sns", "aws-s3-advanced")
        ro_ports = {b: allocate_free_port() for b in ro_targets}
        gcp_proj = os.environ.get("GCP_PROJECT_ID", "demo-project")

        for bridge in ro_targets:
            env = os.environ.copy()
            if resolved_mode == "memory":
                for emu_var in EMULATOR_ENV_VARS:
                    env.pop(emu_var, None)
                env["BRIDGE_STORE_DRIVER"] = "memory"
            else:
                env.pop("BRIDGE_STORE_DRIVER", None)

            env.update(
                {
                    "BRIDGE_LISTEN_ADDR": f"127.0.0.1:{ro_ports[bridge]}",
                    "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                    "AUTO_PROVISION_DEV": "false",
                    "ALLOW_DESTRUCTIVE_DEV": "false",
                    "BRIDGE_SEMANTIC_MODE": "strict",
                    "GCP_PROJECT_ID": gcp_proj,
                    "MOCKGCP_ENDPOINT": f"http://127.0.0.1:{mockgcp_port}",
                    "BRIDGE_PUBLIC_ENDPOINT": f"http://127.0.0.1:{ro_ports[bridge]}",
                }
            )
            if bridge == "aws-dynamodb":
                env["DDB_TABLES_JSON"] = json.dumps(
                    [{"name": "fw-cpguard-seeded-tbl", "pk": {"name": "PK", "type": "S"}}]
                )
            elif bridge == "aws-sqs-sns":
                env["BRIDGE_SEED_E2E_TOPOLOGY"] = "false"
                if resolved_mode == "memory":
                    env["SQS_QUEUES_JSON"] = json.dumps([{"name": "fw-cpguard-seeded-q"}])
                else:
                    env.pop("SQS_QUEUES_JSON", None)
            elif bridge == "aws-s3-advanced":
                if resolved_mode == "memory":
                    env["E2E_S3_BUCKET"] = "fw-cpguard-seeded-bkt"
                else:
                    env.pop("E2E_S3_BUCKET", None)

            lf = open(logs_dir / f"{bridge}-cpguard-ro.log", "w", encoding="utf-8")
            ro_logs.append(lf)
            proc = subprocess.Popen(
                [str(bins[bridge])],
                env=env,
                stdout=lf,
                stderr=subprocess.STDOUT,
                text=True,
            )
            ro_procs.append(proc)

        for bridge in ro_targets:
            wait_for_ready(f"http://127.0.0.1:{ro_ports[bridge]}/healthz/ready")

        # 3. Startup discovery checks (must succeed with HTTP 200).
        def check_ddb_describe() -> None:
            st, _, body = _http_call(
                ro_ports["aws-dynamodb"],
                "POST",
                "/",
                headers={
                    "Content-Type": "application/x-amz-json-1.0",
                    "X-Amz-Target": "DynamoDB_20120810.DescribeTable",
                },
                body=json.dumps({"TableName": "fw-cpguard-seeded-tbl"}),
            )
            if st != 200:
                raise AssertionError(f"DescribeTable status={st}, body={body.decode('utf-8', 'replace')}")
            doc = json.loads(body.decode("utf-8"))
            if doc.get("Table", {}).get("TableName") != "fw-cpguard-seeded-tbl":
                raise AssertionError(f"Unexpected DescribeTable response: {doc}")

        def check_sqs_get_url() -> None:
            st, _, body = _http_call(
                ro_ports["aws-sqs-sns"],
                "POST",
                "/",
                headers={
                    "Content-Type": "application/x-amz-json-1.0",
                    "X-Amz-Target": "AmazonSQS.GetQueueUrl",
                    "X-Amzn-Query-Mode": "true",
                },
                body=json.dumps({"QueueName": "fw-cpguard-seeded-q"}),
            )
            if st != 200:
                raise AssertionError(f"GetQueueUrl status={st}, body={body.decode('utf-8', 'replace')}")
            doc = json.loads(body.decode("utf-8"))
            if not str(doc.get("QueueUrl", "")).endswith("/fw-cpguard-seeded-q"):
                raise AssertionError(f"Unexpected GetQueueUrl response: {doc}")

        def check_s3_head_bucket() -> None:
            st, _, body = _http_call(
                ro_ports["aws-s3-advanced"],
                "HEAD",
                "/fw-cpguard-seeded-bkt",
            )
            if st != 200:
                raise AssertionError(f"HeadBucket status={st}, body={body.decode('utf-8', 'replace')}")

        # 4. Mutating DDL denial checks (status >= 400 + X-Bridge-Error-Origin: bridge-cpguard).
        def check_ddb_create_denied() -> None:
            st, hdrs, body = _http_call(
                ro_ports["aws-dynamodb"],
                "POST",
                "/",
                headers={
                    "Content-Type": "application/x-amz-json-1.0",
                    "X-Amz-Target": "DynamoDB_20120810.CreateTable",
                },
                body=json.dumps(
                    {
                        "TableName": "fw-cpguard-denied-tbl",
                        "KeySchema": [{"AttributeName": "PK", "KeyType": "HASH"}],
                        "AttributeDefinitions": [{"AttributeName": "PK", "AttributeType": "S"}],
                        "BillingMode": "PAY_PER_REQUEST",
                    }
                ),
            )
            origin = hdrs.get("x-bridge-error-origin", "")
            if st < 400 or origin != "bridge-cpguard":
                raise AssertionError(
                    f"CreateTable got status={st} origin={origin!r} body={body.decode('utf-8', 'replace')}"
                )

        def check_sqs_create_denied() -> None:
            st, hdrs, body = _http_call(
                ro_ports["aws-sqs-sns"],
                "POST",
                "/",
                headers={
                    "Content-Type": "application/x-amz-json-1.0",
                    "X-Amz-Target": "AmazonSQS.CreateQueue",
                    "X-Amzn-Query-Mode": "true",
                },
                body=json.dumps({"QueueName": "fw-cpguard-denied-q"}),
            )
            origin = hdrs.get("x-bridge-error-origin", "")
            if st < 400 or origin != "bridge-cpguard":
                raise AssertionError(
                    f"CreateQueue got status={st} origin={origin!r} body={body.decode('utf-8', 'replace')}"
                )

        def check_s3_create_denied() -> None:
            st, hdrs, body = _http_call(
                ro_ports["aws-s3-advanced"],
                "PUT",
                "/fw-cpguard-denied-bkt",
            )
            origin = hdrs.get("x-bridge-error-origin", "")
            if st < 400 or origin != "bridge-cpguard":
                raise AssertionError(
                    f"CreateBucket got status={st} origin={origin!r} body={body.decode('utf-8', 'replace')}"
                )

        record("cpguard_ro_ddb_describe_table_seeded", check_ddb_describe)
        record("cpguard_ro_sqs_get_queue_url_seeded", check_sqs_get_url)
        record("cpguard_ro_s3_head_bucket_seeded", check_s3_head_bucket)
        record("cpguard_ro_ddb_create_table_denied_origin", check_ddb_create_denied)
        record("cpguard_ro_sqs_create_queue_denied_origin", check_sqs_create_denied)
        record("cpguard_ro_s3_create_bucket_denied_origin", check_s3_create_denied)

        elapsed = round(time.monotonic() - t0, 3)
        ok = failed == 0 and passed > 0
        return {
            "language": "cpguard-discovery",
            "status": "pass" if ok else "fail",
            "passed": passed,
            "failed": failed,
            "total": passed + failed,
            "durationSec": elapsed,
            "tests": tests,
            "error": "" if ok else "One or more AUTO_PROVISION_DEV=false cpguard discovery checks failed",
        }
    except Exception as exc:  # noqa: BLE001 — top-level runner converts unexpected failures to report JSON
        elapsed = round(time.monotonic() - t0, 3)
        return {
            "language": "cpguard-discovery",
            "status": "fail",
            "passed": passed,
            "failed": max(failed, 1),
            "total": passed + max(failed, 1),
            "durationSec": elapsed,
            "tests": tests,
            "error": str(exc),
        }
    finally:
        for p in reversed(ro_procs):
            if p.poll() is None:
                p.terminate()
        for p in reversed(ro_procs):
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=5)
        for lf in ro_logs:
            lf.close()


def format_markdown_report(
    mode: str,
    results: dict[str, dict[str, Any]],
) -> str:
    all_pass = all(res.get("status") == "pass" for res in results.values()) and bool(results)
    lines = [
        "# Polyglot ORM & Framework Conformance Report (F34)",
        "",
        f"- **Backend Mode**: `{mode}`",
        f"- **Overall Status**: `{'PASS' if all_pass else 'FAIL'}`",
        "",
        "## Per-Language Framework Matrix",
        "",
        "| Language | Status | Tests Passed | Duration (s) |",
        "|---|---|---|---|",
    ]
    for lang, res in results.items():
        passed = int(res.get("passed", 0))
        total = int(res.get("total", 0))
        lines.append(
            f"| `{lang}` | `{str(res.get('status', 'fail')).upper()}` | `{passed}/{total}` | `{res.get('durationSec', 0)}` |"
        )

    lines.extend(["", "## Test Case Breakdown", ""])
    for lang, res in results.items():
        lines.append(f"### `{lang}`")
        lines.append("")
        tests = res.get("tests") or []
        if not tests:
            lines.append(f"- Status: `{res.get('status', 'fail')}`")
        for tc in tests:
            lines.append(
                f"- `{tc.get('name')}`: `{str(tc.get('status', 'fail')).upper()}` ({tc.get('durationMs', 0)} ms)"
            )
            if tc.get("error"):
                lines.append(f"  - Error: `{tc['error']}`")
        if res.get("error"):
            lines.extend(["", "```", str(res["error"]).strip(), "```"])
        lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def run_frameworks(
    mode: str = "auto",
    languages: list[str] | None = None,
    report_out: Path | None = None,
    timeout_sec: int = 180,
) -> int:
    resolved_mode = _resolve_mode(mode)
    selected_langs = languages or list(LANGUAGES)

    procs: list[subprocess.Popen[str]] = []
    log_files: list[Any] = []
    tls_proxy: _CosmosTLSProxy | None = None

    with tempfile.TemporaryDirectory(prefix="frameworks-suite-") as tmp_root_str:
        tmp_root = Path(tmp_root_str)
        bin_dir = tmp_root / "bin"
        logs_dir = tmp_root / "logs"
        scratch_dir = tmp_root / "runners"
        bin_dir.mkdir(parents=True, exist_ok=True)
        logs_dir.mkdir(parents=True, exist_ok=True)
        scratch_dir.mkdir(parents=True, exist_ok=True)

        print(
            f"Building mockgcp and {len(BRIDGE_NAMES)} Stage 1 Go bridges (mode={resolved_mode})...",
            flush=True,
        )
        bins = _build_binaries(bin_dir)

        mockgcp_port = allocate_free_port()
        bridge_ports = {b: allocate_free_port() for b in BRIDGE_NAMES}
        sb_amqp_port = allocate_free_port()

        try:
            mock_log = open(logs_dir / "mockgcp.log", "w", encoding="utf-8")
            log_files.append(mock_log)
            mock_proc = subprocess.Popen(
                [str(bins["mockgcp"]), "--listen", f"127.0.0.1:{mockgcp_port}"],
                stdout=mock_log,
                stderr=subprocess.STDOUT,
                text=True,
            )
            procs.append(mock_proc)
            wait_for_ready(f"http://127.0.0.1:{mockgcp_port}/healthz/ready")

            sb_queues = json.dumps(
                [
                    {"name": f"fw-{lang}", "lockDurationSeconds": 60, "maxDeliveryCount": 10}
                    for lang in selected_langs
                ]
            )

            for bridge in BRIDGE_NAMES:
                env = os.environ.copy()
                if resolved_mode == "memory":
                    for emu_var in EMULATOR_ENV_VARS:
                        env.pop(emu_var, None)
                    env["BRIDGE_STORE_DRIVER"] = "memory"
                else:
                    env.pop("BRIDGE_STORE_DRIVER", None)

                env.update(
                    {
                        "BRIDGE_LISTEN_ADDR": f"127.0.0.1:{bridge_ports[bridge]}",
                        "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                        "AUTO_PROVISION_DEV": "true",
                        "BRIDGE_SEMANTIC_MODE": "strict",
                        "GCP_PROJECT_ID": os.environ.get("GCP_PROJECT_ID", "demo-project"),
                        "MOCKGCP_ENDPOINT": f"http://127.0.0.1:{mockgcp_port}",
                        "AZURE_STORAGE_ACCOUNT": AZURITE_ACCOUNT_NAME,
                        "BRIDGE_PUBLIC_ENDPOINT": f"http://127.0.0.1:{bridge_ports[bridge]}",
                    }
                )
                if bridge == "azure-servicebus-queues":
                    env["AMQP_TCP_ADDR"] = f"127.0.0.1:{sb_amqp_port}"
                    env["SB_QUEUES_JSON"] = sb_queues

                blog = open(logs_dir / f"{bridge}.log", "w", encoding="utf-8")
                log_files.append(blog)
                bp = subprocess.Popen(
                    [str(bins[bridge])],
                    env=env,
                    stdout=blog,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                procs.append(bp)

            for bridge in BRIDGE_NAMES:
                wait_for_ready(f"http://127.0.0.1:{bridge_ports[bridge]}/healthz/ready")

            cosmos_https_endpoint = ""
            java_truststore_opts = ""
            openssl_bin = shutil.which("openssl")
            keytool_bin = shutil.which("keytool")
            if not keytool_bin:
                java_bin = shutil.which("java")
                if java_bin:
                    cand = Path(java_bin).resolve().parent / "keytool"
                    if cand.is_file():
                        keytool_bin = str(cand)
            if "java" in selected_langs and openssl_bin and keytool_bin:
                cert_path = tmp_root / "cosmos-fw.crt"
                key_path = tmp_root / "cosmos-fw.key"
                p12_path = tmp_root / "cosmos-fw.p12"
                subprocess.run(
                    [
                        openssl_bin,
                        "req",
                        "-x509",
                        "-newkey",
                        "rsa:2048",
                        "-keyout",
                        str(key_path),
                        "-out",
                        str(cert_path),
                        "-days",
                        "1",
                        "-nodes",
                        "-subj",
                        "/CN=127.0.0.1",
                        "-addext",
                        "subjectAltName=IP:127.0.0.1,DNS:localhost",
                    ],
                    check=True,
                    capture_output=True,
                )
                subprocess.run(
                    [
                        keytool_bin,
                        "-importcert",
                        "-noprompt",
                        "-alias",
                        "fw-cosmos",
                        "-file",
                        str(cert_path),
                        "-keystore",
                        str(p12_path),
                        "-storetype",
                        "PKCS12",
                        "-storepass",
                        "changeit",
                    ],
                    check=True,
                    capture_output=True,
                )
                tls_proxy = _CosmosTLSProxy(
                    backend_port=bridge_ports["azure-cosmos-nosql"],
                    certfile=cert_path,
                    keyfile=key_path,
                )
                tls_proxy.start()
                cosmos_https_endpoint = f"https://127.0.0.1:{tls_proxy.listen_port}"
                java_truststore_opts = (
                    f"-Djavax.net.ssl.trustStore={p12_path} "
                    "-Djavax.net.ssl.trustStorePassword=changeit"
                )

            sb_conn = (
                f"Endpoint=sb://127.0.0.1:{sb_amqp_port}/;"
                f"SharedAccessKeyName={SB_SAS_KEY_NAME};"
                f"SharedAccessKey={SB_SAS_KEY_VALUE};"
                f"UseDevelopmentEmulator=true;"
            )
            blob_conn = (
                f"DefaultEndpointsProtocol=http;"
                f"AccountName={AZURITE_ACCOUNT_NAME};"
                f"AccountKey={AZURITE_ACCOUNT_KEY};"
                f"BlobEndpoint=http://127.0.0.1:{bridge_ports['azure-blob-storage']}/{AZURITE_ACCOUNT_NAME};"
            )

            base_env = os.environ.copy()
            base_env.update(
                {
                    "AWS_ACCESS_KEY_ID": "test",
                    "AWS_SECRET_ACCESS_KEY": "test",
                    "AWS_REGION": "us-east-1",
                    "AWS_DEFAULT_REGION": "us-east-1",
                    "AWS_EC2_METADATA_DISABLED": "true",
                    "FRAMEWORKS_DDB_ENDPOINT": f"http://127.0.0.1:{bridge_ports['aws-dynamodb']}",
                    "FRAMEWORKS_SQS_ENDPOINT": f"http://127.0.0.1:{bridge_ports['aws-sqs-sns']}",
                    "FRAMEWORKS_S3_ENDPOINT": f"http://127.0.0.1:{bridge_ports['aws-s3-advanced']}",
                    "FRAMEWORKS_COSMOS_ENDPOINT": f"http://127.0.0.1:{bridge_ports['azure-cosmos-nosql']}",
                    "FRAMEWORKS_COSMOS_HTTPS_ENDPOINT": cosmos_https_endpoint,
                    "FRAMEWORKS_COSMOS_KEY": COSMOS_EMULATOR_KEY,
                    "FRAMEWORKS_SB_CONNECTION_STRING": sb_conn,
                    "FRAMEWORKS_SB_HTTP_ENDPOINT": f"http://127.0.0.1:{bridge_ports['azure-servicebus-queues']}",
                    "FRAMEWORKS_BLOB_ENDPOINT": f"http://127.0.0.1:{bridge_ports['azure-blob-storage']}/{AZURITE_ACCOUNT_NAME}",
                    "FRAMEWORKS_BLOB_CONNECTION_STRING": blob_conn,
                    "FRAMEWORKS_SECRETS_ENDPOINT": f"http://127.0.0.1:{bridge_ports['secrets-config-kms']}",
                }
            )
            if java_truststore_opts:
                base_env["FRAMEWORKS_JAVA_ARGLINE"] = java_truststore_opts

            results: dict[str, dict[str, Any]] = {}
            for lang in selected_langs:
                print(f"Running framework conformance suite for {lang}...", flush=True)
                results[lang] = _run_language(
                    lang=lang,
                    scratch_dir=scratch_dir,
                    base_env=base_env,
                    timeout_s=timeout_sec,
                )
                print(
                    f"  -> {lang}: {results[lang].get('status')} "
                    f"({results[lang].get('passed', 0)}/{results[lang].get('total', 0)}, "
                    f"{results[lang].get('durationSec')}s)",
                    flush=True,
                )

            print("Running AUTO_PROVISION_DEV=false cpguard boot-time discovery check...", flush=True)
            results["cpguard-discovery"] = _run_cpguard_discovery_check(
                resolved_mode=resolved_mode,
                bins=bins,
                logs_dir=logs_dir,
                mockgcp_port=mockgcp_port,
                rw_bridge_ports=bridge_ports,
            )
            print(
                f"  -> cpguard-discovery: {results['cpguard-discovery'].get('status')} "
                f"({results['cpguard-discovery'].get('passed', 0)}/{results['cpguard-discovery'].get('total', 0)}, "
                f"{results['cpguard-discovery'].get('durationSec')}s)",
                flush=True,
            )
        finally:
            if tls_proxy is not None:
                tls_proxy.stop()
            for p in reversed(procs):
                if p.poll() is None:
                    p.terminate()
            for p in reversed(procs):
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait(timeout=5)
            for lf in log_files:
                lf.close()

    report_md = format_markdown_report(resolved_mode, results)
    if report_out is not None:
        report_out.parent.mkdir(parents=True, exist_ok=True)
        report_out.write_text(report_md, encoding="utf-8")

    print(report_md, flush=True)
    all_pass = all(res.get("status") == "pass" for res in results.values()) and bool(results)
    return 0 if all_pass else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Polyglot ORM & Framework Conformance Runner")
    parser.add_argument(
        "--mode",
        choices=("auto", "memory", "emulator"),
        default="auto",
        help="Bridge backend mode (default: auto)",
    )
    parser.add_argument(
        "--languages",
        default=",".join(LANGUAGES),
        help="Comma-separated list of languages to execute (default: all 5)",
    )
    parser.add_argument(
        "--report-out",
        type=Path,
        default=None,
        help="Markdown conformance report output path",
    )
    parser.add_argument(
        "--timeout-sec",
        type=int,
        default=180,
        help="Per-language execution timeout in seconds (default: 180)",
    )
    args = parser.parse_args()

    langs = [x.strip() for x in args.languages.split(",") if x.strip()]
    for lang in langs:
        if lang not in LANGUAGES:
            print(f"Unsupported language {lang!r}; valid: {LANGUAGES}", file=sys.stderr)
            return 2

    return run_frameworks(
        mode=args.mode,
        languages=langs,
        report_out=args.report_out,
        timeout_sec=args.timeout_sec,
    )


if __name__ == "__main__":
    raise SystemExit(main())

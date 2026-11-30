#!/usr/bin/env python3
"""End-to-end F43 Serverless Event-Envelope (5 languages) & ASL Conformance Runner.

Runs completely offline at $0 cost and < 30s wall-clock time:
1. Verifies clean-room SPDX allowlist, pinned commit SHAs, 8 event fixtures, and 5 ASL files.
2. Builds temporary binaries (mockgcp, serverless-runtime-shims, bridge-asl-transpiler)
   inside a TemporaryDirectory (never leaving compiled binaries in the repository).
3. Boots live mockgcp + serverless-runtime-shims on ephemeral localhost ports.
4. Gate 1 (Events, 5 Languages): Feeds GCP HTTP / Pub/Sub Push / Eventarc CloudEvents /
   Azure triggers into serverless-runtime-shims, reads translated Lambda Runtime API payloads
   from /2018-06-01/runtime/invocation/next, verifies batchItemFailures (500 non-empty vs
   200 empty/omitted), and concurrently validates all 8 events/*.json fixtures + live
   translated payloads across Go, Python, TypeScript, Java, and .NET official SDKs.
5. Gate 2 (ASL Transpiler + mockgcp Evaluator): Transpiles all 5 .asl.json state machines
   via bridge-asl-transpiler, registers each .workflows.yaml in live mockgcp, executes all
   24 vectors in asl/asl_vectors.v1.json against a local mock task HTTP server, and asserts
   exact JSON equality against expectedOutput / expectedError.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request

CORPUS_DIR = Path(__file__).resolve().parent
REPO_ROOT = CORPUS_DIR.parents[1]
EVENTS_DIR = CORPUS_DIR / "events"
ASL_DIR = CORPUS_DIR / "asl"

ALLOWED_SPDX = frozenset({"Apache-2.0", "MIT", "MIT-0", "BSD-3-Clause"})


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_for_ready(url: str, proc: subprocess.Popen[bytes], name: str, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_err: str = ""
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=2)
            raise RuntimeError(
                f"{name} exited prematurely with rc={proc.returncode}:\n"
                f"stdout: {out.decode('utf-8', 'replace')}\n"
                f"stderr: {err.decode('utf-8', 'replace')}"
            )
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return
        except Exception as exc:
            last_err = str(exc)
        time.sleep(0.1)
    raise TimeoutError(f"{name} failed readiness check at {url} within {timeout_s}s ({last_err})")


def _terminate_proc(proc: subprocess.Popen[bytes] | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=3.0)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2.0)


def _http_request(
    method: str,
    url: str,
    headers: dict[str, str] | None = None,
    json_body: Any = None,
    timeout_s: float = 10.0,
) -> tuple[int, dict[str, str], bytes]:
    hdrs = dict(headers or {})
    data: bytes | None = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return resp.status, {k.lower(): v for k, v in resp.headers.items()}, resp.read()
    except urllib.error.HTTPError as err:
        return err.code, {k.lower(): v for k, v in err.headers.items()}, err.read()


def _strict_json_equal(actual: Any, expected: Any) -> bool:
    """Compare JSON values with strict bool vs int distinction (Python True == 1 otherwise)."""
    if type(actual) is bool or type(expected) is bool:
        return type(actual) is type(expected) and actual == expected
    if isinstance(actual, (int, float)) and isinstance(expected, (int, float)):
        return actual == expected
    if type(actual) is not type(expected):
        return False
    if isinstance(actual, dict):
        if set(actual.keys()) != set(expected.keys()):
            return False
        return all(_strict_json_equal(actual[k], expected[k]) for k in actual)
    if isinstance(actual, list):
        if len(actual) != len(expected):
            return False
        return all(_strict_json_equal(a, e) for a, e in zip(actual, expected))
    return actual == expected


def _verify_corpus() -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    cmd = [sys.executable, str(CORPUS_DIR / "import_asl_and_events.py"), "--verify-only"]
    res = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"import_asl_and_events.py --verify-only failed:\n{res.stdout}\n{res.stderr}")
    print(f"[verify] {res.stdout.strip()}")

    vectors_path = ASL_DIR / "asl_vectors.v1.json"
    if not vectors_path.is_file():
        raise FileNotFoundError(f"Missing ASL vectors file: {vectors_path}")
    vectors_doc = json.loads(vectors_path.read_text(encoding="utf-8"))
    up_src = vectors_doc.get("upstreamSource", {})
    if up_src.get("license") not in ALLOWED_SPDX:
        raise ValueError(f"ASL upstreamSource disallowed license: {up_src.get('license')!r}")
    if not re.fullmatch(r"[0-9a-f]{40}", str(up_src.get("commit", ""))):
        raise ValueError(f"ASL upstreamSource invalid pinned commit SHA: {up_src.get('commit')!r}")

    asl_files = sorted(ASL_DIR.glob("*.asl.json"))
    if len(asl_files) < 5:
        raise RuntimeError(f"Expected at least 5 .asl.json files in {ASL_DIR}, found {len(asl_files)}")

    fixture_docs: list[dict[str, Any]] = []
    event_files = sorted(EVENTS_DIR.glob("*.json"))
    if len(event_files) < 8:
        raise RuntimeError(f"Expected at least 8 event fixtures in {EVENTS_DIR}, found {len(event_files)}")
    for ef in event_files:
        doc = json.loads(ef.read_text(encoding="utf-8"))
        doc["_filename"] = ef.name
        fixture_docs.append(doc)

    vectors = vectors_doc.get("vectors", [])
    if not vectors:
        raise RuntimeError("asl_vectors.v1.json contains zero vectors")
    for vec in vectors:
        asl_path = ASL_DIR / str(vec["aslFile"])
        if not asl_path.is_file():
            raise FileNotFoundError(f"Vector {vec['id']} references missing ASL file {asl_path}")

    print(
        f"[verify] Verified {len(event_files)} event fixtures, {len(asl_files)} ASL machines, "
        f"and {len(vectors)} ASL vectors."
    )
    return fixture_docs, vectors, vectors_doc


def _build_temp_binaries(tmp_dir: Path) -> tuple[Path, Path, Path]:
    bin_dir = tmp_dir / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    go_env = {**os.environ, "GOWORK": "off", "GOTOOLCHAIN": "local"}

    def build_mockgcp() -> None:
        subprocess.run(
            ["go", "-C", str(REPO_ROOT / "conformance" / "mockgcp"), "build", "-o", str(bin_dir / "mockgcp"), "./cmd/mockgcp"],
            env=go_env,
            check=True,
            capture_output=True,
            text=True,
        )

    def build_bridge_bins() -> None:
        subprocess.run(
            [
                "go",
                "-C",
                str(REPO_ROOT / "bridges"),
                "build",
                "-o",
                str(bin_dir) + os.sep,
                "./cmd/serverless-runtime-shims",
                "./cmd/bridge-asl-transpiler",
            ],
            env=go_env,
            check=True,
            capture_output=True,
            text=True,
        )

    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(build_mockgcp)
        f2 = pool.submit(build_bridge_bins)
        f1.result()
        f2.result()

    mockgcp_bin = bin_dir / "mockgcp"
    shims_bin = bin_dir / "serverless-runtime-shims"
    transpiler_bin = bin_dir / "bridge-asl-transpiler"
    for b in (mockgcp_bin, shims_bin, transpiler_bin):
        if not b.is_file():
            raise FileNotFoundError(f"Expected compiled binary missing: {b}")
    print(f"[build] Built 3 temporary binaries in {time.monotonic() - t0:.2f}s")
    return mockgcp_bin, shims_bin, transpiler_bin


def _exercise_live_shims(
    fixture_docs: list[dict[str, Any]],
    shim_ingress_base: str,
    shim_runtime_base: str,
) -> list[dict[str, Any]]:
    live_cases: list[dict[str, Any]] = []

    def invoke_aws_ingress(case: dict[str, Any]) -> tuple[dict[str, Any], int, bytes]:
        path = str(case.get("path", "/"))
        query = str(case.get("query", "")).strip()
        url = f"{shim_ingress_base}{path}"
        if query:
            url += f"?{query}"
        method = str(case.get("method", "POST"))
        headers = {str(k): str(v) for k, v in (case.get("headers") or {}).items()}
        body = case.get("body")

        resp_box: dict[str, Any] = {}

        def send_ingress() -> None:
            try:
                st, _, raw = _http_request(method, url, headers=headers, json_body=body, timeout_s=10.0)
                resp_box["status"] = st
                resp_box["body"] = raw
            except Exception as exc:
                resp_box["err"] = exc

        th = threading.Thread(target=send_ingress, daemon=True)
        th.start()

        st_next, hdr_next, raw_next = _http_request(
            "GET", f"{shim_runtime_base}/2018-06-01/runtime/invocation/next", timeout_s=10.0
        )
        if st_next != 200:
            raise RuntimeError(f"{case['id']}: /invocation/next returned {st_next}: {raw_next!r}")
        req_id = hdr_next.get("lambda-runtime-aws-request-id", "")
        if not req_id:
            raise RuntimeError(f"{case['id']}: missing Lambda-Runtime-Aws-Request-Id header")
        translated = json.loads(raw_next.decode("utf-8"))

        mock_resp = case.get("mockLambdaResponse", {"status": "ok"})
        st_post, _, raw_post = _http_request(
            "POST",
            f"{shim_runtime_base}/2018-06-01/runtime/invocation/{req_id}/response",
            json_body=mock_resp,
            timeout_s=10.0,
        )
        if st_post != 202:
            raise RuntimeError(f"{case['id']}: /response returned {st_post}: {raw_post!r}")

        th.join(timeout=10.0)
        if "err" in resp_box:
            raise RuntimeError(f"{case['id']}: ingress request failed: {resp_box['err']}")
        if "status" not in resp_box:
            raise TimeoutError(f"{case['id']}: ingress thread timed out")
        return translated, int(resp_box["status"]), bytes(resp_box["body"])

    aws_live_count = 0
    azure_live_count = 0

    for doc in fixture_docs:
        for case in doc.get("gcpIngressCases", []):
            cid = str(case["id"])
            path = str(case.get("path", "/"))
            expected_status = int(case.get("expectedHttpStatus", 200))
            expected_type = str(case.get("expectedEventType", ""))

            if path.startswith("/_shim/azure/"):
                url = f"{shim_ingress_base}{path}"
                headers = {str(k): str(v) for k, v in (case.get("headers") or {}).items()}
                st, _, raw = _http_request(
                    str(case.get("method", "POST")),
                    url,
                    headers=headers,
                    json_body=case.get("body"),
                    timeout_s=10.0,
                )
                if st != expected_status:
                    raise AssertionError(
                        f"{cid}: expected HTTP {expected_status}, got {st}: {raw.decode('utf-8', 'replace')}"
                    )
                resp_json = json.loads(raw.decode("utf-8"))
                if cid == "azure-cosmos-trigger-shim":
                    if resp_json.get("status") != "processed" or resp_json.get("documents") != 1:
                        raise AssertionError(f"{cid}: unexpected cosmos trigger response {resp_json}")
                elif cid == "azure-webhook-validation-shim":
                    if resp_json.get("validationResponse") != "valid-code-123":
                        raise AssertionError(f"{cid}: unexpected webhook validation response {resp_json}")
                elif expected_type in {"azure_timer", "azure_blob", "azure_servicebus", "azure_http"}:
                    live_cases.append({"id": f"live-{cid}", "eventType": expected_type, "payload": resp_json})
                azure_live_count += 1
            else:
                translated, st, resp_body = invoke_aws_ingress(case)
                if st != expected_status:
                    raise AssertionError(
                        f"{cid}: expected HTTP {expected_status}, got {st}: {resp_body.decode('utf-8', 'replace')}"
                    )
                if "expectedBody" in case:
                    recs = translated.get("Records") or []
                    if not recs or recs[0].get("body") != case["expectedBody"]:
                        raise AssertionError(
                            f"{cid}: expected Records[0].body={case['expectedBody']!r}, got {recs}"
                        )
                live_cases.append({"id": f"live-{cid}", "eventType": expected_type, "payload": translated})
                aws_live_count += 1

    # Explicit omitted batchItemFailures verification (empty/omitted -> HTTP 200).
    omitted_case = {
        "id": "pubsub-ce-to-sqs-omitted-batch-failures",
        "method": "POST",
        "path": "/",
        "headers": {
            "Content-Type": "application/json",
            "ce-specversion": "1.0",
            "ce-type": "google.cloud.pubsub.topic.v1.messagePublished",
            "ce-id": "ce-ps-sqs-omitted-1",
            "X-Shim-Pubsub-Target": "SQS",
        },
        "body": {
            "message": {
                "data": "eyJvcmRlcklkIjoiOTkifQ==",
                "messageId": "msg-sqs-ok-omitted",
                "publishTime": "2026-11-30T10:00:00Z",
            },
            "subscription": "projects/test-proj/subscriptions/orders-sub",
        },
        "mockLambdaResponse": {"ok": True},
    }
    translated_omitted, st_omitted, body_omitted = invoke_aws_ingress(omitted_case)
    if st_omitted != 200:
        raise AssertionError(
            f"omitted batchItemFailures expected HTTP 200, got {st_omitted}: {body_omitted.decode('utf-8', 'replace')}"
        )
    live_cases.append({"id": f"live-{omitted_case['id']}", "eventType": "sqs", "payload": translated_omitted})
    aws_live_count += 1

    print(
        f"[gate1] Live serverless-runtime-shims verified {aws_live_count} AWS Lambda Runtime API "
        f"translations (including 500/200 batchItemFailures) + {azure_live_count} Azure triggers."
    )
    return live_cases


def _ensure_cold_runner_deps() -> None:
    if not (CORPUS_DIR / "python" / ".venv").exists() and shutil.which("uv"):
        subprocess.run(
            ["uv", "sync", "--frozen", "--project", str(CORPUS_DIR / "python")],
            check=True,
            capture_output=True,
            text=True,
        )
    if not (CORPUS_DIR / "typescript" / "node_modules").exists() and shutil.which("pnpm"):
        subprocess.run(
            ["pnpm", "--dir", str(CORPUS_DIR / "typescript"), "install", "--frozen-lockfile"],
            check=True,
            capture_output=True,
            text=True,
        )


def _run_5lang_runners(fixture_docs: list[dict[str, Any]], live_cases: list[dict[str, Any]], tmp_dir: Path) -> None:
    batch_cases: list[dict[str, Any]] = []
    for doc in fixture_docs:
        fname = str(doc.get("_filename", "fixture.json"))
        for c in [*doc.get("upstreamCases", []), *doc.get("batchItemFailureCases", [])]:
            batch_cases.append(
                {
                    "id": f"fixture-{fname}-{c['id']}",
                    "eventType": c["eventType"],
                    "payload": c["payload"],
                }
            )
    batch_cases.extend(live_cases)

    batch_path = tmp_dir / "asl_events_batch.json"
    batch_path.write_text(json.dumps({"cases": batch_cases}), encoding="utf-8")

    _ensure_cold_runner_deps()

    base_env = {
        **os.environ,
        "ASL_EVENTS_BATCH_FILE": str(batch_path),
        "PYTHONDONTWRITEBYTECODE": "1",
        "GOWORK": "off",
        "GOTOOLCHAIN": "local",
    }

    runners: list[tuple[str, list[str], Path]] = [
        ("go", ["go", "test", "-count=1", "./..."], CORPUS_DIR / "go"),
        (
            "python",
            ["uv", "run", "--frozen", "--project", str(CORPUS_DIR / "python"), "pytest", str(CORPUS_DIR / "python" / "test_events.py")],
            CORPUS_DIR / "python",
        ),
        ("typescript", ["pnpm", "--dir", str(CORPUS_DIR / "typescript"), "test"], CORPUS_DIR / "typescript"),
        ("java", ["mvn", "-B", "-f", str(CORPUS_DIR / "java" / "pom.xml"), "test"], CORPUS_DIR / "java"),
        ("dotnet", ["dotnet", "run", "--project", str(CORPUS_DIR / "dotnet" / "Events.csproj")], CORPUS_DIR / "dotnet"),
    ]

    def run_one(name: str, cmd: list[str], cwd: Path) -> tuple[str, float, str]:
        t_start = time.monotonic()
        res = subprocess.run(cmd, cwd=cwd, env=base_env, capture_output=True, text=True)
        elapsed = time.monotonic() - t_start
        if res.returncode != 0:
            raise RuntimeError(
                f"Language runner {name!r} failed (rc={res.returncode}, {elapsed:.2f}s):\n"
                f"cmd: {' '.join(cmd)}\nstdout:\n{res.stdout}\nstderr:\n{res.stderr}"
            )
        return name, elapsed, res.stdout.strip()

    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=5) as pool:
        futs = [pool.submit(run_one, name, cmd, cwd) for name, cmd, cwd in runners]
        timings = [f.result() for f in futs]
    wall = time.monotonic() - t0
    summary = ", ".join(f"{name}={elapsed:.2f}s" for name, elapsed, _ in timings)
    print(f"[gate1] 5-language official SDK runners validated {len(batch_cases)} cases in {wall:.2f}s ({summary})")


class _MockTaskState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.responses: dict[str, list[dict[str, Any]]] = {}
        self.counts: dict[str, int] = {}

    def reset(self, responses: dict[str, list[dict[str, Any]]]) -> None:
        with self.lock:
            self.responses = responses
            self.counts = {}

    def next_response(self, path: str) -> tuple[int, dict[str, Any]]:
        with self.lock:
            seq = self.responses.get(path)
            if not seq:
                return 404, {"Error": "MockRouteNotFound", "Cause": f"no mock response for {path}"}
            idx = self.counts.get(path, 0)
            self.counts[path] = idx + 1
            entry = seq[idx] if idx < len(seq) else seq[-1]
            return int(entry.get("status", 200)), dict(entry.get("body", {}))


def _start_mock_task_server() -> tuple[ThreadingHTTPServer, _MockTaskState, int]:
    state = _MockTaskState()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            if length > 0:
                _ = self.rfile.read(length)
            status, body = state.next_response(self.path)
            raw = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = int(server.server_address[1])
    th = threading.Thread(target=server.serve_forever, daemon=True)
    th.start()
    return server, state, port


def _run_asl_gate(
    vectors: list[dict[str, Any]],
    transpiler_bin: Path,
    mockgcp_base: str,
    tmp_dir: Path,
) -> None:
    yaml_dir = tmp_dir / "asl_yaml"
    yaml_dir.mkdir(parents=True, exist_ok=True)

    task_srv, task_state, task_port = _start_mock_task_server()
    try:
        target_prefix = f"http://127.0.0.1:{task_port}"
        asl_files = sorted({str(v["aslFile"]) for v in vectors})
        wf_ids: dict[str, str] = {}

        for idx, asl_name in enumerate(asl_files):
            asl_path = ASL_DIR / asl_name
            out_yaml = yaml_dir / f"{asl_path.stem}.workflows.yaml"
            res = subprocess.run(
                [
                    str(transpiler_bin),
                    str(asl_path),
                    "-o",
                    str(out_yaml),
                    "--target-url-prefix",
                    target_prefix,
                ],
                capture_output=True,
                text=True,
            )
            if res.returncode != 0:
                raise RuntimeError(f"bridge-asl-transpiler failed on {asl_name}:\n{res.stderr}")
            yaml_text = out_yaml.read_text(encoding="utf-8")
            wf_id = f"f43-{idx}-{asl_path.stem.replace('_', '-')}"
            st, _, raw = _http_request(
                "POST",
                f"{mockgcp_base}/v1/projects/demo-project/locations/us-central1/workflows?workflowId={urllib.parse.quote(wf_id)}",
                json_body={"sourceContents": yaml_text},
                timeout_s=10.0,
            )
            if st != 200:
                raise RuntimeError(f"Failed to register workflow {wf_id} in mockgcp (status={st}): {raw.decode('utf-8', 'replace')}")
            wf_ids[asl_name] = wf_id

        t0 = time.monotonic()
        for vec in vectors:
            vid = str(vec["id"])
            wf_id = wf_ids[str(vec["aslFile"])]
            task_state.reset(dict(vec.get("mockTaskResponses", {})))

            st, _, raw = _http_request(
                "POST",
                f"{mockgcp_base}/v1/projects/demo-project/locations/us-central1/workflows/{wf_id}/executions",
                json_body={"argument": json.dumps(vec.get("input", {}))},
                timeout_s=15.0,
            )
            if st != 200:
                raise AssertionError(f"Vector {vid}: mockgcp execution returned HTTP {st}: {raw.decode('utf-8', 'replace')}")

            ex = json.loads(raw.decode("utf-8"))
            exp_state = str(vec["expectedState"])
            if ex.get("state") != exp_state:
                raise AssertionError(
                    f"Vector {vid}: state={ex.get('state')!r}, want {exp_state!r} (error={ex.get('error')}, result={ex.get('result')})"
                )
            if exp_state == "SUCCEEDED":
                actual_out = json.loads(ex.get("result") or "null")
                expected_out = vec["expectedOutput"]
                if not _strict_json_equal(actual_out, expected_out):
                    raise AssertionError(
                        f"Vector {vid}: output mismatch:\n  actual:   {json.dumps(actual_out, sort_keys=True)}\n"
                        f"  expected: {json.dumps(expected_out, sort_keys=True)}"
                    )
            elif exp_state == "FAILED":
                err_payload = (ex.get("error") or {}).get("payload")
                if err_payload != vec.get("expectedError"):
                    raise AssertionError(
                        f"Vector {vid}: expectedError={vec.get('expectedError')!r}, got {ex.get('error')!r}"
                    )

        print(
            f"[gate2] Transpiled {len(asl_files)} .asl.json machines and executed {len(vectors)}/{len(vectors)} "
            f"vectors in live mockgcp in {time.monotonic() - t0:.2f}s."
        )
    finally:
        task_srv.shutdown()
        task_srv.server_close()


def main() -> int:
    total_start = time.monotonic()
    fixture_docs, vectors, _ = _verify_corpus()

    with tempfile.TemporaryDirectory(prefix="f43-asl-events-") as tmp_str:
        tmp_dir = Path(tmp_str)
        mockgcp_bin, shims_bin, transpiler_bin = _build_temp_binaries(tmp_dir)

        mockgcp_port = _pick_free_port()
        shim_ingress_port = _pick_free_port()
        shim_runtime_port = _pick_free_port()
        mockgcp_base = f"http://127.0.0.1:{mockgcp_port}"
        shim_ingress_base = f"http://127.0.0.1:{shim_ingress_port}"
        shim_runtime_base = f"http://127.0.0.1:{shim_runtime_port}"

        mockgcp_proc: subprocess.Popen[bytes] | None = None
        shims_proc: subprocess.Popen[bytes] | None = None
        try:
            mockgcp_proc = subprocess.Popen(
                [
                    str(mockgcp_bin),
                    "--listen",
                    f"127.0.0.1:{mockgcp_port}",
                    "--project",
                    "demo-project",
                    "--region",
                    "us-central1",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )

            shim_env = {
                k: v
                for k, v in os.environ.items()
                if k not in {"FIRESTORE_EMULATOR_HOST", "PUBSUB_EMULATOR_HOST", "STORAGE_EMULATOR_HOST"}
            }
            shim_env.update(
                {
                    "BRIDGE_LISTEN_ADDR": f"127.0.0.1:{shim_ingress_port}",
                    "LAMBDA_RUNTIME_LISTEN_ADDR": f"127.0.0.1:{shim_runtime_port}",
                    "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                    "GCP_PROJECT_ID": "demo-project",
                    "GCP_REGION": "us-central1",
                    "SCHEMA_MODE": "BILINGUAL_NATIVE",
                    "MOCKGCP_ENDPOINT": mockgcp_base,
                }
            )
            shims_proc = subprocess.Popen(
                [str(shims_bin)],
                env=shim_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )

            _wait_for_ready(f"{mockgcp_base}/healthz/ready", mockgcp_proc, "mockgcp")
            _wait_for_ready(f"{shim_ingress_base}/healthz/ready", shims_proc, "serverless-runtime-shims")

            live_cases = _exercise_live_shims(fixture_docs, shim_ingress_base, shim_runtime_base)
            _run_5lang_runners(fixture_docs, live_cases, tmp_dir)
            _run_asl_gate(vectors, transpiler_bin, mockgcp_base, tmp_dir)
        finally:
            _terminate_proc(shims_proc)
            _terminate_proc(mockgcp_proc)

    print(f"PASS: F43 serverless event-envelope & ASL conformance suite completed in {time.monotonic() - total_start:.2f}s.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Object Storage Protocol Gauntlet & Ecosystem CLI Dogfooding Orchestrator (F40).

Invoked by `make test-storage-gauntlet`.
Builds and launches:
  - aws-s3-advanced (:8090)
  - azure-blob-storage (:8089)
  - aws-dynamodb (:8081)
pointing at STORAGE_EMULATOR_HOST and FIRESTORE_EMULATOR_HOST (failing closed
when CI=true if either emulator is unset or unreachable), then sequentially runs:
  1. s3_protocol_suite.py
  2. azblob_compose_suite.py
  3. run_rclone_torture.sh
  4. run_terraform_backend_dogfood.sh
and guarantees clean process teardown in `finally`.
"""

from __future__ import annotations

import argparse
import http.client
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any
from urllib.parse import urlsplit

REPO_ROOT = Path(__file__).resolve().parents[2]
GAUNTLET_DIR = Path(__file__).resolve().parent
BRIDGES_DIR = REPO_ROOT / "bridges"

REQUIRED_EMULATORS = (
    "STORAGE_EMULATOR_HOST",
    "FIRESTORE_EMULATOR_HOST",
)


def _is_truthy(val: str | None) -> bool:
    return (val or "").strip().lower() in ("1", "true", "yes")


def _normalize_http_base(raw: str) -> str:
    val = raw.strip()
    if not val.startswith("http://") and not val.startswith("https://"):
        val = "http://" + val
    return val.rstrip("/")


def _probe_http(url: str, timeout_s: float = 5.0) -> tuple[bool, str]:
    parts = urlsplit(url)
    deadline = time.monotonic() + timeout_s
    last_err = "unknown error"
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=1.5)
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
        time.sleep(0.2)
    return False, last_err


def _check_emulators(require_emulators: bool) -> str:
    gcs_raw = os.environ.get("STORAGE_EMULATOR_HOST", "").strip()
    fs_raw = os.environ.get("FIRESTORE_EMULATOR_HOST", "").strip()
    missing = [name for name, val in (("STORAGE_EMULATOR_HOST", gcs_raw), ("FIRESTORE_EMULATOR_HOST", fs_raw)) if not val]

    if missing:
        if require_emulators:
            raise RuntimeError(
                "Fail-closed CI/emulator mode: missing required emulator env var(s): "
                + ", ".join(missing)
            )
        print(
            f"WARNING: Emulator env var(s) unset ({', '.join(missing)}); running local non-CI bridges in memory mode.",
            flush=True,
        )
        return "memory"

    gcs_base = _normalize_http_base(gcs_raw)
    fs_base = _normalize_http_base(fs_raw)

    ok_gcs, err_gcs = _probe_http(f"{gcs_base}/storage/v1/b", timeout_s=5.0)
    if not ok_gcs:
        raise RuntimeError(f"STORAGE_EMULATOR_HOST ({gcs_base}) is unreachable: {err_gcs}")

    ok_fs, err_fs = _probe_http(f"{fs_base}/", timeout_s=5.0)
    if not ok_fs:
        raise RuntimeError(f"FIRESTORE_EMULATOR_HOST ({fs_base}) is unreachable: {err_fs}")

    return "emulator"


def _build_bridges(bin_dir: Path, env: dict[str, str]) -> dict[str, Path]:
    bins: dict[str, Path] = {}
    for name in ("aws-s3-advanced", "azure-blob-storage", "aws-dynamodb"):
        out = bin_dir / name
        print(f"==> Building {name} -> {out}...", flush=True)
        subprocess.run(
            ["go", "build", "-o", str(out), f"./cmd/{name}"],
            cwd=BRIDGES_DIR,
            env=env,
            check=True,
        )
        bins[name] = out
    return bins


def _wait_ready(proc: subprocess.Popen[str], name: str, url: str, log_path: Path, timeout_s: float = 20.0) -> None:
    parts = urlsplit(url)
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-1500:] if log_path.is_file() else ""
            raise RuntimeError(f"{name} exited prematurely with code {proc.returncode}:\n{tail}")
        try:
            conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=1.5)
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


def _run_step(label: str, cmd: list[str], env: dict[str, str]) -> float:
    print(f"\n==> Running {label}: {' '.join(cmd)}", flush=True)
    t0 = time.monotonic()
    subprocess.run(cmd, cwd=REPO_ROOT, env=env, check=True)
    dur = round(time.monotonic() - t0, 2)
    print(f"==> PASS: {label} ({dur}s)", flush=True)
    return dur


def main() -> int:
    parser = argparse.ArgumentParser(description="Run F40 Object Storage Gauntlet & Ecosystem CLI Dogfooding")
    parser.add_argument("--s3-port", type=int, default=int(os.environ.get("GAUNTLET_S3_PORT", "8090")))
    parser.add_argument("--azblob-port", type=int, default=int(os.environ.get("GAUNTLET_AZBLOB_PORT", "8089")))
    parser.add_argument("--ddb-port", type=int, default=int(os.environ.get("GAUNTLET_DDB_PORT", "8081")))
    parser.add_argument("--require-emulators", action="store_true", help="Fail closed if emulators are unset or unreachable")
    parser.add_argument("--skip-rclone", action="store_true", help="Skip run_rclone_torture.sh (local debug only)")
    parser.add_argument("--report-out", type=Path, default=None, help="Optional Markdown summary report path")
    args = parser.parse_args()

    is_ci = _is_truthy(os.environ.get("CI"))
    require_emulators = args.require_emulators or is_ci
    mode = _check_emulators(require_emulators)

    build_env = os.environ.copy()
    build_env["GOTOOLCHAIN"] = "local"
    build_env.setdefault("GOWORK", "off")
    build_env["PYTHONDONTWRITEBYTECODE"] = "1"

    procs: list[subprocess.Popen[str]] = []
    log_handles: list[Any] = []
    timings: dict[str, float] = {}

    with tempfile.TemporaryDirectory(prefix="storage-gauntlet-") as tmp_str:
        tmp_dir = Path(tmp_str)
        bin_dir = tmp_dir / "bin"
        logs_dir = tmp_dir / "logs"
        bin_dir.mkdir(parents=True, exist_ok=True)
        logs_dir.mkdir(parents=True, exist_ok=True)

        bins = _build_bridges(bin_dir, build_env)

        ports = {
            "aws-s3-advanced": args.s3_port,
            "azure-blob-storage": args.azblob_port,
            "aws-dynamodb": args.ddb_port,
        }

        try:
            for name in ("aws-s3-advanced", "azure-blob-storage", "aws-dynamodb"):
                b_env = build_env.copy()
                if mode == "memory":
                    b_env.pop("STORAGE_EMULATOR_HOST", None)
                    b_env.pop("FIRESTORE_EMULATOR_HOST", None)
                    b_env["BRIDGE_STORE_DRIVER"] = "memory"
                else:
                    b_env.pop("BRIDGE_STORE_DRIVER", None)

                b_env.update(
                    {
                        "BRIDGE_LISTEN_ADDR": f"127.0.0.1:{ports[name]}",
                        "BRIDGE_PUBLIC_ENDPOINT": f"http://127.0.0.1:{ports[name]}",
                        "AUTH_MODE": "WORKLOAD_PASSTHROUGH",
                        "AUTO_PROVISION_DEV": "true",
                        "BRIDGE_SEMANTIC_MODE": "strict",
                        "GCP_PROJECT_ID": os.environ.get("GCP_PROJECT_ID", "demo-project"),
                        "AZURE_STORAGE_ACCOUNT": os.environ.get("AZBLOB_ACCOUNT", "e2e"),
                    }
                )
                log_path = logs_dir / f"{name}.log"
                lf = open(log_path, "w", encoding="utf-8")
                log_handles.append(lf)
                proc = subprocess.Popen(
                    [str(bins[name])],
                    cwd=REPO_ROOT,
                    env=b_env,
                    stdout=lf,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                procs.append(proc)
                _wait_ready(proc, name, f"http://127.0.0.1:{ports[name]}/healthz/ready", log_path)
                print(f"==> Bridge ready: {name} on 127.0.0.1:{ports[name]} (mode={mode})", flush=True)

            s3_endpoint = f"http://127.0.0.1:{args.s3_port}"
            azblob_acct = os.environ.get("AZBLOB_ACCOUNT", "e2e")
            azblob_endpoint = f"http://127.0.0.1:{args.azblob_port}/{azblob_acct}"
            ddb_endpoint = f"http://127.0.0.1:{args.ddb_port}"

            suite_env = build_env.copy()
            suite_env.update(
                {
                    "S3_ENDPOINT": s3_endpoint,
                    "AZBLOB_ENDPOINT": azblob_endpoint,
                    "AZBLOB_ACCOUNT": azblob_acct,
                    "DDB_ENDPOINT": ddb_endpoint,
                    "AWS_ACCESS_KEY_ID": os.environ.get("AWS_ACCESS_KEY_ID", "test"),
                    "AWS_SECRET_ACCESS_KEY": os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
                    "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
                    "AWS_DEFAULT_REGION": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
                    "AWS_EC2_METADATA_DISABLED": "true",
                }
            )
            if mode == "memory":
                suite_env.pop("STORAGE_EMULATOR_HOST", None)

            timings["s3_protocol_suite"] = _run_step(
                "S3 Protocol Edge-Case Suite",
                [sys.executable, str(GAUNTLET_DIR / "s3_protocol_suite.py")],
                suite_env,
            )
            timings["azblob_compose_suite"] = _run_step(
                "AzBlob Compose Tree, AppendBlob & Lease Suite",
                [sys.executable, str(GAUNTLET_DIR / "azblob_compose_suite.py")],
                suite_env,
            )
            if not args.skip_rclone:
                timings["rclone_torture"] = _run_step(
                    "rclone Dual-Bridge Interoperability Torture",
                    ["bash", str(GAUNTLET_DIR / "run_rclone_torture.sh")],
                    suite_env,
                )
            timings["terraform_backend_dogfood"] = _run_step(
                "Terraform S3 + DynamoDB State-Locking Dogfood",
                ["bash", str(GAUNTLET_DIR / "run_terraform_backend_dogfood.sh")],
                suite_env,
            )
        finally:
            for proc in reversed(procs):
                if proc.poll() is None:
                    proc.terminate()
            for proc in reversed(procs):
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            for lf in log_handles:
                try:
                    lf.close()
                except Exception:
                    pass

    if args.report_out:
        lines = [
            "# F40 Object Storage Protocol Gauntlet & CLI Dogfooding Report",
            "",
            f"- **Backend Mode**: `{mode}`",
            f"- **CI Fail-Closed**: `{require_emulators}`",
            "",
            "| Sub-Suite | Duration (s) |",
            "|---|---|",
        ]
        for k, v in timings.items():
            lines.append(f"| `{k}` | `{v}` |")
        args.report_out.parent.mkdir(parents=True, exist_ok=True)
        args.report_out.write_text("\n".join(lines) + "\n", encoding="utf-8")

    print("\nF40 Object Storage Gauntlet PASSED.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

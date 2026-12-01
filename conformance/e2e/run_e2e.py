#!/usr/bin/env python3
"""Executable CLI runner for the cloud-migration-bridges opaque-box E2E suite.

Exit codes:
  0: All selected tests (or --self-test) PASSED, or --list matched >= 1 test.
  1: One or more tests FAILED or ERRORED.
  2: Invalid CLI arguments or filter matched 0 tests.
"""

from __future__ import annotations

import sys

sys.dont_write_bytecode = True

import argparse
import ast
import inspect
import json
import math
import os
from pathlib import Path
from typing import Any, Sequence

_REPO_ROOT_DEFAULT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT_DEFAULT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT_DEFAULT))

from conformance.e2e.framework import (
    CANONICAL_HTTP_TARGETS,
    Runner,
    TargetConfig,
    TestCase,
    TestContext,
)
from conformance.e2e.selftest import run_selftest
from conformance.e2e.suites import all_tests


def _load_live_endpoints(path: Path) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    """Parse --live-endpoints-json into (http_overrides, tcp_overrides, env_updates)."""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ValueError(f"Cannot read --live-endpoints-json {path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in --live-endpoints-json {path}: {exc}") from exc

    if not isinstance(raw, dict):
        raise ValueError(f"--live-endpoints-json {path} must contain a JSON object")

    http_overrides: dict[str, str] = {}
    tcp_overrides: dict[str, str] = {}
    env_updates: dict[str, str] = {}

    if "service_urls" in raw:
        urls_obj = raw["service_urls"]
        if not isinstance(urls_obj, dict):
            raise ValueError("service_urls in --live-endpoints-json must be an object")
    elif "endpoints" in raw:
        urls_obj = raw["endpoints"]
        if not isinstance(urls_obj, dict):
            raise ValueError("endpoints in --live-endpoints-json must be an object")
    else:
        urls_obj = {
            k: v
            for k, v in raw.items()
            if k not in ("env", "tcp_overrides", "auth_bearer")
            and (k in CANONICAL_HTTP_TARGETS or isinstance(v, str))
        }

    for k, v in urls_obj.items():
        slug = str(k).strip()
        if not slug:
            raise ValueError("Empty target slug in --live-endpoints-json")
        if not isinstance(v, str) or not v.strip():
            raise ValueError(f"Endpoint for {slug!r} in --live-endpoints-json must be a non-empty string")
        http_overrides[slug] = v.strip()

    if "tcp_overrides" in raw:
        tcp_obj = raw["tcp_overrides"]
        if not isinstance(tcp_obj, dict):
            raise ValueError("tcp_overrides in --live-endpoints-json must be an object")
        for k, v in tcp_obj.items():
            slug = str(k).strip()
            if not slug or not isinstance(v, str) or not v.strip():
                raise ValueError(f"Invalid tcp_overrides entry {k!r}: {v!r}")
            tcp_overrides[slug] = v.strip()

    if "env" in raw:
        env_obj = raw["env"]
        if not isinstance(env_obj, dict):
            raise ValueError("env in --live-endpoints-json must be an object")
        for k, v in env_obj.items():
            key = str(k).strip()
            if key and v is not None:
                env_updates[key] = str(v)

    if "auth_bearer" in raw and raw["auth_bearer"] is not None:
        if not isinstance(raw["auth_bearer"], str):
            raise ValueError("auth_bearer in --live-endpoints-json must be a string")
        tok = raw["auth_bearer"].strip()
        if tok:
            env_updates.setdefault("BRIDGE_LIVE_BEARER_TOKEN", tok)

    return http_overrides, tcp_overrides, env_updates


_LIVE_GCP_EXCLUDED_IDS: frozenset[str] = frozenset(
    {
        # Local emulator-only tests (firestore-emulator, pubsub-emulator, gcs-emulator)
        "E2E-T3-08",
        "E2E-T3-09",
        "E2E-T3-10",
        "E2E-T3-11",
        # Local CLI / repository-only bridge-compass tests
        "E2E-T3-12",
        "E2E-T3-13",
        "E2E-T3-31",
        "E2E-T4-14",
        # WebSocket upgrade tests incompatible with HTTP-only loopback proxy
        "E2E-T3-34",
        "E2E-T4-07",
        # Local :9001 Lambda Runtime API loopback (_lambda_roundtrip) tests
        "E2E-T3-16",
        "E2E-T3-17",
        "E2E-T3-24",
        "E2E-T4-02",
        "E2E-T4-04",
        # Requires AUTO_PROVISION_DEV=false denial (live Cloud Run sets AUTO_PROVISION_DEV=true)
        "E2E-T4-03",
        # Unwired cross-service 127.0.0.1 loopback fanout (EventBridge->SQS, EventGrid->SB)
        "E2E-T3-18",
        "E2E-T3-19",
        "E2E-T4-09",
        # Unprovisioned e2e-workflow ARN + mockgcp-only CallbackID SendTaskSuccess
        "E2E-T3-27",
        "E2E-T4-12",
    }
)


def _uses_mockgcp_debug(tc: TestCase) -> bool:
    """Return True if the test case calls mockgcp or /_debug/* endpoints."""
    try:
        src = inspect.getsource(tc.run)
    except (OSError, TypeError):
        return tc.bridge == "mockgcp"

    if (
        'url("mockgcp"' in src
        or "url('mockgcp'" in src
        or 'endpoint("mockgcp"' in src
        or "endpoint('mockgcp'" in src
        or "/_debug/" in src
        or "/_mockgcp/" in src
    ):
        return True

    try:
        tree = ast.parse(src)
    except SyntaxError:
        return False

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
            if "_mockgcp" in node.func.id:
                return True
    return False


def _is_excluded_for_live_gcp(tc: TestCase) -> bool:
    """Return True if the test depends on mockgcp, local emulators, local CLI tools, or WS proxy."""
    if tc.id in _LIVE_GCP_EXCLUDED_IDS:
        return True
    if tc.bridge in ("mockgcp", "bridge-compass"):
        return True
    if _uses_mockgcp_debug(tc):
        return True
    try:
        src = inspect.getsource(tc.run)
    except (OSError, TypeError):
        return False
    for emu in ("firestore-emulator", "spanner-emulator", "pubsub-emulator", "gcs-emulator"):
        if emu in src:
            return True
    return False


class _LiveAuthTestContext(TestContext):
    """TestContext subclass injecting a default Bearer token when Authorization is absent."""

    def __init__(self, *args: Any, live_auth_bearer: str, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._live_auth_bearer = live_auth_bearer

    def http_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        body: bytes | str = b"",
        timeout: float | None = None,
    ) -> Any:
        req_headers = dict(headers or {})
        if self._live_auth_bearer and not any(k.lower() == "authorization" for k in req_headers):
            req_headers["Authorization"] = f"Bearer {self._live_auth_bearer}"
        return super().http_request(method, url, headers=req_headers, body=body, timeout=timeout)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run_e2e.py",
        description="Opaque-box End-to-End (E2E) test runner for cloud-migration-bridges.",
    )
    parser.add_argument(
        "--tier",
        choices=("1", "2", "3", "4", "all"),
        default="all",
        help="Execution tier filter (default: all).",
    )
    parser.add_argument(
        "--bridge",
        action="append",
        default=[],
        help="Filter by canonical bridge slug (repeatable, e.g. --bridge aws-dynamodb).",
    )
    parser.add_argument(
        "--feature",
        action="append",
        default=[],
        help="Filter by Feature Inventory ID (repeatable, e.g. --feature F01).",
    )
    parser.add_argument(
        "--id",
        action="append",
        default=[],
        help="Filter by exact TestCase ID (repeatable, e.g. --id E2E-T1-F07-01).",
    )
    parser.add_argument(
        "--list",
        action="store_true",
        help="List matching registered tests without executing them.",
    )
    parser.add_argument(
        "--list-format",
        choices=("table", "json"),
        default="table",
        help="Output format for --list (default: table).",
    )
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Run strictly isolated harness self-tests (catalog, golden vectors, wire codecs, loopback).",
    )
    parser.add_argument(
        "--json-report",
        type=Path,
        default=None,
        help="Write structured JSON test report to the specified path.",
    )
    parser.add_argument(
        "--live-endpoints-json",
        type=Path,
        default=None,
        help="Optional JSON file mapping canonical bridge slugs (or service_urls) to live HTTPS/HTTP URLs.",
    )
    parser.add_argument(
        "--exclude-mockgcp-debug",
        action="store_true",
        help="Exclude tests that query mockgcp /_debug/* endpoints (used for live-GCP Gate A runs).",
    )
    parser.add_argument(
        "--live-gcp-only",
        action="store_true",
        help=(
            "Implies --exclude-mockgcp-debug and additionally excludes local-emulator, "
            "local bridge-compass CLI, WebSocket proxy-incompatible, local :9001 Lambda "
            "loopback, AUTO_PROVISION_DEV=false, unwired cross-bridge loopback fanout, "
            "and mockgcp CallbackID workflow tests."
        ),
    )
    parser.add_argument(
        "--live-auth-bearer",
        default=None,
        help="Optional Bearer token (or BRIDGE_LIVE_BEARER_TOKEN env) attached when Authorization is absent.",
    )
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=_REPO_ROOT_DEFAULT,
        help="Repository root directory (default: auto-detected).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=10.0,
        help="Per-request HTTP/TCP/subprocess timeout in seconds (must be > 0).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if not math.isfinite(args.timeout) or args.timeout <= 0:
        sys.stderr.write(f"error: --timeout must be a finite number > 0, got {args.timeout}\n")
        return 2
    repo_root = args.repo_root.resolve()
    if not repo_root.is_dir():
        sys.stderr.write(f"error: --repo-root does not exist: {repo_root}\n")
        return 2
    if args.self_test and args.list:
        sys.stderr.write("error: --self-test and --list cannot be combined\n")
        return 2

    http_overrides: dict[str, str] = {}
    tcp_overrides: dict[str, str] = {}
    eff_env = dict(os.environ)

    if args.live_endpoints_json is not None:
        try:
            http_overrides, tcp_overrides, env_updates = _load_live_endpoints(args.live_endpoints_json)
        except ValueError as exc:
            sys.stderr.write(f"error: {exc}\n")
            return 2
        eff_env.update(env_updates)

    live_bearer = (
        args.live_auth_bearer.strip()
        if args.live_auth_bearer is not None
        else eff_env.get("BRIDGE_LIVE_BEARER_TOKEN", "").strip()
    )
    prev_live_bearer = os.environ.get("BRIDGE_LIVE_BEARER_TOKEN")
    if live_bearer:
        eff_env["BRIDGE_LIVE_BEARER_TOKEN"] = live_bearer
        os.environ["BRIDGE_LIVE_BEARER_TOKEN"] = live_bearer

    try:
        if args.live_endpoints_json is not None or live_bearer:
            targets = TargetConfig(env=eff_env, overrides=http_overrides, tcp_overrides=tcp_overrides)
            if live_bearer:
                ctx: TestContext = _LiveAuthTestContext(
                    repo_root=repo_root,
                    targets=targets,
                    timeout=args.timeout,
                    env=eff_env,
                    live_auth_bearer=live_bearer,
                )
            else:
                ctx = TestContext(repo_root=repo_root, targets=targets, timeout=args.timeout, env=eff_env)
        else:
            ctx = TestContext(repo_root=repo_root, timeout=args.timeout)

        if args.self_test:
            results = run_selftest(ctx)
            print(Runner.format_text(results))
            if args.json_report is not None:
                Runner([], ctx).write_json_report(args.json_report, results, mode="self-test")
            failed = sum(1 for r in results if r.status != "PASS")
            return 0 if failed == 0 else 1

        tests = all_tests()
        runner = Runner(tests, ctx)
        try:
            selected = runner.filter_tests(
                tier=args.tier,
                bridges=args.bridge,
                features=args.feature,
                ids=args.id,
            )
        except ValueError as exc:
            sys.stderr.write(f"error: {exc}\n")
            return 2

        if args.live_gcp_only:
            selected = [tc for tc in selected if not _is_excluded_for_live_gcp(tc)]
        elif args.exclude_mockgcp_debug:
            selected = [tc for tc in selected if not _uses_mockgcp_debug(tc)]

        if not selected:
            sys.stderr.write(
                f"error: 0 tests matched filters tier={args.tier!r} "
                f"bridge={args.bridge!r} feature={args.feature!r} id={args.id!r}\n"
            )
            return 2

        if args.list:
            if args.list_format == "json":
                catalog: list[dict[str, Any]] = [
                    {
                        "id": t.id,
                        "tier": t.tier,
                        "feature": t.feature,
                        "bridge": t.bridge,
                        "name": t.name,
                        "description": t.description,
                    }
                    for t in selected
                ]
                print(json.dumps(catalog, indent=2))
            else:
                for t in selected:
                    print(f"{t.id:<14} T{t.tier} {t.feature:<4} {t.bridge:<24} {t.name}")
                print(f"Total: {len(selected)} tests")
            return 0

        results = runner.run(selected)
        print(Runner.format_text(results))
        if args.json_report is not None:
            runner.write_json_report(args.json_report, results, mode="e2e")
        failed = sum(1 for r in results if r.status != "PASS")
        return 0 if failed == 0 else 1
    finally:
        if prev_live_bearer is None:
            os.environ.pop("BRIDGE_LIVE_BEARER_TOKEN", None)
        else:
            os.environ["BRIDGE_LIVE_BEARER_TOKEN"] = prev_live_bearer


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Executable CLI runner for the gcp-migration-bridges opaque-box E2E suite.

Exit codes:
  0: All selected tests (or --self-test) PASSED, or --list matched >= 1 test.
  1: One or more tests FAILED or ERRORED.
  2: Invalid CLI arguments or filter matched 0 tests.
"""

from __future__ import annotations

import sys

sys.dont_write_bytecode = True

import argparse
import json
import math
from pathlib import Path
from typing import Sequence

_REPO_ROOT_DEFAULT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT_DEFAULT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT_DEFAULT))

from conformance.e2e.framework import Runner, TestContext
from conformance.e2e.selftest import run_selftest
from conformance.e2e.suites import all_tests


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="run_e2e.py",
        description="Opaque-box End-to-End (E2E) test runner for gcp-migration-bridges.",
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

    if not selected:
        sys.stderr.write(
            f"error: 0 tests matched filters tier={args.tier!r} "
            f"bridge={args.bridge!r} feature={args.feature!r} id={args.id!r}\n"
        )
        return 2

    if args.list:
        if args.list_format == "json":
            catalog = [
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


if __name__ == "__main__":
    raise SystemExit(main())

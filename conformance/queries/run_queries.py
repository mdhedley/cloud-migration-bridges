#!/usr/bin/env python3
"""Differential Query, Expression, Pushdown & 5-Language Parity Runner (F37).

Executed via `make test-queries` and PR CI (`pr-layer1-layer2.yml`).
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
QUERIES_DIR = Path(__file__).resolve().parent
BRIDGES_DIR = REPO_ROOT / "bridges"

REQUIRED_EMULATOR_VARS = (
    "FIRESTORE_EMULATOR_HOST",
    "SPANNER_EMULATOR_HOST",
    "BIGTABLE_EMULATOR_HOST",
)

QUERY_GO_PACKAGES = [
    "./internal/nosqlstore/...",
    "./internal/ddb/...",
    "./internal/cosmos/...",
    "./internal/sqssns/...",
    "./internal/servicebus/...",
    "./internal/eventbridge/...",
    "./internal/eventgrid/...",
]


def _run(cmd: list[str], cwd: Path, env: dict[str, str], label: str) -> float:
    t0 = time.monotonic()
    print(f"==> {label}: {' '.join(cmd)}", flush=True)
    subprocess.run(cmd, cwd=cwd, env=env, check=True)
    dur = round(time.monotonic() - t0, 2)
    print(f"    PASS ({dur}s)", flush=True)
    return dur


def _discover_fuzz_packages(env: dict[str, str]) -> list[str]:
    fuzz_pkgs: list[str] = []
    for pkg in ("./internal/sqssns", "./internal/servicebus", "./internal/eventbridge", "./internal/eventgrid"):
        res = subprocess.run(
            ["go", "test", "-list", "^FuzzFilterPushdownSoundness$", pkg],
            cwd=BRIDGES_DIR,
            env=env,
            capture_output=True,
            text=True,
        )
        if res.returncode == 0 and "FuzzFilterPushdownSoundness" in res.stdout:
            fuzz_pkgs.append(pkg)
    return fuzz_pkgs


def _verify_corpus(env: dict[str, str]) -> dict[str, Any]:
    _run(
        [sys.executable, str(QUERIES_DIR / "import_upstream_suites.py"), "--verify-only"],
        cwd=REPO_ROOT,
        env=env,
        label="Verify clean-room SPDX license firewall",
    )
    seed = json.loads((QUERIES_DIR / "datasets" / "torture-seed.v1.json").read_text(encoding="utf-8"))
    if seed.get("count") != 50 or len(seed.get("records", [])) != 50:
        raise RuntimeError("torture-seed.v1.json must contain exactly 50 records")
    matrix_path = QUERIES_DIR / "datasets" / "synthetic-matrix.v1.json"
    if not matrix_path.is_file():
        raise RuntimeError(f"Missing query matrix: {matrix_path}")
    matrix = json.loads(matrix_path.read_text(encoding="utf-8"))
    total = int(matrix.get("totalVectors", 0))
    if total < 1500:
        raise RuntimeError(f"Expected >= 1,500 query matrix vectors, got {total}")

    golden_dir = REPO_ROOT / "conformance" / "vectors" / "queries"
    recorded_counts: dict[str, int] = {}
    if golden_dir.is_dir():
        for gf in sorted(golden_dir.glob("*.golden.json")):
            data = json.loads(gf.read_text(encoding="utf-8"))
            if data.get("schemaVersion") != "bridge.query.vector.v1":
                raise RuntimeError(f"{gf} has invalid schemaVersion: {data.get('schemaVersion')}")
            oracle = data.get("oracle", {})
            if not oracle.get("engine") or not oracle.get("imageDigest"):
                raise RuntimeError(f"{gf} is missing oracle.engine or oracle.imageDigest provenance")
            if oracle.get("engine") in ("local-fallback", "synthetic", "bridge-oracle"):
                raise RuntimeError(f"{gf} uses forbidden self-oracle engine {oracle.get('engine')!r}")
            recorded_counts[data.get("dsl", gf.stem)] = len(data.get("vectors", []))

    blocked_oracles: dict[str, str] = {}
    if "servicebus-eventgrid-filter" not in recorded_counts:
        blocked_oracles["servicebus-eventgrid-filter"] = (
            "BLOCKED locally (0 recorded vectors): no standalone local Docker Event Grid/Service Bus SQL-filter oracle "
            "on aarch64 (requires live Azure Service Bus/Event Grid or x86_64 Service Bus Emulator + Azure SQL Edge)."
        )
        print(f"NOTE: servicebus-eventgrid-filter -> {blocked_oracles['servicebus-eventgrid-filter']}", flush=True)

    return {
        "matrixTotal": total,
        "matrixByDsl": matrix.get("countsByDsl", {}),
        "recordedGolden": recorded_counts,
        "blockedOracles": blocked_oracles,
    }


def _run_stage2_parity(env: dict[str, str]) -> dict[str, float]:
    timings: dict[str, float] = {}
    timings["go_cosmos"] = _run(
        ["go", "test", "-race", "-count=1", "./..."],
        cwd=REPO_ROOT / "sdks" / "go" / "azcosmos",
        env=env,
        label="Stage 2 Go azcosmos parity",
    )
    timings["go_sqssns"] = _run(
        ["go", "test", "-race", "-count=1", "./..."],
        cwd=REPO_ROOT / "sdks" / "go" / "awssqssns",
        env=env,
        label="Stage 2 Go awssqssns parity",
    )
    timings["go_dynamodb"] = _run(
        ["go", "test", "-race", "-count=1", "./..."],
        cwd=REPO_ROOT / "sdks" / "go" / "awsdynamodb",
        env=env,
        label="Stage 2 Go awsdynamodb parity",
    )
    timings["go_servicebus"] = _run(
        ["go", "test", "-race", "-count=1", "./..."],
        cwd=REPO_ROOT / "sdks" / "go" / "azservicebus",
        env=env,
        label="Stage 2 Go azservicebus parity",
    )
    timings["python_cosmos"] = _run(
        ["uv", "run", "--frozen", "pytest", "-v", "packages/azure-cosmos-nosql/tests"],
        cwd=REPO_ROOT / "sdks" / "python",
        env=env,
        label="Stage 2 Python azure-cosmos-nosql parity",
    )
    timings["python_sqssns"] = _run(
        ["uv", "run", "--frozen", "pytest", "-v", "packages/aws-sqs-sns/tests"],
        cwd=REPO_ROOT / "sdks" / "python",
        env=env,
        label="Stage 2 Python aws-sqs-sns parity",
    )
    timings["python_dynamodb"] = _run(
        ["uv", "run", "--frozen", "pytest", "-v", "packages/aws-dynamodb/tests"],
        cwd=REPO_ROOT / "sdks" / "python",
        env=env,
        label="Stage 2 Python aws-dynamodb parity",
    )
    timings["python_servicebus"] = _run(
        ["uv", "run", "--frozen", "pytest", "-v", "packages/azure-servicebus-queues/tests"],
        cwd=REPO_ROOT / "sdks" / "python",
        env=env,
        label="Stage 2 Python azure-servicebus-queues parity",
    )
    _run(
        ["pnpm", "--filter", "@cloud-migration-bridges/core", "build"],
        cwd=REPO_ROOT / "sdks" / "typescript",
        env=env,
        label="Build TypeScript @cloud-migration-bridges/core",
    )
    timings["typescript_cosmos"] = _run(
        ["pnpm", "--filter", "@cloud-migration-bridges/azure-cosmos-nosql", "test"],
        cwd=REPO_ROOT / "sdks" / "typescript",
        env=env,
        label="Stage 2 TypeScript azure-cosmos-nosql parity",
    )
    timings["typescript_sqssns"] = _run(
        ["pnpm", "--filter", "@cloud-migration-bridges/aws-sqs-sns", "test"],
        cwd=REPO_ROOT / "sdks" / "typescript",
        env=env,
        label="Stage 2 TypeScript aws-sqs-sns parity",
    )
    timings["typescript_dynamodb"] = _run(
        ["pnpm", "--filter", "@cloud-migration-bridges/aws-dynamodb", "test"],
        cwd=REPO_ROOT / "sdks" / "typescript",
        env=env,
        label="Stage 2 TypeScript aws-dynamodb parity",
    )
    timings["typescript_servicebus"] = _run(
        ["pnpm", "--filter", "@cloud-migration-bridges/azure-servicebus-queues", "test"],
        cwd=REPO_ROOT / "sdks" / "typescript",
        env=env,
        label="Stage 2 TypeScript azure-servicebus-queues parity",
    )
    timings["java_cosmos"] = _run(
        ["mvn", "-B", "-pl", "azure-cosmos-nosql", "-am", "test"],
        cwd=REPO_ROOT / "sdks" / "java",
        env=env,
        label="Stage 2 Java azure-cosmos-nosql parity",
    )
    timings["java_sqssns"] = _run(
        ["mvn", "-B", "-pl", "aws-sqs-sns", "-am", "test"],
        cwd=REPO_ROOT / "sdks" / "java",
        env=env,
        label="Stage 2 Java aws-sqs-sns parity",
    )
    timings["java_dynamodb"] = _run(
        ["mvn", "-B", "-pl", "aws-dynamodb", "-am", "test"],
        cwd=REPO_ROOT / "sdks" / "java",
        env=env,
        label="Stage 2 Java aws-dynamodb parity",
    )
    timings["java_servicebus"] = _run(
        ["mvn", "-B", "-pl", "azure-servicebus-queues", "-am", "test"],
        cwd=REPO_ROOT / "sdks" / "java",
        env=env,
        label="Stage 2 Java azure-servicebus-queues parity",
    )
    timings["dotnet_cosmos"] = _run(
        [
            "dotnet",
            "test",
            "tests/CloudMigrationBridges.Azure.Cosmos.Tests/CloudMigrationBridges.Azure.Cosmos.Tests.csproj",
            "--configuration",
            "Release",
            "--nologo",
        ],
        cwd=REPO_ROOT / "sdks" / "dotnet",
        env=env,
        label="Stage 2 .NET azure-cosmos-nosql parity",
    )
    timings["dotnet_sqssns"] = _run(
        [
            "dotnet",
            "test",
            "tests/CloudMigrationBridges.Aws.SqsSns.Tests/CloudMigrationBridges.Aws.SqsSns.Tests.csproj",
            "--configuration",
            "Release",
            "--nologo",
        ],
        cwd=REPO_ROOT / "sdks" / "dotnet",
        env=env,
        label="Stage 2 .NET aws-sqs-sns parity",
    )
    timings["dotnet_dynamodb"] = _run(
        [
            "dotnet",
            "test",
            "tests/CloudMigrationBridges.Aws.DynamoDb.Tests/CloudMigrationBridges.Aws.DynamoDb.Tests.csproj",
            "--configuration",
            "Release",
            "--nologo",
        ],
        cwd=REPO_ROOT / "sdks" / "dotnet",
        env=env,
        label="Stage 2 .NET aws-dynamodb parity",
    )
    timings["dotnet_servicebus"] = _run(
        [
            "dotnet",
            "test",
            "tests/CloudMigrationBridges.Azure.ServiceBus.Tests/CloudMigrationBridges.Azure.ServiceBus.Tests.csproj",
            "--configuration",
            "Release",
            "--nologo",
        ],
        cwd=REPO_ROOT / "sdks" / "dotnet",
        env=env,
        label="Stage 2 .NET azure-servicebus-queues parity",
    )
    return timings


def main() -> int:
    parser = argparse.ArgumentParser(description="Run F37 differential query, pushdown, fuzz & 5-lang parity tests")
    parser.add_argument("--require-emulators", action="store_true", help="Fail closed unless all 3 NoSQL emulators are configured")
    parser.add_argument("--fuzz-time", default="5s", help="Duration for FuzzFilterPushdownSoundness")
    parser.add_argument("--skip-sdks", action="store_true", help="Skip Stage 2 Tier-A 5-language SDK parity tests")
    parser.add_argument("--report-out", type=Path, default=None, help="Optional Markdown summary report path")
    args = parser.parse_args()

    env = os.environ.copy()
    env["GOTOOLCHAIN"] = "local"
    env.setdefault("GOWORK", "off")
    env["PYTHONDONTWRITEBYTECODE"] = "1"

    is_ci = env.get("CI", "").strip().lower() in ("1", "true", "yes")
    require_emulators = args.require_emulators or is_ci
    present_emus = [v for v in REQUIRED_EMULATOR_VARS if env.get(v, "").strip()]
    missing_emus = [v for v in REQUIRED_EMULATOR_VARS if not env.get(v, "").strip()]

    if require_emulators and missing_emus:
        raise RuntimeError(
            "Fail-closed CI/emulator mode: missing required emulator env var(s): "
            + ", ".join(missing_emus)
        )

    corpus_info = _verify_corpus(env)

    use_multi_backend = len(present_emus) == len(REQUIRED_EMULATOR_VARS)
    if use_multi_backend:
        env["NOSQL_REQUIRE_FOUR_WAY_EMULATORS"] = "1"
        _run(
            ["go", "test", "-tags", "nosql_multi_backend", "-race", "-count=1", *QUERY_GO_PACKAGES],
            cwd=BRIDGES_DIR,
            env=env,
            label="Stage 1 Go query conformance + 4-way emulator equivalence + 2,000-doc spy gates",
        )
    else:
        _run(
            ["go", "test", "-race", "-count=1", *QUERY_GO_PACKAGES],
            cwd=BRIDGES_DIR,
            env=env,
            label="Stage 1 Go query conformance + pushdown + 2,000-doc spy gates (memory)",
        )
        _run(
            ["go", "test", "-tags", "nosql_multi_backend", "-c", "./internal/nosqlstore", "-o", "/dev/null"],
            cwd=BRIDGES_DIR,
            env=env,
            label="Compile-check nosql_multi_backend (Spanner + Bigtable)",
        )

    fuzz_pkgs = _discover_fuzz_packages(env)
    for fpkg in fuzz_pkgs:
        _run(
            ["go", "test", "-run=^$", "-fuzz=^FuzzFilterPushdownSoundness$", f"-fuzztime={args.fuzz_time}", fpkg],
            cwd=BRIDGES_DIR,
            env=env,
            label=f"FuzzFilterPushdownSoundness ({fpkg})",
        )

    sdk_timings: dict[str, float] = {}
    if not args.skip_sdks:
        sdk_timings = _run_stage2_parity(env)

    if args.report_out:
        lines = [
            "# F37 Differential Query Conformance Report",
            "",
            f"- **4-Way Emulators Required**: `{require_emulators}`",
            f"- **4-Way Emulators Active**: `{use_multi_backend}`",
            f"- **Query Matrix Inputs**: `{corpus_info['matrixTotal']}`",
            f"- **Recorded Oracle Golden Files**: `{json.dumps(corpus_info['recordedGolden'], sort_keys=True)}`",
            f"- **Blocked Oracles (Local)**: `{json.dumps(corpus_info.get('blockedOracles', {}), sort_keys=True)}`",
            f"- **Fuzz Packages Executed**: `{fuzz_pkgs}`",
            f"- **Stage 2 20-Suite Timings (s)**: `{json.dumps(sdk_timings, sort_keys=True)}`",
        ]
        args.report_out.parent.mkdir(parents=True, exist_ok=True)
        args.report_out.write_text("\n".join(lines) + "\n", encoding="utf-8")

    print("F37 query conformance suite PASSED.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

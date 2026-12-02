#!/usr/bin/env python3
"""Wasm kernel SLA benchmark orchestrator (`make bench-wasm`, doc 10 §12.4)."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[2]

SLAS: dict[str, dict[str, float]] = {
    "python": {
        "light_p99_us": 200.0,
        "massive_1k_p99_ms": 10.0,
        "rss_delta_mib": 64.0,
        "leaked_allocs": 0.0,
    },
    "typescript": {
        "light_p99_us": 100.0,
        "massive_1k_p99_ms": 10.0,
        "rss_delta_mib": 64.0,
        "leaked_allocs": 0.0,
    },
    "java": {
        "light_p99_us": 100.0,
        "massive_1k_p99_ms": 10.0,
        "rss_delta_mib": 64.0,
        "leaked_allocs": 0.0,
    },
    "dotnet": {
        "light_p99_us": 100.0,
        "massive_1k_p99_ms": 10.0,
        "rss_delta_mib": 64.0,
        "leaked_allocs": 0.0,
    },
}


def _run_json(cmd: list[str], cwd: Path, env: dict[str, str], label: str) -> dict[str, Any]:
    res = subprocess.run(cmd, cwd=cwd, env=env, text=True, capture_output=True)
    if res.returncode != 0:
        raise RuntimeError(
            f"{label} failed (rc={res.returncode}):\nSTDOUT:\n{res.stdout}\nSTDERR:\n{res.stderr}"
        )
    for line in reversed(res.stdout.splitlines()):
        s = line.strip()
        if s.startswith("{") and s.endswith("}"):
            return json.loads(s)
    raise RuntimeError(f"{label} produced no JSON output:\n{res.stdout}\n{res.stderr}")


def _prepare_builds(env: dict[str, str], cache_dir: Path) -> tuple[str, Path]:
    print("==> Building TypeScript @cloud-migration-bridges/core...", flush=True)
    subprocess.run(
        ["pnpm", "--filter", "@cloud-migration-bridges/core", "build"],
        cwd=REPO_ROOT / "sdks" / "typescript",
        env=env,
        check=True,
    )

    print("==> Building .NET WasmBench (Release)...", flush=True)
    subprocess.run(
        ["dotnet", "build", str(HERE / "dotnet" / "WasmBench.csproj"), "-c", "Release", "--nologo", "-v", "q"],
        cwd=REPO_ROOT,
        env=env,
        check=True,
    )

    print("==> Building Java core + BenchWasm...", flush=True)
    subprocess.run(
        ["mvn", "-B", "-q", "-pl", "core", "compile"],
        cwd=REPO_ROOT / "sdks" / "java",
        env=env,
        check=True,
    )
    cp_file = cache_dir / "java-core.cp"
    subprocess.run(
        [
            "mvn",
            "-B",
            "-q",
            "-pl",
            "core",
            "dependency:build-classpath",
            "-DincludeScope=runtime",
            f"-Dmdep.outputFile={cp_file}",
        ],
        cwd=REPO_ROOT / "sdks" / "java",
        env=env,
        check=True,
    )
    dep_cp = cp_file.read_text(encoding="utf-8").strip()
    java_classes_dir = cache_dir / "java-bench-classes"
    java_classes_dir.mkdir(parents=True, exist_ok=True)
    core_classes = REPO_ROOT / "sdks" / "java" / "core" / "target" / "classes"
    full_cp = f"{java_classes_dir}:{core_classes}:{dep_cp}"
    subprocess.run(
        ["javac", "-cp", f"{core_classes}:{dep_cp}", "-d", str(java_classes_dir), str(HERE / "java" / "BenchWasm.java")],
        cwd=REPO_ROOT,
        env=env,
        check=True,
    )
    return full_cp, java_classes_dir


def main() -> int:
    env = os.environ.copy()
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    with tempfile.TemporaryDirectory(prefix="cloud-bridges-wasm-bench-") as tmp_str:
        tmp_dir = Path(tmp_str)
        cwasm_cache = tmp_dir / "cwasm-cache"
        cwasm_cache.mkdir(parents=True, exist_ok=True)
        env["BRIDGE_WASM_CACHE_DIR"] = str(cwasm_cache)

        java_cp, _ = _prepare_builds(env, tmp_dir)

        commands: dict[str, tuple[list[str], Path]] = {
            "python": (
                ["uv", "run", "--frozen", "python", str(HERE / "bench_python.py"), "--cache-dir", str(cwasm_cache)],
                REPO_ROOT / "sdks" / "python",
            ),
            "typescript": (
                ["node", str(HERE / "bench_node.mjs")],
                REPO_ROOT,
            ),
            "java": (
                ["java", "-cp", java_cp, "BenchWasm", "--cache-dir", str(cwasm_cache)],
                REPO_ROOT,
            ),
            "dotnet": (
                ["dotnet", "run", "--no-build", "-c", "Release", "--project", str(HERE / "dotnet" / "WasmBench.csproj"), "--", "--cache-dir", str(cwasm_cache)],
                REPO_ROOT,
            ),
        }

        results: dict[str, dict[str, Any]] = {}
        failures: list[str] = []

        for lang, (base_cmd, cwd) in commands.items():
            print(f"==> Benchmarking {lang}...", flush=True)
            full_res = _run_json(base_cmd, cwd=cwd, env=env, label=f"{lang} latency/leaks")
            rss_cmd = [*base_cmd, "--rss"]
            rss_res = _run_json(rss_cmd, cwd=cwd, env=env, label=f"{lang} rss")
            merged = {**full_res, **rss_res}
            merged["total_leaked_allocs"] = int(merged.get("leaked_allocs", -1)) + int(
                merged.get("pool8_leaked_allocs", 0)
            )
            results[lang] = merged

            sla = SLAS[lang]
            for op_name, op_metrics in merged.get("light_ops", {}).items():
                if float(op_metrics["p99_us"]) >= sla["light_p99_us"]:
                    failures.append(
                        f"{lang}: light op {op_name} p99={op_metrics['p99_us']}us >= {sla['light_p99_us']}us"
                    )
            if float(merged["light_p99_us"]) >= sla["light_p99_us"]:
                failures.append(
                    f"{lang}: max light p99={merged['light_p99_us']}us >= {sla['light_p99_us']}us"
                )
            if float(merged["massive_1k_p99_ms"]) >= sla["massive_1k_p99_ms"]:
                failures.append(
                    f"{lang}: 1000-doc residual p99={merged['massive_1k_p99_ms']}ms >= {sla['massive_1k_p99_ms']}ms"
                )
            if float(merged["rss_delta_mib"]) >= sla["rss_delta_mib"]:
                failures.append(
                    f"{lang}: 8-worker RSS delta={merged['rss_delta_mib']} MiB >= {sla['rss_delta_mib']} MiB"
                )
            if int(merged.get("pool8_instances", 0)) != 8:
                failures.append(
                    f"{lang}: 8-worker pool created {merged.get('pool8_instances', 0)} instances != 8"
                )
            if int(merged["total_leaked_allocs"]) != 0:
                failures.append(
                    f"{lang}: leaked linear-memory allocations={merged['total_leaked_allocs']} != 0"
                )

        print("\n=== M10 Wasm Kernel Benchmark Summary (doc 10 §12.4 SLAs) ===")
        header = (
            f"{'Language':<12} | {'Light p50':>10} | {'Light p99 (SLA)':>19} | "
            f"{'1k-Doc p50':>10} | {'1k-Doc p99 (SLA)':>18} | "
            f"{'8W RSS Delta (SLA)':>20} | {'Pool8':>5} | {'10k Leaks':>9} | {'Status':<6}"
        )
        print(header)
        print("-" * len(header))
        for lang in ("python", "typescript", "java", "dotnet"):
            r = results[lang]
            sla = SLAS[lang]
            pool8_n = int(r.get("pool8_instances", 0))
            ok = (
                float(r["light_p99_us"]) < sla["light_p99_us"]
                and float(r["massive_1k_p99_ms"]) < sla["massive_1k_p99_ms"]
                and float(r["rss_delta_mib"]) < sla["rss_delta_mib"]
                and pool8_n == 8
                and int(r["total_leaked_allocs"]) == 0
            )
            print(
                f"{lang:<12} | "
                f"{r['light_p50_us']:>7.1f} us | "
                f"{r['light_p99_us']:>7.1f} (<{sla['light_p99_us']:.0f}) us | "
                f"{r['massive_1k_p50_ms']:>7.2f} ms | "
                f"{r['massive_1k_p99_ms']:>7.2f} (<{sla['massive_1k_p99_ms']:.0f}) ms | "
                f"{r['rss_delta_mib']:>7.2f} (<{sla['rss_delta_mib']:.0f}) MiB | "
                f"{pool8_n:>5d} | "
                f"{r['total_leaked_allocs']:>9d} | "
                f"{'PASS' if ok else 'FAIL':<6}"
            )

        print("\nPer-operation Light ABI breakdown (p50 / p99 us):")
        for lang in ("python", "typescript", "java", "dotnet"):
            ops = results[lang]["light_ops"]
            parts = [f"{k}={v['p50_us']:.1f}/{v['p99_us']:.1f}us" for k, v in ops.items()]
            print(f"  {lang:<11}: " + ", ".join(parts))

        report_path = HERE / "report.json"
        report_path.write_text(json.dumps({"results": results, "slas": SLAS, "failures": failures}, indent=2) + "\n", encoding="utf-8")

        if failures:
            print("\nSLA FAILURES:", file=sys.stderr)
            for f in failures:
                print(f"  - {f}", file=sys.stderr)
            return 1

        print("\nALL doc 10 §12.4 Wasm Kernel SLAs PASSED.")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())

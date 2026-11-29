#!/usr/bin/env python3
"""Automated F25 GA performance & chaos budget gate for docs/benchmarks/."""

from __future__ import annotations

import argparse
import json
import math
import sys
from pathlib import Path
from typing import Any


P50_KEYS = {"p50_ms", "sidecar_p50_ms", "overhead_p50_ms"}
P99_KEYS = {"p99_ms", "sidecar_p99_ms", "overhead_p99_ms"}
RSS_KEYS = {"idle_rss_mib", "rss_mib"}
STREAM_GIB_KEYS = {"stream_size_gib", "streaming_size_gib", "payload_gib"}
STREAM_BYTES_KEYS = {"stream_size_bytes", "payload_bytes"}
HEAP_GROWTH_KEYS = {"heap_growth_mib", "stream_heap_growth_mib"}
O1_BOUNDED_KEYS = {"o1_bounded"}
RPS_KEYS = {"achieved_rps", "secrets_rps", "rps"}
RPC_PCT_KEYS = {"rpc_reduction_pct", "cache_hit_pct"}
HIT_RATIO_KEYS = {"cache_hit_ratio"}
UNHANDLED_500_KEYS = {"unhandled_500_count", "unhandled_5xx_count"}
PANIC_KEYS = {"panics", "panic_count"}


def _extract_numeric(obj: Any, keys: set[str]) -> list[float]:
    found: list[float] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k.lower() in keys:
                if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(float(v)):
                    found.append(float(v))
                else:
                    found.append(math.nan)
            else:
                found.extend(_extract_numeric(v, keys))
    elif isinstance(obj, list):
        for item in obj:
            found.extend(_extract_numeric(item, keys))
    return found


def _extract_bools(obj: Any, keys: set[str]) -> list[Any]:
    found: list[Any] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k.lower() in keys:
                found.append(v)
            else:
                found.extend(_extract_bools(v, keys))
    elif isinstance(obj, list):
        for item in obj:
            found.extend(_extract_bools(item, keys))
    return found


def validate_report(doc: Any) -> list[str]:
    if not isinstance(doc, dict):
        return ["Benchmark report must be a JSON object"]

    errors: list[str] = []

    # 1. Sidecar Latency Overhead (< 0.35 ms p50, < 1.20 ms p99)
    p50s = _extract_numeric(doc, P50_KEYS)
    if not p50s:
        errors.append("Latency gate failed: missing numeric p50_ms metric (< 0.35 ms)")
    else:
        for v in p50s:
            if math.isnan(v) or not (0.0 < v < 0.35):
                errors.append(f"Latency gate failed: p50_ms={v} violates 0.0 < p50 < 0.35 ms")

    p99s = _extract_numeric(doc, P99_KEYS)
    if not p99s:
        errors.append("Latency gate failed: missing numeric p99_ms metric (< 1.20 ms / 1.2 ms)")
    else:
        for v in p99s:
            if math.isnan(v) or not (0.0 < v < 1.20):
                errors.append(f"Latency gate failed: p99_ms={v} violates 0.0 < p99 < 1.20 ms (1.2 ms)")

    # 2. Idle RSS Footprint (< 28.0 MiB)
    rss_vals = _extract_numeric(doc, RSS_KEYS)
    if not rss_vals:
        errors.append("Memory gate failed: missing idle_rss_mib metric (< 28 MiB)")
    else:
        for v in rss_vals:
            if math.isnan(v) or not (0.0 < v < 28.0):
                errors.append(f"Memory gate failed: idle_rss_mib={v} violates 0.0 < rss < 28.0 MiB")

    # 3. 5 GiB O(1) Streaming (stream >= 5.0 GiB, heap_growth <= 32.0 MiB, o1_bounded == True)
    stream_gib = _extract_numeric(doc, STREAM_GIB_KEYS)
    stream_bytes = _extract_numeric(doc, STREAM_BYTES_KEYS)
    if not stream_gib and not stream_bytes:
        errors.append(
            "Streaming O(1) gate failed: missing stream_size_gib (>= 5.0) or stream_size_bytes (>= 5 GiB)"
        )
    for v in stream_gib:
        if math.isnan(v) or v < 5.0:
            errors.append(f"Streaming O(1) gate failed: stream_size_gib={v} violates >= 5.0 GiB stream size")
    for v in stream_bytes:
        if math.isnan(v) or v < float(5 * 1024**3):
            errors.append(
                f"Streaming O(1) gate failed: stream_size_bytes={v} violates >= {5 * 1024**3} bytes (5.0 GiB) stream size"
            )

    heap_growth = _extract_numeric(doc, HEAP_GROWTH_KEYS)
    if not heap_growth:
        errors.append("Streaming O(1) gate failed: missing heap_growth_mib memory metric (<= 32.0 MiB)")
    else:
        for v in heap_growth:
            if math.isnan(v) or not (0.0 <= v <= 32.0):
                errors.append(f"Streaming O(1) gate failed: heap_growth_mib={v} violates O(1) stream heap memory <= 32.0 MiB")

    o1_flags = _extract_bools(doc, O1_BOUNDED_KEYS)
    if not o1_flags:
        errors.append("Streaming O(1) gate failed: missing o1_bounded boolean flag")
    else:
        for flag in o1_flags:
            if flag is not True:
                errors.append(f"Streaming O(1) gate failed: o1_bounded={flag!r}, stream heap growth must be O(1) bounded")

    # 4. Secrets Cache Scale (>= 5,000 RPS, >= 99.0% backend RPC reduction / >= 0.99 cache hit ratio)
    rps_vals = _extract_numeric(doc, RPS_KEYS)
    if not rps_vals:
        errors.append("Secrets cache gate failed: missing achieved_rps metric (>= 5000.0 RPS)")
    else:
        for v in rps_vals:
            if math.isnan(v) or v < 5000.0:
                errors.append(
                    f"Secrets cache gate failed: achieved RPS={v} violates >= 5000.0 RPS (99% RPC reduction)"
                )

    rpc_pcts = _extract_numeric(doc, RPC_PCT_KEYS)
    hit_ratios = _extract_numeric(doc, HIT_RATIO_KEYS)
    if not rpc_pcts and not hit_ratios:
        errors.append("Secrets cache gate failed: missing rpc_reduction_pct (>= 99.0) or cache_hit_ratio (>= 0.99)")
    for v in rpc_pcts:
        if math.isnan(v) or v < 99.0:
            errors.append(f"Secrets cache gate failed: rpc_reduction_pct={v}% violates >= 99.0% backend RPC reduction")
    for v in hit_ratios:
        if math.isnan(v) or v < 0.99:
            errors.append(f"Secrets cache gate failed: cache_hit_ratio={v} violates >= 0.99 (99% backend RPC reduction)")

    # 5. Chaos Backpressure (unhandled_500_count == 0, panics == 0)
    unhandled = _extract_numeric(doc, UNHANDLED_500_KEYS)
    if not unhandled:
        errors.append("Chaos backpressure gate failed: missing unhandled_500_count metric")
    else:
        for v in unhandled:
            if math.isnan(v) or v != 0.0:
                errors.append(f"Chaos backpressure gate failed: unhandled_500_count={v} must be 0")

    panics = _extract_numeric(doc, PANIC_KEYS)
    if not panics:
        errors.append("Chaos backpressure gate failed: missing panic count (panics) metric")
    else:
        for v in panics:
            if math.isnan(v) or v != 0.0:
                errors.append(f"Chaos backpressure gate failed: panics={v} must be 0")

    recovery_flags = _extract_bools(doc, {"recovery_verified"})
    for flag in recovery_flags:
        if flag is not True:
            errors.append(
                f"Chaos backpressure gate failed: recovery_verified={flag!r}, chaos recovery must be verified"
            )

    chaos_section = doc.get("chaos_backpressure")
    if isinstance(chaos_section, dict) and isinstance(chaos_section.get("scenarios"), list):
        for idx, sc in enumerate(chaos_section["scenarios"]):
            if isinstance(sc, dict) and "passed" in sc and sc["passed"] is not True:
                name = sc.get("name", f"#{idx}")
                errors.append(
                    f"Chaos backpressure gate failed: scenario {name!r} has passed={sc['passed']!r}"
                )

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate F25 benchmark report against GA budgets.")
    parser.add_argument(
        "report_path",
        nargs="?",
        default=str(Path(__file__).with_name("report.json")),
        help="Path to benchmark JSON report (default: docs/benchmarks/report.json)",
    )
    args = parser.parse_args(argv)

    path = Path(args.report_path)
    if not path.is_file():
        print(f"ERROR: benchmark report not found: {path}", file=sys.stderr)
        return 1

    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"ERROR: invalid JSON in {path}: {exc}", file=sys.stderr)
        return 1

    errors = validate_report(doc)
    if errors:
        print(f"FAIL: {len(errors)} GA benchmark budget violation(s) in {path}:", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    p50 = max(_extract_numeric(doc, P50_KEYS))
    p99 = max(_extract_numeric(doc, P99_KEYS))
    rss = max(_extract_numeric(doc, RSS_KEYS))
    heap = max(_extract_numeric(doc, HEAP_GROWTH_KEYS))
    rps = min(_extract_numeric(doc, RPS_KEYS))
    rpc_pcts = _extract_numeric(doc, RPC_PCT_KEYS)
    pct = min(rpc_pcts) if rpc_pcts else min(_extract_numeric(doc, HIT_RATIO_KEYS)) * 100.0
    print(
        f"PASS: all F25 GA budgets satisfied ({path.name}: "
        f"p50={p50:.3f}ms <0.35ms, p99={p99:.3f}ms <1.20ms, "
        f"idle_rss={rss:.2f}MiB <28MiB, stream_heap_delta={heap:.2f}MiB <=32MiB, "
        f"secrets={rps:.0f}RPS rpc_reduction={pct:.3f}%, chaos_500=0 panics=0)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

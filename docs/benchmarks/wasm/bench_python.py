#!/usr/bin/env python3
"""Python Wasm kernel SLA benchmark driver (uses sdks/python/packages/core)."""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import resource
import sys
import tempfile
import time
from pathlib import Path

from cloud_migration_bridges.core.batchcodec import SelectKind
from cloud_migration_bridges.core.wasm_host import (
    KernelPool,
    chunked_residual_scan,
)


def read_vm_rss_mib() -> float:
    try:
        with open("/proc/self/status", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return int(parts[1]) / 1024.0
    except OSError:
        pass
    # Fallback ru_maxrss (KiB on Linux)
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int((len(sorted_vals) - 1) * pct)))
    return sorted_vals[idx]


def make_massive_docs(n: int = 1000) -> list[dict]:
    statuses = ("open", "closed", "pending", "open")
    regions = ("us-central1", "us-east1", "europe-west1", "us-central1")
    docs = []
    for i in range(n):
        d = {
            "id": f"doc-{i:04d}",
            "pk": f"tenant-{i % 10}",
            "status": statuses[i % 4],
            "region": regions[i % 4],
            "priority": (i % 5) + 1,
        }
        for f_idx in range(17):
            d[f"extra_field_{f_idx:02d}"] = f"payload-value-{i}-{f_idx}-abcdefghij"
        docs.append(d)
    return docs


def run_latency_and_leaks(cache_dir: Path) -> dict:
    pool = KernelPool(max_size=1, cache_dir=cache_dir)

    compile_req = {
        "dialect": "cosmos-sql",
        "query": "SELECT * FROM c WHERE c.status = @status AND c.region = @region AND c.priority >= @minP",
        "params": {"@status": "open", "@region": "us-central1", "@minP": 3},
    }
    sns_req = {
        "op": "match",
        "policy": {"eventType": ["order_created", "order_updated"], "priority": [{"numeric": [">=", 3]}]},
        "attributes": {
            "eventType": {"DataType": "String", "StringValue": "order_created"},
            "priority": {"DataType": "Number", "StringValue": "5"},
        },
    }
    sb_req = {
        "op": "match",
        "expr": "region = 'us-central1' AND priority >= 3",
        "message": {
            "messageId": "m-1",
            "appProperties": {"region": "us-central1", "priority": 5},
        },
    }
    ddb_req = {
        "dialect": "ddb-expr",
        "query": "#s = :open AND #p >= :minP",
        "names": {"#s": "status", "#p": "priority"},
        "values": {":open": {"S": "open"}, ":minP": {"N": "3"}},
        "wireItems": False,
        "docs": [{"pk": "id-1", "status": "open", "priority": 5}],
    }

    # Warmup
    for _ in range(500):
        pool.compile_query(compile_req)
        pool.eval_sns_filter(sns_req)
        pool.eval_sb_sql_filter(sb_req)
        pool.eval_residual_batch(ddb_req)

    light_ops = {
        "compile_query": lambda: pool.compile_query(compile_req),
        "eval_sns_filter": lambda: pool.eval_sns_filter(sns_req),
        "eval_sb_sql_filter": lambda: pool.eval_sb_sql_filter(sb_req),
        "ddb_single_expr": lambda: pool.eval_residual_batch(ddb_req),
    }

    light_stats = {}
    all_light_us: list[float] = []
    for name, fn in light_ops.items():
        samples_us: list[float] = []
        for _ in range(2000):
            t0 = time.perf_counter_ns()
            fn()
            samples_us.append((time.perf_counter_ns() - t0) / 1000.0)
        samples_us.sort()
        all_light_us.extend(samples_us)
        light_stats[name] = {
            "p50_us": round(percentile(samples_us, 0.50), 2),
            "p99_us": round(percentile(samples_us, 0.99), 2),
        }
    all_light_us.sort()

    # Massive 1,000-doc x 22-field chunked + projected + index-returning residual benchmark
    docs = make_massive_docs(1000)
    plan = pool.compile_query(
        {
            "dialect": "cosmos-sql",
            "query": "SELECT * FROM c WHERE c.status = 'open' AND c.region = 'us-central1' AND c.priority >= 3",
        }
    )
    assert plan.select_kind == SelectKind.FULL_DOC, f"Expected FULL_DOC, got {plan.select_kind}"
    assert len(plan.referenced_fields) == 3, f"Expected 3 referenced fields, got {plan.referenced_fields}"

    def build_req(qb_bytes: bytes) -> dict:
        return {
            "dialect": "cosmos-sql",
            "query": "SELECT * FROM c WHERE c.status = 'open' AND c.region = 'us-central1' AND c.priority >= 3",
            "docs": qb_bytes,
        }

    for _ in range(5):
        res = chunked_residual_scan(docs, compile_result=plan, build_request=build_req, chunk_size=256, pool=pool)
        assert len(res) > 0

    massive_ms: list[float] = []
    for _ in range(30):
        t0 = time.perf_counter_ns()
        res = chunked_residual_scan(docs, compile_result=plan, build_request=build_req, chunk_size=256, pool=pool)
        massive_ms.append((time.perf_counter_ns() - t0) / 1_000_000.0)
        assert len(res) == 300, f"Expected 300 matched docs, got {len(res)}"
    massive_ms.sort()

    # 10,000 sustained calls (9,500 <=64KiB scratch path + 500 >64KiB alloc/free fallback)
    large_doc = {"id": "big-1", "blob": "x" * 72000}
    large_patch_req = {
        "doc": large_doc,
        "operations": [{"op": "set", "path": "/status", "value": "patched"}],
    }
    for i in range(9500):
        mod = i & 3
        if mod == 0:
            pool.compile_query(compile_req)
        elif mod == 1:
            pool.eval_sns_filter(sns_req)
        elif mod == 2:
            pool.eval_sb_sql_filter(sb_req)
        else:
            pool.eval_residual_batch(ddb_req)
    for _ in range(500):
        patched = pool.eval_cosmos_patch(large_patch_req)
        assert patched.get("status") == "patched"

    leaked = pool.live_alloc_count()

    return {
        "light_ops": light_stats,
        "light_p50_us": round(percentile(all_light_us, 0.50), 2),
        "light_p99_us": round(max(v["p99_us"] for v in light_stats.values()), 2),
        "massive_1k_p50_ms": round(percentile(massive_ms, 0.50), 3),
        "massive_1k_p99_ms": round(percentile(massive_ms, 0.99), 3),
        "sustained_calls": 10000,
        "leaked_allocs": leaked,
        "cache_hit": pool.cache_hit,
    }


def run_rss_probe(cache_dir: Path) -> dict:
    pool1 = KernelPool(max_size=1, cache_dir=cache_dir)
    req = {
        "op": "match",
        "policy": {"eventType": ["order_created"]},
        "attributes": {"eventType": {"DataType": "String", "StringValue": "order_created"}},
    }
    for _ in range(200):
        pool1.eval_sns_filter(req)
    rss_1 = read_vm_rss_mib()

    # Now measure 8-worker concurrent pool (8 distinct instances running concurrently)
    del pool1
    pool8 = KernelPool(max_size=8, cache_dir=cache_dir)

    # Pre-warm all 8 instances concurrently via barrier
    import threading

    barrier = threading.Barrier(8)

    def worker(wid: int) -> None:
        with pool8.borrow() as inst:
            barrier.wait(timeout=30)
            from cloud_migration_bridges.core.batchcodec import encode_value

            payload = encode_value(req)
            for _ in range(200):
                inst.call_raw("eval_sns_filter", payload)

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        futs = [ex.submit(worker, i) for i in range(8)]
        for fut in futs:
            fut.result()

    assert pool8.created_count == 8, f"Expected 8 active instances, got {pool8.created_count}"
    rss_8 = read_vm_rss_mib()
    leaked_8 = pool8.live_alloc_count()
    return {
        "rss_1_mib": round(rss_1, 2),
        "rss_8_mib": round(rss_8, 2),
        "rss_delta_mib": round(rss_8 - rss_1, 2),
        "pool8_instances": pool8.created_count,
        "pool8_leaked_allocs": leaked_8,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rss", action="store_true")
    parser.add_argument("--cache-dir", type=Path, default=None)
    args = parser.parse_args()

    cache_dir = args.cache_dir or Path(tempfile.gettempdir()) / "cloud-bridges-bench-cache"
    if args.rss:
        out = run_rss_probe(cache_dir)
    else:
        out = run_latency_and_leaks(cache_dir)
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

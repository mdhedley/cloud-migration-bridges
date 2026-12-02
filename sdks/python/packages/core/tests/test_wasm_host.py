"""Comprehensive tests for batchcodec, Wasm host, .cwasm cache, KernelPool, and residual scan."""

from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
import platform
import re
from pathlib import Path

import pytest

from cloud_migration_bridges.core import (
    BatchCodecError,
    KernelPool,
    RawJSON,
    SCRATCH_BUFFER_SIZE,
    SelectKind,
    WasmKernelError,
    chunked_residual_scan,
    compile_query,
    decode_batch,
    decode_matched_indices,
    decode_value,
    default_kernel_pool,
    encode_batch,
    encode_matched_indices,
    encode_value,
    eval_cosmos_patch,
    eval_residual_batch,
    eval_sb_sql_filter,
    eval_sns_filter,
    max_residual_scan_docs_from_env,
    resolve_wasm_kernel_bytes,
)

REPO_ROOT = Path(__file__).resolve().parents[5]
REPO_WASM = REPO_ROOT / "sdks" / "wasm" / "bridge-kernel.wasm"


def test_batchcodec_tags_frames_and_unsafe_integers() -> None:
    payload = {
        "null": None,
        "bool_t": True,
        "bool_f": False,
        "i64_min": -(1 << 63),
        "i64_max": (1 << 63) - 1,
        "u64_big": (1 << 63) + 12345,
        "u64_max": (1 << 64) - 1,
        "gt_2_53": (1 << 53) + 1,
        "neg_gt_2_53": -((1 << 53) + 7),
        "f64": 3.14159,
        "str": "hello-π-🚀",
        "bytes": b"\x00\x01\xff\xfe",
        "arr": [1, "two", {"nested": [True, None]}],
    }
    encoded = encode_value(payload)
    decoded = decode_value(encoded)
    assert decoded == payload

    # RawJSON tag 0x07 preserves >2^53 ints without float64 loss
    raw = RawJSON.from_str('{"big": 9007199254740993, "u": 18446744073709551615}')
    raw_enc = encode_value(raw)
    assert raw_enc[0] == 0x07
    raw_kept = decode_value(raw_enc, unwrap_raw_json=False)
    assert isinstance(raw_kept, RawJSON)
    raw_unwrapped = decode_value(raw_enc, unwrap_raw_json=True)
    assert raw_unwrapped == {"big": 9007199254740993, "u": 18446744073709551615}

    # QB frame
    qb = encode_batch([{"a": 1}, {"b": "x" * 200}])
    assert qb[:4] == b"QB\x01\x00"
    assert decode_batch(qb) == [{"a": 1}, {"b": "x" * 200}]

    # QI frame
    qi = encode_matched_indices([0, 3, 42, 999])
    assert qi[:4] == b"QI\x01\x00"
    assert decode_matched_indices(qi) == [0, 3, 42, 999]
    assert decode_matched_indices(encode_matched_indices([])) == []

    # Corrupt payload rejection
    with pytest.raises(BatchCodecError):
        decode_value(b"\xfe")
    with pytest.raises(BatchCodecError):
        decode_matched_indices(b"QI\x01\x00\x01\x00\x00\x00")


def test_bundled_wasm_matches_repo_and_env_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data, _ = resolve_wasm_kernel_bytes()
    if REPO_WASM.is_file():
        assert hashlib.sha256(data).hexdigest() == hashlib.sha256(REPO_WASM.read_bytes()).hexdigest()

    # Env override points to explicit path
    copy_path = tmp_path / "custom-kernel.wasm"
    copy_path.write_bytes(data)
    monkeypatch.setenv("BRIDGE_KERNEL_WASM_PATH", str(copy_path))
    data2, resolved = resolve_wasm_kernel_bytes()
    assert resolved == copy_path
    assert len(data2) == len(data)

    monkeypatch.setenv("BRIDGE_KERNEL_WASM_PATH", str(tmp_path / "does-not-exist.wasm"))
    with pytest.raises(FileNotFoundError):
        resolve_wasm_kernel_bytes()


def test_cwasm_disk_cache_hit_miss_and_unwritable_fallback(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cwasm-cache"
    pool1 = KernelPool(max_size=1, cache_dir=cache_dir)
    assert pool1.cache_hit is False
    arch = (platform.machine() or "unknown").lower()
    expected_file = cache_dir / f"cloud-bridges-kernel-{pool1.wasm_sha256}-{arch}.cwasm"
    assert expected_file.is_file()
    assert expected_file.stat().st_size > 0

    pool2 = KernelPool(max_size=1, cache_dir=cache_dir)
    assert pool2.cache_hit is True
    assert pool2.cache_path == expected_file

    # Corrupt cache file falls back cleanly and regenerates
    expected_file.write_bytes(b"not-a-valid-cwasm")
    pool3 = KernelPool(max_size=1, cache_dir=cache_dir)
    assert pool3.cache_hit is False
    assert pool3.compile_query({"dialect": "cosmos-sql", "query": "SELECT * FROM c"}).select_kind == SelectKind.FULL_DOC

    # Unwritable cache path (file blocking dir creation) falls back gracefully
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x", encoding="utf-8")
    pool4 = KernelPool(max_size=1, cache_dir=blocker / "sub")
    assert pool4.cache_hit is False
    assert pool4.live_alloc_count() == 0


def test_scratch_fast_path_and_large_payload_fallback_and_zero_leaks() -> None:
    pool = default_kernel_pool()
    assert pool.max_size == min(os.cpu_count() or 4, 8)

    # 1,000+ fast-path calls (<= 64 KiB)
    for i in range(1050):
        res = pool.eval_sns_filter(
            {
                "op": "match",
                "policy": '{"env": ["prod"]}',
                "attributes": {"env": {"DataType": "String", "StringValue": "prod" if i % 2 == 0 else "dev"}},
            }
        )
        assert res is (i % 2 == 0)

    # Large request (> 64 KiB) AND large response (> 64 KiB) triggering alloc/free fallback
    big_str = "z" * (SCRATCH_BUFFER_SIZE + 8192)
    patched = pool.eval_cosmos_patch(
        {
            "doc": {"id": "big-doc", "blob": big_str, "bigInt": 9007199254740993},
            "operations": [{"op": "set", "path": "/ok", "value": True}],
        }
    )
    assert patched["ok"] is True
    assert patched["blob"] == big_str
    assert patched["bigInt"] == 9007199254740993

    # Large QB response > 64 KiB
    big_docs = [{"id": f"d-{i}", "payload": "x" * 1024} for i in range(80)]
    batch_res = pool.eval_residual_batch(
        {
            "dialect": "cosmos-sql",
            "query": "SELECT c.id, c.payload FROM c",
            "docs": big_docs,
        }
    )
    assert not batch_res.is_indices
    assert len(batch_res.items) == 80
    assert batch_res.items[79]["id"] == "d-79"

    # Zero leaked linear-memory allocations
    assert pool.live_alloc_count() == 0


def test_kernel_pool_concurrent_threads_and_zero_leaks() -> None:
    pool = KernelPool(max_size=4)

    def _worker(tid: int) -> bool:
        for j in range(25):
            ok = pool.eval_sb_sql_filter(
                {
                    "op": "match",
                    "expr": "sys.Subject = 'OrderCreated' AND total >= 100",
                    "message": {
                        "subject": "OrderCreated",
                        "appProperties": {"total": 100 + tid + j},
                    },
                }
            )
            if not ok:
                return False
        return True

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(_worker, range(16)))
    assert all(results)
    assert pool.created_count <= 4
    assert pool.live_alloc_count() == 0


def test_chunked_projected_residual_scan_and_max_scan_ceiling(monkeypatch: pytest.MonkeyPatch) -> None:
    assert max_residual_scan_docs_from_env({}) == (10_000, False)
    assert max_residual_scan_docs_from_env({"BRIDGE_MAX_RESIDUAL_SCAN_DOCS": "0"}) == (0, True)
    assert max_residual_scan_docs_from_env({"BRIDGE_MAX_RESIDUAL_SCAN_DOCS": "250"}) == (250, False)
    assert max_residual_scan_docs_from_env({"BRIDGE_MAX_RESIDUAL_SCAN_DOCS": "-5"}) == (10_000, False)
    assert max_residual_scan_docs_from_env({"BRIDGE_MAX_RESIDUAL_SCAN_DOCS": "bad"}) == (10_000, False)

    query = "SELECT * FROM c WHERE c.tier = 'gold' AND c.big > 9007199254740992"
    compiled = compile_query({"dialect": "cosmos-sql", "query": query})
    assert compiled.select_kind == SelectKind.FULL_DOC
    assert set(compiled.referenced_fields) == {"tier", "big"}

    docs = [
        {
            "id": f"doc-{i}",
            "tier": "gold" if i % 10 == 0 else "silver",
            "big": 9007199254740993 + i,
            "heavyUnusedField": "U" * 512,
        }
        for i in range(500)
    ]

    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "1000")
    matched = chunked_residual_scan(
        docs,
        compile_result=compiled,
        build_request=lambda qb: {
            "dialect": "cosmos-sql",
            "query": query,
            "docs": qb,
        },
        chunk_size=128,
    )
    assert len(matched) == 50
    assert matched[0]["id"] == "doc-0"
    assert matched[0]["big"] == 9007199254740993
    assert "heavyUnusedField" in matched[0]  # Full original doc preserved via QI index lookup

    # Exceeding BRIDGE_MAX_RESIDUAL_SCAN_DOCS raises strict 400 error
    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "50")
    with pytest.raises(WasmKernelError) as exc_info:
        chunked_residual_scan(
            docs,
            compile_result=compiled,
            build_request=lambda qb: {"dialect": "cosmos-sql", "query": query, "docs": qb},
            chunk_size=128,
        )
    assert exc_info.value.http_status == 400
    assert exc_info.value.error_origin == "bridge-semantic-strict"

    # "0" means unlimited
    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "0")
    matched_unlim = chunked_residual_scan(
        docs,
        compile_result=compiled,
        build_request=lambda qb: {"dialect": "cosmos-sql", "query": query, "docs": qb},
        chunk_size=256,
    )
    assert len(matched_unlim) == 50

    # RawJSON >2^53 roundtrip through eval_residual_batch
    raw_doc = RawJSON.from_str(json.dumps({"id": "r1", "n": 9007199254740995}))
    r_res = eval_residual_batch(
        {
            "dialect": "cosmos-sql",
            "query": "SELECT VALUE c.n FROM c",
            "docs": [raw_doc],
        }
    )
    assert r_res.items == [9007199254740995]


def test_strict_semantic_error_origin_and_sb_actions() -> None:
    with pytest.raises(WasmKernelError) as exc_info:
        compile_query({"dialect": "cosmos-sql", "query": "SELECT * FROM c WHERE ST_DISTANCE(c.loc, {'type':'Point','coordinates':[0,0]}) < 10"})
    assert exc_info.value.http_status == 400
    assert exc_info.value.error_origin == "bridge-semantic-strict"

    updated = eval_sb_sql_filter(
        {
            "op": "action",
            "action": "SET priority = 'high'; REMOVE temp",
            "message": {"subject": "Order", "appProperties": {"temp": "x"}},
        }
    )
    assert updated["appProperties"]["priority"] == "high"
    assert "temp" not in updated["appProperties"]


def test_core_has_zero_forbidden_ffi_imports() -> None:
    core_src = Path(__file__).resolve().parents[1] / "src"
    pat = re.compile(r"\b(c" + r"types|c" + r"ffi)\b")
    py_files = [p for p in core_src.rglob("*.py") if p.is_file()]
    assert len(py_files) >= 8
    for pyf in py_files:
        txt = pyf.read_text(encoding="utf-8")
        assert pat.search(txt) is None, f"Forbidden FFI pattern in {pyf}"

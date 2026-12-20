"""WASI reactor host, .cwasm disk cache, KernelPool, and chunked residual scan."""

from __future__ import annotations

import hashlib
import importlib.resources
import logging
import os
import platform
import tempfile
import threading
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

import wasmtime

from .batchcodec import (
    MAGIC_BATCH,
    MAGIC_MATCHED_INDICES,
    STATUS_ERR,
    STATUS_OK,
    CompileResult,
    WasmKernelError,
    decode_batch,
    decode_compile_result,
    decode_error_envelope,
    decode_matched_indices,
    decode_value,
    encode_batch,
    encode_value,
)

_LOG = logging.getLogger(__name__)

SCRATCH_BUFFER_SIZE = 65536
MAX_LIVE_ALLOC_BYTES = 64 * 1024 * 1024  # Mirrors abi.MaxLiveAllocBytes (64 MiB)
ENV_KERNEL_WASM_PATH = "BRIDGE_KERNEL_WASM_PATH"
ENV_WASM_CACHE_DIR = "BRIDGE_WASM_CACHE_DIR"
ENV_MAX_RESIDUAL_SCAN_DOCS = "BRIDGE_MAX_RESIDUAL_SCAN_DOCS"
DEFAULT_MAX_RESIDUAL_SCAN_DOCS = 10_000
DEFAULT_RESIDUAL_CHUNK_SIZE = 256


@dataclass(frozen=True, slots=True)
class ResidualBatchResult:
    """Result from eval_residual_batch (either QI matched indices or QB items)."""

    is_indices: bool
    matched_indices: list[int]
    items: list[Any]


def max_residual_scan_docs_from_env(
    environ: Mapping[str, str] | None = None,
) -> tuple[int, bool]:
    """Read BRIDGE_MAX_RESIDUAL_SCAN_DOCS -> (limit, unlimited).

    Unset/empty/invalid/negative returns (10000, False); "0" returns (0, True).
    """
    env = os.environ if environ is None else environ
    raw = env.get(ENV_MAX_RESIDUAL_SCAN_DOCS)
    if raw is None or raw.strip() == "":
        return DEFAULT_MAX_RESIDUAL_SCAN_DOCS, False
    try:
        val = int(raw.strip())
    except ValueError:
        return DEFAULT_MAX_RESIDUAL_SCAN_DOCS, False
    if val < 0:
        return DEFAULT_MAX_RESIDUAL_SCAN_DOCS, False
    if val == 0:
        return 0, True
    return val, False


def enforce_residual_scan_limit(scanned: int, max_scan_docs: int) -> None:
    """Raise strict semantic WasmKernelError (400) if scanned exceeds max_scan_docs."""
    if max_scan_docs > 0 and scanned > max_scan_docs:
        raise WasmKernelError(
            http_status=400,
            code="BadRequest",
            sub_status=0,
            has_sub_status=False,
            error_origin="bridge-semantic-strict",
            kind="invalid_argument",
            message=(
                f"Query residual scan exceeded {ENV_MAX_RESIDUAL_SCAN_DOCS} ({max_scan_docs}); "
                "add a partition key or selective indexed predicate."
            ),
        )


def resolve_wasm_kernel_bytes(wasm_path: str | Path | None = None) -> tuple[bytes, Path | None]:
    """Resolve bridge-kernel.wasm bytes via explicit path, env override, bundled resource, or repo fallback."""
    if wasm_path is not None:
        p = Path(wasm_path)
        if not p.is_file():
            raise FileNotFoundError(f"bridge-kernel.wasm not found at {p}")
        return p.read_bytes(), p

    env_path = os.environ.get(ENV_KERNEL_WASM_PATH, "").strip()
    if env_path:
        p = Path(env_path)
        if not p.is_file():
            raise FileNotFoundError(f"{ENV_KERNEL_WASM_PATH}={env_path!r} does not exist")
        return p.read_bytes(), p

    try:
        res = importlib.resources.files("cloud_migration_bridges.core").joinpath(
            "_wasm/bridge-kernel.wasm"
        )
        if res.is_file():
            data = res.read_bytes()
            disk_path = Path(str(res)) if Path(str(res)).is_file() else None
            return data, disk_path
    except (FileNotFoundError, ModuleNotFoundError, OSError, TypeError) as exc:
        _LOG.debug("bundled wasm resource lookup failed: %s", exc)

    here = Path(__file__).resolve()
    for parent in here.parents:
        candidate = parent / "sdks" / "wasm" / "bridge-kernel.wasm"
        if candidate.is_file():
            return candidate.read_bytes(), candidate

    raise FileNotFoundError(
        "Unable to locate bridge-kernel.wasm via BRIDGE_KERNEL_WASM_PATH, "
        "bundled package resource, or sdks/wasm/bridge-kernel.wasm"
    )


def default_wasm_cache_dir(cache_dir: str | Path | None = None) -> Path:
    if cache_dir is not None:
        return Path(cache_dir)
    override = os.environ.get(ENV_WASM_CACHE_DIR, "").strip()
    if override:
        return Path(override)
    tmpdir = os.environ.get("TMPDIR", "").strip()
    if tmpdir:
        return Path(tmpdir)
    return Path(tempfile.gettempdir())


def _cwasm_cache_path(wasm_sha256: str, cache_dir: Path) -> Path:
    arch = (platform.machine() or "unknown").lower()
    return cache_dir / f"cloud-bridges-kernel-{wasm_sha256}-{arch}.cwasm"


def _load_or_compile_module(
    engine: wasmtime.Engine,
    wasm_bytes: bytes,
    wasm_sha256: str,
    cache_dir: Path,
) -> tuple[wasmtime.Module, Path, bool]:
    cache_path = _cwasm_cache_path(wasm_sha256, cache_dir)
    if cache_path.is_file():
        try:
            module = wasmtime.Module.deserialize(engine, cache_path.read_bytes())
            return module, cache_path, True
        except (OSError, ValueError, RuntimeError, wasmtime.WasmtimeError) as exc:
            _LOG.debug("wasm cache deserialize failed, recompiling: %s", exc)

    module = wasmtime.Module(engine, wasm_bytes)
    try:
        cache_dir.mkdir(parents=True, exist_ok=True)
        serialized = module.serialize()
        fd, tmp_name = tempfile.mkstemp(
            prefix=".cloud-bridges-kernel-", suffix=".tmp", dir=str(cache_dir)
        )
        try:
            os.write(fd, serialized)
        finally:
            os.close(fd)
        os.replace(tmp_name, cache_path)
    except OSError:
        # Graceful fallback if cache directory is read-only or unwritable.
        pass
    return module, cache_path, False


class KernelInstance:
    """Single-threaded WASI reactor instance of bridge-kernel.wasm."""

    def __init__(self, engine: wasmtime.Engine, module: wasmtime.Module) -> None:
        linker = wasmtime.Linker(engine)
        linker.define_wasi()
        store = wasmtime.Store(engine)
        wasi = wasmtime.WasiConfig()
        wasi.env = [["GOGC", "200"], ["GOMEMLIMIT", "64MiB"]]
        store.set_wasi(wasi)

        instance = linker.instantiate(store, module)
        exports = instance.exports(store)

        init_fn: Any = exports["_initialize"]
        init_fn(store)

        self._store = store
        self._memory: wasmtime.Memory = exports["memory"]  # type: ignore[assignment]
        self._alloc: Any = exports["alloc"]
        self._free: Any = exports["free"]
        self._live_alloc_count: Any = exports["live_alloc_count"]
        self._scratch_ptr: int = int(exports["get_scratch_buf"](store))  # type: ignore[operator]
        self._fns: dict[str, Any] = {
            "compile_query": exports["compile_query"],
            "eval_residual_batch": exports["eval_residual_batch"],
            "eval_cosmos_patch": exports["eval_cosmos_patch"],
            "eval_sns_filter": exports["eval_sns_filter"],
            "eval_sb_sql_filter": exports["eval_sb_sql_filter"],
        }

    @property
    def scratch_ptr(self) -> int:
        return self._scratch_ptr

    def live_alloc_count(self) -> int:
        return int(self._live_alloc_count(self._store))

    def call_raw(self, fn_name: str, req_bytes: bytes) -> bytes:
        fn = self._fns[fn_name]
        req_len = len(req_bytes)
        if req_len <= SCRATCH_BUFFER_SIZE:
            in_ptr = self._scratch_ptr
            if req_len > 0:
                self._memory.write(self._store, req_bytes, in_ptr)
            packed = int(fn(self._store, in_ptr, req_len))
        else:
            if req_len > MAX_LIVE_ALLOC_BYTES:
                raise MemoryError(
                    f"Wasm request size {req_len} exceeds ABI memory budget {MAX_LIVE_ALLOC_BYTES}"
                )
            in_ptr = int(self._alloc(self._store, req_len))
            if in_ptr == 0:
                raise MemoryError(f"Wasm alloc({req_len}) returned 0 (ABI memory budget exceeded)")
            try:
                self._memory.write(self._store, req_bytes, in_ptr)
                packed = int(fn(self._store, in_ptr, req_len))
            finally:
                self._free(self._store, in_ptr)

        out_ptr = (packed >> 32) & 0xFFFFFFFF
        out_len = packed & 0xFFFFFFFF
        try:
            if out_len == 0:
                return b""
            return bytes(self._memory.read(self._store, out_ptr, out_ptr + out_len))
        finally:
            if out_ptr != self._scratch_ptr and out_ptr != 0:
                self._free(self._store, out_ptr)


def _unwrap_response(raw_resp: bytes) -> bytes:
    if not raw_resp:
        raise WasmKernelError(
            http_status=500,
            code="InternalError",
            kind="internal",
            message="Empty response from Wasm kernel",
        )
    status = raw_resp[0]
    payload = raw_resp[1:]
    if status == STATUS_OK:
        return payload
    if status == STATUS_ERR:
        raise decode_error_envelope(payload)
    raise WasmKernelError(
        http_status=500,
        code="InternalError",
        kind="internal",
        message=f"Unknown Wasm kernel status byte 0x{status:02x}",
    )


class KernelPool:
    """Thread-safe bounded pool of WASI reactor bridge-kernel.wasm instances."""

    def __init__(
        self,
        *,
        max_size: int | None = None,
        wasm_path: str | Path | None = None,
        cache_dir: str | Path | None = None,
    ) -> None:
        cpu = os.cpu_count() or 4
        default_cap = min(cpu, 8)
        self._max_size = max(1, max_size if max_size is not None else default_cap)
        self._wasm_bytes, self._wasm_path = resolve_wasm_kernel_bytes(wasm_path)
        self._wasm_sha256 = hashlib.sha256(self._wasm_bytes).hexdigest()
        self._cache_dir = default_wasm_cache_dir(cache_dir)
        self._engine = wasmtime.Engine()
        self._module, self._cache_path, self._cache_hit = _load_or_compile_module(
            self._engine, self._wasm_bytes, self._wasm_sha256, self._cache_dir
        )
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._idle: deque[KernelInstance] = deque()
        self._created = 0

    @property
    def max_size(self) -> int:
        return self._max_size

    @property
    def wasm_sha256(self) -> str:
        return self._wasm_sha256

    @property
    def cache_path(self) -> Path:
        return self._cache_path

    @property
    def cache_hit(self) -> bool:
        return self._cache_hit

    @property
    def created_count(self) -> int:
        with self._lock:
            return self._created

    @contextmanager
    def borrow(self) -> Iterator[KernelInstance]:
        inst: KernelInstance | None = None
        need_create = False
        with self._cond:
            while True:
                if self._idle:
                    inst = self._idle.pop()
                    break
                if self._created < self._max_size:
                    self._created += 1
                    need_create = True
                    break
                self._cond.wait()

        if need_create:
            try:
                inst = KernelInstance(self._engine, self._module)
            except Exception:
                with self._cond:
                    self._created -= 1
                    self._cond.notify()
                raise

        assert inst is not None
        healthy = True
        try:
            yield inst
        except wasmtime.WasmtimeError:
            healthy = False
            raise
        finally:
            with self._cond:
                if healthy:
                    self._idle.append(inst)
                else:
                    self._created -= 1
                self._cond.notify()

    def live_alloc_count(self) -> int:
        """Return total pinned allocations across idle instances (borrowing 1 if pool is empty)."""
        with self._lock:
            if self._idle:
                return sum(inst.live_alloc_count() for inst in self._idle)
        with self.borrow() as inst:
            return inst.live_alloc_count()

    def _invoke(self, fn_name: str, req_bytes: bytes) -> bytes:
        with self.borrow() as inst:
            raw_resp = inst.call_raw(fn_name, req_bytes)
        return _unwrap_response(raw_resp)

    def compile_query(self, req: Mapping[str, Any]) -> CompileResult:
        payload = self._invoke("compile_query", encode_value(req))
        return decode_compile_result(payload)

    def eval_residual_batch(
        self, req: Mapping[str, Any], *, unwrap_raw_json: bool = True
    ) -> ResidualBatchResult:
        payload = self._invoke("eval_residual_batch", encode_value(req))
        if len(payload) >= 3 and payload[:2] == MAGIC_MATCHED_INDICES:
            indices = decode_matched_indices(payload)
            return ResidualBatchResult(is_indices=True, matched_indices=indices, items=[])
        if len(payload) >= 3 and payload[:2] == MAGIC_BATCH:
            items = decode_batch(payload, unwrap_raw_json=unwrap_raw_json)
            return ResidualBatchResult(is_indices=False, matched_indices=[], items=items)
        raise WasmKernelError(
            http_status=500,
            code="InternalError",
            kind="internal",
            message="Unexpected payload magic from eval_residual_batch",
        )

    def eval_cosmos_patch(
        self, req: Mapping[str, Any], *, unwrap_raw_json: bool = True
    ) -> dict[str, Any]:
        payload = self._invoke("eval_cosmos_patch", encode_value(req))
        val = decode_value(payload, unwrap_raw_json=unwrap_raw_json)
        if not isinstance(val, dict):
            raise WasmKernelError(
                http_status=500,
                code="InternalError",
                kind="internal",
                message=f"Expected dict from eval_cosmos_patch, got {type(val).__name__}",
            )
        return val

    def eval_sns_filter(self, req: Mapping[str, Any]) -> Any:
        payload = self._invoke("eval_sns_filter", encode_value(req))
        if len(payload) >= 3 and payload[:2] == MAGIC_MATCHED_INDICES:
            return decode_matched_indices(payload)
        return decode_value(payload, unwrap_raw_json=True)

    def eval_sb_sql_filter(self, req: Mapping[str, Any]) -> Any:
        payload = self._invoke("eval_sb_sql_filter", encode_value(req))
        if len(payload) >= 3 and payload[:2] == MAGIC_MATCHED_INDICES:
            return decode_matched_indices(payload)
        return decode_value(payload, unwrap_raw_json=True)


_DEFAULT_POOL_LOCK = threading.Lock()
_DEFAULT_POOL: KernelPool | None = None


def default_kernel_pool() -> KernelPool:
    """Return the process-wide thread-safe KernelPool singleton."""
    global _DEFAULT_POOL
    if _DEFAULT_POOL is not None:
        return _DEFAULT_POOL
    with _DEFAULT_POOL_LOCK:
        if _DEFAULT_POOL is None:
            _DEFAULT_POOL = KernelPool()
        return _DEFAULT_POOL


def compile_query(req: Mapping[str, Any], *, pool: KernelPool | None = None) -> CompileResult:
    return (pool or default_kernel_pool()).compile_query(req)


def eval_residual_batch(
    req: Mapping[str, Any],
    *,
    unwrap_raw_json: bool = True,
    pool: KernelPool | None = None,
) -> ResidualBatchResult:
    return (pool or default_kernel_pool()).eval_residual_batch(
        req, unwrap_raw_json=unwrap_raw_json
    )


def eval_cosmos_patch(
    req: Mapping[str, Any],
    *,
    unwrap_raw_json: bool = True,
    pool: KernelPool | None = None,
) -> dict[str, Any]:
    return (pool or default_kernel_pool()).eval_cosmos_patch(
        req, unwrap_raw_json=unwrap_raw_json
    )


def eval_sns_filter(req: Mapping[str, Any], *, pool: KernelPool | None = None) -> Any:
    return (pool or default_kernel_pool()).eval_sns_filter(req)


def eval_sb_sql_filter(req: Mapping[str, Any], *, pool: KernelPool | None = None) -> Any:
    return (pool or default_kernel_pool()).eval_sb_sql_filter(req)


def project_doc_fields(
    doc: Mapping[str, Any], referenced_fields: Sequence[str]
) -> dict[str, Any]:
    """Project doc down to top-level referenced_fields unless '*' or empty."""
    if not referenced_fields or "*" in referenced_fields:
        return doc if isinstance(doc, dict) else dict(doc)
    return {k: doc[k] for k in referenced_fields if k in doc}


def chunked_residual_scan(
    docs_iter: Iterable[dict[str, Any]],
    *,
    compile_result: CompileResult,
    build_request: Callable[[Any], Mapping[str, Any]],
    chunk_size: int = DEFAULT_RESIDUAL_CHUNK_SIZE,
    max_scan_docs: int | None = None,
    allow_chunking: bool = True,
    encode_qb: bool = True,
    pool: KernelPool | None = None,
) -> list[Any]:
    """Stream docs through projected chunks (128-256) enforcing BRIDGE_MAX_RESIDUAL_SCAN_DOCS.

    build_request receives either QB-encoded bytes (when encode_qb=True) or list of projected docs.
    """
    active_pool = pool or default_kernel_pool()
    if max_scan_docs is None:
        resolved_limit, unlimited = max_residual_scan_docs_from_env()
        effective_limit = 0 if unlimited else resolved_limit
    else:
        effective_limit = max_scan_docs

    ref_fields = compile_result.referenced_fields
    has_projection = bool(ref_fields) and "*" not in ref_fields
    eff_chunk_size = max(1, chunk_size)

    def _eval_batch(full_docs: list[dict[str, Any]], proj_docs: list[dict[str, Any]]) -> list[Any]:
        docs_payload: Any = encode_batch(proj_docs) if encode_qb else proj_docs
        res = active_pool.eval_residual_batch(build_request(docs_payload))
        if res.is_indices:
            return [full_docs[idx] for idx in res.matched_indices]
        return res.items

    scanned = 0
    if allow_chunking:
        out: list[Any] = []
        full_chunk: list[dict[str, Any]] = []
        proj_chunk: list[dict[str, Any]] = []
        for doc in docs_iter:
            scanned += 1
            enforce_residual_scan_limit(scanned, effective_limit)
            full_chunk.append(doc)
            proj_chunk.append(project_doc_fields(doc, ref_fields) if has_projection else doc)
            if len(full_chunk) >= eff_chunk_size:
                out.extend(_eval_batch(full_chunk, proj_chunk))
                full_chunk.clear()
                proj_chunk.clear()
        if full_chunk:
            out.extend(_eval_batch(full_chunk, proj_chunk))
        return out

    all_full: list[dict[str, Any]] = []
    all_proj: list[dict[str, Any]] = []
    for doc in docs_iter:
        scanned += 1
        enforce_residual_scan_limit(scanned, effective_limit)
        all_full.append(doc)
        all_proj.append(project_doc_fields(doc, ref_fields) if has_projection else doc)
    if not all_full:
        # Still run eval_residual_batch for aggregates/scalars (e.g. SELECT VALUE COUNT(1) FROM c)
        res = active_pool.eval_residual_batch(
            build_request(encode_batch([]) if encode_qb else [])
        )
        return [] if res.is_indices else res.items
    return _eval_batch(all_full, all_proj)

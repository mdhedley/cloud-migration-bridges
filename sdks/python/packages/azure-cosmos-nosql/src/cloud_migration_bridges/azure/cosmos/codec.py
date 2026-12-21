"""Stage 1 <-> Stage 2 Cosmos NoSQL & Azure Table codec (BILINGUAL_NATIVE & STRICT_ENVELOPE)."""

from __future__ import annotations

import base64
import copy
import datetime
import hashlib
import json
from collections.abc import Callable, Iterable, Mapping
from typing import Any
from urllib.parse import quote

from cloud_migration_bridges.core import (
    CompileResult,
    SchemaMode,
    SelectKind,
    WasmKernelError,
    chunked_residual_scan,
    compile_query,
    eval_cosmos_patch,
    max_residual_scan_docs_from_env,
)

from .errors import (
    CosmosBadRequestError,
    CosmosPreconditionFailedError,
    CosmosRequestEntityTooLargeError,
    map_wasm_error_to_cosmos,
)

MAX_COSMOS_ITEM_BYTES = 2 * 1024 * 1024
FIRESTORE_NATIVE_LIMIT_BYTES = 1048576
OVERFLOW_COLLECTION = "_cosmos_overflow"
OVERFLOW_CHUNK_SIZE = 700 * 1024
OVERFLOW_COUNT_FIELD = "_cosmos_overflow_chunks"
OVERFLOW_SIZE_FIELD = "_cosmos_overflow_bytes"
MAX_PATCH_OPS = 10
SYSTEM_FIELDS = frozenset({"_rid", "_self", "_etag", "_ts", "_attachments"})
STRICT_RAW_FIELD = "_cosmos_raw"
STRICT_PK_FIELD = "_cosmos_pk"
STRICT_VER_FIELD = "_cosmos_schema_v"
EXPIRE_AT_FIELD = "_bridge_expire_at"

_SAFE_KEY_BYTES = frozenset(
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-#:.@"
)


def is_plain_safe_key(s: str) -> bool:
    """Match Stage 1 nosqlstore.isPlainSafeKey exactly."""
    raw = s.encode("utf-8")
    if len(raw) == 0 or len(raw) > 256:
        return False
    if s in (".", "..") or (s.startswith("__") and s.endswith("__")):
        return False
    return all(b in _SAFE_KEY_BYTES for b in raw)


def encode_doc_key_component(val: str) -> str:
    """Encode key component matching Stage 1 nosqlstore.EncodeDocKeyComponent."""
    s = str(val)
    if is_plain_safe_key(s):
        return s
    b64 = base64.urlsafe_b64encode(s.encode("utf-8")).decode("ascii").rstrip("=")
    return f"~b64u~{b64}"


def encode_ordered_string_key(val: str) -> str:
    """Encode Table RowKey matching Stage 1 nosqlstore.EncodeOrderedStringKey."""
    s = str(val)
    if is_plain_safe_key(s):
        return s
    return f"~x~{s.encode('utf-8').hex()}"


def cosmos_doc_id(partition_key: Any, item_id: str) -> str:
    pk_str = "__undefined__" if partition_key is None else str(partition_key)
    return f"{encode_doc_key_component(pk_str)}#~#{encode_doc_key_component(item_id)}"


def table_doc_id(partition_key: str, row_key: str) -> str:
    return f"{encode_doc_key_component(partition_key)}#~#{encode_ordered_string_key(row_key)}"


def overflow_chunk_id(container_id: str, doc_id: str, idx: int) -> str:
    return f"{container_id}__{doc_id}__{idx:04d}"


def format_cosmos_etag(ts_ns: int) -> str:
    return f'"{ts_ns:020d}"'


def parse_cosmos_etag(etag: str) -> int:
    clean = str(etag).strip()
    if clean.startswith("W/"):
        clean = clean[2:].strip()
    clean = clean.strip('"')
    if not clean.isdigit():
        raise CosmosPreconditionFailedError(f"Invalid Cosmos ETag: {etag!r}")
    return int(clean)


def format_azure_table_etag(gen: int) -> str:
    return f'"0x{gen & 0xFFFFFFFFFFFFFFFF:016X}"'


def _encode_rid_bytes(raw: bytes | bytearray) -> str:
    # Azure Cosmos ResourceId strings use standard padded Base64 with '/' replaced by '-'.
    return base64.b64encode(bytes(raw)).decode("ascii").replace("/", "-")


def _rid_db_bytes(db: str) -> bytes:
    h = hashlib.sha256(f"db\x00{db}".encode("utf-8")).digest()
    b = bytearray(h[:4])
    b[0] |= 1  # non-zero database id
    b[3] &= 0x7F  # positive int32 in little-endian
    return bytes(b)


def _rid_coll_bytes(db: str, coll: str) -> bytes:
    h = hashlib.sha256(f"coll\x00{db}\x00{coll}".encode("utf-8")).digest()
    b = bytearray(h[:4])
    b[0] |= 0x81  # non-zero with DocumentCollection flag bit (0x80 on byte 4 of 8-byte RID)
    return bytes(b)


def _rid_doc_bytes(db: str, coll: str, doc_id: str) -> bytes:
    h = hashlib.sha256(f"doc\x00{db}\x00{coll}\x00{doc_id}".encode("utf-8")).digest()
    b = bytearray(h[:8])
    b[0] |= 1
    b[7] &= 0x0F  # top nibble 0x0 denotes Document in Cosmos ResourceId
    return bytes(b)


def deterministic_rid(*parts: str) -> str:
    """Compute a Cosmos-compatible ResourceId string matching Stage 1 cosmoscore.DeterministicRID."""
    if len(parts) >= 2 and parts[0] == "db":
        return _encode_rid_bytes(_rid_db_bytes(parts[1]))
    if len(parts) >= 3 and parts[0] == "coll":
        return _encode_rid_bytes(_rid_db_bytes(parts[1]) + _rid_coll_bytes(parts[1], parts[2]))
    if len(parts) >= 4 and parts[0] == "doc":
        return _encode_rid_bytes(
            _rid_db_bytes(parts[1])
            + _rid_coll_bytes(parts[1], parts[2])
            + _rid_doc_bytes(parts[1], parts[2], parts[3])
        )
    h = hashlib.sha256("\x00".join(parts).encode("utf-8")).digest()
    raw = bytearray(h[:16])
    raw[0] |= 1
    raw[3] &= 0x7F
    raw[4] |= 0x81
    raw[8] |= 1
    raw[15] &= 0x0F
    return _encode_rid_bytes(raw)


def strip_system_fields(doc: dict[str, Any]) -> dict[str, Any]:
    return {k: copy.deepcopy(v) for k, v in doc.items() if k not in SYSTEM_FIELDS}


def is_doc_expired(fields: dict[str, Any] | None, *, now: datetime.datetime | None = None) -> bool:
    if not fields:
        return False
    exp = fields.get(EXPIRE_AT_FIELD)
    if exp is None:
        return False
    ref = now or datetime.datetime.now(datetime.timezone.utc)
    if isinstance(exp, datetime.datetime):
        if exp.tzinfo is None:
            exp = exp.replace(tzinfo=datetime.timezone.utc)
        return exp <= ref
    return False


def compute_expire_at(
    doc: dict[str, Any],
    *,
    default_ttl: int = 0,
    now: datetime.datetime | None = None,
) -> datetime.datetime | None:
    if "ttl" in doc and doc["ttl"] is not None:
        ttl_val = doc["ttl"]
        if isinstance(ttl_val, bool) or not isinstance(ttl_val, int):
            raise CosmosBadRequestError("Document 'ttl' field must be an integer")
        if ttl_val == -1:
            return None
        if ttl_val <= 0:
            raise CosmosBadRequestError("Document 'ttl' must be -1 or a positive integer")
        ref = now or datetime.datetime.now(datetime.timezone.utc)
        return ref + datetime.timedelta(seconds=ttl_val)
    if default_ttl > 0:
        ref = now or datetime.datetime.now(datetime.timezone.utc)
        return ref + datetime.timedelta(seconds=default_ttl)
    return None


def encode_cosmos_document_with_overflow(
    doc: dict[str, Any],
    partition_key: Any,
    container_id: str,
    doc_id: str,
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
    *,
    default_ttl: int = 0,
    overflow_mode: str = "AUTO_CHUNK",
    strict_limit: bool = True,
    now: datetime.datetime | None = None,
) -> tuple[dict[str, Any], list[tuple[str, dict[str, Any]]]]:
    item_id = doc.get("id")
    if not isinstance(item_id, str) or not item_id.strip():
        raise CosmosBadRequestError("Document must contain a non-empty string 'id'")

    cleaned = strip_system_fields(doc)
    raw = json.dumps(cleaned, separators=(",", ":"), sort_keys=True).encode("utf-8")
    if strict_limit and len(raw) > MAX_COSMOS_ITEM_BYTES:
        raise CosmosRequestEntityTooLargeError("Request size exceeds 2 MiB Cosmos item limit")

    expire_at = compute_expire_at(cleaned, default_ttl=default_ttl, now=now)
    pk_str = "__undefined__" if partition_key is None else str(partition_key)
    overflow_docs: list[tuple[str, dict[str, Any]]] = []

    if len(raw) > FIRESTORE_NATIVE_LIMIT_BYTES:
        if overflow_mode.upper() == "REJECT_413":
            raise CosmosRequestEntityTooLargeError("Request size exceeds 1 MiB under REJECT_413")
        num_chunks = (len(raw) + OVERFLOW_CHUNK_SIZE - 1) // OVERFLOW_CHUNK_SIZE
        fields: dict[str, Any] = {
            "id": item_id,
            OVERFLOW_COUNT_FIELD: num_chunks,
            OVERFLOW_SIZE_FIELD: len(raw),
            STRICT_PK_FIELD: pk_str,
        }
        if "ttl" in cleaned:
            fields["ttl"] = cleaned["ttl"]
        for i in range(num_chunks):
            start = i * OVERFLOW_CHUNK_SIZE
            end = min(start + OVERFLOW_CHUNK_SIZE, len(raw))
            chunk_fields: dict[str, Any] = {
                "chunk": base64.b64encode(raw[start:end]).decode("ascii"),
            }
            if expire_at is not None:
                chunk_fields[EXPIRE_AT_FIELD] = expire_at
            overflow_docs.append((overflow_chunk_id(container_id, doc_id, i), chunk_fields))
    elif schema_mode == SchemaMode.STRICT_ENVELOPE:
        fields = {
            "id": item_id,
            STRICT_RAW_FIELD: raw.decode("utf-8"),
            STRICT_PK_FIELD: pk_str,
            STRICT_VER_FIELD: 1,
        }
        if "ttl" in cleaned:
            fields["ttl"] = cleaned["ttl"]
    else:
        fields = cleaned

    if expire_at is not None:
        fields[EXPIRE_AT_FIELD] = expire_at
    else:
        fields.pop(EXPIRE_AT_FIELD, None)
    return fields, overflow_docs


def cosmos_item_to_document_fields(
    doc: dict[str, Any],
    partition_key: Any,
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
    *,
    default_ttl: int = 0,
    overflow_mode: str = "AUTO_CHUNK",
    strict_limit: bool = True,
    now: datetime.datetime | None = None,
) -> dict[str, Any]:
    fields, _ = encode_cosmos_document_with_overflow(
        doc,
        partition_key,
        "",
        "",
        schema_mode,
        default_ttl=default_ttl,
        overflow_mode=overflow_mode,
        strict_limit=strict_limit,
        now=now,
    )
    return fields


def reassemble_overflow_fields(
    fields: dict[str, Any],
    container_id: str,
    doc_id: str,
    fetch_chunk: Callable[[str], dict[str, Any] | None],
) -> dict[str, Any]:
    n_chunks = fields.get(OVERFLOW_COUNT_FIELD)
    if not isinstance(n_chunks, int) or isinstance(n_chunks, bool) or n_chunks <= 0:
        return fields
    buf = bytearray()
    for i in range(n_chunks):
        cid = overflow_chunk_id(container_id, doc_id, i)
        cdoc = fetch_chunk(cid)
        if not cdoc or not isinstance(cdoc.get("chunk"), str):
            raise CosmosBadRequestError(f"Missing overflow chunk {cid}")
        buf.extend(base64.b64decode(cdoc["chunk"]))
    base: dict[str, Any] = json.loads(buf.decode("utf-8"))
    return base


def document_fields_to_cosmos_item(
    fields: dict[str, Any],
    *,
    database_id: str,
    container_id: str,
    doc_id: str,
    update_time_ns: int,
    fetch_chunk: Callable[[str], dict[str, Any] | None] | None = None,
) -> dict[str, Any]:
    n_chunks = fields.get(OVERFLOW_COUNT_FIELD)
    if isinstance(n_chunks, int) and not isinstance(n_chunks, bool) and n_chunks > 0:
        if fetch_chunk is None:
            raise CosmosBadRequestError("Overflow document requires chunk fetcher for reassembly")
        base = reassemble_overflow_fields(fields, container_id, doc_id, fetch_chunk)
    elif STRICT_RAW_FIELD in fields and isinstance(fields[STRICT_RAW_FIELD], str):
        base = json.loads(fields[STRICT_RAW_FIELD])
    else:
        base = {k: copy.deepcopy(v) for k, v in fields.items() if k != EXPIRE_AT_FIELD}

    item_id = str(base.get("id") or fields.get("id") or "")
    base["id"] = item_id
    base["_rid"] = deterministic_rid("doc", database_id, container_id, doc_id)
    base["_self"] = f"dbs/{quote(database_id, safe='')}/colls/{quote(container_id, safe='')}/docs/{quote(item_id, safe='')}/"
    base["_etag"] = format_cosmos_etag(update_time_ns)
    base["_ts"] = int(update_time_ns // 1_000_000_000)
    base["_attachments"] = "attachments/"
    return base


def apply_cosmos_patch(
    doc: dict[str, Any],
    operations: list[dict[str, Any]],
    *,
    condition: str | None = None,
) -> dict[str, Any]:
    """Apply Cosmos DB partial update operations via the shared Wasm query kernel."""
    req: dict[str, Any] = {
        "doc": doc,
        "operations": operations,
    }
    if condition is not None:
        req["condition"] = condition
    try:
        return eval_cosmos_patch(req)
    except WasmKernelError as exc:
        raise map_wasm_error_to_cosmos(exc) from exc


def validate_cosmos_sql_parameters(
    parameters: list[dict[str, Any]] | Mapping[str, Any] | None,
) -> list[dict[str, Any]] | Mapping[str, Any]:
    if parameters is None:
        return []
    if isinstance(parameters, Mapping):
        return parameters
    for param in parameters:
        if not isinstance(param, dict) or "name" not in param or "value" not in param:
            raise CosmosBadRequestError(
                "Each SQL parameter must be a dict containing 'name' and 'value'"
            )
    return parameters


def _query_allows_chunking(compile_res: CompileResult, query: str) -> bool:
    if compile_res.select_kind == SelectKind.AGGREGATE:
        return False
    if compile_res.pushdown_plan.query.order_by:
        return False
    if compile_res.pushdown_plan.query.limit > 0:
        return False
    upper = query.upper()
    if any(tok in upper for tok in ("DISTINCT", "OFFSET", "TOP ", "TOP(", "LIMIT ", "GROUP BY")):
        return False
    return True


def compile_cosmos_sql_query(
    query: str,
    *,
    parameters: list[dict[str, Any]] | Mapping[str, Any] | None = None,
    container_id: str = "",
    partition_key: Any = None,
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
    max_scan_docs: int | None = None,
) -> CompileResult:
    valid_params = validate_cosmos_sql_parameters(parameters)
    if max_scan_docs is None:
        resolved_limit, unlimited = max_residual_scan_docs_from_env()
        effective_limit = 0 if unlimited else resolved_limit
    else:
        effective_limit = max_scan_docs
    req: dict[str, Any] = {
        "dialect": "cosmos-sql",
        "query": query,
        "params": valid_params,
        "schemaMode": str(schema_mode),
        "maxScanDocs": effective_limit,
    }
    if container_id:
        req["containerId"] = container_id
    if partition_key is not None:
        req["partitionKey"] = str(partition_key)
        req["hasPartitionKey"] = True
    try:
        return compile_query(req)
    except WasmKernelError as exc:
        raise map_wasm_error_to_cosmos(exc) from exc


def execute_cosmos_sql_stream(
    query: str,
    docs_iter: Iterable[dict[str, Any]],
    parameters: list[dict[str, Any]] | Mapping[str, Any] | None = None,
    *,
    container_id: str = "",
    partition_key: Any = None,
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
    max_scan_docs: int | None = None,
    compile_result: CompileResult | None = None,
) -> list[Any]:
    valid_params = validate_cosmos_sql_parameters(parameters)
    if max_scan_docs is None:
        resolved_limit, unlimited = max_residual_scan_docs_from_env()
        effective_limit = 0 if unlimited else resolved_limit
    else:
        effective_limit = max_scan_docs
    compiled = compile_result or compile_cosmos_sql_query(
        query,
        parameters=valid_params,
        container_id=container_id,
        partition_key=partition_key,
        schema_mode=schema_mode,
        max_scan_docs=effective_limit,
    )
    allow_chunk = _query_allows_chunking(compiled, query)
    try:
        return chunked_residual_scan(
            docs_iter,
            compile_result=compiled,
            build_request=lambda qb: {
                "dialect": "cosmos-sql",
                "query": query,
                "params": valid_params,
                "schemaMode": str(schema_mode),
                "docs": qb,
            },
            max_scan_docs=effective_limit,
            allow_chunking=allow_chunk,
        )
    except WasmKernelError as exc:
        raise map_wasm_error_to_cosmos(exc) from exc


def execute_cosmos_sql(
    query: str,
    docs: list[dict[str, Any]],
    parameters: list[dict[str, Any]] | None = None,
    *,
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
    max_scan_docs: int | None = None,
) -> list[Any]:
    """Evaluate a Cosmos SQL query via the shared Wasm query kernel."""
    return execute_cosmos_sql_stream(
        query,
        docs,
        parameters,
        schema_mode=schema_mode,
        max_scan_docs=max_scan_docs,
    )

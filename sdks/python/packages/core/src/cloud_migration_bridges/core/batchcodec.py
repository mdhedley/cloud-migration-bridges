"""Compact binary batchcodec encoder/decoder matching bridges/pkg/querycore/batchcodec."""

from __future__ import annotations

import datetime
import json
import math
import struct
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from enum import IntEnum
from typing import Any

MAX_NESTING_DEPTH = 128
WIRE_VERSION = 0x01

MAGIC_BATCH = b"QB"
MAGIC_MATCHED_INDICES = b"QI"
MAGIC_COMPILE_RESULT = b"QC"

STATUS_OK = 0x00
STATUS_ERR = 0x01

KIND_NULL = 0x00
KIND_BOOL = 0x01
KIND_INT64 = 0x02
KIND_UINT64 = 0x03
KIND_FLOAT64 = 0x04
KIND_STRING = 0x05
KIND_BYTES = 0x06
KIND_RAW_JSON = 0x07
KIND_ARRAY = 0x08
KIND_OBJECT = 0x09

_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1
_UINT64_MAX = (1 << 64) - 1

_PACK_I64 = struct.Struct("<q")
_PACK_U64 = struct.Struct("<Q")
_PACK_F64 = struct.Struct("<d")
_PACK_U32 = struct.Struct("<I")
_PACK_I32 = struct.Struct("<i")
_PACK_ERR_HDR = struct.Struct("<iiB")


class BatchCodecError(ValueError):
    """Raised on corrupt, truncated, or unsupported batchcodec binary payloads."""


class SelectKind(IntEnum):
    """Classification of query projection shape matching coretypes.SelectKind."""

    FULL_DOC = 0
    PROJECTED = 1
    SCALAR = 2
    AGGREGATE = 3
    VALUE = 4

    @property
    def supports_matched_indices(self) -> bool:
        return self == SelectKind.FULL_DOC


@dataclass(frozen=True, slots=True)
class RawJSON:
    """Wrapper passing raw UTF-8 JSON bytes through batchcodec without host re-parsing."""

    data: bytes

    @classmethod
    def from_str(cls, text: str) -> RawJSON:
        return cls(text.encode("utf-8"))


@dataclass(frozen=True, slots=True)
class KeyRange:
    collection: str = ""
    prefix_id: str = ""
    start_at: str = ""
    after_id: str = ""
    start_after: str = ""
    end_at: str = ""
    end_before: str = ""
    limit: int = 0
    descending: bool = False


@dataclass(frozen=True, slots=True)
class FieldFilter:
    path: str
    op: str
    value: Any


@dataclass(frozen=True, slots=True)
class SortClause:
    path: str
    descending: bool = False


@dataclass(frozen=True, slots=True)
class StructuredQuery:
    collection: str = ""
    key_range: KeyRange = field(default_factory=KeyRange)
    filters: list[FieldFilter] = field(default_factory=list)
    order_by: list[SortClause] = field(default_factory=list)
    limit: int = 0
    max_scan_docs: int = 0


@dataclass(frozen=True, slots=True)
class PushdownPlan:
    query: StructuredQuery = field(default_factory=StructuredQuery)
    has_residual: bool = False
    can_push_limit: bool = False
    fallback_reason: str = ""
    supplemental_x_range: KeyRange | None = None


@dataclass(frozen=True, slots=True)
class QueryError:
    http_status: int
    sub_status: int
    has_sub_status: bool
    origin_strict: bool
    code: str
    kind: str
    message: str


@dataclass(frozen=True, slots=True)
class CompileResult:
    pushdown_plan: PushdownPlan
    has_residual: bool
    referenced_fields: list[str]
    select_kind: SelectKind
    ast_key: str
    diagnostics: list[str]
    error: QueryError | None = None


class WasmKernelError(Exception):
    """Structured error decoded from a StatusErr (0x01) Wasm ABI response."""

    def __init__(
        self,
        *,
        http_status: int,
        code: str,
        sub_status: int = 0,
        has_sub_status: bool = False,
        error_origin: str = "",
        kind: str = "",
        message: str = "",
    ) -> None:
        super().__init__(message or code)
        self.http_status = http_status
        self.code = code
        self.sub_status = sub_status
        self.has_sub_status = has_sub_status
        self.error_origin = error_origin
        self.kind = kind
        self.message = message or code


def append_uvarint(dst: bytearray, value: int) -> None:
    if value < 0:
        raise BatchCodecError(f"uvarint cannot encode negative value {value}")
    while value >= 0x80:
        dst.append((value & 0x7F) | 0x80)
        value >>= 7
    dst.append(value)


def read_uvarint(src: bytes | bytearray | memoryview, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    end = len(src)
    while pos < end:
        b = src[pos]
        pos += 1
        if shift >= 63 and b > 1:
            raise BatchCodecError("uvarint overflow")
        result |= (b & 0x7F) << shift
        if (b & 0x80) == 0:
            return result, pos
        shift += 7
    raise BatchCodecError("truncated uvarint")


def _read_uvarint_len(src: bytes | bytearray | memoryview, pos: int) -> tuple[int, int]:
    length, pos = read_uvarint(src, pos)
    if length > len(src) - pos:
        raise BatchCodecError("length exceeds remaining payload")
    return length, pos


def _append_str(dst: bytearray, s: str) -> None:
    raw = s.encode("utf-8")
    append_uvarint(dst, len(raw))
    dst.extend(raw)


def _read_str(src: bytes | bytearray | memoryview, pos: int) -> tuple[str, int]:
    n, pos = _read_uvarint_len(src, pos)
    s = bytes(src[pos : pos + n]).decode("utf-8")
    return s, pos + n


def _append_value(dst: bytearray, val: Any, depth: int) -> None:
    if depth > MAX_NESTING_DEPTH:
        raise BatchCodecError("maximum nesting depth exceeded")

    if val is None:
        dst.append(KIND_NULL)
        return
    if isinstance(val, bool):
        dst.append(KIND_BOOL)
        dst.append(1 if val else 0)
        return
    if isinstance(val, int):
        if _INT64_MIN <= val <= _INT64_MAX:
            dst.append(KIND_INT64)
            dst.extend(_PACK_I64.pack(val))
            return
        if 0 <= val <= _UINT64_MAX:
            dst.append(KIND_UINT64)
            dst.extend(_PACK_U64.pack(val))
            return
        try:
            fval = float(val)
        except OverflowError:
            fval = math.inf if val > 0 else -math.inf
        dst.append(KIND_FLOAT64)
        dst.extend(_PACK_F64.pack(fval))
        return
    if isinstance(val, float):
        dst.append(KIND_FLOAT64)
        dst.extend(_PACK_F64.pack(val))
        return
    if isinstance(val, Decimal):
        try:
            fval = float(val)
        except OverflowError:
            fval = math.inf if val > 0 else -math.inf
        dst.append(KIND_FLOAT64)
        dst.extend(_PACK_F64.pack(fval))
        return
    if isinstance(val, str):
        raw = val.encode("utf-8")
        dst.append(KIND_STRING)
        append_uvarint(dst, len(raw))
        dst.extend(raw)
        return
    if isinstance(val, RawJSON):
        dst.append(KIND_RAW_JSON)
        append_uvarint(dst, len(val.data))
        dst.extend(val.data)
        return
    if isinstance(val, (bytes, bytearray, memoryview)):
        raw_b = bytes(val)
        dst.append(KIND_BYTES)
        append_uvarint(dst, len(raw_b))
        dst.extend(raw_b)
        return
    if isinstance(val, (datetime.datetime, datetime.date)):
        raw_dt = val.isoformat().encode("utf-8")
        dst.append(KIND_STRING)
        append_uvarint(dst, len(raw_dt))
        dst.extend(raw_dt)
        return
    if isinstance(val, (list, tuple)):
        dst.append(KIND_ARRAY)
        append_uvarint(dst, len(val))
        next_depth = depth + 1
        for item in val:
            _append_value(dst, item, next_depth)
        return
    if isinstance(val, Mapping):
        dst.append(KIND_OBJECT)
        append_uvarint(dst, len(val))
        next_depth = depth + 1
        for k, v in val.items():
            key_str = k if isinstance(k, str) else str(k)
            _append_str(dst, key_str)
            _append_value(dst, v, next_depth)
        return

    raise BatchCodecError(f"unsupported value type for batchcodec: {type(val).__name__}")


def encode_value(val: Any) -> bytes:
    """Encode a Python value into batchcodec binary TLV bytes."""
    buf = bytearray()
    _append_value(buf, val, 0)
    return bytes(buf)


def _read_value(
    src: bytes | bytearray | memoryview,
    pos: int,
    depth: int,
    *,
    unwrap_raw_json: bool,
) -> tuple[Any, int]:
    if depth > MAX_NESTING_DEPTH:
        raise BatchCodecError("maximum nesting depth exceeded")
    if pos >= len(src):
        raise BatchCodecError("unexpected EOF reading Value tag")

    tag = src[pos]
    pos += 1

    if tag == KIND_NULL:
        return None, pos
    if tag == KIND_BOOL:
        if pos >= len(src):
            raise BatchCodecError("truncated KindBool")
        return (src[pos] != 0), pos + 1
    if tag == KIND_INT64:
        if len(src) - pos < 8:
            raise BatchCodecError("truncated KindInt64")
        return _PACK_I64.unpack_from(src, pos)[0], pos + 8
    if tag == KIND_UINT64:
        if len(src) - pos < 8:
            raise BatchCodecError("truncated KindUint64")
        return _PACK_U64.unpack_from(src, pos)[0], pos + 8
    if tag == KIND_FLOAT64:
        if len(src) - pos < 8:
            raise BatchCodecError("truncated KindFloat64")
        return _PACK_F64.unpack_from(src, pos)[0], pos + 8
    if tag == KIND_STRING:
        return _read_str(src, pos)
    if tag == KIND_BYTES:
        n, pos = _read_uvarint_len(src, pos)
        return bytes(src[pos : pos + n]), pos + n
    if tag == KIND_RAW_JSON:
        n, pos = _read_uvarint_len(src, pos)
        raw_bytes = bytes(src[pos : pos + n])
        if unwrap_raw_json:
            return json.loads(raw_bytes.decode("utf-8")), pos + n
        return RawJSON(raw_bytes), pos + n
    if tag == KIND_ARRAY:
        cnt, pos = read_uvarint(src, pos)
        if cnt > len(src) - pos:
            raise BatchCodecError("array count exceeds remaining bytes")
        next_depth = depth + 1
        arr: list[Any] = []
        for _ in range(cnt):
            elem, pos = _read_value(src, pos, next_depth, unwrap_raw_json=unwrap_raw_json)
            arr.append(elem)
        return arr, pos
    if tag == KIND_OBJECT:
        cnt, pos = read_uvarint(src, pos)
        if cnt * 2 > len(src) - pos:
            raise BatchCodecError("object field count exceeds remaining bytes")
        next_depth = depth + 1
        obj: dict[str, Any] = {}
        for _ in range(cnt):
            k, pos = _read_str(src, pos)
            v, pos = _read_value(src, pos, next_depth, unwrap_raw_json=unwrap_raw_json)
            obj[k] = v
        return obj, pos

    raise BatchCodecError(f"invalid Value tag 0x{tag:02x}")


def decode_value(src: bytes | bytearray | memoryview, *, unwrap_raw_json: bool = True) -> Any:
    """Decode a single batchcodec binary Value and verify all bytes are consumed."""
    val, pos = _read_value(src, 0, 0, unwrap_raw_json=unwrap_raw_json)
    if pos != len(src):
        raise BatchCodecError(f"{len(src) - pos} trailing bytes in Value")
    return val


def encode_batch(docs: Sequence[Any]) -> bytes:
    """Encode a sequence of Values into a QB batch frame."""
    buf = bytearray(MAGIC_BATCH)
    buf.append(WIRE_VERSION)
    buf.append(0x00)
    append_uvarint(buf, len(docs))
    for doc in docs:
        _append_value(buf, doc, 0)
    return bytes(buf)


def decode_batch(src: bytes | bytearray | memoryview, *, unwrap_raw_json: bool = True) -> list[Any]:
    """Decode a QB batch frame."""
    if len(src) < 5 or bytes(src[:2]) != MAGIC_BATCH or src[2] != WIRE_VERSION:
        raise BatchCodecError("corrupt or unsupported QB batch frame header")
    cnt, pos = read_uvarint(src, 4)
    if cnt > len(src) - pos:
        raise BatchCodecError("batch count exceeds remaining bytes")
    out: list[Any] = []
    for _ in range(cnt):
        item, pos = _read_value(src, pos, 0, unwrap_raw_json=unwrap_raw_json)
        out.append(item)
    if pos != len(src):
        raise BatchCodecError(f"{len(src) - pos} trailing bytes in QB batch")
    return out


def encode_matched_indices(indices: Sequence[int]) -> bytes:
    """Encode 0-based int32 matched document indices into a QI frame."""
    n = len(indices)
    buf = bytearray(8 + 4 * n)
    buf[0:2] = MAGIC_MATCHED_INDICES
    buf[2] = WIRE_VERSION
    buf[3] = 0x00
    _PACK_U32.pack_into(buf, 4, n)
    if n > 0:
        struct.pack_into(f"<{n}i", buf, 8, *indices)
    return bytes(buf)


def decode_matched_indices(src: bytes | bytearray | memoryview) -> list[int]:
    """Decode a QI matched-indices frame."""
    if len(src) < 8 or bytes(src[:2]) != MAGIC_MATCHED_INDICES or src[2] != WIRE_VERSION:
        raise BatchCodecError("corrupt or unsupported QI frame header")
    cnt = _PACK_U32.unpack_from(src, 4)[0]
    expected = 8 + cnt * 4
    if expected != len(src):
        raise BatchCodecError(f"QI length mismatch: expected {expected}, got {len(src)}")
    if cnt == 0:
        return []
    return list(struct.unpack_from(f"<{cnt}i", src, 8))


def _read_key_range(src: bytes | bytearray | memoryview, pos: int) -> tuple[KeyRange, int]:
    collection, pos = _read_str(src, pos)
    prefix_id, pos = _read_str(src, pos)
    start_at, pos = _read_str(src, pos)
    after_id, pos = _read_str(src, pos)
    start_after, pos = _read_str(src, pos)
    end_at, pos = _read_str(src, pos)
    end_before, pos = _read_str(src, pos)
    if len(src) - pos < 9:
        raise BatchCodecError("truncated KeyRange")
    limit = _PACK_I64.unpack_from(src, pos)[0]
    descending = src[pos + 8] != 0
    pos += 9
    return (
        KeyRange(
            collection=collection,
            prefix_id=prefix_id,
            start_at=start_at,
            after_id=after_id,
            start_after=start_after,
            end_at=end_at,
            end_before=end_before,
            limit=limit,
            descending=descending,
        ),
        pos,
    )


def _read_structured_query(
    src: bytes | bytearray | memoryview, pos: int
) -> tuple[StructuredQuery, int]:
    collection, pos = _read_str(src, pos)
    key_range, pos = _read_key_range(src, pos)
    filter_cnt, pos = read_uvarint(src, pos)
    if filter_cnt * 3 > len(src) - pos:
        raise BatchCodecError("filter count exceeds remaining bytes")
    filters: list[FieldFilter] = []
    for _ in range(filter_cnt):
        path, pos = _read_str(src, pos)
        op, pos = _read_str(src, pos)
        val, pos = _read_value(src, pos, 0, unwrap_raw_json=True)
        filters.append(FieldFilter(path=path, op=op, value=val))
    sort_cnt, pos = read_uvarint(src, pos)
    if sort_cnt * 2 > len(src) - pos:
        raise BatchCodecError("sort count exceeds remaining bytes")
    order_by: list[SortClause] = []
    for _ in range(sort_cnt):
        path, pos = _read_str(src, pos)
        if pos >= len(src):
            raise BatchCodecError("truncated SortClause")
        desc = src[pos] != 0
        pos += 1
        order_by.append(SortClause(path=path, descending=desc))
    if len(src) - pos < 16:
        raise BatchCodecError("truncated StructuredQuery limits")
    limit = _PACK_I64.unpack_from(src, pos)[0]
    max_scan_docs = _PACK_I64.unpack_from(src, pos + 8)[0]
    pos += 16
    return (
        StructuredQuery(
            collection=collection,
            key_range=key_range,
            filters=filters,
            order_by=order_by,
            limit=limit,
            max_scan_docs=max_scan_docs,
        ),
        pos,
    )


def decode_compile_result(src: bytes | bytearray | memoryview) -> CompileResult:
    """Decode a QC CompileResult frame."""
    if len(src) < 7 or bytes(src[:2]) != MAGIC_COMPILE_RESULT or src[2] != WIRE_VERSION:
        raise BatchCodecError("corrupt or unsupported QC frame header")
    flags = src[4]
    has_residual = (flags & (1 << 0)) != 0
    plan_has_residual = (flags & (1 << 1)) != 0
    can_push_limit = (flags & (1 << 2)) != 0
    has_sup_range = (flags & (1 << 3)) != 0
    has_err = (flags & (1 << 4)) != 0
    select_kind = SelectKind(src[5])

    pos = 6
    ast_key, pos = _read_str(src, pos)

    ref_cnt, pos = read_uvarint(src, pos)
    if ref_cnt > len(src) - pos:
        raise BatchCodecError("referencedFields count exceeds remaining bytes")
    ref_fields: list[str] = []
    for _ in range(ref_cnt):
        rf, pos = _read_str(src, pos)
        ref_fields.append(rf)

    diag_cnt, pos = read_uvarint(src, pos)
    if diag_cnt > len(src) - pos:
        raise BatchCodecError("diagnostics count exceeds remaining bytes")
    diagnostics: list[str] = []
    for _ in range(diag_cnt):
        d, pos = _read_str(src, pos)
        diagnostics.append(d)

    fallback_reason, pos = _read_str(src, pos)
    structured_query, pos = _read_structured_query(src, pos)

    sup_range: KeyRange | None = None
    if has_sup_range:
        sup_range, pos = _read_key_range(src, pos)

    err_obj: QueryError | None = None
    if has_err:
        if len(src) - pos < 9:
            raise BatchCodecError("truncated QueryError in CompileResult")
        http_status, sub_status, err_flags = _PACK_ERR_HDR.unpack_from(src, pos)
        pos += 9
        code, pos = _read_str(src, pos)
        kind, pos = _read_str(src, pos)
        message, pos = _read_str(src, pos)
        err_obj = QueryError(
            http_status=http_status,
            sub_status=sub_status,
            has_sub_status=(err_flags & (1 << 0)) != 0,
            origin_strict=(err_flags & (1 << 1)) != 0,
            code=code,
            kind=kind,
            message=message,
        )

    if pos != len(src):
        raise BatchCodecError(f"{len(src) - pos} trailing bytes in CompileResult")

    return CompileResult(
        pushdown_plan=PushdownPlan(
            query=structured_query,
            has_residual=plan_has_residual,
            can_push_limit=can_push_limit,
            fallback_reason=fallback_reason,
            supplemental_x_range=sup_range,
        ),
        has_residual=has_residual,
        referenced_fields=ref_fields,
        select_kind=select_kind,
        ast_key=ast_key,
        diagnostics=diagnostics,
        error=err_obj,
    )


def decode_error_envelope(payload: bytes | bytearray | memoryview) -> WasmKernelError:
    """Decode the 7-field error object following StatusErr (0x01)."""
    if len(payload) == 0:
        return WasmKernelError(
            http_status=500,
            code="InternalError",
            kind="internal",
            message="Wasm kernel returned empty error envelope",
        )
    obj = decode_value(payload, unwrap_raw_json=True)
    if not isinstance(obj, Mapping):
        return WasmKernelError(
            http_status=500,
            code="InternalError",
            kind="internal",
            message=f"Unexpected error envelope type: {type(obj).__name__}",
        )
    return WasmKernelError(
        http_status=int(obj.get("httpStatus", 500)),
        code=str(obj.get("code", "InternalError")),
        sub_status=int(obj.get("subStatus", 0)),
        has_sub_status=bool(obj.get("hasSubStatus", False)),
        error_origin=str(obj.get("errorOrigin", "")),
        kind=str(obj.get("kind", "")),
        message=str(obj.get("message", "")),
    )

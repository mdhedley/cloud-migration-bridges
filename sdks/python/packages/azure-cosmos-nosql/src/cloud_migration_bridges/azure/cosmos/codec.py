"""Stage 1 <-> Stage 2 Cosmos NoSQL & Azure Table codec (BILINGUAL_NATIVE & STRICT_ENVELOPE)."""

from __future__ import annotations

import base64
import copy
import datetime
import hashlib
import json
import math
import re
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

from cloud_migration_bridges.core import SchemaMode

from .errors import (
    CosmosBadRequestError,
    CosmosPreconditionFailedError,
    CosmosRequestEntityTooLargeError,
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


def deterministic_rid(*parts: str) -> str:
    h = hashlib.sha256("\x00".join(parts).encode("utf-8")).digest()
    return base64.urlsafe_b64encode(h[:9]).decode("ascii").rstrip("=")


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
    if not operations:
        raise CosmosBadRequestError("Patch requires at least 1 operation")
    if len(operations) > MAX_PATCH_OPS:
        raise CosmosBadRequestError(f"Patch exceeds maximum of {MAX_PATCH_OPS} operations")
    if condition and not _eval_condition(condition, doc):
        raise CosmosPreconditionFailedError("Patch condition evaluated to false")

    cur = copy.deepcopy(doc)
    for op_spec in operations:
        kind = str(op_spec.get("op", "")).lower()
        path = str(op_spec.get("path", ""))
        if not path.startswith("/") or path == "/":
            raise CosmosBadRequestError(f"Invalid patch path {path!r}")
        segs = [s.replace("~1", "/").replace("~0", "~") for s in path[1:].split("/")]

        if kind == "add":
            val = copy.deepcopy(op_spec.get("value"))
            if len(segs) >= 2 and segs[-1] == "-":
                parent, field = _resolve_parent(cur, segs[:-1])
                arr = parent.get(field)
                if arr is None:
                    parent[field] = [val]
                elif isinstance(arr, list):
                    arr.append(val)
                else:
                    raise CosmosBadRequestError(f"Target {field!r} is not an array")
            else:
                parent, leaf = _resolve_parent(cur, segs)
                if isinstance(parent, list):
                    parent.insert(int(leaf), val)
                else:
                    parent[leaf] = val
        elif kind == "set":
            parent, leaf = _resolve_parent(cur, segs)
            val = copy.deepcopy(op_spec.get("value"))
            if isinstance(parent, list):
                parent[int(leaf)] = val
            else:
                parent[leaf] = val
        elif kind == "replace":
            parent, leaf = _resolve_parent(cur, segs)
            if isinstance(parent, dict) and leaf not in parent:
                raise CosmosBadRequestError(f"Path {path!r} does not exist for replace")
            val = copy.deepcopy(op_spec.get("value"))
            if isinstance(parent, list):
                parent[int(leaf)] = val
            else:
                parent[leaf] = val
        elif kind == "remove":
            parent, leaf = _resolve_parent(cur, segs)
            if isinstance(parent, list):
                parent.pop(int(leaf))
            else:
                if leaf not in parent:
                    raise CosmosBadRequestError(f"Path {path!r} does not exist for remove")
                del parent[leaf]
        elif kind == "incr":
            delta = op_spec.get("value")
            if isinstance(delta, bool) or not isinstance(delta, (int, float)):
                raise CosmosBadRequestError("Patch incr value must be numeric")
            parent, leaf = _resolve_parent(cur, segs)
            existing = parent.get(leaf, 0)
            if isinstance(existing, bool) or not isinstance(existing, (int, float)):
                raise CosmosBadRequestError(f"Field {leaf!r} is not numeric")
            parent[leaf] = existing + delta
        elif kind == "move":
            from_path = str(op_spec.get("from", ""))
            if not from_path.startswith("/") or from_path == "/":
                raise CosmosBadRequestError(f"Invalid patch from path {from_path!r}")
            f_segs = [s.replace("~1", "/").replace("~0", "~") for s in from_path[1:].split("/")]
            f_parent, f_leaf = _resolve_parent(cur, f_segs)
            if isinstance(f_parent, list):
                val = f_parent.pop(int(f_leaf))
            else:
                if f_leaf not in f_parent:
                    raise CosmosBadRequestError(f"Source path {from_path!r} not found")
                val = f_parent.pop(f_leaf)
            if len(segs) >= 2 and segs[-1] == "-":
                t_parent, t_field = _resolve_parent(cur, segs[:-1])
                arr = t_parent.get(t_field)
                if arr is None:
                    t_parent[t_field] = [val]
                elif isinstance(arr, list):
                    arr.append(val)
                else:
                    raise CosmosBadRequestError(f"Target {t_field!r} is not an array")
            else:
                t_parent, t_leaf = _resolve_parent(cur, segs)
                if isinstance(t_parent, list):
                    t_parent.insert(int(t_leaf), val)
                else:
                    t_parent[t_leaf] = val
        else:
            raise CosmosBadRequestError(f"Unsupported patch op {kind!r}")
    return cur


def _resolve_parent(root: dict[str, Any], segs: list[str]) -> tuple[Any, str]:
    cur: Any = root
    for seg in segs[:-1]:
        if isinstance(cur, dict):
            if seg not in cur:
                raise CosmosBadRequestError(f"Path segment {seg!r} does not exist")
            cur = cur[seg]
        elif isinstance(cur, list):
            cur = cur[int(seg)]
        else:
            raise CosmosBadRequestError(f"Cannot traverse segment {seg!r}")
    return cur, segs[-1]


# --- Cosmos SQL Recursive-Descent Parser & Evaluator ---


class _Undefined:
    pass


_UNDEF = _Undefined()


def _is_truthy(v: Any) -> bool:
    if v is _UNDEF or v is None:
        return False
    if isinstance(v, bool):
        return v
    if isinstance(v, (int, float)):
        return v != 0
    if isinstance(v, str):
        return v != ""
    return True


def _sql_values_equal(a: Any, b: Any) -> bool:
    if a is _UNDEF or b is _UNDEF:
        return False
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if (isinstance(a, float) and math.isnan(a)) or (isinstance(b, float) and math.isnan(b)):
            return False
        return a == b
    return a == b


def _compare_sql_values(a: Any, b: Any) -> int | None:
    if a is _UNDEF or b is _UNDEF or a is None or b is None:
        return None
    if isinstance(a, bool) or isinstance(b, bool):
        return None
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if (isinstance(a, float) and math.isnan(a)) or (isinstance(b, float) and math.isnan(b)):
            return None
        return -1 if a < b else (1 if a > b else 0)
    if isinstance(a, str) and isinstance(b, str):
        return -1 if a < b else (1 if a > b else 0)
    return None


def _tokenize_sql(sql: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    i = 0
    n = len(sql)
    while i < n:
        c = sql[i]
        if c.isspace():
            i += 1
            continue
        if c == "-" and i + 1 < n and sql[i + 1] == "-":
            while i < n and sql[i] != "\n":
                i += 1
            continue
        two = sql[i : i + 2]
        if two in ("!=", "<>", "<=", ">=", "||", "??"):
            tokens.append(("OP", two))
            i += 2
            continue
        if c in "()[],.*+-/%=":
            tokens.append((c if c in "()[],.*" else "OP", c))
            i += 1
            continue
        if c in ("<", ">"):
            tokens.append(("OP", c))
            i += 1
            continue
        if c in ("'", '"'):
            quote_ch = c
            i += 1
            buf: list[str] = []
            closed = False
            while i < n:
                ch = sql[i]
                if ch == "\\" and i + 1 < n:
                    nxt = sql[i + 1]
                    if nxt == "n":
                        buf.append("\n")
                    elif nxt == "t":
                        buf.append("\t")
                    elif nxt == "r":
                        buf.append("\r")
                    else:
                        buf.append(nxt)
                    i += 2
                    continue
                if ch == quote_ch:
                    i += 1
                    closed = True
                    break
                buf.append(ch)
                i += 1
            if not closed:
                raise CosmosBadRequestError("Unterminated string literal in SQL query")
            tokens.append(("STR", "".join(buf)))
            continue
        if c == "@":
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] in "_$"):
                i += 1
            if i == start + 1:
                raise CosmosBadRequestError("Invalid parameter token '@'")
            tokens.append(("PARAM", sql[start:i]))
            continue
        if c.isdigit():
            start = i
            while i < n and sql[i].isdigit():
                i += 1
            if i < n and sql[i] == "." and i + 1 < n and sql[i + 1].isdigit():
                i += 1
                while i < n and sql[i].isdigit():
                    i += 1
            if i < n and sql[i] in ("e", "E"):
                i += 1
                if i < n and sql[i] in ("+", "-"):
                    i += 1
                if i >= n or not sql[i].isdigit():
                    raise CosmosBadRequestError("Malformed scientific number in SQL")
                while i < n and sql[i].isdigit():
                    i += 1
            tokens.append(("NUM", sql[start:i]))
            continue
        if c.isalpha() or c in "_$":
            start = i
            i += 1
            while i < n and (sql[i].isalnum() or sql[i] in "_$"):
                i += 1
            tokens.append(("ID", sql[start:i]))
            continue
        raise CosmosBadRequestError(f"Unexpected character {c!r} in SQL query")
    tokens.append(("EOF", ""))
    return tokens


class _SQLParser:
    def __init__(self, tokens: list[tuple[str, str]]) -> None:
        self.tokens = tokens
        self.pos = 0

    def peek(self) -> tuple[str, str]:
        return self.tokens[self.pos]

    def next(self) -> tuple[str, str]:
        t = self.tokens[self.pos]
        if self.pos < len(self.tokens) - 1:
            self.pos += 1
        return t

    def peek_kw(self, kw: str) -> bool:
        k, lit = self.peek()
        return k == "ID" and lit.upper() == kw

    def match_kw(self, kw: str) -> bool:
        if self.peek_kw(kw):
            self.pos += 1
            return True
        return False

    def parse_expr(self) -> Any:
        return self.parse_or()

    def parse_or(self) -> Any:
        left = self.parse_and()
        while self.match_kw("OR"):
            right = self.parse_and()
            left = ("BIN", "OR", left, right)
        return left

    def parse_and(self) -> Any:
        left = self.parse_not()
        while self.match_kw("AND"):
            right = self.parse_not()
            left = ("BIN", "AND", left, right)
        return left

    def parse_not(self) -> Any:
        if self.match_kw("NOT"):
            return ("UNARY", "NOT", self.parse_not())
        return self.parse_cmp()

    def parse_cmp(self) -> Any:
        left = self.parse_add()
        while True:
            if self.peek_kw("NOT") and self.pos + 1 < len(self.tokens):
                nxt_kind, nxt_lit = self.tokens[self.pos + 1]
                if nxt_kind == "ID" and nxt_lit.upper() in ("IN", "BETWEEN", "LIKE"):
                    self.next()
                    if self.match_kw("IN"):
                        left = ("IN", left, self._parse_in_list(), True)
                        continue
                    if self.match_kw("BETWEEN"):
                        lo = self.parse_add()
                        if not self.match_kw("AND"):
                            raise CosmosBadRequestError("Expected AND in BETWEEN")
                        hi = self.parse_add()
                        left = ("BETWEEN", left, lo, hi, True)
                        continue
                    if self.match_kw("LIKE"):
                        left = ("UNARY", "NOT", ("BIN", "LIKE", left, self.parse_add()))
                        continue
            if self.match_kw("IN"):
                left = ("IN", left, self._parse_in_list(), False)
                continue
            if self.match_kw("BETWEEN"):
                lo = self.parse_add()
                if not self.match_kw("AND"):
                    raise CosmosBadRequestError("Expected AND in BETWEEN")
                hi = self.parse_add()
                left = ("BETWEEN", left, lo, hi, False)
                continue
            if self.match_kw("LIKE"):
                left = ("BIN", "LIKE", left, self.parse_add())
                continue
            k, lit = self.peek()
            if k == "OP" and lit in ("=", "!=", "<>", "<", "<=", ">", ">="):
                self.next()
                right = self.parse_add()
                op = "!=" if lit == "<>" else lit
                left = ("BIN", op, left, right)
                continue
            break
        return left

    def _parse_in_list(self) -> list[Any]:
        if self.next()[0] != "(":
            raise CosmosBadRequestError("Expected '(' after IN")
        items: list[Any] = []
        if self.peek()[0] == ")":
            self.next()
            return items
        while True:
            items.append(self.parse_expr())
            if self.peek()[0] == ",":
                self.next()
                continue
            break
        if self.next()[0] != ")":
            raise CosmosBadRequestError("Expected ')' after IN list")
        return items

    def parse_add(self) -> Any:
        left = self.parse_mul()
        while self.peek()[0] == "OP" and self.peek()[1] in ("+", "-", "||", "??"):
            op = self.next()[1]
            left = ("BIN", op, left, self.parse_mul())
        return left

    def parse_mul(self) -> Any:
        left = self.parse_unary()
        while (self.peek()[0] == "*") or (self.peek()[0] == "OP" and self.peek()[1] in ("/", "%")):
            op = self.next()[1]
            left = ("BIN", op, left, self.parse_unary())
        return left

    def parse_unary(self) -> Any:
        if self.peek()[0] == "OP" and self.peek()[1] in ("-", "+"):
            op = self.next()[1]
            return ("UNARY", op, self.parse_unary())
        return self.parse_primary()

    def parse_primary(self) -> Any:
        k, lit = self.peek()
        if k == "(":
            self.next()
            e = self.parse_expr()
            if self.next()[0] != ")":
                raise CosmosBadRequestError("Expected ')' in SQL expression")
            expr: Any = e
        elif k == "STR":
            self.next()
            expr = ("LIT", lit)
        elif k == "NUM":
            self.next()
            try:
                if "." in lit or "e" in lit.lower():
                    val: int | float = float(lit)
                    if not math.isfinite(val):
                        raise CosmosBadRequestError(f"Numeric literal out of range: {lit!r}")
                else:
                    val = int(lit)
                    try:
                        fval = float(val)
                    except OverflowError as exc:
                        raise CosmosBadRequestError(f"Numeric literal out of range: {lit!r}") from exc
                    if not math.isfinite(fval):
                        raise CosmosBadRequestError(f"Numeric literal out of range: {lit!r}")
            except ValueError as exc:
                raise CosmosBadRequestError(f"Invalid numeric literal {lit!r}") from exc
            expr = ("LIT", val)
        elif k == "PARAM":
            self.next()
            expr = ("PARAM", lit)
        elif k == "ID":
            self.next()
            up = lit.upper()
            if up == "TRUE":
                expr = ("LIT", True)
            elif up == "FALSE":
                expr = ("LIT", False)
            elif up == "NULL":
                expr = ("LIT", None)
            elif self.peek()[0] == "(":
                self.next()
                args: list[Any] = []
                if self.peek()[0] != ")":
                    while True:
                        args.append(self.parse_expr())
                        if self.peek()[0] == ",":
                            self.next()
                            continue
                        break
                if self.next()[0] != ")":
                    raise CosmosBadRequestError(f"Expected ')' after {lit}(...)")
                expr = ("CALL", up, args)
            else:
                expr = ("IDENT", lit)
        else:
            raise CosmosBadRequestError(f"Unexpected token {lit!r} in SQL expression")

        while True:
            if self.peek()[0] == ".":
                self.next()
                fk, flit = self.next()
                if fk != "ID":
                    raise CosmosBadRequestError(f"Expected field name after '.', got {flit!r}")
                if flit.upper() in _COSMOS_RESERVED_KEYWORDS:
                    raise CosmosBadRequestError(
                        f"Reserved keyword {flit!r} after '.' must be bracket-quoted"
                    )
                expr = ("MEMBER", expr, flit)
            elif self.peek()[0] == "[":
                self.next()
                idx_expr = self.parse_expr()
                if self.next()[0] != "]":
                    raise CosmosBadRequestError("Expected ']'")
                expr = ("INDEX", expr, idx_expr)
            else:
                break
        return expr


_COSMOS_RESERVED_KEYWORDS = frozenset({
    "AND",
    "AS",
    "ASC",
    "BETWEEN",
    "BY",
    "DESC",
    "DISTINCT",
    "EXISTS",
    "FALSE",
    "FROM",
    "GROUP",
    "IN",
    "JOIN",
    "LIKE",
    "LIMIT",
    "NOT",
    "NULL",
    "OFFSET",
    "OR",
    "ORDER",
    "SELECT",
    "TOP",
    "TRUE",
    "UDF",
    "UNDEFINED",
    "VALUE",
    "WHERE",
})


_SUPPORTED_SQL_FUNCS = frozenset({
    "IS_DEFINED",
    "IS_NULL",
    "IS_BOOL",
    "IS_NUMBER",
    "IS_STRING",
    "IS_ARRAY",
    "IS_OBJECT",
    "ARRAY_CONTAINS",
    "ARRAY_LENGTH",
    "STARTSWITH",
    "ENDSWITH",
    "CONTAINS",
    "STRINGEQUALS",
    "LOWER",
    "UPPER",
    "TRIM",
    "LENGTH",
})


def _validate_ast(node: Any) -> None:
    tag = node[0]
    if tag == "CALL":
        fn = node[1]
        if fn not in _SUPPORTED_SQL_FUNCS:
            raise CosmosBadRequestError(f"Unsupported Cosmos SQL function {fn}")
        for arg in node[2]:
            _validate_ast(arg)
    elif tag in ("BIN", "INDEX", "MEMBER"):
        if tag == "BIN":
            _validate_ast(node[2])
            _validate_ast(node[3])
        elif tag == "INDEX":
            _validate_ast(node[1])
            _validate_ast(node[2])
        else:
            _validate_ast(node[1])
    elif tag == "UNARY":
        _validate_ast(node[2])
    elif tag == "IN":
        _validate_ast(node[1])
        for el in node[2]:
            _validate_ast(el)
    elif tag == "BETWEEN":
        _validate_ast(node[1])
        _validate_ast(node[2])
        _validate_ast(node[3])


def _eval_ast(node: Any, env: dict[str, Any], params: dict[str, Any]) -> Any:
    tag = node[0]
    if tag == "LIT":
        return node[1]
    if tag == "PARAM":
        return params.get(node[1], _UNDEF)
    if tag == "IDENT":
        return env.get(node[1], _UNDEF)
    if tag == "MEMBER":
        obj = _eval_ast(node[1], env, params)
        if isinstance(obj, dict) and node[2] in obj:
            return obj[node[2]]
        return _UNDEF
    if tag == "INDEX":
        obj = _eval_ast(node[1], env, params)
        idx = _eval_ast(node[2], env, params)
        if isinstance(obj, dict) and isinstance(idx, str):
            return obj.get(idx, _UNDEF)
        if isinstance(obj, list) and isinstance(idx, int) and not isinstance(idx, bool):
            if 0 <= idx < len(obj):
                return obj[idx]
        return _UNDEF
    if tag == "UNARY":
        op = node[1]
        v = _eval_ast(node[2], env, params)
        if op == "NOT":
            if v is _UNDEF:
                return _UNDEF
            return not _is_truthy(v)
        if op == "-":
            return -v if isinstance(v, (int, float)) and not isinstance(v, bool) else _UNDEF
        if op == "+":
            return v
    if tag == "BIN":
        op, left_n, right_n = node[1], node[2], node[3]
        if op == "AND":
            if not _is_truthy(_eval_ast(left_n, env, params)):
                return False
            return _is_truthy(_eval_ast(right_n, env, params))
        if op == "OR":
            if _is_truthy(_eval_ast(left_n, env, params)):
                return True
            return _is_truthy(_eval_ast(right_n, env, params))
        if op == "??":
            lv = _eval_ast(left_n, env, params)
            return lv if lv is not _UNDEF else _eval_ast(right_n, env, params)
        lv = _eval_ast(left_n, env, params)
        rv = _eval_ast(right_n, env, params)
        if lv is _UNDEF or rv is _UNDEF:
            return _UNDEF
        if op == "=":
            return _sql_values_equal(lv, rv)
        if op == "!=":
            return not _sql_values_equal(lv, rv)
        if op in ("<", "<=", ">", ">="):
            c = _compare_sql_values(lv, rv)
            if c is None:
                return _UNDEF
            return (
                c < 0 if op == "<" else c <= 0 if op == "<=" else c > 0 if op == ">" else c >= 0
            )
        if op == "||":
            return f"{lv}{rv}"
        if op == "LIKE":
            if not isinstance(lv, str) or not isinstance(rv, str):
                return False
            pat = "^" + "".join(".*" if ch == "%" else "." if ch == "_" else re.escape(ch) for ch in rv) + "$"
            return re.match(pat, lv) is not None
        if op in ("+", "-", "*", "/", "%"):
            if isinstance(lv, bool) or isinstance(rv, bool) or not isinstance(lv, (int, float)) or not isinstance(rv, (int, float)):
                return _UNDEF
            try:
                if op == "+":
                    return lv + rv
                if op == "-":
                    return lv - rv
                if op == "*":
                    return lv * rv
                if rv == 0:
                    return _UNDEF
                return lv / rv if op == "/" else lv % rv
            except OverflowError:
                return _UNDEF
    if tag == "IN":
        lv = _eval_ast(node[1], env, params)
        if lv is _UNDEF:
            return False
        matched = any(_sql_values_equal(lv, _eval_ast(el, env, params)) for el in node[2])
        return (not matched) if node[3] else matched
    if tag == "BETWEEN":
        ev = _eval_ast(node[1], env, params)
        lo = _eval_ast(node[2], env, params)
        hi = _eval_ast(node[3], env, params)
        c1 = _compare_sql_values(ev, lo)
        c2 = _compare_sql_values(ev, hi)
        if c1 is None or c2 is None:
            return False
        in_r = c1 >= 0 and c2 <= 0
        return (not in_r) if node[4] else in_r
    if tag == "CALL":
        fn, args = node[1], node[2]
        def arg(i: int) -> Any:
            return _eval_ast(args[i], env, params) if i < len(args) else _UNDEF
        if fn == "IS_DEFINED":
            return len(args) >= 1 and arg(0) is not _UNDEF
        if fn == "IS_NULL":
            v = arg(0)
            return v is None
        if fn == "IS_BOOL":
            return isinstance(arg(0), bool)
        if fn == "IS_NUMBER":
            v = arg(0)
            return isinstance(v, (int, float)) and not isinstance(v, bool)
        if fn == "IS_STRING":
            return isinstance(arg(0), str)
        if fn == "IS_ARRAY":
            return isinstance(arg(0), list)
        if fn == "IS_OBJECT":
            return isinstance(arg(0), dict)
        if fn == "ARRAY_CONTAINS":
            arr = arg(0)
            tgt = arg(1)
            if not isinstance(arr, list) or tgt is _UNDEF:
                return False
            partial = len(args) >= 3 and _is_truthy(arg(2))
            if partial and isinstance(tgt, dict):
                return any(isinstance(el, dict) and all(k in el and _sql_values_equal(el[k], v) for k, v in tgt.items()) for el in arr)
            return any(_sql_values_equal(el, tgt) for el in arr)
        if fn == "ARRAY_LENGTH":
            arr = arg(0)
            return len(arr) if isinstance(arr, list) else _UNDEF
        if fn == "LENGTH":
            v = arg(0)
            return len(v) if isinstance(v, str) else _UNDEF
        if fn in ("STARTSWITH", "ENDSWITH", "CONTAINS", "STRINGEQUALS"):
            s1, s2 = arg(0), arg(1)
            if not isinstance(s1, str) or not isinstance(s2, str):
                return False
            ic = len(args) >= 3 and _is_truthy(arg(2))
            a, b = (s1.lower(), s2.lower()) if ic else (s1, s2)
            if fn == "STARTSWITH":
                return a.startswith(b)
            if fn == "ENDSWITH":
                return a.endswith(b)
            if fn == "CONTAINS":
                return b in a
            return a == b
        if fn == "LOWER":
            v = arg(0)
            return v.lower() if isinstance(v, str) else _UNDEF
        if fn == "UPPER":
            v = arg(0)
            return v.upper() if isinstance(v, str) else _UNDEF
        if fn == "TRIM":
            v = arg(0)
            return v.strip() if isinstance(v, str) else _UNDEF
    return _UNDEF


def _eval_condition(condition: str, doc: dict[str, Any]) -> bool:
    m = re.match(r"^\s*from\s+(\w+)\s+where\s+(.+)$", condition, flags=re.IGNORECASE)
    alias = m.group(1) if m else "c"
    expr = m.group(2) if m else condition
    return _eval_simple_predicate(expr, {alias: doc}, {})


def _eval_simple_predicate(expr: str, env: dict[str, Any], params: dict[str, Any]) -> bool:
    tokens = _tokenize_sql(expr)
    parser = _SQLParser(tokens)
    ast = parser.parse_expr()
    if parser.peek()[0] != "EOF":
        raise CosmosBadRequestError(f"Unexpected token {parser.peek()[1]!r} in SQL WHERE clause")
    _validate_ast(ast)
    return _is_truthy(_eval_ast(ast, env, params))


def _resolve_sql_value(tok: str, env: dict[str, Any], params: dict[str, Any]) -> Any:
    tokens = _tokenize_sql(tok)
    parser = _SQLParser(tokens)
    ast = parser.parse_expr()
    if parser.peek()[0] != "EOF":
        raise CosmosBadRequestError(f"Unexpected token {parser.peek()[1]!r} in SQL expression")
    _validate_ast(ast)
    return _eval_ast(ast, env, params)


def _projection_name(expr_ast: Any, alias: str, idx: int) -> str:
    if alias:
        return alias
    if expr_ast[0] == "MEMBER":
        return str(expr_ast[2])
    if expr_ast[0] == "IDENT":
        return str(expr_ast[1])
    return f"${idx + 1}"


def _parse_sql_uint(tok: tuple[str, str], clause: str) -> int:
    tk, tv = tok
    if tk != "NUM" or not tv:
        raise CosmosBadRequestError(f"Expected non-negative integer after {clause}")
    if tv.isascii() and tv.isdigit():
        try:
            val = int(tv)
        except ValueError as exc:
            raise CosmosBadRequestError(f"Integer out of range after {clause}") from exc
        if val > 2_147_483_647:
            raise CosmosBadRequestError(f"Integer out of range after {clause}")
        return val
    try:
        fval = float(tv)
    except ValueError as exc:
        raise CosmosBadRequestError(f"Expected non-negative integer after {clause}") from exc
    if not math.isfinite(fval) or fval < 0 or fval > 2_147_483_647 or not fval.is_integer():
        raise CosmosBadRequestError(f"Expected non-negative integer after {clause}")
    return int(fval)


def execute_cosmos_sql(
    query: str,
    docs: list[dict[str, Any]],
    parameters: list[dict[str, Any]] | None = None,
) -> list[Any]:
    param_map: dict[str, Any] = {}
    for param in parameters or []:
        if not isinstance(param, dict) or "name" not in param or "value" not in param:
            raise CosmosBadRequestError("Each SQL parameter must be a dict containing 'name' and 'value'")
        param_map[str(param["name"])] = param["value"]
    tokens = _tokenize_sql(query)
    p = _SQLParser(tokens)
    if not p.match_kw("SELECT"):
        raise CosmosBadRequestError(f"Unsupported Cosmos SQL query (expected SELECT): {query!r}")
    top_n: int | None = None
    if p.match_kw("TOP"):
        top_n = _parse_sql_uint(p.next(), "TOP")
    is_value = False
    select_star = False
    value_expr: Any = None
    projections: list[tuple[Any, str]] = []
    if p.match_kw("VALUE"):
        is_value = True
        value_expr = p.parse_expr()
        _validate_ast(value_expr)
    elif p.peek()[0] == "*":
        p.next()
        select_star = True
    else:
        while True:
            pe = p.parse_expr()
            _validate_ast(pe)
            alias = ""
            if p.match_kw("AS"):
                ak, alit = p.next()
                if ak != "ID":
                    raise CosmosBadRequestError("Expected alias identifier after AS")
                alias = alit
            elif p.peek()[0] == "ID" and not any(
                p.peek_kw(kw) for kw in ("FROM", "WHERE", "ORDER", "GROUP", "OFFSET", "JOIN")
            ):
                alias = p.next()[1]
            projections.append((pe, alias))
            if p.peek()[0] == ",":
                p.next()
                continue
            break

    root_alias = "c"
    if p.match_kw("FROM"):
        rk, rlit = p.next()
        if rk != "ID":
            raise CosmosBadRequestError("Expected root alias after FROM")
        root_alias = rlit
        if p.peek()[0] == "ID" and not any(
            p.peek_kw(kw) for kw in ("JOIN", "WHERE", "ORDER", "GROUP", "OFFSET")
        ):
            root_alias = p.next()[1]

    joins: list[tuple[str, Any]] = []
    while p.match_kw("JOIN"):
        jk, jlit = p.next()
        if jk != "ID" or not p.match_kw("IN"):
            raise CosmosBadRequestError("Expected JOIN <alias> IN <path>")
        jpath = p.parse_expr()
        _validate_ast(jpath)
        joins.append((jlit, jpath))

    where_ast: Any = None
    if p.match_kw("WHERE"):
        where_ast = p.parse_expr()
        _validate_ast(where_ast)

    order_by: list[tuple[Any, bool]] = []
    if p.match_kw("ORDER"):
        if not p.match_kw("BY"):
            raise CosmosBadRequestError("Expected BY after ORDER")
        while True:
            oe = p.parse_expr()
            _validate_ast(oe)
            desc = False
            if p.match_kw("DESC"):
                desc = True
            else:
                p.match_kw("ASC")
            order_by.append((oe, desc))
            if p.peek()[0] == ",":
                p.next()
                continue
            break

    offset_n: int | None = None
    limit_n: int | None = None
    if p.match_kw("OFFSET"):
        offset_n = _parse_sql_uint(p.next(), "OFFSET")
        if p.match_kw("LIMIT"):
            limit_n = _parse_sql_uint(p.next(), "LIMIT")

    if p.peek()[0] != "EOF":
        raise CosmosBadRequestError(f"Unexpected token {p.peek()[1]!r} in SQL query")

    envs: list[dict[str, Any]] = []
    for d in docs:
        row_envs: list[dict[str, Any]] = [{root_alias: d}]
        for j_alias, j_path in joins:
            next_envs: list[dict[str, Any]] = []
            for cur_env in row_envs:
                arr = _eval_ast(j_path, cur_env, param_map)
                if isinstance(arr, list):
                    for elem in arr:
                        nb = dict(cur_env)
                        nb[j_alias] = elem
                        next_envs.append(nb)
            row_envs = next_envs
        envs.extend(row_envs)

    filtered = [
        env
        for env in envs
        if where_ast is None or _is_truthy(_eval_ast(where_ast, env, param_map))
    ]

    if order_by:
        def _order_key(val: Any) -> tuple[int, Any]:
            if val is _UNDEF:
                return (0, 0)
            if val is None:
                return (1, 0)
            if isinstance(val, bool):
                return (2, 1 if val else 0)
            if isinstance(val, (int, float)):
                return (3, val)
            if isinstance(val, str):
                return (4, val)
            return (5, json.dumps(val, sort_keys=True))

        for oe, desc in reversed(order_by):
            filtered.sort(
                key=lambda env, _oe=oe: _order_key(_eval_ast(_oe, env, param_map)),
                reverse=desc,
            )

    out: list[Any] = []
    for env in filtered:
        if is_value:
            val = _eval_ast(value_expr, env, param_map)
            if val is not _UNDEF:
                out.append(copy.deepcopy(val))
        elif select_star:
            out.append(copy.deepcopy(env[root_alias]))
        else:
            row: dict[str, Any] = {}
            for idx, (pe, alias) in enumerate(projections):
                val = _eval_ast(pe, env, param_map)
                if val is not _UNDEF:
                    row[_projection_name(pe, alias, idx)] = copy.deepcopy(val)
            out.append(row)

    if top_n is not None:
        out = out[:top_n]
    if offset_n is not None:
        out = out[offset_n:]
    if limit_n is not None:
        out = out[:limit_n]
    return out

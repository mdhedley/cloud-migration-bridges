"""Wasm-backed DynamoDB expression helpers & structured UpdateExpression applier."""

from __future__ import annotations

import copy
import re
from collections.abc import Iterable, Mapping
from decimal import Decimal
from typing import Any

from cloud_migration_bridges.core import (
    CompileResult,
    SchemaMode,
    WasmKernelError,
    chunked_residual_scan,
    compile_query,
    eval_residual_batch,
    max_residual_scan_docs_from_env,
)

from .codec import validate_typed_item
from .errors import ValidationException

_UPDATE_KEYWORDS = frozenset({"SET", "REMOVE", "ADD", "DELETE"})
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_PARTIQL_FROM_RE = re.compile(
    r'\bFROM\s+(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_.\-]*))',
    re.IGNORECASE,
)


def map_wasm_error_to_ddb(exc: WasmKernelError) -> ValidationException:
    return ValidationException(exc.message or exc.code, error_origin=exc.error_origin)


def compile_ddb_expression(
    *,
    filter_expr: str = "",
    key_condition: str = "",
    projection: str = "",
    names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
    table_name: str = "",
    table_schema: Mapping[str, Any] | None = None,
    index_name: str = "",
    exclusive_start_key: Mapping[str, Any] | None = None,
    limit: int = 0,
    scan_forward: bool | None = None,
    select: str = "",
) -> CompileResult:
    req: dict[str, Any] = {
        "dialect": "ddb-expr",
        "query": filter_expr,
    }
    if names:
        req["names"] = dict(names)
    if values:
        req["values"] = dict(values)
    if table_schema is not None:
        req["tableSchema"] = dict(table_schema)
    elif table_name:
        req["table"] = table_name
    if index_name:
        req["indexName"] = index_name
    if key_condition:
        req["keyCondition"] = key_condition
    if projection:
        req["projection"] = projection
    if exclusive_start_key:
        req["exclusiveStartKey"] = dict(exclusive_start_key)
    if limit:
        req["limit"] = limit
    if scan_forward is not None:
        req["scanForward"] = scan_forward
    if select:
        req["select"] = select
    try:
        return compile_query(req)
    except WasmKernelError as exc:
        raise map_wasm_error_to_ddb(exc) from exc


def eval_ddb_condition(
    expr: str,
    item: dict[str, dict[str, Any]] | None,
    *,
    names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
    wire_items: bool = True,
) -> bool:
    """Validate and evaluate a DynamoDB ConditionExpression via the Wasm kernel."""
    if not expr or not expr.strip():
        return True
    compile_ddb_expression(filter_expr=expr, names=names, values=values)
    req: dict[str, Any] = {
        "dialect": "ddb-expr",
        "query": expr,
        "wireItems": wire_items,
        "docs": [item if item is not None else {}],
    }
    if names:
        req["names"] = dict(names)
    if values:
        req["values"] = dict(values)
    try:
        res = eval_residual_batch(req)
    except WasmKernelError as exc:
        raise map_wasm_error_to_ddb(exc) from exc
    return len(res.matched_indices) == 1


def eval_ddb_residual_stream(
    docs_iter: Iterable[dict[str, Any]],
    *,
    dialect: str,
    expr: str,
    compile_result: CompileResult,
    names: Mapping[str, str] | None = None,
    values: Mapping[str, Any] | None = None,
    params: list[Any] | None = None,
    wire_items: bool = True,
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
) -> list[dict[str, Any]]:
    resolved_limit, unlimited = max_residual_scan_docs_from_env()
    effective_limit = 0 if unlimited else resolved_limit

    def _build_req(qb: bytes) -> dict[str, Any]:
        req: dict[str, Any] = {
            "dialect": dialect,
            "query": expr,
            "wireItems": wire_items,
            "schemaMode": str(schema_mode),
            "docs": qb,
        }
        if names:
            req["names"] = dict(names)
        if values:
            req["values"] = dict(values)
        if params is not None:
            req["params"] = params
        return req

    try:
        return chunked_residual_scan(
            docs_iter,
            compile_result=compile_result,
            build_request=_build_req,
            max_scan_docs=effective_limit,
            allow_chunking=True,
        )
    except WasmKernelError as exc:
        raise map_wasm_error_to_ddb(exc) from exc


def extract_partiql_table_name(statement: str) -> str:
    m = _PARTIQL_FROM_RE.search(statement)
    if not m:
        raise ValidationException("PartiQL statement missing FROM table clause")
    tbl = m.group(1) or m.group(2) or ""
    if not tbl:
        raise ValidationException("PartiQL FROM table name cannot be empty")
    return tbl


# --- Structured ProjectionExpression & UpdateExpression Helpers ---


def _parse_path_segments(
    raw_path: str,
    names: Mapping[str, str],
    used_names: set[str] | None = None,
) -> list[str | int]:
    path = raw_path.strip()
    if not path:
        raise ValidationException("Empty document path in expression")
    segs: list[str | int] = []
    i = 0
    n = len(path)
    while i < n:
        if path[i] == ".":
            if i == 0 or not segs:
                raise ValidationException(f"Invalid leading '.' in path {raw_path!r}")
            i += 1
            if i >= n:
                raise ValidationException(f"Trailing '.' in path {raw_path!r}")
        if path[i] == "[":
            end = path.find("]", i + 1)
            if end < 0:
                raise ValidationException(f"Unclosed '[' in path {raw_path!r}")
            idx_str = path[i + 1 : end].strip()
            if not idx_str.isdigit():
                raise ValidationException(f"Invalid list index {idx_str!r} in path {raw_path!r}")
            segs.append(int(idx_str))
            i = end + 1
            continue
        start = i
        while i < n and path[i] not in ".[":
            i += 1
        part = path[start:i].strip()
        if not part:
            raise ValidationException(f"Empty path segment in {raw_path!r}")
        if part.startswith("#"):
            if part not in names:
                raise ValidationException(
                    f"Value provided in ExpressionAttributeNames unused or missing: {part!r}"
                )
            if used_names is not None:
                used_names.add(part)
            part = names[part]
        elif not _IDENT_RE.match(part):
            raise ValidationException(f"Invalid UpdateExpression path segment: {part!r}")
        segs.append(part)
    return segs


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    parts: list[str] = []
    depth = 0
    start = 0
    for idx, ch in enumerate(text):
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth -= 1
            if depth < 0:
                raise ValidationException(f"Unbalanced parentheses in expression: {text!r}")
        elif depth == 0 and ch == sep:
            parts.append(text[start:idx].strip())
            start = idx + 1
    if depth != 0:
        raise ValidationException(f"Unbalanced parentheses in expression: {text!r}")
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def apply_ddb_projection(
    item: dict[str, dict[str, Any]],
    projection_expr: str | None,
    names: Mapping[str, str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Project wire AttributeValue item according to ProjectionExpression."""
    if not projection_expr or not projection_expr.strip():
        return item
    name_map = names or {}
    out: dict[str, dict[str, Any]] = {}
    for raw_p in _split_top_level(projection_expr):
        segs = _parse_path_segments(raw_p, name_map)
        cur_av: dict[str, Any] = {"M": item}
        for seg in segs:
            if isinstance(seg, str):
                if "M" not in cur_av or seg not in cur_av["M"]:
                    cur_av = {}
                    break
                cur_av = cur_av["M"][seg]
            else:
                if "L" not in cur_av or seg >= len(cur_av["L"]):
                    cur_av = {}
                    break
                cur_av = cur_av["L"][seg]
        if not cur_av:
            continue
        _set_projected_path(out, segs, copy.deepcopy(cur_av))
    return out


def _set_projected_path(
    root: dict[str, dict[str, Any]], segs: list[str | int], val: dict[str, Any]
) -> None:
    if len(segs) == 1 and isinstance(segs[0], str):
        root[segs[0]] = val
        return
    cur_map = root
    for idx, seg in enumerate(segs[:-1]):
        nxt = segs[idx + 1]
        if isinstance(seg, str):
            if isinstance(nxt, str):
                entry = cur_map.setdefault(seg, {"M": {}})
                cur_map = entry["M"]
            else:
                entry = cur_map.setdefault(seg, {"L": []})
                cur_map = entry  # type: ignore[assignment]
        else:
            break
    last = segs[-1]
    if isinstance(last, str) and isinstance(cur_map, dict):
        cur_map[last] = val


def _split_update_sections(expr: str) -> list[tuple[str, str]]:
    """Split UpdateExpression into ordered (KEYWORD, body) sections."""
    tokens = list(re.finditer(r"\b(SET|REMOVE|ADD|DELETE)\b", expr, re.IGNORECASE))
    if not tokens:
        raise ValidationException(f"Invalid UpdateExpression: {expr!r}")
    if expr[: tokens[0].start()].strip():
        raise ValidationException(f"Invalid UpdateExpression prefix: {expr!r}")
    seen: set[str] = set()
    sections: list[tuple[str, str]] = []
    for idx, m in enumerate(tokens):
        kw = m.group(1).upper()
        if kw in seen:
            raise ValidationException(f"Duplicate {kw} section in UpdateExpression")
        seen.add(kw)
        body_start = m.end()
        body_end = tokens[idx + 1].start() if idx + 1 < len(tokens) else len(expr)
        body = expr[body_start:body_end].strip()
        if not body:
            raise ValidationException(f"Empty {kw} section in UpdateExpression")
        sections.append((kw, body))
    return sections


def _get_av_at_path(
    item: dict[str, dict[str, Any]], segs: list[str | int]
) -> dict[str, Any] | None:
    cur: dict[str, Any] = {"M": item}
    for seg in segs:
        if isinstance(seg, str):
            if "M" not in cur or seg not in cur["M"]:
                return None
            cur = cur["M"][seg]
        else:
            if "L" not in cur or seg < 0 or seg >= len(cur["L"]):
                return None
            cur = cur["L"][seg]
    return cur


def _set_av_at_path(
    item: dict[str, dict[str, Any]], segs: list[str | int], val: dict[str, Any]
) -> None:
    if len(segs) == 1:
        if not isinstance(segs[0], str):
            raise ValidationException("Top-level path segment must be an attribute name")
        item[segs[0]] = copy.deepcopy(val)
        return
    cur: dict[str, Any] = {"M": item}
    for seg in segs[:-1]:
        if isinstance(seg, str):
            if "M" not in cur or seg not in cur["M"]:
                raise ValidationException(
                    "The document path provided in the update expression is invalid for update"
                )
            cur = cur["M"][seg]
        else:
            if "L" not in cur or seg < 0 or seg >= len(cur["L"]):
                raise ValidationException(
                    "The document path provided in the update expression is invalid for update"
                )
            cur = cur["L"][seg]
    leaf = segs[-1]
    if isinstance(leaf, str):
        if "M" not in cur:
            raise ValidationException(
                "The document path provided in the update expression is invalid for update"
            )
        cur["M"][leaf] = copy.deepcopy(val)
    else:
        if "L" not in cur:
            raise ValidationException(
                "The document path provided in the update expression is invalid for update"
            )
        lst = cur["L"]
        if leaf >= len(lst):
            lst.append(copy.deepcopy(val))
        else:
            lst[leaf] = copy.deepcopy(val)


def _remove_av_at_path(item: dict[str, dict[str, Any]], segs: list[str | int]) -> None:
    if len(segs) == 1:
        if isinstance(segs[0], str):
            item.pop(segs[0], None)
        return
    parent = _get_av_at_path(item, segs[:-1])
    if parent is None:
        return
    leaf = segs[-1]
    if isinstance(leaf, str) and "M" in parent:
        parent["M"].pop(leaf, None)
    elif isinstance(leaf, int) and "L" in parent and 0 <= leaf < len(parent["L"]):
        parent["L"].pop(leaf)


def _eval_update_operand(
    raw: str,
    item: dict[str, dict[str, Any]],
    names: Mapping[str, str],
    values: Mapping[str, dict[str, Any]],
    used_names: set[str],
    used_values: set[str],
) -> dict[str, Any]:
    expr = raw.strip()
    if expr.startswith("if_not_exists(") and expr.endswith(")"):
        inner = expr[len("if_not_exists(") : -1]
        args = _split_top_level(inner)
        if len(args) != 2:
            raise ValidationException(f"if_not_exists expects 2 arguments: {expr!r}")
        segs = _parse_path_segments(args[0], names, used_names)
        existing = _get_av_at_path(item, segs)
        fallback = _eval_update_operand(args[1], item, names, values, used_names, used_values)
        if existing is not None:
            return copy.deepcopy(existing)
        return fallback
    if expr.startswith("list_append(") and expr.endswith(")"):
        inner = expr[len("list_append(") : -1]
        args = _split_top_level(inner)
        if len(args) != 2:
            raise ValidationException(f"list_append expects 2 arguments: {expr!r}")
        a = _eval_update_operand(args[0], item, names, values, used_names, used_values)
        b = _eval_update_operand(args[1], item, names, values, used_names, used_values)
        if "L" not in a or "L" not in b:
            raise ValidationException("list_append operands must be lists")
        return {"L": copy.deepcopy(a["L"]) + copy.deepcopy(b["L"])}
    if expr.startswith(":"):
        if expr not in values:
            raise ValidationException(f"Missing ExpressionAttributeValue {expr!r}")
        used_values.add(expr)
        return copy.deepcopy(values[expr])
    segs = _parse_path_segments(expr, names, used_names)
    existing = _get_av_at_path(item, segs)
    if existing is None:
        raise ValidationException(f"Invalid UpdateExpression path operand: {expr!r}")
    return copy.deepcopy(existing)


def _eval_update_value_expr(
    raw: str,
    item: dict[str, dict[str, Any]],
    names: Mapping[str, str],
    values: Mapping[str, dict[str, Any]],
    used_names: set[str],
    used_values: set[str],
) -> dict[str, Any]:
    depth = 0
    for idx, ch in enumerate(raw):
        if ch in "([":
            depth += 1
        elif ch in ")]":
            depth -= 1
        elif depth == 0 and ch in "+-" and idx > 0:
            lhs = _eval_update_operand(raw[:idx], item, names, values, used_names, used_values)
            rhs = _eval_update_operand(raw[idx + 1 :], item, names, values, used_names, used_values)
            if "N" not in lhs or "N" not in rhs:
                raise ValidationException("Arithmetic operands in UpdateExpression must be numbers")
            res = Decimal(lhs["N"]) + Decimal(rhs["N"]) if ch == "+" else Decimal(lhs["N"]) - Decimal(rhs["N"])
            return {"N": format(res.normalize(), "f") if "E" in str(res) else str(res)}
    return _eval_update_operand(raw, item, names, values, used_names, used_values)


def apply_ddb_update_expression(
    item: dict[str, dict[str, Any]],
    update_expr: str,
    names: Mapping[str, str] | None = None,
    values: Mapping[str, dict[str, Any]] | None = None,
    *,
    check_unused_aliases: bool = True,
) -> dict[str, dict[str, Any]]:
    """Parse and apply DynamoDB UpdateExpression (SET, REMOVE, ADD, DELETE)."""
    expr = update_expr.strip()
    if not expr:
        raise ValidationException("UpdateExpression cannot be empty")
    name_map = names or {}
    val_map = values or {}
    used_names: set[str] = set()
    used_values: set[str] = set()
    cur = copy.deepcopy(item)
    touched_paths: list[tuple[str | int, ...]] = []

    def _check_overlap(segs: list[str | int]) -> None:
        t = tuple(segs)
        for prev in touched_paths:
            min_len = min(len(t), len(prev))
            if t[:min_len] == prev[:min_len]:
                raise ValidationException(
                    "Invalid UpdateExpression: Two document paths overlap with each other; "
                    "must remove or rewrite one of these paths"
                )
        touched_paths.append(t)

    for kw, body in _split_update_sections(expr):
        clauses = _split_top_level(body)
        if kw == "SET":
            for clause in clauses:
                if "=" not in clause:
                    raise ValidationException(f"Invalid SET clause: {clause!r}")
                lhs, rhs = clause.split("=", 1)
                segs = _parse_path_segments(lhs, name_map, used_names)
                _check_overlap(segs)
                new_val = _eval_update_value_expr(
                    rhs.strip(), cur, name_map, val_map, used_names, used_values
                )
                _set_av_at_path(cur, segs, new_val)
        elif kw == "REMOVE":
            for clause in clauses:
                segs = _parse_path_segments(clause, name_map, used_names)
                _check_overlap(segs)
                _remove_av_at_path(cur, segs)
        elif kw == "ADD":
            for clause in clauses:
                parts = clause.split(None, 1)
                if len(parts) != 2:
                    raise ValidationException(f"Invalid ADD clause: {clause!r}")
                segs = _parse_path_segments(parts[0], name_map, used_names)
                _check_overlap(segs)
                val_tok = parts[1].strip()
                if val_tok not in val_map:
                    raise ValidationException(f"Missing ExpressionAttributeValue {val_tok!r}")
                used_values.add(val_tok)
                add_av = val_map[val_tok]
                existing = _get_av_at_path(cur, segs)
                if "N" in add_av:
                    base_num = Decimal(existing["N"]) if existing and "N" in existing else Decimal(0)
                    if existing is not None and "N" not in existing:
                        raise ValidationException("ADD numeric target must be a number")
                    _set_av_at_path(cur, segs, {"N": str(base_num + Decimal(add_av["N"]))})
                elif any(st in add_av for st in ("SS", "NS", "BS")):
                    st_key = next(st for st in ("SS", "NS", "BS") if st in add_av)
                    base_set = list(existing[st_key]) if existing and st_key in existing else []
                    if existing is not None and st_key not in existing:
                        raise ValidationException(f"ADD {st_key} target type mismatch")
                    merged = list(dict.fromkeys([*base_set, *add_av[st_key]]))
                    _set_av_at_path(cur, segs, {st_key: merged})
                else:
                    raise ValidationException("ADD value must be N, SS, NS, or BS")
        elif kw == "DELETE":
            for clause in clauses:
                parts = clause.split(None, 1)
                if len(parts) != 2:
                    raise ValidationException(f"Invalid DELETE clause: {clause!r}")
                segs = _parse_path_segments(parts[0], name_map, used_names)
                _check_overlap(segs)
                val_tok = parts[1].strip()
                if val_tok not in val_map:
                    raise ValidationException(f"Missing ExpressionAttributeValue {val_tok!r}")
                used_values.add(val_tok)
                del_av = val_map[val_tok]
                existing = _get_av_at_path(cur, segs)
                if existing is None:
                    continue
                st_key = next((st for st in ("SS", "NS", "BS") if st in del_av), "")
                if not st_key or st_key not in existing:
                    raise ValidationException("DELETE requires matching set type (SS, NS, BS)")
                to_remove = set(del_av[st_key])
                remaining = [x for x in existing[st_key] if x not in to_remove]
                if remaining:
                    _set_av_at_path(cur, segs, {st_key: remaining})
                else:
                    _remove_av_at_path(cur, segs)

    if check_unused_aliases:
        unused_n = set(name_map) - used_names
        if unused_n:
            raise ValidationException(
                f"Value provided in ExpressionAttributeNames unused in expressions: {sorted(unused_n)}"
            )
        unused_v = set(val_map) - used_values
        if unused_v:
            raise ValidationException(
                f"Value provided in ExpressionAttributeValues unused in expressions: {sorted(unused_v)}"
            )

    validate_typed_item(cur, strict_item_limit=False)
    return cur

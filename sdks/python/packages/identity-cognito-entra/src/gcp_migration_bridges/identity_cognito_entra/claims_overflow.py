"""Deterministic <= 950B / <= 1,000B UTF-8 JSON claims_overflow spill engine."""

from __future__ import annotations

import copy
import json
from typing import Any

from .exceptions import InvalidParameterException, ValidationException

CLAIMS_OVERFLOW_MAX_BYTES = 950
HARD_CLAIMS_CEILING_BYTES = 1000
CLAIMS_OVERFLOW_COLLECTION = "_bridge_idp_claims"

_RESERVED_KEYS = frozenset(
    {"claims_overflow", "claims_ref", "oid", "tid", "sub", "cognito:username"}
)
_PRIORITY_ARRAY_KEYS = ("cognito:groups", "roles", "scp")


def compact_json_byte_len(claims: dict[str, Any]) -> int:
    return len(json.dumps(claims, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def _pick_largest_array_key(claims: dict[str, Any]) -> tuple[str, list[Any]] | None:
    best_key: str | None = None
    best_arr: list[Any] | None = None
    best_bytes = -1

    def _inspect(key: str) -> None:
        nonlocal best_key, best_arr, best_bytes
        val = claims.get(key)
        if not isinstance(val, list) or len(val) == 0:
            return
        size = len(json.dumps(val, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        if size > best_bytes:
            best_bytes = size
            best_key = key
            best_arr = val

    for key in _PRIORITY_ARRAY_KEYS:
        _inspect(key)
    for key in sorted(k for k in claims if k not in _PRIORITY_ARRAY_KEYS):
        _inspect(key)

    if best_key is not None and best_arr is not None:
        return best_key, best_arr
    return None


def enforce_claims_budget(
    uid: str,
    claims: dict[str, Any],
    *,
    max_bytes: int = CLAIMS_OVERFLOW_MAX_BYTES,
) -> tuple[dict[str, Any], dict[str, Any], bool, str | None]:
    if not isinstance(max_bytes, int) or max_bytes <= 0 or max_bytes > HARD_CLAIMS_CEILING_BYTES:
        raise InvalidParameterException("claims_overflow_max_bytes must be in [1, 1000]")

    normalized = copy.deepcopy(claims or {})
    clean_uid = (uid or "").strip()
    if clean_uid and "oid" not in normalized:
        normalized["oid"] = clean_uid

    if compact_json_byte_len(normalized) <= max_bytes:
        return normalized, copy.deepcopy(normalized), False, None

    full_claims = copy.deepcopy(normalized)
    trimmed = copy.deepcopy(normalized)
    sub_val = trimmed.get("sub")
    oid_val = trimmed.get("oid")
    clean_sub = sub_val.strip() if isinstance(sub_val, str) else ""
    clean_oid = oid_val.strip() if isinstance(oid_val, str) else ""
    ref = clean_uid or clean_sub or clean_oid or "unknown"
    trimmed["claims_overflow"] = True
    trimmed["claims_ref"] = ref

    while compact_json_byte_len(trimmed) > max_bytes:
        largest = _pick_largest_array_key(trimmed)
        if largest is not None:
            arr_key, arr = largest
            lo, hi = 0, len(arr) - 1
            best = -1
            while lo <= hi:
                mid = (lo + hi) // 2
                trimmed[arr_key] = arr[:mid]
                if compact_json_byte_len(trimmed) <= max_bytes:
                    best = mid
                    lo = mid + 1
                else:
                    hi = mid - 1
            if best > 0:
                trimmed[arr_key] = arr[:best]
                break
            if arr_key in _RESERVED_KEYS:
                trimmed[arr_key] = []
            else:
                trimmed.pop(arr_key, None)
            continue

        non_reserved = sorted(k for k in trimmed if k not in _RESERVED_KEYS)
        empty_arr = next(
            (k for k in non_reserved if isinstance(trimmed[k], list) and len(trimmed[k]) == 0),
            None,
        )
        if empty_arr is not None:
            trimmed.pop(empty_arr, None)
            continue
        if non_reserved:
            trimmed.pop(non_reserved[0], None)
            continue
        break

    final_bytes = compact_json_byte_len(trimmed)
    if final_bytes > HARD_CLAIMS_CEILING_BYTES or final_bytes > max_bytes:
        raise ValidationException("Reserved claims alone exceed custom claims byte ceiling")

    return trimmed, full_claims, True, ref

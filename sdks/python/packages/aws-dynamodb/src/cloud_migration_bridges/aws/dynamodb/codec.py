"""BILINGUAL_NATIVE / STRICT_ENVELOPE codec and ELEN numeric key encoding for Python SDK."""

from __future__ import annotations

import base64
import binascii
import json
import re
from decimal import Decimal
from typing import Any

from cloud_migration_bridges.core import SchemaMode

from .errors import ValidationException

MAX_DYNAMODB_ITEM_BYTES = 400 * 1024  # 409,600 bytes

STRICT_RAW_FIELD = "_ddb_raw"
STRICT_VER_FIELD = "_ddb_schema_v"
DDB_META_FIELD = "_ddb_meta"

_ELEN_PRECISION = 38
_ELEN_EXP_OFFSET = 500
_MIN_DYNAMODB_EXP = -130
_MAX_DYNAMODB_EXP = 126
_SAFE_KEY_BYTES = frozenset(
    b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-#:.@"
)
_NUM_RE = re.compile(r"^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$")


def is_plain_safe_key(s: str) -> bool:
    """Match Stage 1 nosqlstore.isPlainSafeKey exactly."""
    raw = s.encode("utf-8")
    if len(raw) == 0 or len(raw) > 256:
        return False
    if s in (".", "..") or (s.startswith("__") and s.endswith("__")):
        return False
    return all(b in _SAFE_KEY_BYTES for b in raw)


def encode_doc_key_component(s: str) -> str:
    """Encode PK / generic key string matching Stage 1 nosqlstore.EncodeDocKeyComponent."""
    if is_plain_safe_key(s):
        return s
    b64 = base64.urlsafe_b64encode(s.encode("utf-8")).decode("ascii").rstrip("=")
    return f"~b64u~{b64}"


def encode_ordered_string_key(s: str) -> str:
    """Encode SK string matching Stage 1 nosqlstore.EncodeOrderedStringKey."""
    if is_plain_safe_key(s):
        return s
    return f"~x~{s.encode('utf-8').hex()}"


def _complement_digits(s: str) -> str:
    return "".join(chr(ord("0") + ord("9") - ord(c)) for c in s)


def encode_elen(raw_num: str | int | float | Decimal) -> str:
    """Order-preserving ELEN decimal encoding matching Stage 1 nosqlstore.EncodeELEN."""
    s = str(raw_num).strip()
    if not s or not _NUM_RE.match(s):
        raise ValidationException(f"Invalid DynamoDB number {raw_num!r}")

    neg = False
    if s[0] == "-":
        neg = True
        s = s[1:]
    elif s[0] == "+":
        s = s[1:]

    exp_val = 0
    e_idx = -1
    for idx, ch in enumerate(s):
        if ch in ("e", "E"):
            e_idx = idx
            break
    if e_idx >= 0:
        mantissa = s[:e_idx]
        exp_str = s[e_idx + 1 :]
        if not mantissa or not exp_str:
            raise ValidationException(f"Invalid DynamoDB number {raw_num!r}")
        exp_val = int(exp_str)
        if abs(exp_val) > 10000:
            raise ValidationException(f"Exponent {exp_val} out of ELEN range")
    else:
        mantissa = s

    if "." in mantissa:
        int_part, frac_part = mantissa.split(".", 1)
    else:
        int_part, frac_part = mantissa, ""

    combined = int_part + frac_part
    first_non_zero = -1
    for i, ch in enumerate(combined):
        if ch != "0":
            first_non_zero = i
            break
    if first_non_zero < 0:
        return "1"

    norm_exp = exp_val + len(int_part) - first_non_zero
    digits = combined[first_non_zero:].rstrip("0")
    if len(digits) > _ELEN_PRECISION:
        raise ValidationException(
            f"Number exceeds {_ELEN_PRECISION} significant digits: {raw_num!r}"
        )
    if norm_exp < _MIN_DYNAMODB_EXP or norm_exp > _MAX_DYNAMODB_EXP + 1:
        raise ValidationException(f"Exponent {norm_exp} out of DynamoDB range")

    shifted_exp = norm_exp + _ELEN_EXP_OFFSET
    if shifted_exp < 0 or shifted_exp > 999:
        raise ValidationException(f"Exponent {norm_exp} out of ELEN range")

    if not neg:
        return f"2{shifted_exp:03d}{digits}"
    comp_exp = 999 - shifted_exp
    return f"0{comp_exp:03d}{_complement_digits(digits)}~"


def _av_bytes_size(av: dict[str, Any]) -> int:
    if not isinstance(av, dict):
        raise ValidationException(f"AttributeValue must be a dict, got {type(av).__name__}")
    if len(av) != 1:
        raise ValidationException(f"AttributeValue must contain exactly 1 type key, got {list(av.keys())}")
    if "S" in av:
        if not isinstance(av["S"], str):
            raise ValidationException("AttributeValue 'S' must be a string")
        return len(av["S"].encode("utf-8"))
    if "N" in av:
        if not isinstance(av["N"], str) or not _NUM_RE.match(av["N"].strip()):
            raise ValidationException("AttributeValue 'N' must be a valid number string")
        return len(av["N"].encode("utf-8"))
    if "B" in av:
        b_val = av["B"]
        if isinstance(b_val, (bytes, bytearray)):
            return len(b_val)
        if not isinstance(b_val, str):
            raise ValidationException("AttributeValue 'B' must be bytes or a base64 string")
        try:
            return len(base64.b64decode(b_val, validate=True))
        except (ValueError, binascii.Error) as exc:
            raise ValidationException(f"Invalid base64 in AttributeValue 'B': {exc}") from exc
    if "BOOL" in av:
        if not isinstance(av["BOOL"], bool):
            raise ValidationException("AttributeValue 'BOOL' must be a boolean")
        return 1
    if "NULL" in av:
        if av["NULL"] is not True:
            raise ValidationException("NULL attribute value cannot be false")
        return 1
    if "L" in av:
        lst = av["L"]
        if not isinstance(lst, list):
            raise ValidationException("AttributeValue 'L' must be a list")
        return 3 + sum(1 + _av_bytes_size(el) for el in lst)
    if "M" in av:
        mp = av["M"]
        if not isinstance(mp, dict):
            raise ValidationException("AttributeValue 'M' must be a dict")
        total_m = 3
        for mk, mv in mp.items():
            if not isinstance(mk, str):
                raise ValidationException("AttributeValue 'M' keys must be strings")
            total_m += len(mk.encode("utf-8")) + _av_bytes_size(mv)
        return total_m
    if "SS" in av:
        ss = av["SS"]
        if not isinstance(ss, list) or not ss:
            raise ValidationException("An AttributeValue of type SS must be a non-empty list")
        if not all(isinstance(s, str) for s in ss):
            raise ValidationException("An AttributeValue of type SS must contain only strings")
        return sum(len(s.encode("utf-8")) for s in ss)
    if "NS" in av:
        ns = av["NS"]
        if not isinstance(ns, list) or not ns:
            raise ValidationException("An AttributeValue of type NS must be a non-empty list")
        if not all(isinstance(n, str) and bool(_NUM_RE.match(n.strip())) for n in ns):
            raise ValidationException("An AttributeValue of type NS must contain only valid number strings")
        return sum(len(n.encode("utf-8")) for n in ns)
    if "BS" in av:
        bs = av["BS"]
        if not isinstance(bs, list) or not bs:
            raise ValidationException("An AttributeValue of type BS must be a non-empty list")
        total_bs = 0
        for x in bs:
            if isinstance(x, (bytes, bytearray)):
                total_bs += len(x)
            elif isinstance(x, str):
                try:
                    total_bs += len(base64.b64decode(x, validate=True))
                except (ValueError, binascii.Error) as exc:
                    raise ValidationException(f"Invalid base64 in AttributeValue 'BS': {exc}") from exc
            else:
                raise ValidationException("An AttributeValue of type BS must contain only bytes or base64 strings")
        return total_bs
    raise ValidationException(f"Unsupported AttributeValue type keys: {list(av.keys())}")


def is_reserved_attribute_name(name: str) -> bool:
    """Return True if a top-level DynamoDB attribute name collides with bridge storage metadata."""
    return name in (DDB_META_FIELD, STRICT_RAW_FIELD, STRICT_VER_FIELD) or name.startswith("_bridge_")


def validate_typed_item(item: dict[str, dict[str, Any]], *, strict_item_limit: bool = True) -> int:
    """Validate all 10 AttributeValue rules and calculate DynamoDB item byte size."""
    if not isinstance(item, dict):
        raise ValidationException("Item must be a dict")
    total = 0
    for k, av in item.items():
        if not isinstance(k, str) or k == "":
            raise ValidationException("Attribute name cannot be empty")
        if is_reserved_attribute_name(k):
            raise ValidationException(f"Attribute name {k!r} is reserved for internal bridge metadata")
        total += len(k.encode("utf-8")) + _av_bytes_size(av)
    if strict_item_limit and total > MAX_DYNAMODB_ITEM_BYTES:
        raise ValidationException(
            f"Item size {total} bytes exceeds maximum allowed {MAX_DYNAMODB_ITEM_BYTES} bytes"
        )
    return total


def _decode_bytes(val: bytes | bytearray | str) -> bytes:
    if isinstance(val, (bytes, bytearray)):
        return bytes(val)
    if not isinstance(val, str):
        raise ValidationException("Binary AttributeValue must be bytes or a base64 string")
    try:
        return base64.b64decode(val, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ValidationException(f"Invalid base64 binary AttributeValue: {exc}") from exc


def _short_float64_or_none(raw: str) -> float | None:
    if "." not in raw or "e" in raw.lower() or len(raw) > 15:
        return None
    try:
        f = float(raw)
    except ValueError:
        return None
    dec_str = format(Decimal(repr(f)), "f")
    if "." in dec_str:
        dec_str = dec_str.rstrip("0").rstrip(".")
    if dec_str == raw:
        return f
    return None


def _encode_native_number(raw: str) -> int | float | str | None:
    if "." not in raw and "e" not in raw.lower():
        try:
            i = int(raw)
            if str(i) == raw and -(1 << 63) <= i < (1 << 63):
                return i
        except ValueError:
            pass
    f = _short_float64_or_none(raw)
    if f is not None:
        return f
    return None


def _format_float_go_g(val: float) -> str:
    if val.is_integer():
        return str(int(val))
    return str(val)


def _av_to_native(
    path: str,
    av: dict[str, Any],
    sets: dict[str, str],
    big_nums: dict[str, str],
    ns_exact: dict[str, list[str]],
) -> Any:
    if "S" in av:
        return str(av["S"])
    if "N" in av:
        raw_n = str(av["N"])
        encoded = _encode_native_number(raw_n)
        if encoded is not None:
            return encoded
        big_nums[path] = raw_n
        return raw_n
    if "B" in av:
        return _decode_bytes(av["B"])
    if "BOOL" in av:
        return bool(av["BOOL"])
    if "NULL" in av:
        return None
    if "L" in av:
        return [
            _av_to_native(f"{path}[{idx}]", elem, sets, big_nums, ns_exact)
            for idx, elem in enumerate(av["L"])
        ]
    if "M" in av:
        return {
            k: _av_to_native(f"{path}.{k}", v, sets, big_nums, ns_exact)
            for k, v in av["M"].items()
        }
    if "SS" in av:
        sets[path] = "SS"
        return sorted(set(str(x) for x in av["SS"]))
    if "NS" in av:
        sets[path] = "NS"
        dedup = list(dict.fromkeys(str(x) for x in av["NS"]))
        ns_exact[path] = dedup
        out_ns: list[Any] = []
        for raw_elem in dedup:
            enc = _encode_native_number(raw_elem)
            out_ns.append(enc if enc is not None else raw_elem)
        return out_ns
    if "BS" in av:
        sets[path] = "BS"
        seen: list[bytes] = []
        for x in av["BS"]:
            raw_b = _decode_bytes(x)
            if raw_b not in seen:
                seen.append(raw_b)
        return seen
    raise ValidationException(f"Unsupported AttributeValue: {av}")


def _native_to_av(
    path: str,
    val: Any,
    sets: dict[str, str],
    big_nums: dict[str, str],
    ns_exact: dict[str, list[str]],
) -> dict[str, Any]:
    set_type = sets.get(path)
    if set_type == "SS":
        return {"SS": sorted(str(x) for x in val)}
    if set_type == "NS":
        exact = ns_exact.get(path)
        if exact:
            return {"NS": list(exact)}
        return {"NS": [_format_float_go_g(x) if isinstance(x, float) else str(x) for x in val]}
    if set_type == "BS":
        return {"BS": [base64.b64encode(_decode_bytes(x)).decode("ascii") for x in val]}

    if path in big_nums:
        return {"N": big_nums[path]}

    if val is None:
        return {"NULL": True}
    if isinstance(val, bool):
        return {"BOOL": val}
    if isinstance(val, int):
        return {"N": str(val)}
    if isinstance(val, float):
        return {"N": _format_float_go_g(val)}
    if isinstance(val, Decimal):
        return {"N": str(val)}
    if isinstance(val, (bytes, bytearray)):
        return {"B": base64.b64encode(bytes(val)).decode("ascii")}
    if isinstance(val, str):
        return {"S": val}
    if isinstance(val, set):
        if all(isinstance(x, (int, float, Decimal)) and not isinstance(x, bool) for x in val):
            return {"NS": [str(x) for x in val]}
        if all(isinstance(x, (bytes, bytearray)) for x in val):
            return {"BS": [base64.b64encode(bytes(x)).decode("ascii") for x in val]}
        return {"SS": sorted(str(x) for x in val)}
    if isinstance(val, list):
        return {
            "L": [
                _native_to_av(f"{path}[{idx}]", v, sets, big_nums, ns_exact)
                for idx, v in enumerate(val)
            ]
        }
    if isinstance(val, dict):
        return {
            "M": {
                k: _native_to_av(f"{path}.{k}", v, sets, big_nums, ns_exact)
                for k, v in val.items()
            }
        }
    return {"S": str(val)}


def item_to_document_fields(
    item: dict[str, dict[str, Any]],
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
    *,
    strict_item_limit: bool = True,
) -> dict[str, Any]:
    """Convert DynamoDB typed Item to Firestore document dict matching Stage 1 bilingual/strict rules."""
    validate_typed_item(item, strict_item_limit=strict_item_limit)
    if schema_mode == SchemaMode.STRICT_ENVELOPE:
        fields: dict[str, Any] = {
            STRICT_RAW_FIELD: json.dumps(item, separators=(",", ":"), sort_keys=True),
            STRICT_VER_FIELD: 1,
        }
        for key_attr in ("PK", "SK"):
            if key_attr in item:
                av = item[key_attr]
                if "S" in av:
                    fields[key_attr] = str(av["S"])
                elif "N" in av:
                    fields[key_attr] = str(av["N"])
        return fields

    sets: dict[str, str] = {}
    big_nums: dict[str, str] = {}
    ns_exact: dict[str, list[str]] = {}
    fields = {}
    for k, av in item.items():
        fields[k] = _av_to_native(k, av, sets, big_nums, ns_exact)

    meta: dict[str, Any] = {}
    if sets:
        meta["sets"] = sets
    if big_nums:
        meta["big_nums"] = big_nums
    if ns_exact:
        meta["ns_exact"] = ns_exact
    if meta:
        fields[DDB_META_FIELD] = meta
    return fields


def document_fields_to_item(
    fields: dict[str, Any],
    schema_mode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
) -> dict[str, dict[str, Any]]:
    """Reconstruct DynamoDB typed Item from stored Firestore document fields."""
    if STRICT_RAW_FIELD in fields:
        raw = fields[STRICT_RAW_FIELD]
        if isinstance(raw, str):
            return json.loads(raw)
    if schema_mode == SchemaMode.STRICT_ENVELOPE and STRICT_RAW_FIELD not in fields:
        pass
    meta = fields.get(DDB_META_FIELD)
    sets: dict[str, str] = {}
    big_nums: dict[str, str] = {}
    ns_exact: dict[str, list[str]] = {}
    if isinstance(meta, dict):
        raw_sets = meta.get("sets")
        if isinstance(raw_sets, dict):
            sets = {str(k): str(v) for k, v in raw_sets.items()}
        raw_big = meta.get("big_nums")
        if isinstance(raw_big, dict):
            big_nums = {str(k): str(v) for k, v in raw_big.items()}
        raw_ns = meta.get("ns_exact")
        if isinstance(raw_ns, dict):
            ns_exact = {
                str(k): [str(x) for x in v]
                for k, v in raw_ns.items()
                if isinstance(v, list)
            }

    out: dict[str, dict[str, Any]] = {}
    for k, v in fields.items():
        if k in (DDB_META_FIELD, STRICT_RAW_FIELD, STRICT_VER_FIELD) or k.startswith("_bridge_"):
            continue
        out[k] = _native_to_av(k, v, sets, big_nums, ns_exact)
    return out


def marshal_plain_value(val: Any) -> dict[str, Any]:
    """Marshal plain Python boto3 Table Resource value into AttributeValue."""
    return _native_to_av("", val, {}, {}, {})


def _unmarshal_av(av: dict[str, Any]) -> Any:
    if "S" in av:
        return str(av["S"])
    if "N" in av:
        raw = str(av["N"])
        if "." not in raw and "e" not in raw.lower():
            try:
                i = int(raw)
                if str(i) == raw and -(1 << 63) <= i < (1 << 63):
                    return i
            except ValueError:
                pass
        return Decimal(raw)
    if "B" in av:
        return _decode_bytes(av["B"])
    if "BOOL" in av:
        return bool(av["BOOL"])
    if "NULL" in av:
        return None
    if "L" in av:
        return [_unmarshal_av(el) for el in av["L"]]
    if "M" in av:
        return {k: _unmarshal_av(v) for k, v in av["M"].items()}
    if "SS" in av:
        return set(str(x) for x in av["SS"])
    if "NS" in av:
        return {Decimal(str(x)) for x in av["NS"]}
    if "BS" in av:
        return {_decode_bytes(x) for x in av["BS"]}
    raise ValidationException(f"Unsupported AttributeValue: {av}")


def unmarshal_typed_item(item: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Unmarshal DynamoDB typed Item into plain Python types for boto3 Table Resource."""
    validate_typed_item(item, strict_item_limit=False)
    return {k: _unmarshal_av(av) for k, av in item.items()}

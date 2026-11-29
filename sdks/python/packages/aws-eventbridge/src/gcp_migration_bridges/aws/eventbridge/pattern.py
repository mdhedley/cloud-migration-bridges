"""Local EventBridge EventPattern validator and evaluator."""

from __future__ import annotations

import ipaddress
import json
import math
from typing import Any

from .exceptions import InvalidEventPatternException, ValidationException

_NUMERIC_OPS = {"=", "!=", "<", "<=", ">", ">="}


def _is_num(val: Any) -> bool:
    return isinstance(val, int | float) and not isinstance(val, bool) and math.isfinite(float(val))


def _wildcard_match(pat: str, text: str) -> bool:
    pi = si = 0
    star_idx = -1
    match_idx = 0
    while si < len(text):
        if pi < len(pat) and pat[pi] == text[si]:
            pi += 1
            si += 1
        elif pi < len(pat) and pat[pi] == "*":
            star_idx = pi
            match_idx = si
            pi += 1
        elif star_idx != -1:
            pi = star_idx + 1
            match_idx += 1
            si = match_idx
        else:
            return False
    while pi < len(pat) and pat[pi] == "*":
        pi += 1
    return pi == len(pat)


def _validate_numeric(arg: Any) -> None:
    if not isinstance(arg, list):
        raise InvalidEventPatternException("numeric requires an array")
    if len(arg) == 2:
        op, num = arg
        if not isinstance(op, str) or op not in _NUMERIC_OPS or not _is_num(num):
            raise InvalidEventPatternException(f"invalid numeric clause: {arg!r}")
    elif len(arg) == 4:
        op1, n1, op2, n2 = arg
        if op1 not in (">", ">=") or op2 not in ("<", "<=") or not _is_num(n1) or not _is_num(n2):
            raise InvalidEventPatternException(f"invalid numeric range: {arg!r}")
        if float(n1) > float(n2) or (float(n1) == float(n2) and (op1 != ">=" or op2 != "<=")):
            raise InvalidEventPatternException("numeric lower bound exceeds upper bound")
    else:
        raise InvalidEventPatternException("numeric array must have 2 or 4 elements")


def _validate_anything_but(arg: Any) -> None:
    if isinstance(arg, str) or _is_num(arg):
        return
    if isinstance(arg, list):
        if not arg:
            raise InvalidEventPatternException("anything-but list must not be empty")
        for el in arg:
            if not (isinstance(el, str) or _is_num(el)):
                raise InvalidEventPatternException("anything-but list elements must be strings or numbers")
        return
    if isinstance(arg, dict) and len(arg) == 1:
        op, val = next(iter(arg.items()))
        if op in ("prefix", "suffix", "equals-ignore-case", "wildcard") and isinstance(val, str):
            return
    raise InvalidEventPatternException(f"invalid anything-but operand: {arg!r}")


def _parse_cidr(cidr: str) -> ipaddress.IPv4Network | ipaddress.IPv6Network:
    ip_part, sep, pfx_part = cidr.partition("/")
    if (
        sep != "/"
        or not ip_part
        or "%" in ip_part
        or not pfx_part
        or not pfx_part.isascii()
        or not pfx_part.isdigit()
        or (len(pfx_part) > 1 and pfx_part[0] == "0")
    ):
        raise ValueError(f"invalid cidr {cidr!r}")
    return ipaddress.ip_network(cidr, strict=False)


def _validate_matcher(item: Any) -> None:
    if item is None or isinstance(item, str | bool) or _is_num(item):
        return
    if not isinstance(item, dict) or len(item) != 1:
        raise InvalidEventPatternException(f"invalid pattern matcher element: {item!r}")
    op, arg = next(iter(item.items()))
    if op in ("prefix", "suffix"):
        if isinstance(arg, str):
            return
        if isinstance(arg, dict) and len(arg) == 1 and isinstance(arg.get("equals-ignore-case"), str):
            return
        raise InvalidEventPatternException(f"{op} requires a string operand")
    if op in ("equals-ignore-case", "wildcard"):
        if not isinstance(arg, str):
            raise InvalidEventPatternException(f"{op} requires a string operand")
        return
    if op == "exists":
        if not isinstance(arg, bool):
            raise InvalidEventPatternException("exists requires a boolean operand")
        return
    if op == "cidr":
        if not isinstance(arg, str):
            raise InvalidEventPatternException("cidr requires a string operand")
        try:
            _parse_cidr(arg)
        except ValueError as exc:
            raise InvalidEventPatternException(f"invalid cidr {arg!r}: {exc}") from exc
        return
    if op == "anything-but":
        _validate_anything_but(arg)
        return
    if op == "numeric":
        _validate_numeric(arg)
        return
    raise InvalidEventPatternException(f"unknown pattern operator {op!r}")


def _validate_pattern_obj(obj: Any) -> None:
    if not isinstance(obj, dict) or not obj:
        raise InvalidEventPatternException("EventPattern must be a non-empty JSON object")
    for k, v in obj.items():
        if k == "$or":
            if not isinstance(v, list) or not v:
                raise InvalidEventPatternException("$or must be a non-empty array of objects")
            for br in v:
                _validate_pattern_obj(br)
        elif isinstance(v, dict):
            _validate_pattern_obj(v)
        elif isinstance(v, list):
            if not v:
                raise InvalidEventPatternException(f"pattern array for {k!r} must not be empty")
            for m in v:
                _validate_matcher(m)
        else:
            raise InvalidEventPatternException(f"pattern value for {k!r} must be an array or object")


def _eval_num_cmp(val: float, op: str, bound: float) -> bool:
    if op == "=":
        return val == bound
    if op == "!=":
        return val != bound
    if op == "<":
        return val < bound
    if op == "<=":
        return val <= bound
    if op == ">":
        return val > bound
    if op == ">=":
        return val >= bound
    return False


def _match_literal(matcher: Any, ev_val: Any) -> bool:
    if matcher is None:
        return ev_val is None
    if isinstance(matcher, bool):
        return isinstance(ev_val, bool) and ev_val is matcher
    if isinstance(matcher, str):
        return isinstance(ev_val, str) and ev_val == matcher
    if _is_num(matcher):
        return _is_num(ev_val) and float(ev_val) == float(matcher)
    return False


def _match_operator(op_map: dict[str, Any], ev_val: Any) -> bool:
    op, arg = next(iter(op_map.items()))
    if op == "prefix":
        if not isinstance(ev_val, str):
            return False
        if isinstance(arg, str):
            return ev_val.startswith(arg)
        sub = arg["equals-ignore-case"]
        return ev_val.lower().startswith(sub.lower())
    if op == "suffix":
        if not isinstance(ev_val, str):
            return False
        if isinstance(arg, str):
            return ev_val.endswith(arg)
        sub = arg["equals-ignore-case"]
        return ev_val.lower().endswith(sub.lower())
    if op == "equals-ignore-case":
        return isinstance(ev_val, str) and ev_val.lower() == arg.lower()
    if op == "wildcard":
        return isinstance(ev_val, str) and _wildcard_match(arg, ev_val)
    if op == "cidr":
        if not isinstance(ev_val, str) or "%" in ev_val:
            return False
        try:
            return ipaddress.ip_address(ev_val) in _parse_cidr(arg)
        except ValueError:
            return False
    if op == "numeric":
        if not _is_num(ev_val):
            return False
        num = float(ev_val)
        if len(arg) == 2:
            return _eval_num_cmp(num, arg[0], float(arg[1]))
        return _eval_num_cmp(num, arg[0], float(arg[1])) and _eval_num_cmp(num, arg[2], float(arg[3]))
    if op == "anything-but":
        if ev_val is None:
            return False
        if isinstance(arg, str):
            return isinstance(ev_val, str) and ev_val != arg
        if _is_num(arg):
            return _is_num(ev_val) and float(ev_val) != float(arg)
        if isinstance(arg, list):
            return not any(_match_literal(el, ev_val) for el in arg)
        sub_op, sub_val = next(iter(arg.items()))
        if not isinstance(ev_val, str):
            return False
        if sub_op == "prefix":
            return not ev_val.startswith(sub_val)
        if sub_op == "suffix":
            return not ev_val.endswith(sub_val)
        if sub_op == "equals-ignore-case":
            return ev_val.lower() != sub_val.lower()
        if sub_op == "wildcard":
            return not _wildcard_match(sub_val, ev_val)
    return False


def _match_single(matcher: Any, ev_val: Any, present: bool) -> bool:
    if isinstance(matcher, dict):
        if "exists" in matcher:
            return present is bool(matcher["exists"])
        if not present:
            return False
        if isinstance(ev_val, list):
            if "anything-but" in matcher:
                return bool(ev_val) and all(_match_operator(matcher, el) for el in ev_val)
            return any(_match_operator(matcher, el) for el in ev_val)
        return _match_operator(matcher, ev_val)
    if not present:
        return False
    if isinstance(ev_val, list):
        return any(_match_literal(matcher, el) for el in ev_val)
    return _match_literal(matcher, ev_val)


def _match_object(pat_obj: dict[str, Any], ev_obj: dict[str, Any]) -> bool:
    for k, pv in pat_obj.items():
        if k == "$or":
            if not any(_match_object(br, ev_obj) for br in pv):
                return False
            continue
        present = k in ev_obj
        ev_val = ev_obj.get(k)
        if isinstance(pv, dict):
            if not present:
                if not _match_object(pv, {}):
                    return False
                continue
            if not isinstance(ev_val, dict) or not _match_object(pv, ev_val):
                return False
        elif isinstance(pv, list):
            if not any(_match_single(m, ev_val, present) for m in pv):
                return False
        else:
            return False
    return True


def validate_event_pattern(pattern_json: str) -> dict[str, Any]:
    try:
        parsed = json.loads(pattern_json)
    except (ValueError, TypeError) as exc:
        raise InvalidEventPatternException(f"invalid EventPattern JSON: {exc}") from exc
    _validate_pattern_obj(parsed)
    return parsed


def match_event_pattern(pattern_json: str, event_json: str) -> bool:
    pat = validate_event_pattern(pattern_json)
    try:
        ev = json.loads(event_json)
    except (ValueError, TypeError) as exc:
        raise ValidationException(f"invalid Event JSON: {exc}") from exc
    if not isinstance(ev, dict):
        raise ValidationException("Event must be a JSON object")
    return _match_object(pat, ev)

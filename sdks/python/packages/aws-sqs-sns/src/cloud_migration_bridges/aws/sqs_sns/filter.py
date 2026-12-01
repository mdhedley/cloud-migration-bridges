"""SNS FilterPolicy evaluator and Pub/Sub filter expression compiler."""

from __future__ import annotations

import ipaddress
import json
import math
from collections.abc import Mapping
from typing import Any

from .md5 import is_internal_sqs_attribute

_MAX_PUBSUB_FILTER_BYTES = 256


def matches_filter_policy(
    policy: Mapping[str, Any] | str | None,
    attributes: Mapping[str, Any] | None = None,
    *,
    body: str = "",
    scope: str = "MessageAttributes",
) -> bool:
    """Evaluate AWS SNS FilterPolicy against message attributes or JSON message body."""
    if not policy:
        return True
    if isinstance(policy, str):
        try:
            raw_parsed = json.loads(policy)
        except ValueError:
            return False
    elif isinstance(policy, Mapping):
        raw_parsed = dict(policy)
    else:
        return False
    if not isinstance(raw_parsed, Mapping):
        return False
    parsed: Mapping[str, Any] = raw_parsed
    if not parsed:
        return True

    if scope == "MessageBody":
        try:
            raw_target = json.loads(body) if body else {}
        except ValueError:
            return False
        if not isinstance(raw_target, Mapping):
            return False
        target: Mapping[str, Any] = raw_target
    else:
        target = attributes if isinstance(attributes, Mapping) else {}

    return _eval_policy_object(parsed, target, is_body=(scope == "MessageBody"))


def _eval_policy_object(
    policy: Mapping[str, Any], target: Mapping[str, Any], *, is_body: bool
) -> bool:
    for key, rule in policy.items():
        if key == "$or":
            if not isinstance(rule, list) or not rule:
                return False
            if not any(
                isinstance(branch, Mapping) and _eval_policy_object(branch, target, is_body=is_body)
                for branch in rule
            ):
                return False
            continue

        if is_body and isinstance(rule, Mapping) and not _looks_like_operator_map(rule):
            nested = target.get(key)
            if not isinstance(nested, Mapping):
                return False
            if not _eval_policy_object(rule, nested, is_body=True):
                return False
            continue

        if isinstance(rule, list):
            if not _match_key_rules(key, rule, target, is_body=is_body):
                return False
        else:
            return False
    return True


def _looks_like_operator_map(d: Mapping[str, Any]) -> bool:
    ops = {"exists", "prefix", "suffix", "anything-but", "numeric", "cidr", "equals-ignore-case", "wildcard"}
    return any(k in ops for k in d)


def _extract_attr_values(key: str, target: Mapping[str, Any], *, is_body: bool) -> tuple[bool, list[Any]]:
    if key not in target:
        return False, []
    raw = target[key]
    if is_body:
        if isinstance(raw, list):
            return True, list(raw)
        return True, [raw]
    if isinstance(raw, Mapping) and "DataType" in raw:
        val = raw.get("StringValue", "")
        dt = str(raw.get("DataType", "String"))
        if dt == "String.Array":
            try:
                parsed = json.loads(str(val))
                if isinstance(parsed, list):
                    return True, parsed
            except ValueError:
                pass
        return True, [val]
    return True, [raw]


def _match_key_rules(
    key: str, rules: list[Any], target: Mapping[str, Any], *, is_body: bool
) -> bool:
    present, values = _extract_attr_values(key, target, is_body=is_body)
    for clause in rules:
        if isinstance(clause, Mapping) and "exists" in clause:
            want = bool(clause["exists"])
            if present == want:
                return True
            continue
        if not present:
            continue
        if any(_match_single_clause(clause, v) for v in values):
            return True
    return False


def _match_single_clause(clause: Any, actual: Any) -> bool:
    if clause is None:
        return actual is None
    if isinstance(clause, str | int | float | bool):
        if isinstance(clause, bool):
            return isinstance(actual, bool) and actual == clause
        if isinstance(clause, int | float):
            try:
                return float(actual) == float(clause)
            except (TypeError, ValueError):
                return False
        return str(actual) == clause
    if not isinstance(clause, Mapping):
        return False

    if "prefix" in clause:
        return str(actual).startswith(str(clause["prefix"]))
    if "suffix" in clause:
        return str(actual).endswith(str(clause["suffix"]))
    if "equals-ignore-case" in clause:
        return str(actual).lower() == str(clause["equals-ignore-case"]).lower()
    if "wildcard" in clause:
        return isinstance(clause["wildcard"], str) and _wildcard_match(clause["wildcard"], str(actual))
    if "anything-but" in clause:
        banned = clause["anything-but"]
        if isinstance(banned, Mapping):
            return not _match_single_clause(banned, actual)
        if isinstance(banned, list):
            return not any(_match_single_clause(item, actual) for item in banned)
        return str(actual) != str(banned)
    if "numeric" in clause:
        return _match_numeric(clause["numeric"], actual)
    if "cidr" in clause:
        try:
            net = ipaddress.ip_network(str(clause["cidr"]), strict=False)
            addr = ipaddress.ip_address(str(actual))
            return addr in net
        except ValueError:
            return False
    return False


def _match_numeric(spec: Any, actual: Any) -> bool:
    if not isinstance(spec, list) or len(spec) < 2 or len(spec) % 2 != 0:
        return False
    if isinstance(actual, bool):
        return False
    try:
        num = float(actual)
    except (TypeError, ValueError):
        return False
    if not math.isfinite(num):
        return False
    for i in range(0, len(spec), 2):
        op = spec[i]
        if not isinstance(op, str):
            return False
        raw_bound = spec[i + 1]
        if isinstance(raw_bound, bool):
            return False
        try:
            bound = float(raw_bound)
        except (TypeError, ValueError):
            return False
        if not math.isfinite(bound):
            return False
        if op == "=":
            if not (num == bound):
                return False
        elif op == ">":
            if not (num > bound):
                return False
        elif op == ">=":
            if not (num >= bound):
                return False
        elif op == "<":
            if not (num < bound):
                return False
        elif op == "<=":
            if not (num <= bound):
                return False
        else:
            return False
    return True


def _wildcard_match(pat: str, s: str) -> bool:
    pi = 0
    si = 0
    star_idx = -1
    match_idx = 0
    while si < len(s):
        if pi < len(pat) and pat[pi] == s[si]:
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


def _is_simple_pubsub_ident(s: str) -> bool:
    if not s:
        return False
    c0 = s[0]
    if not (("a" <= c0 <= "z") or ("A" <= c0 <= "Z") or c0 == "_"):
        return False
    return all(("a" <= c <= "z") or ("A" <= c <= "Z") or ("0" <= c <= "9") or c == "_" for c in s[1:])


def _is_quotable_pubsub_key(s: str) -> bool:
    if not s:
        return False
    return all(0x20 <= ord(c) <= 0x7E and c not in ('"', "\\") for c in s)


def _quote_pubsub_str(s: str) -> str:
    return json.dumps(s, ensure_ascii=False)


def _format_pubsub_attr_refs(key: str) -> tuple[str, str] | None:
    if _is_simple_pubsub_ident(key):
        return f"attributes.{key}", f"attributes:{key}"
    if not _is_quotable_pubsub_key(key):
        return None
    q = f'"{key}"'
    return f"attributes.{q}", f"attributes:{q}"


def compile_pubsub_filter(
    policy: Mapping[str, Any] | str | None,
    *,
    scope: str = "MessageAttributes",
) -> str:
    """Compile supported SNS MessageAttributes policies into a Cloud Pub/Sub Filter string (<= 256 UTF-8 bytes)."""
    if not policy or scope == "MessageBody":
        return ""
    if isinstance(policy, str):
        try:
            raw_parsed = json.loads(policy)
        except ValueError:
            return ""
    elif isinstance(policy, Mapping):
        raw_parsed = dict(policy)
    else:
        return ""
    if not isinstance(raw_parsed, Mapping) or not raw_parsed:
        return ""
    parsed: Mapping[str, Any] = raw_parsed
    clauses: list[str] = []
    for key, rules in sorted(parsed.items()):
        if key == "$or" or is_internal_sqs_attribute(key) or not isinstance(rules, list) or not rules:
            return ""
        refs = _format_pubsub_attr_refs(key)
        if refs is None:
            return ""
        attr_ref, has_attr_ref = refs
        sub_clauses: list[str] = []
        needs_string_array_fallback = False
        for clause in rules:
            if isinstance(clause, str):
                needs_string_array_fallback = True
                sub_clauses.append(f"{attr_ref} = {_quote_pubsub_str(clause)}")
            elif isinstance(clause, Mapping):
                if "exists" in clause and isinstance(clause["exists"], bool):
                    sub_clauses.append(has_attr_ref if clause["exists"] else f"NOT {has_attr_ref}")
                elif "prefix" in clause and isinstance(clause["prefix"], str):
                    needs_string_array_fallback = True
                    sub_clauses.append(f"hasPrefix({attr_ref}, {_quote_pubsub_str(clause['prefix'])})")
                elif (
                    "anything-but" in clause
                    and isinstance(clause["anything-but"], list)
                    and len(clause["anything-but"]) > 0
                ):
                    ab = clause["anything-but"]
                    if not all(isinstance(item, str) for item in ab):
                        return ""
                    needs_string_array_fallback = True
                    parts = [has_attr_ref] + [f"{attr_ref} != {_quote_pubsub_str(item)}" for item in ab]
                    sub_clauses.append("(" + " AND ".join(parts) + ")")
                else:
                    return ""
            else:
                return ""
        if needs_string_array_fallback:
            sub_clauses.append(f'attributes.{_quote_pubsub_str("_t." + key)} = "String.Array"')
        if len(sub_clauses) == 1:
            clauses.append(sub_clauses[0])
        else:
            clauses.append("(" + " OR ".join(sub_clauses) + ")")
    expr = " AND ".join(clauses)
    if len(expr.encode("utf-8")) > _MAX_PUBSUB_FILTER_BYTES:
        return ""
    return expr

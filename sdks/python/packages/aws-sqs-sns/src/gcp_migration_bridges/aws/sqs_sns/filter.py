"""SNS FilterPolicy evaluator and Pub/Sub filter expression compiler."""

from __future__ import annotations

import ipaddress
import json
import math
from collections.abc import Mapping
from typing import Any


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
    ops = {"exists", "prefix", "suffix", "anything-but", "numeric", "cidr", "equals-ignore-case"}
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
    if "anything-but" in clause:
        banned = clause["anything-but"]
        if isinstance(banned, Mapping):
            if "prefix" in banned:
                return not str(actual).startswith(str(banned["prefix"]))
            if "suffix" in banned:
                return not str(actual).endswith(str(banned["suffix"]))
        items = banned if isinstance(banned, list) else [banned]
        return not any(str(actual) == str(item) for item in items)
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


def compile_pubsub_filter(policy: Mapping[str, Any] | str | None) -> str:
    """Compile simple SNS MessageAttributes exact/prefix policies into a Cloud Pub/Sub Filter string."""
    if not policy:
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
    if not isinstance(raw_parsed, Mapping):
        return ""
    parsed: Mapping[str, Any] = raw_parsed
    parts: list[str] = []
    for key, rules in sorted(parsed.items()):
        if key == "$or" or not isinstance(rules, list):
            return ""
        or_clauses: list[str] = []
        for clause in rules:
            if isinstance(clause, str):
                escaped = clause.replace('"', '\\"')
                or_clauses.append(f'attributes.{key} = "{escaped}"')
            elif isinstance(clause, Mapping) and "prefix" in clause and isinstance(clause["prefix"], str):
                escaped = clause["prefix"].replace('"', '\\"')
                or_clauses.append(f'hasPrefix(attributes.{key}, "{escaped}")')
            else:
                return ""
        if or_clauses:
            joined = " OR ".join(or_clauses)
            parts.append(f"({joined})" if len(or_clauses) > 1 else joined)
    return " AND ".join(parts)

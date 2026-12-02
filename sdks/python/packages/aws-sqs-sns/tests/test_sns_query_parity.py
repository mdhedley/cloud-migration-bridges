"""Stage 2 SNS FilterPolicy & Pub/Sub compiler parity tests against aws/event-ruler golden vectors."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from cloud_migration_bridges.aws.sqs_sns import (
    MAX_PUBSUB_FILTER_BYTES,
    compile_pubsub_filter,
    matches_filter_policy,
    matches_filter_policy_batch,
)

REPO_ROOT = Path(__file__).resolve().parents[5]
GOLDEN_PATH = REPO_ROOT / "conformance" / "vectors" / "queries" / "sns-eventbridge-pattern.golden.json"


def _encode_pubsub_attributes(attrs: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, av in attrs.items():
        if isinstance(av, dict):
            dt = str(av.get("DataType", "String"))
            sv = str(av.get("StringValue", ""))
        else:
            dt = "String"
            sv = str(av)
        out[f"_t.{k}"] = dt
        out[k] = sv
    return out


def _tokenize_pubsub_filter(expr: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    i = 0
    n = len(expr)
    while i < n:
        c = expr[i]
        if c.isspace():
            i += 1
            continue
        if c in "(),:.=":
            tokens.append((c, c))
            i += 1
            continue
        if expr[i : i + 2] == "!=":
            tokens.append(("!=", "!="))
            i += 2
            continue
        if c == '"':
            j = i + 1
            escaped = False
            while j < n:
                ch = expr[j]
                if escaped:
                    escaped = False
                    j += 1
                    continue
                if ch == "\\":
                    escaped = True
                    j += 1
                    continue
                if ch == '"':
                    j += 1
                    break
                j += 1
            tokens.append(("STR", json.loads(expr[i:j])))
            i = j
            continue
        if c.isalnum() or c in "_-":
            start = i
            while i < n and (expr[i].isalnum() or expr[i] in "_-"):
                i += 1
            tokens.append(("ID", expr[start:i]))
            continue
        raise ValueError(f"Unexpected char {c!r} at {i}")
    tokens.append(("EOF", ""))
    return tokens


class _PubSubFilterParser:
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

    def parse(self) -> Any:
        node = self.parse_or()
        if self.peek()[0] != "EOF":
            raise ValueError(f"Unexpected trailing token {self.peek()!r}")
        return node

    def parse_or(self) -> Any:
        left = self.parse_and()
        while self.peek() == ("ID", "OR"):
            self.next()
            right = self.parse_and()
            left = lambda a, _l=left, _r=right: _l(a) or _r(a)
        return left

    def parse_and(self) -> Any:
        left = self.parse_not()
        while self.peek() == ("ID", "AND"):
            self.next()
            right = self.parse_not()
            left = lambda a, _l=left, _r=right: _l(a) and _r(a)
        return left

    def parse_not(self) -> Any:
        if self.peek() == ("ID", "NOT"):
            self.next()
            inner = self.parse_not()
            return lambda a, _i=inner: not _i(a)
        return self.parse_primary()

    def parse_primary(self) -> Any:
        tk, tv = self.peek()
        if tk == "(":
            self.next()
            inner = self.parse_or()
            assert self.next()[0] == ")"
            return inner
        if tk == "ID" and tv == "hasPrefix":
            self.next()
            assert self.next()[0] == "("
            assert self.next() == ("ID", "attributes")
            assert self.next()[0] == "."
            kt, kv = self.next()
            assert kt in ("ID", "STR")
            assert self.next()[0] == ","
            st, sv = self.next()
            assert st == "STR"
            assert self.next()[0] == ")"
            return lambda a, _k=kv, _p=sv: _k in a and a[_k].startswith(_p)
        if tk == "ID" and tv == "attributes":
            self.next()
            sep = self.next()[0]
            if sep == ":":
                kt, kv = self.next()
                assert kt in ("ID", "STR")
                return lambda a, _k=kv: _k in a
            if sep == ".":
                kt, kv = self.next()
                assert kt in ("ID", "STR")
                op = self.next()[0]
                assert op in ("=", "!=")
                st, sv = self.next()
                assert st == "STR"
                if op == "=":
                    return lambda a, _k=kv, _v=sv: _k in a and a[_k] == _v
                return lambda a, _k=kv, _v=sv: _k in a and a[_k] != _v
        raise ValueError(f"Unexpected token {(tk, tv)!r}")


def _eval_pubsub_filter(expr: str, ps_attrs: dict[str, str]) -> bool:
    if not expr.strip():
        return True
    fn = _PubSubFilterParser(_tokenize_pubsub_filter(expr)).parse()
    return bool(fn(ps_attrs))


def test_sns_filter_golden_parity_and_pubsub_soundness() -> None:
    if not GOLDEN_PATH.is_file():
        pytest.skip(f"sns-eventbridge-pattern.golden.json not recorded yet: {GOLDEN_PATH}")
    golden = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    executed = 0
    for vec in golden["vectors"]:
        if vec["subMode"] != "sns-filter":
            continue
        executed += 1
        inp = vec["input"]
        policy = inp["policy"]
        scope = inp.get("scope") or "MessageAttributes"
        body = inp.get("messageBody")
        body_str = body if isinstance(body, str) else (json.dumps(body) if body is not None else "")
        attrs = inp.get("messageAttributes") or {}

        got = matches_filter_policy(policy, attrs, body=body_str, scope=scope)
        assert got == vec["expected"]["matched"], f"[{vec['id']}] policy={policy!r}"

        compiled = compile_pubsub_filter(policy, scope=scope)
        if compiled:
            assert len(compiled.encode("utf-8")) <= 256
            ps_match = _eval_pubsub_filter(compiled, _encode_pubsub_attributes(attrs))
            assert not (got and not ps_match), (
                f"[{vec['id']}] soundness violation: matches=True but PubSub=False ({compiled!r})"
            )

    assert executed == 100

    # Explicit checks for wildcard, anything-but wildcard, exists, key quoting, numeric, >256B
    assert matches_filter_policy(
        {"event": [{"wildcard": "order.*.created"}], "sku": [{"anything-but": {"wildcard": "test-*"}}]},
        {
            "event": {"DataType": "String", "StringValue": "order.eu.created"},
            "sku": {"DataType": "String", "StringValue": "prod-123"},
        },
    )
    assert not matches_filter_policy(
        {"sku": [{"anything-but": {"wildcard": "test-*"}}]},
        {"sku": {"DataType": "String", "StringValue": "test-999"}},
    )
    assert compile_pubsub_filter({"price": [10]}) == ""
    assert (
        compile_pubsub_filter({"my-key": [{"exists": True}], "status": [{"anything-but": ["closed"]}]})
        == 'attributes:"my-key" AND ((attributes:status AND attributes.status != "closed") OR attributes."_t.status" = "String.Array")'
    )
    assert compile_pubsub_filter({"k": ["a" * 250]}) == ""


def test_sns_filter_batch_string_array_and_unsafe_int_bounds() -> None:
    assert MAX_PUBSUB_FILTER_BYTES == 256
    policy = {"tier": ["gold"], "num": [{"numeric": ["=", 9007199254740993]}]}
    msgs = [
        {
            "attributes": {
                "tier": {"DataType": "String", "StringValue": "gold"},
                "num": {"DataType": "Number", "StringValue": "9007199254740993"},
            }
        },
        {
            "attributes": {
                "tier": {"DataType": "String", "StringValue": "gold"},
                "num": {"DataType": "Number", "StringValue": "9007199254740992"},
            }
        },
        {
            "attributes": {
                "tier": {"DataType": "String.Array", "StringValue": '["silver", "gold"]'},
                "num": {"DataType": "Number", "StringValue": "9007199254740993"},
            }
        },
    ]
    assert matches_filter_policy_batch(policy, msgs) == [0, 2]
    assert matches_filter_policy(
        {"num": [{"numeric": ["=", 9007199254740993]}]},
        {"num": {"DataType": "Number", "StringValue": "9007199254740993"}},
    )
    assert not matches_filter_policy(
        {"num": [{"numeric": ["=", 9007199254740993]}]},
        {"num": {"DataType": "Number", "StringValue": "9007199254740992"}},
    )

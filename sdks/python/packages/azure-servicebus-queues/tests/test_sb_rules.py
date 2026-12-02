"""Unit & parity tests for Azure Service Bus SQL-92, CorrelationFilter, SqlRuleAction, and Pub/Sub compiler."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest

from cloud_migration_bridges.azure.servicebus import (
    CorrelationFilter,
    InvalidArgumentError,
    RuleDescription,
    ServiceBusMessage,
    ServiceBusReceivedMessage,
    SqlRuleAction,
    SqlRuleFilter,
    apply_sql_rule_action,
    compile_correlation_filter_to_pubsub,
    compile_rule_to_pubsub,
    compile_sql_filter_to_pubsub,
    eval_sql_filter,
    eval_sql_filter_batch,
    matches_rule,
)

REPO_ROOT = Path(__file__).resolve().parents[5]
SB_GOLDEN_PATH = REPO_ROOT / "conformance" / "vectors" / "queries" / "servicebus-eventgrid-filter.golden.json"
SYNTHETIC_PATH = REPO_ROOT / "conformance" / "queries" / "datasets" / "synthetic-matrix.v1.json"


def test_sb_sql_filter_correlation_and_rule_matching() -> None:
    msg = ServiceBusMessage(
        body=b'{"order":1}',
        message_id="msg-42",
        subject="OrderCreated",
        content_type="application/json",
        correlation_id="corr-99",
        session_id="sess-1",
        reply_to="reply-q",
        to="dest-q",
        application_properties={
            "region": "eu",
            "total": 750.0,
            "count": 5,
            "name": "O'Neil",
            "rate": "100%_ok",
            "tag": "café",
            "nullv": None,
        },
    )

    assert eval_sql_filter("1=1", msg) is True
    assert eval_sql_filter("1=0", msg) is False
    assert eval_sql_filter("TRUE", msg) is True
    assert eval_sql_filter("FALSE", msg) is False
    assert eval_sql_filter("sys.Subject = 'OrderCreated' AND sys.MessageId = 'msg-42'", msg) is True
    assert eval_sql_filter("sys.CorrelationId = 'corr-99' AND sys.SessionId = 'sess-1'", msg) is True
    assert eval_sql_filter("user.region = 'eu' AND total >= 500 AND count > 4", msg) is True
    assert eval_sql_filter("region IN ('us', 'eu')", msg) is True
    assert eval_sql_filter("region NOT IN ('us', 'apac')", msg) is True
    assert eval_sql_filter("missing NOT IN ('a')", msg) is False
    assert eval_sql_filter("nullv IS NULL AND region IS NOT NULL", msg) is True
    assert eval_sql_filter("name = 'O''Neil'", msg) is True
    assert eval_sql_filter(r"rate LIKE '100\%\_ok' ESCAPE '\'", msg) is True
    assert eval_sql_filter("tag LIKE 'caf_'", msg) is True
    assert eval_sql_filter("tag LIKE 'caf__'", msg) is False

    # ReceivedMessage model works identically
    rx_msg = ServiceBusReceivedMessage(
        body=b"hi",
        message_id="msg-42",
        lock_token="00000000-0000-0000-0000-000000000001",
        delivery_tag=b"\x00" * 16,
        sequence_number=10,
        delivery_count=1,
        subject="OrderCreated",
        application_properties={"region": "eu"},
    )
    assert eval_sql_filter("sys.Subject = 'OrderCreated' AND region = 'eu'", rx_msg) is True

    # CorrelationFilter & True/False rules
    corr_rule = RuleDescription(
        name="orders",
        filter_type="CorrelationFilter",
        correlation_filter=CorrelationFilter(
            subject="OrderCreated",
            correlation_id="corr-99",
            properties={"region": "eu"},
        ),
    )
    assert matches_rule(corr_rule, msg) is True
    assert matches_rule(
        RuleDescription(
            filter_type="CorrelationFilter",
            correlation_filter=CorrelationFilter(subject="OrderCancelled"),
        ),
        msg,
    ) is False
    assert matches_rule({"filterType": "TrueFilter"}, msg) is True
    assert matches_rule({"filterType": "FalseFilter", "sqlExpression": "1=1"}, msg) is False


def test_sb_sql_batch_action_and_pubsub_compiler() -> None:
    msgs = [
        ServiceBusMessage(body="a", subject="OrderCreated", application_properties={"total": 100}),
        ServiceBusMessage(body="b", subject="OrderCancelled", application_properties={"total": 50}),
        ServiceBusMessage(body="c", subject="OrderCreated", application_properties={"total": 500}),
    ]
    assert eval_sql_filter_batch("sys.Subject = 'OrderCreated' AND total >= 100", msgs) == [0, 2]

    # SqlRuleAction SET + REMOVE
    updated = apply_sql_rule_action(
        SqlRuleAction("SET priority = 'high'; SET tier = 'vip'; REMOVE temp"),
        {"subject": "OrderCreated", "appProperties": {"temp": "x", "keep": 1}},
    )
    assert updated["appProperties"]["priority"] == "high"
    assert updated["appProperties"]["tier"] == "vip"
    assert updated["appProperties"]["keep"] == 1
    assert "temp" not in updated["appProperties"]

    with pytest.raises(InvalidArgumentError):
        apply_sql_rule_action("BAD_ACTION_SYNTAX", {"appProperties": {}})

    # Pub/Sub filter compilation
    sql_compiled = compile_sql_filter_to_pubsub(SqlRuleFilter("region = 'eu' AND sys.Subject = 'OrderCreated'"))
    assert "attributes.region" in sql_compiled and "OrderCreated" in sql_compiled

    corr_compiled = compile_correlation_filter_to_pubsub(
        CorrelationFilter(subject="OrderCreated", properties={"tier": "gold"})
    )
    assert "OrderCreated" in corr_compiled and "gold" in corr_compiled

    rule_compiled = compile_rule_to_pubsub(
        RuleDescription(filter_type="SqlFilter", sql_expression="region = 'us'")
    )
    assert "us" in rule_compiled


def test_sb_like_adversarial_linear_performance() -> None:
    msg = ServiceBusMessage(body="", subject="a" * 100)
    t0 = time.perf_counter()
    assert eval_sql_filter(f"sys.Subject LIKE '{'%' * 25}X'", msg) is False
    assert eval_sql_filter(f"sys.Subject LIKE '{'%a' * 25}%'", msg) is True
    assert (time.perf_counter() - t0) < 0.5


def test_sb_synthetic_and_optional_golden_vectors() -> None:
    if SB_GOLDEN_PATH.is_file():
        golden = json.loads(SB_GOLDEN_PATH.read_text(encoding="utf-8"))
        for vec in golden.get("vectors", []):
            inp = vec["input"]
            exp = vec["expected"]
            if vec.get("subMode") == "sb-sql":
                props = dict(inp.get("properties") or {})
                subj = props.pop("sys.Label", None)
                msg: dict[str, Any] = {"appProperties": props}
                if subj is not None:
                    msg["subject"] = subj
                got = eval_sql_filter(inp["sqlExpression"], msg)
                assert got == exp["matched"], f"[{vec['id']}]"

    if SYNTHETIC_PATH.is_file():
        syn = json.loads(SYNTHETIC_PATH.read_text(encoding="utf-8"))
        vecs = syn.get("byDsl", {}).get("servicebus-eventgrid-filter", [])
        tested = 0
        for vec in vecs:
            sm = vec.get("subMode")
            inp = vec["input"]
            if sm == "sb-sql":
                tested += 1
                props = dict(inp.get("properties") or {})
                subj = props.pop("sys.Label", None)
                msg = {"appProperties": props}
                if subj is not None:
                    msg["subject"] = subj
                res = eval_sql_filter(inp["sqlExpression"], msg)
                assert isinstance(res, bool)
            elif sm == "sb-corr":
                tested += 1
                cf = inp.get("correlationFilter") or {}
                props = dict(inp.get("properties") or {})
                res = matches_rule(
                    {"filterType": "CorrelationFilter", "correlationFilter": cf},
                    {"subject": props.get("sys.Label", ""), "appProperties": props},
                )
                assert isinstance(res, bool)
        assert tested >= 100

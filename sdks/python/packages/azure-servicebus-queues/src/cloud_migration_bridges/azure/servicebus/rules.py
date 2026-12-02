"""Azure Service Bus SQL-92 filter, CorrelationFilter, SqlRuleAction, and Pub/Sub rule compiler via Wasm."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from cloud_migration_bridges.core import WasmKernelError, eval_sb_sql_filter

from .client import ServiceBusMessage, ServiceBusReceivedMessage
from .exceptions import InvalidArgumentError


@dataclass(frozen=True, slots=True)
class CorrelationFilter:
    """Azure Service Bus CorrelationFilter model."""

    correlation_id: str | None = None
    message_id: str | None = None
    to: str | None = None
    reply_to: str | None = None
    subject: str | None = None
    session_id: str | None = None
    reply_to_session_id: str | None = None
    content_type: str | None = None
    properties: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.correlation_id is not None:
            out["correlationId"] = self.correlation_id
        if self.message_id is not None:
            out["messageId"] = self.message_id
        if self.to is not None:
            out["to"] = self.to
        if self.reply_to is not None:
            out["replyTo"] = self.reply_to
        if self.subject is not None:
            out["subject"] = self.subject
        if self.session_id is not None:
            out["sessionId"] = self.session_id
        if self.reply_to_session_id is not None:
            out["replyToSessionId"] = self.reply_to_session_id
        if self.content_type is not None:
            out["contentType"] = self.content_type
        if self.properties:
            out["properties"] = dict(self.properties)
        return out


@dataclass(frozen=True, slots=True)
class SqlRuleFilter:
    """Azure Service Bus SQL-92 rule filter."""

    sql_expression: str


@dataclass(frozen=True, slots=True)
class SqlRuleAction:
    """Azure Service Bus SQL-92 rule action."""

    sql_expression: str


@dataclass(frozen=True, slots=True)
class RuleDescription:
    """Azure Service Bus topic subscription rule definition."""

    name: str = "$Default"
    filter_type: str = "SqlFilter"
    sql_expression: str = ""
    action: str = ""
    correlation_filter: CorrelationFilter | Mapping[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": self.name,
            "filterType": self.filter_type,
        }
        if self.sql_expression:
            out["sqlExpression"] = self.sql_expression
        if self.action:
            out["action"] = self.action
        if self.correlation_filter is not None:
            out["correlationFilter"] = (
                self.correlation_filter.to_dict()
                if isinstance(self.correlation_filter, CorrelationFilter)
                else dict(self.correlation_filter)
            )
        return out


SBMessageLike = ServiceBusMessage | ServiceBusReceivedMessage | Mapping[str, Any]


def _normalize_sb_message(msg: SBMessageLike) -> dict[str, Any]:
    if isinstance(msg, Mapping):
        return dict(msg)
    if isinstance(msg, ServiceBusMessage):
        out: dict[str, Any] = {
            "body": msg.body_bytes(),
            "appProperties": dict(msg.application_properties),
        }
        if msg.message_id is not None:
            out["messageId"] = msg.message_id
        if msg.subject is not None:
            out["subject"] = msg.subject
        if msg.content_type is not None:
            out["contentType"] = msg.content_type
        if msg.correlation_id is not None:
            out["correlationId"] = msg.correlation_id
        if msg.session_id is not None:
            out["sessionId"] = msg.session_id
        if msg.reply_to is not None:
            out["replyTo"] = msg.reply_to
        if msg.to is not None:
            out["to"] = msg.to
        if msg.partition_key is not None:
            out["partitionKey"] = msg.partition_key
        return out
    if isinstance(msg, ServiceBusReceivedMessage):
        out = {
            "body": msg.body,
            "messageId": msg.message_id,
            "sequenceNumber": msg.sequence_number,
            "deliveryCount": msg.delivery_count,
            "appProperties": dict(msg.application_properties),
        }
        if msg.subject is not None:
            out["subject"] = msg.subject
        if msg.content_type is not None:
            out["contentType"] = msg.content_type
        if msg.correlation_id is not None:
            out["correlationId"] = msg.correlation_id
        if msg.session_id is not None:
            out["sessionId"] = msg.session_id
        return out
    raise InvalidArgumentError(f"Unsupported Service Bus message type: {type(msg).__name__}")


def _rule_to_dict(rule: RuleDescription | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(rule, RuleDescription):
        return rule.to_dict()
    return dict(rule)


def eval_sql_filter(expr: str, message: SBMessageLike) -> bool:
    """Evaluate a Service Bus SQL-92 filter expression against a single message via Wasm."""
    try:
        return bool(
            eval_sb_sql_filter(
                {
                    "op": "match",
                    "expr": expr,
                    "message": _normalize_sb_message(message),
                }
            )
        )
    except WasmKernelError as exc:
        raise InvalidArgumentError(exc.message or exc.code) from exc


def matches_rule(rule: RuleDescription | Mapping[str, Any], message: SBMessageLike) -> bool:
    """Evaluate a Service Bus Rule (SqlFilter / CorrelationFilter / True / False) via Wasm."""
    try:
        return bool(
            eval_sb_sql_filter(
                {
                    "op": "match",
                    "rule": _rule_to_dict(rule),
                    "message": _normalize_sb_message(message),
                }
            )
        )
    except WasmKernelError as exc:
        raise InvalidArgumentError(exc.message or exc.code) from exc


def eval_sql_filter_batch(
    expr: str,
    messages: Sequence[SBMessageLike],
    *,
    rule: RuleDescription | Mapping[str, Any] | None = None,
) -> list[int]:
    """Evaluate a Service Bus SQL-92 filter or rule over a batch of messages, returning matched indices."""
    req: dict[str, Any] = {
        "op": "batch",
        "messages": [_normalize_sb_message(m) for m in messages],
    }
    if rule is not None:
        req["rule"] = _rule_to_dict(rule)
    else:
        req["expr"] = expr
    try:
        res = eval_sb_sql_filter(req)
        return [int(i) for i in res]
    except WasmKernelError as exc:
        raise InvalidArgumentError(exc.message or exc.code) from exc


def apply_sql_rule_action(action: str | SqlRuleAction, message: SBMessageLike) -> dict[str, Any]:
    """Apply a Service Bus SqlRuleAction (SET / REMOVE) to a message via Wasm."""
    act_str = action.sql_expression if isinstance(action, SqlRuleAction) else action
    try:
        res = eval_sb_sql_filter(
            {
                "op": "action",
                "action": act_str,
                "message": _normalize_sb_message(message),
            }
        )
        if not isinstance(res, dict):
            raise InvalidArgumentError("Unexpected non-object response from Service Bus action")
        return res
    except WasmKernelError as exc:
        raise InvalidArgumentError(exc.message or exc.code) from exc


def compile_sql_filter_to_pubsub(expr: str | SqlRuleFilter) -> str:
    """Compile a Service Bus SQL-92 filter expression to a Cloud Pub/Sub filter string."""
    sql_str = expr.sql_expression if isinstance(expr, SqlRuleFilter) else expr
    try:
        res = eval_sb_sql_filter({"op": "compile", "expr": sql_str})
    except WasmKernelError as exc:
        raise InvalidArgumentError(exc.message or exc.code) from exc
    if isinstance(res, Mapping) and res.get("ok"):
        return str(res.get("compiled", ""))
    return ""


def compile_correlation_filter_to_pubsub(
    correlation_filter: CorrelationFilter | Mapping[str, Any],
) -> str:
    """Compile a Service Bus CorrelationFilter to a Cloud Pub/Sub filter string."""
    cf_dict = (
        correlation_filter.to_dict()
        if isinstance(correlation_filter, CorrelationFilter)
        else dict(correlation_filter)
    )
    try:
        res = eval_sb_sql_filter(
            {
                "op": "compile",
                "filterType": "CorrelationFilter",
                "correlationFilter": cf_dict,
            }
        )
    except WasmKernelError as exc:
        raise InvalidArgumentError(exc.message or exc.code) from exc
    if isinstance(res, Mapping) and res.get("ok"):
        return str(res.get("compiled", ""))
    return ""


def compile_rule_to_pubsub(rule: RuleDescription | Mapping[str, Any]) -> str:
    """Compile a Service Bus RuleDescription to a Cloud Pub/Sub filter string."""
    try:
        res = eval_sb_sql_filter({"op": "compile", "rule": _rule_to_dict(rule)})
    except WasmKernelError as exc:
        raise InvalidArgumentError(exc.message or exc.code) from exc
    if isinstance(res, Mapping) and res.get("ok"):
        return str(res.get("compiled", ""))
    return ""

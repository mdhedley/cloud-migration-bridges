"""SNS FilterPolicy evaluator and Pub/Sub filter expression compiler backed by Wasm kernel."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from cloud_migration_bridges.core import WasmKernelError, eval_sns_filter

MAX_PUBSUB_FILTER_BYTES = 256
_MAX_PUBSUB_FILTER_BYTES = MAX_PUBSUB_FILTER_BYTES


def matches_filter_policy(
    policy: Mapping[str, Any] | str | None,
    attributes: Mapping[str, Any] | None = None,
    *,
    body: str = "",
    scope: str = "MessageAttributes",
) -> bool:
    """Evaluate AWS SNS FilterPolicy against message attributes or JSON message body via Wasm."""
    if not policy:
        return True
    if not isinstance(policy, (str, Mapping)):
        return False
    req: dict[str, Any] = {
        "op": "match",
        "policy": dict(policy) if isinstance(policy, Mapping) else policy,
        "scope": scope,
        "body": body,
        "attributes": dict(attributes) if isinstance(attributes, Mapping) else {},
    }
    try:
        return bool(eval_sns_filter(req))
    except WasmKernelError:
        return False


def matches_filter_policy_batch(
    policy: Mapping[str, Any] | str | None,
    messages: Sequence[Mapping[str, Any]],
    *,
    scope: str = "MessageAttributes",
) -> list[int]:
    """Evaluate AWS SNS FilterPolicy over a batch of messages via Wasm, returning matched indices."""
    if not policy:
        return list(range(len(messages)))
    if not isinstance(policy, (str, Mapping)):
        return []
    req: dict[str, Any] = {
        "op": "batch",
        "policy": dict(policy) if isinstance(policy, Mapping) else policy,
        "scope": scope,
        "docs": list(messages),
    }
    try:
        res = eval_sns_filter(req)
        return [int(i) for i in res]
    except WasmKernelError:
        return []


def compile_pubsub_filter(
    policy: Mapping[str, Any] | str | None,
    *,
    scope: str = "MessageAttributes",
) -> str:
    """Compile supported SNS MessageAttributes policies into a Cloud Pub/Sub Filter string (<= 256 UTF-8 bytes)."""
    if not policy or scope == "MessageBody":
        return ""
    if not isinstance(policy, (str, Mapping)):
        return ""
    req: dict[str, Any] = {
        "op": "compile",
        "policy": dict(policy) if isinstance(policy, Mapping) else policy,
        "scope": scope,
    }
    try:
        res = eval_sns_filter(req)
    except WasmKernelError:
        return ""
    if isinstance(res, Mapping) and res.get("ok"):
        compiled = str(res.get("compiled", ""))
        if len(compiled.encode("utf-8")) <= MAX_PUBSUB_FILTER_BYTES:
            return compiled
    return ""

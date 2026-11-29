"""Azure Functions Stage 2 adapters (HTTP, Cosmos Change Feed, Event Grid webhook)."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from gcp_migration_bridges.core import AuditActor, BridgeClient, SchemaMode, parse_schema_mode, schema_mode_from_env

from .client import HttpShimResponse, NativeInvocation

_STRICT_MAX_SYNC_BYTES = 6 * 1024 * 1024


def _header_ci(headers: Mapping[str, str], name: str, default: str = "") -> str:
    target = name.lower()
    for k, v in headers.items():
        if k.lower() == target:
            return v
    return default


@dataclass
class BridgeFunctionContext(BridgeClient[NativeInvocation]):
    """Azure Functions-compatible context exposing `.native` GCP invocation details."""

    invocation_id: str
    function_name: str
    trace_context: str

    def __init__(
        self,
        native_invocation: NativeInvocation,
        *,
        invocation_id: str | None = None,
        function_name: str = "azure-function",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        resolved_mode = (
            schema_mode_from_env()
            if schema_mode is None
            else (parse_schema_mode(schema_mode) if isinstance(schema_mode, str) else schema_mode)
        )
        super().__init__(native_invocation, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self.invocation_id = invocation_id or _header_ci(native_invocation.headers, "ce-id") or str(uuid.uuid4())
        self.function_name = function_name
        self.trace_context = _header_ci(native_invocation.headers, "traceparent") or _header_ci(
            native_invocation.headers, "X-Cloud-Trace-Context"
        )

    def _clone_with_actor(self, actor: AuditActor) -> BridgeFunctionContext:
        return BridgeFunctionContext(
            self._native,
            invocation_id=self.invocation_id,
            function_name=self.function_name,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )


def _apply_actor_if_present(ctx: BridgeFunctionContext, req: NativeInvocation) -> AuditActor | None:
    sub = _header_ci(req.headers, "ce-actorsubject")
    if sub:
        return AuditActor(actor=sub)
    return ctx.bound_audit_actor


def _invoke_with_actor(ctx: BridgeFunctionContext, req: NativeInvocation, fn: Callable[[], Any]) -> Any:
    actor = _apply_actor_if_present(ctx, req)
    if actor is not None:
        with ctx.with_audit_actor(actor):
            return fn()
    return fn()


def _apply_strict_azure_headers(resp: HttpShimResponse, ctx: BridgeFunctionContext) -> HttpShimResponse:
    if ctx.schema_mode != SchemaMode.STRICT_ENVELOPE:
        return resp
    hdrs = dict(resp.headers)
    if "x-ms-invocation-id" not in {k.lower() for k in hdrs}:
        hdrs["x-ms-invocation-id"] = ctx.invocation_id
    return HttpShimResponse(
        status_code=resp.status_code,
        headers=hdrs,
        body=resp.body,
        cookies=resp.cookies,
        multi_value_headers=resp.multi_value_headers,
    )


def adapt_azure_http(
    handler: Callable[[NativeInvocation, BridgeFunctionContext], Any],
    *,
    function_name: str = "http-trigger",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an Azure Functions HTTP trigger onto Cloud Run HTTP requests."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = BridgeFunctionContext(
            req,
            function_name=function_name,
            schema_mode=schema_mode,
            bound_audit_actor=bound_audit_actor,
        )
        if ctx.schema_mode == SchemaMode.STRICT_ENVELOPE and len(req.body) > _STRICT_MAX_SYNC_BYTES:
            return HttpShimResponse(
                status_code=413,
                headers={"content-type": "application/json"},
                body=b'{"error":"request payload exceeds 6 MiB strict envelope limit"}',
            )
        try:
            res = _invoke_with_actor(ctx, req, lambda: handler(req, ctx))
            if isinstance(res, HttpShimResponse):
                return _apply_strict_azure_headers(res, ctx)
            return _apply_strict_azure_headers(
                HttpShimResponse(
                    status_code=200,
                    headers={"content-type": "application/json"},
                    body=json.dumps(res if res is not None else {"status": "ok"}).encode("utf-8"),
                ),
                ctx,
            )
        except Exception:
            return HttpShimResponse(
                500,
                {"content-type": "application/json"},
                json.dumps({"error": "InternalError", "message": "handler failed"}).encode("utf-8"),
            )

    return _adapter


def adapt_azure_cosmos(
    handler: Callable[[list[dict[str, Any]], BridgeFunctionContext], Any],
    *,
    function_name: str = "cosmos-trigger",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an Azure Functions CosmosDBTrigger onto Change Feed / Eventarc payloads."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = BridgeFunctionContext(
            req,
            function_name=function_name,
            schema_mode=schema_mode,
            bound_audit_actor=bound_audit_actor,
        )
        try:
            parsed = json.loads(req.body.decode("utf-8")) if req.body.strip() else []
            if not isinstance(parsed, (Mapping, list)):
                raise ValueError("cosmos trigger payload must be a JSON object or array")
        except Exception:
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid cosmos trigger JSON"}')
        if isinstance(parsed, Mapping):
            if "Documents" in parsed and parsed["Documents"] is not None:
                if not isinstance(parsed["Documents"], list):
                    return HttpShimResponse(
                        400,
                        {"content-type": "application/json"},
                        b'{"error":"invalid cosmos trigger Documents"}',
                    )
                docs = list(parsed["Documents"])
            else:
                docs = [dict(parsed)]
        else:
            docs = list(parsed)
        try:
            res = _invoke_with_actor(ctx, req, lambda: handler(docs, ctx))
            return HttpShimResponse(
                200,
                {"content-type": "application/json"},
                json.dumps(res if res is not None else {"status": "processed", "documents": len(docs)}).encode("utf-8"),
            )
        except Exception:
            return HttpShimResponse(
                500,
                {"content-type": "application/json"},
                json.dumps({"error": "InternalError", "message": "handler failed"}).encode("utf-8"),
            )

    return _adapter


def adapt_azure_eventgrid_webhook(
    handler: Callable[[list[dict[str, Any]], BridgeFunctionContext], Any],
    *,
    function_name: str = "eventgrid-webhook",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an Azure Functions Event Grid webhook trigger with SubscriptionValidation handshake."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        if req.method.upper() == "OPTIONS":
            origin = _header_ci(req.headers, "WebHook-Request-Origin", "*")
            return HttpShimResponse(
                200,
                {"WebHook-Allowed-Origin": origin, "WebHook-Allowed-Rate": "*"},
                b"",
            )
        try:
            parsed = json.loads(req.body.decode("utf-8"))
            if not isinstance(parsed, (Mapping, list)):
                raise ValueError("webhook payload must be a JSON object or array")
        except Exception:
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid webhook JSON"}')

        events = parsed if isinstance(parsed, list) else [parsed]
        is_validation_header = _header_ci(req.headers, "aeg-event-type").lower() == "subscriptionvalidation"
        for ev in events:
            if not isinstance(ev, Mapping):
                return HttpShimResponse(
                    400,
                    {"content-type": "application/json"},
                    b'{"error":"invalid webhook event object"}',
                )
            raw_ev_type = ev.get("eventType")
            if raw_ev_type is not None and not isinstance(raw_ev_type, str):
                return HttpShimResponse(
                    400,
                    {"content-type": "application/json"},
                    b'{"error":"invalid webhook eventType"}',
                )
            raw_data = ev.get("data")
            if raw_data is not None and not isinstance(raw_data, Mapping):
                return HttpShimResponse(
                    400,
                    {"content-type": "application/json"},
                    b'{"error":"invalid webhook event data"}',
                )
            if raw_ev_type == "Microsoft.EventGrid.SubscriptionValidationEvent" or is_validation_header:
                if isinstance(raw_data, Mapping) and "validationCode" in raw_data and raw_data["validationCode"] is not None:
                    raw_code = raw_data["validationCode"]
                    if not isinstance(raw_code, str):
                        return HttpShimResponse(
                            400,
                            {"content-type": "application/json"},
                            b'{"error":"invalid webhook validationCode"}',
                        )
                    if raw_code:
                        return HttpShimResponse(
                            200,
                            {"content-type": "application/json"},
                            json.dumps({"validationResponse": raw_code}).encode("utf-8"),
                        )

        ctx = BridgeFunctionContext(
            req,
            function_name=function_name,
            schema_mode=schema_mode,
            bound_audit_actor=bound_audit_actor,
        )
        try:
            res = _invoke_with_actor(ctx, req, lambda: handler(events, ctx))
            return HttpShimResponse(
                200,
                {"content-type": "application/json"},
                json.dumps(res if res is not None else {"status": "accepted", "count": len(events)}).encode("utf-8"),
            )
        except Exception:
            return HttpShimResponse(
                500,
                {"content-type": "application/json"},
                json.dumps({"error": "InternalError", "message": "handler failed"}).encode("utf-8"),
            )

    return _adapter

"""AWS Lambda Stage 2 adapters (APIGW v2/v1, SQS, S3, DynamoDB Streams, EventBridge)."""

from __future__ import annotations

import base64
import binascii
import json
import time
import urllib.parse
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from gcp_migration_bridges.core import (
    AuditActor,
    BridgeClient,
    SchemaMode,
    format_xray_trace_id,
    parse_cloud_trace_context,
    parse_schema_mode,
    parse_w3c_traceparent,
    schema_mode_from_env,
)

from .client import HttpShimResponse, NativeInvocation

_STRICT_MAX_SYNC_BYTES = 6 * 1024 * 1024

_BINARY_CT_PREFIXES = (
    "application/octet-stream",
    "image/",
    "audio/",
    "video/",
    "application/protobuf",
    "application/x-protobuf",
    "multipart/form-data",
    "application/pdf",
    "application/zip",
)


def _header_ci(headers: Mapping[str, str], name: str, default: str = "") -> str:
    target = name.lower()
    for k, v in headers.items():
        if k.lower() == target:
            return v
    return default


def _is_binary(content_type: str, body: bytes) -> bool:
    ct = content_type.lower().strip()
    if any(ct.startswith(p) for p in _BINARY_CT_PREFIXES):
        return True
    try:
        body.decode("utf-8")
        return False
    except UnicodeDecodeError:
        return True


def encode_s3_object_key(key: str) -> str:
    """URL-encode S3 object key segments matching AWS S3 notifications (+ -> %2B)."""
    return "/".join(urllib.parse.quote_plus(seg) for seg in key.split("/"))


def _firestore_value_to_ddb(val: Mapping[str, Any]) -> dict[str, Any] | None:
    if "stringValue" in val:
        return {"S": str(val["stringValue"])}
    if "integerValue" in val:
        return {"N": str(val["integerValue"])}
    if "doubleValue" in val:
        return {"N": str(val["doubleValue"])}
    if "booleanValue" in val:
        return {"BOOL": bool(val["booleanValue"])}
    if "nullValue" in val:
        return {"NULL": True}
    if "bytesValue" in val:
        return {"B": str(val["bytesValue"])}
    if "timestampValue" in val:
        return {"S": str(val["timestampValue"])}
    if "referenceValue" in val:
        return {"S": str(val["referenceValue"])}
    if "arrayValue" in val:
        arr = val.get("arrayValue")
        items = []
        if isinstance(arr, Mapping):
            raw_vals = arr.get("values")
            if isinstance(raw_vals, list):
                for item in raw_vals:
                    if isinstance(item, Mapping):
                        conv = _firestore_value_to_ddb(item)
                        if conv is not None:
                            items.append(conv)
        return {"L": items}
    if "mapValue" in val:
        mv = val.get("mapValue")
        sub_fields = mv.get("fields") if isinstance(mv, Mapping) else None
        return {"M": _firestore_fields_to_ddb(sub_fields if isinstance(sub_fields, Mapping) else {})}
    return None


def _firestore_fields_to_ddb(fields: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, raw in fields.items():
        if isinstance(raw, Mapping):
            conv = _firestore_value_to_ddb(raw)
            if conv is not None:
                out[k] = conv
    return out


@dataclass
class LambdaContext(BridgeClient[NativeInvocation]):
    """AWS Lambda-compatible context exposing `.native` GCP invocation details."""

    aws_request_id: str
    invoked_function_arn: str
    function_name: str
    function_version: str = "$LATEST"
    memory_limit_in_mb: int = 512
    deadline_epoch_ms: int = 0
    xray_trace_id: str = ""

    def __init__(
        self,
        native_invocation: NativeInvocation,
        *,
        aws_request_id: str | None = None,
        invoked_function_arn: str = "arn:aws:lambda:us-east-1:000000000000:function:shim:$LATEST",
        function_name: str = "shim",
        function_version: str = "$LATEST",
        memory_limit_in_mb: int = 512,
        timeout_seconds: int = 300,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        resolved_mode = (
            schema_mode_from_env()
            if schema_mode is None
            else (parse_schema_mode(schema_mode) if isinstance(schema_mode, str) else schema_mode)
        )
        super().__init__(native_invocation, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self.aws_request_id = aws_request_id or _header_ci(native_invocation.headers, "ce-id") or str(uuid.uuid4())
        self.invoked_function_arn = invoked_function_arn
        self.function_name = function_name
        self.function_version = function_version
        self.memory_limit_in_mb = memory_limit_in_mb
        self.deadline_epoch_ms = int(time.time() * 1000) + timeout_seconds * 1000
        self.xray_trace_id = _resolve_xray_trace(native_invocation.headers)

    def _clone_with_actor(self, actor: AuditActor) -> LambdaContext:
        ctx = LambdaContext(
            self._native,
            aws_request_id=self.aws_request_id,
            invoked_function_arn=self.invoked_function_arn,
            function_name=self.function_name,
            function_version=self.function_version,
            memory_limit_in_mb=self.memory_limit_in_mb,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )
        ctx.deadline_epoch_ms = self.deadline_epoch_ms
        return ctx

    def get_remaining_time_in_millis(self) -> int:
        return max(0, self.deadline_epoch_ms - int(time.time() * 1000))


def _resolve_xray_trace(headers: Mapping[str, str]) -> str:
    tp = _header_ci(headers, "traceparent")
    if tp:
        try:
            return format_xray_trace_id(parse_w3c_traceparent(tp))
        except Exception:
            pass
    ct = _header_ci(headers, "X-Cloud-Trace-Context")
    if ct:
        try:
            return format_xray_trace_id(parse_cloud_trace_context(ct))
        except Exception:
            pass
    return _header_ci(headers, "X-Amzn-Trace-Id")


def _build_context_from_request(
    req: NativeInvocation,
    *,
    function_name: str,
    aws_region: str,
    aws_account_id: str,
    schema_mode: SchemaMode | str | None,
    actor: AuditActor | None,
) -> LambdaContext:
    arn = f"arn:aws:lambda:{aws_region}:{aws_account_id}:function:{function_name}:$LATEST"
    return LambdaContext(
        req,
        invoked_function_arn=arn,
        function_name=function_name,
        schema_mode=schema_mode,
        bound_audit_actor=actor,
    )


def _apply_actor_if_present(ctx: LambdaContext, req: NativeInvocation) -> AuditActor | None:
    sub = _header_ci(req.headers, "ce-actorsubject")
    if sub:
        return AuditActor(actor=sub)
    return ctx.bound_audit_actor


def _invoke_with_actor(ctx: LambdaContext, req: NativeInvocation, fn: Callable[[], Any]) -> Any:
    actor = _apply_actor_if_present(ctx, req)
    if actor is not None:
        with ctx.with_audit_actor(actor):
            return fn()
    return fn()


def _apply_strict_http_headers(resp: HttpShimResponse, ctx: LambdaContext) -> HttpShimResponse:
    if ctx.schema_mode != SchemaMode.STRICT_ENVELOPE:
        return resp
    hdrs = dict(resp.headers)
    lower_keys = {k.lower() for k in hdrs}
    if "x-amzn-requestid" not in lower_keys:
        hdrs["x-amzn-requestid"] = ctx.aws_request_id
    if ctx.xray_trace_id and "x-amzn-trace-id" not in lower_keys:
        hdrs["x-amzn-trace-id"] = ctx.xray_trace_id
    return HttpShimResponse(
        status_code=resp.status_code,
        headers=hdrs,
        body=resp.body,
        cookies=resp.cookies,
        multi_value_headers=resp.multi_value_headers,
    )


def _parse_apigw_response(raw: Any) -> HttpShimResponse:
    if isinstance(raw, Mapping) and "statusCode" in raw:
        status_code = int(raw.get("statusCode", 200))
        hdrs = {str(k): str(v) for k, v in (raw.get("headers") or {}).items()}
        mvh = {str(k): [str(x) for x in v] for k, v in (raw.get("multiValueHeaders") or {}).items()}
        cookies = tuple(str(c) for c in (raw.get("cookies") or []))
        body_val = raw.get("body", "")
        if body_val is None:
            body_bytes = b""
        elif isinstance(body_val, str):
            body_bytes = base64.b64decode(body_val) if raw.get("isBase64Encoded") else body_val.encode("utf-8")
        else:
            body_bytes = json.dumps(body_val).encode("utf-8")
        return HttpShimResponse(
            status_code=status_code,
            headers=hdrs,
            body=body_bytes,
            cookies=cookies,
            multi_value_headers=mvh,
        )
    return HttpShimResponse(
        status_code=200,
        headers={"content-type": "application/json"},
        body=json.dumps(raw).encode("utf-8"),
    )


def adapt_lambda_http_v2(
    handler: Callable[[dict[str, Any], LambdaContext], Any],
    *,
    function_name: str = "shim",
    aws_region: str = "us-east-1",
    aws_account_id: str = "000000000000",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an AWS Lambda API Gateway v2 handler onto Cloud Run HTTP requests."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = _build_context_from_request(
            req,
            function_name=function_name,
            aws_region=aws_region,
            aws_account_id=aws_account_id,
            schema_mode=schema_mode,
            actor=bound_audit_actor,
        )
        if ctx.schema_mode == SchemaMode.STRICT_ENVELOPE and len(req.body) > _STRICT_MAX_SYNC_BYTES:
            return HttpShimResponse(
                status_code=413,
                headers={"content-type": "application/json"},
                body=b'{"error":"request payload exceeds 6 MiB strict envelope limit"}',
            )
        lower_hdrs = {k.lower(): v for k, v in req.headers.items()}
        cookie_hdr = lower_hdrs.get("cookie", "")
        cookies = [c.strip() for c in cookie_hdr.split(";") if c.strip()] if cookie_hdr else []
        ct = lower_hdrs.get("content-type", "")
        is_b64 = _is_binary(ct, req.body)
        body_str = base64.b64encode(req.body).decode("ascii") if is_b64 else req.body.decode("utf-8")
        qs_parsed = urllib.parse.parse_qs(req.query_string, keep_blank_values=True)
        qs_params = {k: ",".join(v) for k, v in qs_parsed.items()}

        event: dict[str, Any] = {
            "version": "2.0",
            "routeKey": "$default",
            "rawPath": req.path or "/",
            "rawQueryString": req.query_string,
            "cookies": cookies,
            "headers": lower_hdrs,
            "isBase64Encoded": is_b64,
            "body": body_str,
            "requestContext": {
                "accountId": aws_account_id,
                "apiId": "gcp-cloudrun-shim",
                "http": {
                    "method": req.method,
                    "path": req.path or "/",
                    "protocol": "HTTP/1.1",
                    "sourceIp": lower_hdrs.get("x-forwarded-for", "127.0.0.1").split(",")[0].strip(),
                    "userAgent": lower_hdrs.get("user-agent", ""),
                },
                "requestId": ctx.aws_request_id,
                "routeKey": "$default",
                "stage": "$default",
            },
        }
        if qs_params:
            event["queryStringParameters"] = qs_params

        try:
            out = _invoke_with_actor(ctx, req, lambda: handler(event, ctx))
            return _apply_strict_http_headers(_parse_apigw_response(out), ctx)
        except Exception:
            return HttpShimResponse(
                status_code=502,
                headers={"content-type": "application/json"},
                body=b'{"error":"function invocation failed"}',
            )

    return _adapter


def adapt_lambda_http_v1(
    handler: Callable[[dict[str, Any], LambdaContext], Any],
    *,
    function_name: str = "shim",
    aws_region: str = "us-east-1",
    aws_account_id: str = "000000000000",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an AWS Lambda API Gateway v1 / ALB handler onto Cloud Run HTTP requests."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = _build_context_from_request(
            req,
            function_name=function_name,
            aws_region=aws_region,
            aws_account_id=aws_account_id,
            schema_mode=schema_mode,
            actor=bound_audit_actor,
        )
        if ctx.schema_mode == SchemaMode.STRICT_ENVELOPE and len(req.body) > _STRICT_MAX_SYNC_BYTES:
            return HttpShimResponse(
                status_code=413,
                headers={"content-type": "application/json"},
                body=b'{"error":"request payload exceeds 6 MiB strict envelope limit"}',
            )
        lower_hdrs = {k.lower(): v for k, v in req.headers.items()}
        multi_hdrs = {k.lower(): [v] for k, v in req.headers.items()}
        ct = lower_hdrs.get("content-type", "")
        is_b64 = _is_binary(ct, req.body)
        body_str = base64.b64encode(req.body).decode("ascii") if is_b64 else req.body.decode("utf-8")
        qs_multi = urllib.parse.parse_qs(req.query_string, keep_blank_values=True)
        qs_single = {k: v[0] for k, v in qs_multi.items() if v}

        event: dict[str, Any] = {
            "resource": "/{proxy+}",
            "path": req.path or "/",
            "httpMethod": req.method,
            "headers": lower_hdrs,
            "multiValueHeaders": multi_hdrs,
            "queryStringParameters": qs_single or None,
            "multiValueQueryStringParameters": qs_multi or None,
            "body": body_str,
            "isBase64Encoded": is_b64,
            "requestContext": {
                "accountId": aws_account_id,
                "requestId": ctx.aws_request_id,
                "httpMethod": req.method,
                "path": req.path or "/",
                "identity": {"sourceIp": "127.0.0.1", "userAgent": lower_hdrs.get("user-agent", "")},
            },
        }
        try:
            out = _invoke_with_actor(ctx, req, lambda: handler(event, ctx))
            return _apply_strict_http_headers(_parse_apigw_response(out), ctx)
        except Exception:
            return HttpShimResponse(
                status_code=502,
                headers={"content-type": "application/json"},
                body=b'{"error":"function invocation failed"}',
            )

    return _adapter


def adapt_lambda_sqs_handler(
    handler: Callable[[dict[str, Any], LambdaContext], Any],
    *,
    function_name: str = "shim",
    aws_region: str = "us-east-1",
    aws_account_id: str = "000000000000",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an AWS Lambda SQS handler (including batchItemFailures) onto Cloud Pub/Sub Push."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = _build_context_from_request(
            req,
            function_name=function_name,
            aws_region=aws_region,
            aws_account_id=aws_account_id,
            schema_mode=schema_mode,
            actor=bound_audit_actor,
        )
        try:
            payload = json.loads(req.body.decode("utf-8"))
            if not isinstance(payload, Mapping):
                raise ValueError("Pub/Sub payload must be a JSON object")
        except Exception:
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid Pub/Sub JSON"}')

        raw_msg = payload.get("message")
        if raw_msg is not None and not isinstance(raw_msg, Mapping):
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid Pub/Sub message"}')
        msg = raw_msg if isinstance(raw_msg, Mapping) else {}

        raw_data = msg.get("data")
        if raw_data is None or raw_data == "":
            decoded = ""
        elif not isinstance(raw_data, str):
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid base64 message.data"}')
        else:
            try:
                decoded = base64.b64decode(raw_data, validate=True).decode("utf-8")
            except (binascii.Error, ValueError, UnicodeDecodeError):
                return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid base64 message.data"}')

        raw_attrs = msg.get("attributes")
        if raw_attrs is not None and not isinstance(raw_attrs, Mapping):
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid Pub/Sub attributes"}')

        msg_id = str(msg.get("messageId") or ctx.aws_request_id)
        raw_attempt = payload.get("deliveryAttempt")
        if raw_attempt is None:
            delivery_attempt = 1
        elif isinstance(raw_attempt, bool) or not isinstance(raw_attempt, int):
            return HttpShimResponse(
                400, {"content-type": "application/json"}, b'{"error":"invalid Pub/Sub deliveryAttempt"}'
            )
        else:
            delivery_attempt = raw_attempt
        attrs: dict[str, str] = {"ApproximateReceiveCount": str(delivery_attempt)}
        if msg.get("orderingKey"):
            attrs["MessageGroupId"] = str(msg["orderingKey"])
        if ctx.schema_mode == SchemaMode.STRICT_ENVELOPE:
            attrs["MessageEnvelopeMode"] = "STRICT_ENVELOPE"
        else:
            try:
                inner = json.loads(decoded)
                if isinstance(inner, Mapping) and inner.get("Type") == "Notification" and isinstance(inner.get("Message"), str):
                    decoded = inner["Message"]
            except Exception:
                pass
        msg_attrs = {
            str(k): {"stringValue": str(v), "dataType": "String"}
            for k, v in (raw_attrs.items() if isinstance(raw_attrs, Mapping) else ())
        }

        event = {
            "Records": [
                {
                    "messageId": msg_id,
                    "receiptHandle": f"pubsub-push-{msg_id}",
                    "body": decoded,
                    "attributes": attrs,
                    "messageAttributes": msg_attrs,
                    "eventSource": "aws:sqs",
                    "awsRegion": aws_region,
                }
            ]
        }
        try:
            res = _invoke_with_actor(ctx, req, lambda: handler(event, ctx))
            if isinstance(res, Mapping) and res.get("batchItemFailures"):
                return HttpShimResponse(
                    500,
                    {"content-type": "application/json"},
                    json.dumps(res).encode("utf-8"),
                )
            return HttpShimResponse(
                200,
                {"content-type": "application/json"},
                json.dumps(res if res is not None else {"status": "ok"}).encode("utf-8"),
            )
        except Exception:
            return HttpShimResponse(500, {"content-type": "application/json"}, b'{"error":"sqs handler failed"}')

    return _adapter


def _extract_safe_int(raw: Any) -> int:
    if isinstance(raw, bool):
        return 0
    if isinstance(raw, (int, float)):
        try:
            return int(raw)
        except (ValueError, OverflowError):
            return 0
    if isinstance(raw, str):
        try:
            return int(raw.strip())
        except ValueError:
            return 0
    return 0


def adapt_lambda_s3_handler(
    handler: Callable[[dict[str, Any], LambdaContext], Any],
    *,
    function_name: str = "shim",
    aws_region: str = "us-east-1",
    aws_account_id: str = "000000000000",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an AWS Lambda S3 handler onto Eventarc GCS CloudEvents (%2B key safe)."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = _build_context_from_request(
            req,
            function_name=function_name,
            aws_region=aws_region,
            aws_account_id=aws_account_id,
            schema_mode=schema_mode,
            actor=bound_audit_actor,
        )
        try:
            obj = json.loads(req.body.decode("utf-8"))
            if not isinstance(obj, Mapping):
                raise ValueError("CloudEvent payload must be a JSON object")
        except Exception:
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid CloudEvent JSON"}')

        if ctx.schema_mode == SchemaMode.STRICT_ENVELOPE and isinstance(obj, Mapping) and obj.get("Event") == "s3:TestEvent":
            return HttpShimResponse(200, {"content-type": "application/json"}, b'{"event":"s3:TestEvent"}')

        ce_type = _header_ci(req.headers, "ce-type", "google.cloud.storage.object.v1.finalized")
        ev_name = "ObjectRemoved:Delete" if ce_type.endswith(".deleted") else "ObjectCreated:Put"
        raw_bucket = obj.get("bucket")
        bucket_name = "" if raw_bucket is None else str(raw_bucket)
        raw_name = obj.get("name")
        obj_name = "" if raw_name is None else str(raw_name)
        raw_gen = obj.get("generation")
        generation = "" if raw_gen is None else str(raw_gen)
        s3_block: dict[str, Any] = {
            "s3SchemaVersion": "1.0",
            "bucket": {"name": bucket_name, "arn": f"arn:aws:s3:::{bucket_name}"},
            "object": {
                "key": encode_s3_object_key(obj_name),
                "size": _extract_safe_int(obj.get("size")),
                "versionId": generation,
            },
        }
        if ctx.schema_mode == SchemaMode.STRICT_ENVELOPE:
            s3_block["configurationId"] = "strict-envelope"
        event = {
            "Records": [
                {
                    "eventVersion": "2.1",
                    "eventSource": "aws:s3",
                    "awsRegion": aws_region,
                    "eventName": ev_name,
                    "s3": s3_block,
                }
            ]
        }
        try:
            res = _invoke_with_actor(ctx, req, lambda: handler(event, ctx))
            return HttpShimResponse(200, {"content-type": "application/json"}, json.dumps(res or {}).encode("utf-8"))
        except Exception:
            return HttpShimResponse(500, {"content-type": "application/json"}, b'{"error":"s3 handler failed"}')

    return _adapter


def adapt_lambda_dynamodb_handler(
    handler: Callable[[dict[str, Any], LambdaContext], Any],
    *,
    function_name: str = "shim",
    aws_region: str = "us-east-1",
    aws_account_id: str = "000000000000",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an AWS Lambda DynamoDB Streams handler onto Eventarc Firestore CloudEvents."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = _build_context_from_request(
            req,
            function_name=function_name,
            aws_region=aws_region,
            aws_account_id=aws_account_id,
            schema_mode=schema_mode,
            actor=bound_audit_actor,
        )
        try:
            doc_ev = json.loads(req.body.decode("utf-8"))
            if not isinstance(doc_ev, Mapping):
                raise ValueError("CloudEvent payload must be a JSON object")
        except Exception:
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid CloudEvent JSON"}')

        raw_val = doc_ev.get("value")
        if raw_val is not None and not isinstance(raw_val, Mapping):
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid CloudEvent value"}')
        raw_old = doc_ev.get("oldValue")
        if raw_old is not None and not isinstance(raw_old, Mapping):
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid CloudEvent oldValue"}')

        raw_new_fields = raw_val.get("fields") if isinstance(raw_val, Mapping) else None
        if raw_new_fields is not None and not isinstance(raw_new_fields, Mapping):
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid CloudEvent value.fields"}')
        raw_old_fields = raw_old.get("fields") if isinstance(raw_old, Mapping) else None
        if raw_old_fields is not None and not isinstance(raw_old_fields, Mapping):
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid CloudEvent oldValue.fields"}')

        new_fields = raw_new_fields if isinstance(raw_new_fields, Mapping) else {}
        old_fields = raw_old_fields if isinstance(raw_old_fields, Mapping) else {}
        new_img = _firestore_fields_to_ddb(new_fields) if new_fields else None
        old_img = _firestore_fields_to_ddb(old_fields) if old_fields else None
        ev_name = "INSERT" if (new_img and not old_img) else ("REMOVE" if (old_img and not new_img) else "MODIFY")
        ddb_rec: dict[str, Any] = {"StreamViewType": "NEW_AND_OLD_IMAGES"}
        if new_img is not None:
            ddb_rec["NewImage"] = new_img
        if old_img is not None:
            ddb_rec["OldImage"] = old_img

        event = {
            "Records": [
                {
                    "eventID": ctx.aws_request_id,
                    "eventName": ev_name,
                    "eventVersion": "1.1",
                    "eventSource": "aws:dynamodb",
                    "awsRegion": aws_region,
                    "dynamodb": ddb_rec,
                }
            ]
        }
        try:
            res = _invoke_with_actor(ctx, req, lambda: handler(event, ctx))
            return HttpShimResponse(200, {"content-type": "application/json"}, json.dumps(res or {}).encode("utf-8"))
        except Exception:
            return HttpShimResponse(500, {"content-type": "application/json"}, b'{"error":"dynamodb handler failed"}')

    return _adapter


def adapt_lambda_eventbridge_handler(
    handler: Callable[[dict[str, Any], LambdaContext], Any],
    *,
    function_name: str = "shim",
    aws_region: str = "us-east-1",
    aws_account_id: str = "000000000000",
    schema_mode: SchemaMode | str | None = None,
    bound_audit_actor: AuditActor | None = None,
) -> Callable[[NativeInvocation], HttpShimResponse]:
    """Adapt an AWS Lambda EventBridge handler onto custom Eventarc / Scheduler CloudEvents."""

    def _adapter(req: NativeInvocation) -> HttpShimResponse:
        ctx = _build_context_from_request(
            req,
            function_name=function_name,
            aws_region=aws_region,
            aws_account_id=aws_account_id,
            schema_mode=schema_mode,
            actor=bound_audit_actor,
        )
        try:
            detail = json.loads(req.body.decode("utf-8")) if req.body.strip() else {}
        except Exception:
            return HttpShimResponse(400, {"content-type": "application/json"}, b'{"error":"invalid CloudEvent JSON"}')

        event = {
            "version": "0",
            "id": ctx.aws_request_id,
            "detail-type": _header_ci(req.headers, "ce-type", "Scheduled Event"),
            "source": _header_ci(req.headers, "ce-source", "aws.events"),
            "account": aws_account_id,
            "region": aws_region,
            "detail": detail,
        }
        try:
            res = _invoke_with_actor(ctx, req, lambda: handler(event, ctx))
            return HttpShimResponse(200, {"content-type": "application/json"}, json.dumps(res or {}).encode("utf-8"))
        except Exception:
            return HttpShimResponse(500, {"content-type": "application/json"}, b'{"error":"eventbridge handler failed"}')

    return _adapter

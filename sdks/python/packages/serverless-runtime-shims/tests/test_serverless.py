"""Tests for Python Stage 2 Serverless Runtime Shims SDK."""

from __future__ import annotations

import base64
import json
import urllib.parse

from gcp_migration_bridges.core import ATTR_CE_ACTOR_SUBJECT, SchemaMode
from gcp_migration_bridges.serverless import (
    NativeInvocation,
    ServerlessShimClient,
    adapt_azure_cosmos,
    adapt_azure_eventgrid_webhook,
    adapt_azure_http,
    adapt_lambda_dynamodb_handler,
    adapt_lambda_eventbridge_handler,
    adapt_lambda_http_v1,
    adapt_lambda_http_v2,
    adapt_lambda_s3_handler,
    adapt_lambda_sqs_handler,
)


def test_shim_client_native_and_audit_actor() -> None:
    sentinel = object()
    base = ServerlessShimClient(sentinel, schema_mode=SchemaMode.STRICT_ENVELOPE)
    assert base.native is sentinel
    assert base.schema_mode == SchemaMode.STRICT_ENVELOPE

    scoped = base.for_audit_actor("dev@corp.com", oidc_token="secret-jwt")
    assert scoped is not base
    assert scoped.native is sentinel
    headers = scoped.build_audit_headers(src_op="lambda.Invoke")
    assert headers.pubsub_attributes[ATTR_CE_ACTOR_SUBJECT] == "dev@corp.com"
    assert "secret-jwt" not in repr(scoped.bound_audit_actor)


def test_lambda_http_v2_v1_and_sqs_s3_ddb_eb_adapters() -> None:
    # APIGW v2 binary + shorthand
    app_v2 = adapt_lambda_http_v2(lambda ev, ctx: {
        "isBase64": ev["isBase64Encoded"],
        "cookies": ev["cookies"],
        "trace": ctx.xray_trace_id,
        "rawMethod": ctx.native.method,
    })
    res_v2 = app_v2(NativeInvocation(
        method="POST",
        path="/bin",
        query_string="k=v",
        headers={
            "Content-Type": "application/octet-stream",
            "Cookie": "s=1; t=2",
            "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        },
        body=b"\x00\x01\xff",
    ))
    assert res_v2.status_code == 200
    doc = json.loads(res_v2.body.decode("utf-8"))
    assert doc["isBase64"] is True
    assert doc["cookies"] == ["s=1", "t=2"]
    assert "4bf92f35" in doc["trace"]
    assert doc["rawMethod"] == "POST"

    # APIGW v1
    app_v1 = adapt_lambda_http_v1(lambda ev, _ctx: {"statusCode": 200, "body": ev["httpMethod"]})
    res_v1 = app_v1(NativeInvocation(method="GET", path="/v1"))
    assert res_v1.status_code == 200
    assert res_v1.body == b"GET"

    # SQS batchItemFailures -> 500
    app_sqs = adapt_lambda_sqs_handler(
        lambda ev, _ctx: {"batchItemFailures": [{"itemIdentifier": ev["Records"][0]["messageId"]}]}
    )
    ps_body = json.dumps({"message": {"data": base64.b64encode(b"hi").decode(), "messageId": "m-1", "orderingKey": "g"}}).encode()
    res_sqs = app_sqs(NativeInvocation(body=ps_body))
    assert res_sqs.status_code == 500

    # S3 %2B fidelity
    captured_keys: list[str] = []
    app_s3 = adapt_lambda_s3_handler(lambda ev, _ctx: captured_keys.append(ev["Records"][0]["s3"]["object"]["key"]))
    res_s3 = app_s3(NativeInvocation(body=json.dumps({"bucket": "b", "name": "dir/a+b c/café.txt", "size": "12"}).encode()))
    assert res_s3.status_code == 200
    assert "%2B" in captured_keys[0].upper()
    assert urllib.parse.unquote_plus(captured_keys[0]) == "dir/a+b c/café.txt"

    # DynamoDB & EventBridge
    app_ddb = adapt_lambda_dynamodb_handler(lambda ev, _ctx: ev["Records"][0]["dynamodb"]["NewImage"]["status"])
    res_ddb = app_ddb(NativeInvocation(body=json.dumps({"value": {"fields": {"status": {"stringValue": "PAID"}}}}).encode()))
    assert res_ddb.status_code == 200
    assert json.loads(res_ddb.body) == {"S": "PAID"}

    app_eb = adapt_lambda_eventbridge_handler(lambda ev, _ctx: {"ver": ev["version"], "dt": ev["detail-type"]})
    res_eb = app_eb(NativeInvocation(headers={"ce-type": "com.acme.ev"}, body=b'{"a":1}'))
    assert json.loads(res_eb.body) == {"ver": "0", "dt": "com.acme.ev"}


def test_azure_adapters() -> None:
    http_app = adapt_azure_http(lambda req, ctx: {"path": req.path, "fn": ctx.function_name})
    r1 = http_app(NativeInvocation(path="/_shim/azure/api/health"))
    assert r1.status_code == 200

    cosmos_app = adapt_azure_cosmos(lambda docs, _ctx: {"count": len(docs)})
    r2 = cosmos_app(NativeInvocation(body=b'[{"id":"1"},{"id":"2"}]'))
    assert json.loads(r2.body)["count"] == 2

    wh_app = adapt_azure_eventgrid_webhook(lambda evs, _ctx: {"n": len(evs)})
    r_opt = wh_app(NativeInvocation(method="OPTIONS", headers={"WebHook-Request-Origin": "eventgrid.azure.net"}))
    assert r_opt.headers["WebHook-Allowed-Origin"] == "eventgrid.azure.net"
    r_val = wh_app(NativeInvocation(
        method="POST",
        headers={"aeg-event-type": "SubscriptionValidation"},
        body=json.dumps([{"eventType": "Microsoft.EventGrid.SubscriptionValidationEvent", "data": {"validationCode": "xyz"}}]).encode(),
    ))
    assert json.loads(r_val.body) == {"validationResponse": "xyz"}


def test_python_close_idempotency_actor_propagation_and_strict_envelope() -> None:
    close_calls = 0

    def _on_close() -> None:
        nonlocal close_calls
        close_calls += 1

    with ServerlessShimClient(object(), on_close=_on_close) as base:
        clone = base.for_audit_actor("clone@corp.com")
        clone.close()
        assert close_calls == 0
        base.close()
        base.close()
        assert close_calls == 1
    assert close_calls == 1

    # ce-actorsubject propagation across all adapters
    for name, fn, inv in [
        ("v1", adapt_lambda_http_v1(lambda _ev, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"})),
        ("sqs", adapt_lambda_sqs_handler(lambda _ev, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"}, body=json.dumps({"message": {"data": ""}}).encode())),
        ("s3", adapt_lambda_s3_handler(lambda _ev, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}, schema_mode=SchemaMode.STRICT_ENVELOPE), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"}, body=b'{"bucket":"b","name":"k"}')),
        ("ddb", adapt_lambda_dynamodb_handler(lambda _ev, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}, schema_mode=SchemaMode.STRICT_ENVELOPE), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"}, body=b'{"value":{"fields":{"x":{"nullValue":null}}}}')),
        ("eb", adapt_lambda_eventbridge_handler(lambda _ev, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}, schema_mode=SchemaMode.STRICT_ENVELOPE), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"}, body=b'{"k":1}')),
        ("az_http", adapt_azure_http(lambda _req, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"})),
        ("az_cosmos", adapt_azure_cosmos(lambda _docs, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"}, body=b'[{"id":"1"}]')),
        ("az_wh", adapt_azure_eventgrid_webhook(lambda _evs, ctx: {"actor": ctx.effective_audit_actor().actor if ctx.effective_audit_actor() else ""}), NativeInvocation(headers={"ce-actorsubject": "a@corp.com"}, body=b'[{"eventType":"Custom.Ev","data":{}}]')),
    ]:
        resp = fn(inv)
        assert resp.status_code == 200, f"{name} failed: {resp}"
        assert json.loads(resp.body)["actor"] == "a@corp.com", name

    # STRICT_ENVELOPE vs BILINGUAL_NATIVE HTTP v2
    v2_bilingual = adapt_lambda_http_v2(lambda _ev, _ctx: {"ok": True}, schema_mode=SchemaMode.BILINGUAL_NATIVE)
    v2_strict = adapt_lambda_http_v2(lambda _ev, _ctx: {"ok": True}, schema_mode=SchemaMode.STRICT_ENVELOPE)
    r_bi = v2_bilingual(NativeInvocation(headers={"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}))
    r_st = v2_strict(NativeInvocation(headers={"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}))
    assert "x-amzn-requestid" not in {k.lower() for k in r_bi.headers}
    assert "x-amzn-requestid" in {k.lower() for k in r_st.headers}
    assert "x-amzn-trace-id" in {k.lower() for k in r_st.headers}
    assert v2_strict(NativeInvocation(body=b"x" * (6 * 1024 * 1024 + 1))).status_code == 413

    # STRICT_ENVELOPE Azure HTTP
    az_strict = adapt_azure_http(lambda _req, _ctx: {"ok": True}, schema_mode=SchemaMode.STRICT_ENVELOPE)
    assert "x-ms-invocation-id" in {k.lower() for k in az_strict(NativeInvocation()).headers}
    assert az_strict(NativeInvocation(body=b"x" * (6 * 1024 * 1024 + 1))).status_code == 413

    # STRICT_ENVELOPE vs BILINGUAL_NATIVE SQS SNS envelope
    sns_env = json.dumps({"Type": "Notification", "Message": "unwrapped-msg"}).encode()
    ps_sns = json.dumps({"message": {"data": base64.b64encode(sns_env).decode()}}).encode()
    sqs_bi = adapt_lambda_sqs_handler(lambda ev, _ctx: {"body": ev["Records"][0]["body"]}, schema_mode=SchemaMode.BILINGUAL_NATIVE)
    sqs_st = adapt_lambda_sqs_handler(lambda ev, _ctx: {"body": ev["Records"][0]["body"], "mode": ev["Records"][0]["attributes"].get("MessageEnvelopeMode")}, schema_mode=SchemaMode.STRICT_ENVELOPE)
    assert json.loads(sqs_bi(NativeInvocation(body=ps_sns)).body)["body"] == "unwrapped-msg"
    st_doc = json.loads(sqs_st(NativeInvocation(body=ps_sns)).body)
    assert json.loads(st_doc["body"])["Type"] == "Notification"
    assert st_doc["mode"] == "STRICT_ENVELOPE"

    # STRICT_ENVELOPE S3 s3:TestEvent + configurationId
    s3_st = adapt_lambda_s3_handler(lambda ev, _ctx: {"cfg": ev["Records"][0]["s3"].get("configurationId")}, schema_mode=SchemaMode.STRICT_ENVELOPE)
    assert json.loads(s3_st(NativeInvocation(body=b'{"Event":"s3:TestEvent"}')).body) == {"event": "s3:TestEvent"}
    assert json.loads(s3_st(NativeInvocation(body=b'{"bucket":"b","name":"k"}')).body)["cfg"] == "strict-envelope"


def test_azure_exception_500_and_null_json_400() -> None:
    def _boom_http(_req: NativeInvocation, _ctx: object) -> dict[str, str]:
        raise RuntimeError("boom")

    def _boom_list(_items: list[dict[str, object]], _ctx: object) -> dict[str, str]:
        raise RuntimeError("boom")

    r_http = adapt_azure_http(_boom_http)(NativeInvocation(path="/err"))
    assert r_http.status_code == 500
    assert json.loads(r_http.body)["error"] == "InternalError"

    r_cos = adapt_azure_cosmos(_boom_list)(NativeInvocation(body=b'[{"id":"1"}]'))
    assert r_cos.status_code == 500
    assert json.loads(r_cos.body)["error"] == "InternalError"

    r_wh = adapt_azure_eventgrid_webhook(_boom_list)(NativeInvocation(body=b'[{"eventType":"Ev","data":{}}]'))
    assert r_wh.status_code == 500
    assert json.loads(r_wh.body)["error"] == "InternalError"

    # Top-level JSON "null" and scalar payloads must return 400 across SQS/S3/DDB/Cosmos/EventGrid
    for payload in (b"null", b"123", b'"scalar"'):
        assert adapt_lambda_s3_handler(lambda _ev, _ctx: {})(NativeInvocation(body=payload)).status_code == 400
        assert adapt_lambda_dynamodb_handler(lambda _ev, _ctx: {})(NativeInvocation(body=payload)).status_code == 400
        assert adapt_lambda_sqs_handler(lambda _ev, _ctx: {})(NativeInvocation(body=payload)).status_code == 400
        assert adapt_azure_cosmos(lambda _docs, _ctx: {})(NativeInvocation(body=payload)).status_code == 400
        assert adapt_azure_eventgrid_webhook(lambda _evs, _ctx: {})(NativeInvocation(body=payload)).status_code == 400


def test_nested_malformed_fields_and_eventbridge_parity() -> None:
    # SQS malformed message, attributes, non-string data, invalid base64, invalid UTF-8 base64, non-int deliveryAttempt
    sqs_app = adapt_lambda_sqs_handler(lambda ev, _ctx: {"body": ev["Records"][0]["body"]})
    for bad_sqs in (
        b'{"message":"bad"}',
        b'{"message":[]}',
        b'{"message":{"data":"not-valid-b64!!!"}}',
        b'{"message":{"data":"//4="}}',
        b'{"message":{"data":"","attributes":"bad"}}',
        b'{"message":{"data":1234}}',
        b'{"message":{"data":""},"deliveryAttempt":{"bad":1}}',
        b'{"message":{"data":""},"deliveryAttempt":true}',
        b'{"message":{"data":""},"deliveryAttempt":"2"}',
    ):
        assert sqs_app(NativeInvocation(body=bad_sqs)).status_code == 400, bad_sqs

    # S3 non-numeric/bool size and generation: null
    captured_s3: list[dict[str, object]] = []
    s3_app = adapt_lambda_s3_handler(lambda ev, _ctx: captured_s3.append(ev["Records"][0]["s3"]["object"]) or {"ok": True})
    r_s3_null = s3_app(NativeInvocation(body=b'{"bucket":"b","name":"k.txt","generation":null,"size":"abc"}'))
    assert r_s3_null.status_code == 200
    assert captured_s3[-1]["size"] == 0
    assert captured_s3[-1]["versionId"] == ""

    r_s3_bool = s3_app(NativeInvocation(body=b'{"bucket":"b","name":"k.txt","size":true,"generation":42}'))
    assert r_s3_bool.status_code == 200
    assert captured_s3[-1]["size"] == 0
    assert captured_s3[-1]["versionId"] == "42"

    # DynamoDB non-mapping value / oldValue / fields
    ddb_app = adapt_lambda_dynamodb_handler(lambda _ev, _ctx: {"ok": True})
    for bad_ddb in (
        b'{"value":"bad"}',
        b'{"oldValue":123}',
        b'{"value":{"fields":"bad"}}',
        b'{"oldValue":{"fields":[]}}',
    ):
        assert ddb_app(NativeInvocation(body=bad_ddb)).status_code == 400, bad_ddb

    # EventBridge cross-SDK parity: arbitrary valid JSON detail -> 200; invalid syntax -> 400
    eb_app = adapt_lambda_eventbridge_handler(lambda ev, _ctx: {"detail": ev["detail"]})
    for raw_body, expected_detail in (
        (b"", {}),
        (b"null", None),
        (b"123", 123),
        (b'"scalar"', "scalar"),
        (b"true", True),
        (b"[1, 2]", [1, 2]),
        (b'{"k":"v"}', {"k": "v"}),
    ):
        resp = eb_app(NativeInvocation(body=raw_body))
        assert resp.status_code == 200, raw_body
        assert json.loads(resp.body)["detail"] == expected_detail
    assert eb_app(NativeInvocation(body=b"{bad")).status_code == 400
    assert eb_app(NativeInvocation(body=b"\xff\xfe")).status_code == 400

    # Azure Cosmos non-list Documents -> 400; empty list -> 200 (0 docs); null -> 200 (1 doc)
    cosmos_app = adapt_azure_cosmos(lambda docs, _ctx: {"count": len(docs)})
    assert cosmos_app(NativeInvocation(body=b'{"Documents":123}')).status_code == 400
    assert json.loads(cosmos_app(NativeInvocation(body=b'{"Documents":[]}')).body)["count"] == 0
    assert json.loads(cosmos_app(NativeInvocation(body=b'{"Documents":null,"id":"d1"}')).body)["count"] == 1

    # Azure EventGrid webhook nested type guards
    wh_app = adapt_azure_eventgrid_webhook(lambda evs, _ctx: {"n": len(evs)})
    for bad_wh in (
        b"[123]",
        b'[{"eventType":123}]',
        b'[{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":"bad"}]',
        b'[{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":{"validationCode":123}}]',
    ):
        assert wh_app(NativeInvocation(method="POST", body=bad_wh)).status_code == 400, bad_wh

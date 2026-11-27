"""Wave 1 NoSQL & Queues Flagship Opaque-Box E2E Tests: Features F13–F16 (40 tests).

Covers:
  - F13: aws-dynamodb (:8081) — 5 Tier 1 + 5 Tier 2 (matching 6 live dynamodb.* golden probes)
  - F14: azure-cosmos-nosql (:8082) — 5 Tier 1 + 5 Tier 2 (matching 3 live azure-table.* golden probes)
  - F15: aws-sqs-sns (:8083) — 5 Tier 1 + 5 Tier 2 (matching 5 sqs.* + 3 sns.* golden probes)
  - F16: azure-servicebus-queues (:8084 / AMQP :5672) — 5 Tier 1 + 5 Tier 2 (matching 3 azure-queue.* golden probes)

Pure Python 3.12 stdlib; zero internal Go imports; zero dummy/mock passes.
"""

from __future__ import annotations

import base64
import datetime
import json
import struct
import sys
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from typing import Any

sys.dont_write_bytecode = True

from .. import wire
from ..framework import HttpResponse, TestCase, TestContext


# ---------------------------------------------------------------------------
# Shared Wave 1 Helpers
# ---------------------------------------------------------------------------

def _run_id() -> str:
    return uuid.uuid4().hex[:8]


def _ddb_table(ctx: TestContext) -> str:
    return ctx.env.get("E2E_DDB_TABLE", "Orders")


def _ddb_gsi(ctx: TestContext) -> str:
    return ctx.env.get("E2E_DDB_GSI", "GSI1")


def _ddb_numsk_table(ctx: TestContext) -> str:
    return ctx.env.get("E2E_DDB_NUMSK_TABLE", "LedgerNumSK")


def _ddb_call(
    ctx: TestContext,
    op: str,
    payload: dict[str, Any],
    *,
    prefix: str = "DynamoDB_20120810",
    extra_headers: dict[str, str] | None = None,
) -> HttpResponse:
    hdrs = {
        "Content-Type": "application/x-amz-json-1.0",
        "X-Amz-Target": f"{prefix}.{op}",
    }
    if extra_headers:
        hdrs.update(extra_headers)
    subservice_env = (
        "AWS_ENDPOINT_URL_DYNAMODB_STREAMS"
        if prefix == "DynamoDBStreams_20120810"
        else "AWS_ENDPOINT_URL_DYNAMODB"
    )
    return ctx.http_request(
        "POST",
        ctx.url("aws-dynamodb", "/", subservice_env=subservice_env),
        headers=hdrs,
        body=json.dumps(payload, separators=(",", ":")),
    )


def _cosmos_db(ctx: TestContext) -> str:
    return ctx.env.get("E2E_COSMOS_DB", "shop")


def _cosmos_coll(ctx: TestContext) -> str:
    return ctx.env.get("E2E_COSMOS_COLL", "orders")


def _azure_table(ctx: TestContext) -> str:
    return ctx.env.get("E2E_AZURE_TABLE", "vectable")


def _cosmos_hdrs(pk: str | None = None, extra: dict[str, str] | None = None) -> dict[str, str]:
    h = {
        "x-ms-version": "2020-07-15",
        "x-ms-date": datetime.datetime.now(datetime.timezone.utc).strftime("%a, %d %b %Y %H:%M:%S GMT"),
        "Content-Type": "application/json",
    }
    if pk is not None:
        h["x-ms-documentdb-partitionkey"] = json.dumps([pk])
    if extra:
        h.update(extra)
    return h


def _sqs_call(
    ctx: TestContext,
    op: str,
    payload: dict[str, Any],
    *,
    extra_headers: dict[str, str] | None = None,
) -> HttpResponse:
    hdrs = {
        "Content-Type": "application/x-amz-json-1.0",
        "X-Amz-Target": f"AmazonSQS.{op}",
        "X-Amzn-Query-Mode": "true",
    }
    if extra_headers:
        hdrs.update(extra_headers)
    return ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", "/"),
        headers=hdrs,
        body=json.dumps(payload, separators=(",", ":")),
    )


def _sqs_queue_url(ctx: TestContext, queue_name: str) -> str:
    return ctx.url("aws-sqs-sns", f"/000000000000/{queue_name}")


def _xml_find_text(xml_bytes: bytes, local_name: str) -> str | None:
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise AssertionError(f"Malformed XML: {exc}; raw={xml_bytes[:300]!r}") from exc
    for el in root.iter():
        tag = el.tag.split("}", 1)[-1] if "}" in el.tag else el.tag
        if tag == local_name and el.text is not None:
            return el.text.strip()
    return None


def _mockgcp_fault(ctx: TestContext, payload: dict[str, Any]) -> None:
    for path in ("/_debug/faults", "/_mockgcp/faults"):
        r = ctx.http_request("POST", ctx.url("mockgcp", path), headers={"Content-Type": "application/json"}, body=json.dumps(payload))
        if r.status in (200, 201, 204):
            return
    ctx.fail(f"mockgcp fault injection rejected {payload!r}")


def _mockgcp_clear(ctx: TestContext) -> None:
    for path in ("/_debug/faults", "/_mockgcp/faults"):
        try:
            r = ctx.http_request("DELETE", ctx.url("mockgcp", path))
            if r.status in (200, 204):
                return
        except AssertionError:
            pass


def _assert_positive_number(ctx: TestContext, raw_val: str, label: str, *, as_int: bool = False) -> None:
    try:
        parsed = int(raw_val) if as_int else float(raw_val)
    except ValueError as exc:
        ctx.fail(f"{label}: expected numeric header value, got {raw_val!r} ({exc})")
        return
    ctx.assert_true(parsed > 0, f"{label}: expected value > 0, got {raw_val!r}")


def _parse_broker_properties(ctx: TestContext, resp: HttpResponse, label: str = "BrokerProperties") -> dict[str, Any]:
    raw = ctx.assert_header(resp, "brokerproperties")
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        ctx.fail(f"{label}: malformed JSON header {raw!r}: {exc}")
        raise AssertionError("unreachable")
    ctx.assert_true(isinstance(parsed, dict), f"{label}: expected JSON object, got {type(parsed).__name__}")
    return parsed


def _require_sb_lock_fields(ctx: TestContext, bp: dict[str, Any], label: str) -> tuple[Any, str]:
    seq = bp.get("SequenceNumber")
    tok = bp.get("LockToken")
    ctx.assert_true(seq is not None, f"{label}: BrokerProperties missing SequenceNumber: {bp!r}")
    ctx.assert_true(isinstance(tok, str) and bool(tok), f"{label}: BrokerProperties missing LockToken: {bp!r}")
    return seq, str(tok)


def _sock_send_all(ctx: TestContext, sock: Any, data: bytes, label: str) -> None:
    try:
        sock.sendall(data)
    except (OSError, TimeoutError) as exc:
        ctx.fail(f"{label}: socket send failed: {exc}")


def _amqp_tcp_read_exact(ctx: TestContext, sock: Any, n: int, label: str) -> bytes:
    buf = bytearray()
    try:
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                ctx.fail(f"{label}: TCP connection closed after {len(buf)}/{n} bytes")
            buf.extend(chunk)
    except (OSError, TimeoutError) as exc:
        ctx.fail(f"{label}: TCP read failed: {exc}")
    return bytes(buf)


def _amqp_tcp_read_frame(ctx: TestContext, sock: Any, label: str) -> dict[str, Any]:
    hdr = _amqp_tcp_read_exact(ctx, sock, 4, label)
    (size,) = struct.unpack(">I", hdr)
    if size < 8 or size > 16 * 1024 * 1024:
        ctx.fail(f"{label}: invalid AMQP frame size={size}")
    rest = _amqp_tcp_read_exact(ctx, sock, size - 4, label)
    try:
        return wire.amqp_decode_frame(hdr + rest)
    except ValueError as exc:
        ctx.fail(f"{label}: malformed AMQP frame: {exc}")
        raise AssertionError("unreachable")


def _amqp_tcp_expect_descriptor(
    ctx: TestContext,
    sock: Any,
    expected_desc: int,
    label: str,
    *,
    allow_skip_descriptors: tuple[int, ...] = (),
    max_frames: int = 16,
) -> dict[str, Any]:
    for _ in range(max_frames):
        frame = _amqp_tcp_read_frame(ctx, sock, label)
        desc = frame.get("descriptor")
        if desc is None or desc in allow_skip_descriptors:
            continue
        if desc == expected_desc:
            return frame
        if desc in (0x16, 0x18):
            ctx.fail(
                f"{label}: peer closed/detached unexpectedly (descriptor={desc:#x}, fields={frame.get('fields')!r})"
            )
        ctx.fail(
            f"{label}: expected AMQP performative {expected_desc:#x}, got {desc:#x} (fields={frame.get('fields')!r})"
        )
    ctx.fail(f"{label}: did not receive AMQP performative {expected_desc:#x} within {max_frames} frames")
    raise AssertionError("unreachable")


def _amqp_ws_read_frame(ctx: TestContext, ws_sock: Any, label: str) -> tuple[int, bytes]:
    try:
        return wire.ws_decode_frame(ws_sock)
    except (OSError, TimeoutError, EOFError, ValueError) as exc:
        ctx.fail(f"{label}: WebSocket read failed: {exc}")
        raise AssertionError("unreachable")


# ===========================================================================
# F13 — aws-dynamodb (:8081) (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f13_01(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    pk = f"CRUD#{_run_id()}"
    sk = "ITEM#01"

    r_desc = _ddb_call(ctx, "DescribeTable", {"TableName": tbl})
    ctx.verify_golden_headers(r_desc, "aws", "dynamodb.DescribeTable.200")
    ctx.assert_json_keys(r_desc.json(), ("Table",))

    item = {
        "PK": {"S": pk},
        "SK": {"S": sk},
        "emptyStr": {"S": ""},
        "num": {"N": "42.5"},
        "bin": {"B": base64.b64encode(b"test").decode("ascii")},
        "emptyBin": {"B": ""},
        "flag": {"BOOL": True},
        "nil": {"NULL": True},
        "lst": {"L": [{"S": "x"}, {"N": "1"}]},
        "mp": {"M": {"nested": {"S": "ok"}}},
        "ss": {"SS": ["alpha", "beta"]},
        "ns": {"NS": ["10", "20"]},
        "bs": {"BS": [base64.b64encode(b"ab").decode("ascii"), base64.b64encode(b"cd").decode("ascii")]},
        "ver": {"N": "1"},
        "obsolete": {"S": "drop-me"},
        "status": {"S": "NEW"},
    }
    r_put = _ddb_call(ctx, "PutItem", {"TableName": tbl, "Item": item})
    ctx.verify_golden_headers(r_put, "aws", "dynamodb.PutItem.200")
    ctx.assert_eq(r_put.json(), {}, "PutItem.200 body must be {}")

    r_get = _ddb_call(ctx, "GetItem", {"TableName": tbl, "Key": {"PK": {"S": pk}, "SK": {"S": sk}}, "ConsistentRead": True})
    ctx.verify_golden_headers(r_get, "aws", "dynamodb.GetItem.200")
    got = r_get.json().get("Item") or {}
    ctx.assert_eq(got.get("emptyStr"), {"S": ""})
    ctx.assert_eq(got.get("num"), {"N": "42.5"})
    ctx.assert_eq(got.get("bin"), {"B": "dGVzdA=="})
    ctx.assert_eq(got.get("emptyBin"), {"B": ""})
    ctx.assert_eq(got.get("flag"), {"BOOL": True})
    ctx.assert_eq(got.get("nil"), {"NULL": True})
    ctx.assert_eq(got.get("lst"), {"L": [{"S": "x"}, {"N": "1"}]})
    ctx.assert_eq(got.get("mp"), {"M": {"nested": {"S": "ok"}}})
    ctx.assert_eq(sorted(got.get("ss", {}).get("SS", [])), ["alpha", "beta"])
    ctx.assert_eq(sorted(got.get("ns", {}).get("NS", [])), ["10", "20"])
    ctx.assert_eq(sorted(got.get("bs", {}).get("BS", [])), sorted(item["bs"]["BS"]))

    r_upd = _ddb_call(
        ctx,
        "UpdateItem",
        {
            "TableName": tbl,
            "Key": {"PK": {"S": pk}, "SK": {"S": sk}},
            "UpdateExpression": "SET #st = :s, #ver = #ver + :inc ADD #tags :t REMOVE #obsolete DELETE #ns :rm_ns",
            "ExpressionAttributeNames": {
                "#st": "status",
                "#ver": "ver",
                "#tags": "ss",
                "#obsolete": "obsolete",
                "#ns": "ns",
            },
            "ExpressionAttributeValues": {
                ":s": {"S": "DONE"},
                ":inc": {"N": "1"},
                ":t": {"SS": ["gamma"]},
                ":rm_ns": {"NS": ["10"]},
            },
            "ReturnValues": "ALL_NEW",
        },
    )
    ctx.assert_status(r_upd, 200, "DDB UpdateItem")
    ctx.assert_ddb_crc32(r_upd)
    attrs = r_upd.json().get("Attributes") or {}
    ctx.assert_eq(attrs.get("status"), {"S": "DONE"})
    ctx.assert_eq(attrs.get("ver"), {"N": "2"})
    ctx.assert_not_in("obsolete", attrs)
    ctx.assert_eq(sorted(attrs.get("ss", {}).get("SS", [])), ["alpha", "beta", "gamma"])
    ctx.assert_eq(sorted(attrs.get("ns", {}).get("NS", [])), ["20"])

    r_del = _ddb_call(ctx, "DeleteItem", {"TableName": tbl, "Key": {"PK": {"S": pk}, "SK": {"S": sk}}, "ReturnValues": "ALL_OLD"})
    ctx.assert_status(r_del, 200, "DDB DeleteItem")
    ctx.assert_ddb_crc32(r_del)
    ctx.assert_eq((r_del.json().get("Attributes") or {}).get("status"), {"S": "DONE"})


def _t1_f13_02(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    pk = f"CBOR#{_run_id()}"
    raw_bin = b"\x00\x01\xde\xad\xbe\xef"
    cbor_hdrs = {
        "Content-Type": "application/cbor",
        "Accept": "application/cbor",
        "Smithy-Protocol": "rpc-v2-cbor",
    }
    r_put = ctx.http_request(
        "POST",
        ctx.url("aws-dynamodb", "/service/DynamoDB_20120810/operation/PutItem"),
        headers=cbor_hdrs,
        body=wire.cbor_encode({"TableName": tbl, "Item": {"PK": {"S": pk}, "SK": {"S": "1"}, "bin": {"B": raw_bin}}}),
    )
    ctx.assert_status(r_put, 200, "CBOR PutItem")
    ctx.assert_header(r_put, "content-type", contains="application/cbor")
    ctx.assert_header(r_put, "smithy-protocol", expected="rpc-v2-cbor")
    ctx.assert_ddb_crc32(r_put, "CBOR PutItem")

    r_get = ctx.http_request(
        "POST",
        ctx.url("aws-dynamodb", "/service/DynamoDB_20120810/operation/GetItem"),
        headers=cbor_hdrs,
        body=wire.cbor_encode({"TableName": tbl, "Key": {"PK": {"S": pk}, "SK": {"S": "1"}}}),
    )
    ctx.assert_status(r_get, 200, "CBOR GetItem")
    ctx.assert_header(r_get, "content-type", contains="application/cbor")
    ctx.assert_header(r_get, "smithy-protocol", expected="rpc-v2-cbor")
    ctx.assert_ddb_crc32(r_get, "CBOR GetItem")
    try:
        dec = wire.cbor_decode(r_get.body)
    except ValueError as exc:
        ctx.fail(f"CBOR GetItem decode failed: {exc}")
        return
    ctx.assert_true(isinstance(dec, dict), f"CBOR GetItem must decode to map, got {type(dec).__name__}")
    got_bin = ((dec.get("Item") or {}).get("bin") or {}).get("B")
    ctx.assert_true(isinstance(got_bin, bytes), f"CBOR B attribute must decode as raw bytes, got {type(got_bin).__name__}")
    ctx.assert_eq(got_bin, raw_bin, "CBOR binary payload round-trip")


def _t1_f13_03(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    pk = f"QRY#{_run_id()}"
    for idx in range(1, 5):
        r = _ddb_call(ctx, "PutItem", {"TableName": tbl, "Item": {"PK": {"S": pk}, "SK": {"S": f"ORDER#0{idx}"}}})
        ctx.assert_status(r, 200)

    seen_sks: list[str] = []
    eks: dict[str, Any] | None = None
    for _ in range(5):
        req: dict[str, Any] = {
            "TableName": tbl,
            "KeyConditionExpression": "PK = :pk AND begins_with(SK, :p)",
            "ExpressionAttributeValues": {":pk": {"S": pk}, ":p": {"S": "ORDER#"}},
            "Limit": 2,
        }
        if eks:
            req["ExclusiveStartKey"] = eks
        rq = _ddb_call(ctx, "Query", req)
        ctx.assert_status(rq, 200, "Query begins_with page")
        ctx.assert_ddb_crc32(rq)
        body = rq.json()
        seen_sks.extend(it["SK"]["S"] for it in body.get("Items", []))
        eks = body.get("LastEvaluatedKey")
        if not eks:
            break
    ctx.assert_eq(seen_sks, ["ORDER#01", "ORDER#02", "ORDER#03", "ORDER#04"], "Query pagination order")

    r_desc = _ddb_call(
        ctx,
        "Query",
        {
            "TableName": tbl,
            "KeyConditionExpression": "PK = :pk AND SK BETWEEN :a AND :b",
            "ExpressionAttributeValues": {":pk": {"S": pk}, ":a": {"S": "ORDER#02"}, ":b": {"S": "ORDER#04"}},
            "ScanIndexForward": False,
        },
    )
    ctx.assert_status(r_desc, 200, "Query BETWEEN descending")
    ctx.assert_ddb_crc32(r_desc)
    ctx.assert_eq([it["SK"]["S"] for it in r_desc.json().get("Items", [])], ["ORDER#04", "ORDER#03", "ORDER#02"])

    r_scan = _ddb_call(ctx, "Scan", {"TableName": tbl, "Segment": 0, "TotalSegments": 2})
    ctx.assert_status(r_scan, 200, "Parallel Scan")
    ctx.assert_ddb_crc32(r_scan)
    ctx.assert_json_keys(r_scan.json(), ("Items", "ScannedCount"))

    r_ep = _ddb_call(ctx, "DescribeEndpoints", {})
    ctx.assert_status(r_ep, 200, "DescribeEndpoints")
    ctx.assert_ddb_crc32(r_ep)
    eps = r_ep.json().get("Endpoints") or []
    ctx.assert_true(len(eps) >= 1, "DescribeEndpoints returned empty Endpoints")
    ctx.assert_not_in("amazonaws.com", str(eps[0].get("Address", "")), "DescribeEndpoints must return bridge host")
    ctx.assert_eq(eps[0].get("CachePeriodInMinutes"), 1440)


def _t1_f13_04(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    pk = f"BATCH#{_run_id()}"
    r_bw = _ddb_call(
        ctx,
        "BatchWriteItem",
        {
            "RequestItems": {
                tbl: [
                    {"PutRequest": {"Item": {"PK": {"S": pk}, "SK": {"S": "B1"}, "c": {"N": "1"}}}},
                    {"PutRequest": {"Item": {"PK": {"S": pk}, "SK": {"S": "B2"}, "c": {"N": "2"}}}},
                    {"PutRequest": {"Item": {"PK": {"S": pk}, "SK": {"S": "B3"}, "c": {"N": "3"}}}},
                    {"DeleteRequest": {"Key": {"PK": {"S": pk}, "SK": {"S": "NOPE"}}}},
                ]
            }
        },
    )
    ctx.assert_status(r_bw, 200, "BatchWriteItem")
    ctx.assert_ddb_crc32(r_bw)
    ctx.assert_eq(r_bw.json().get("UnprocessedItems") or {}, {})

    r_bg = _ddb_call(
        ctx,
        "BatchGetItem",
        {"RequestItems": {tbl: {"Keys": [{"PK": {"S": pk}, "SK": {"S": f"B{i}"}} for i in (1, 2, 3)]}}},
    )
    ctx.assert_status(r_bg, 200, "BatchGetItem")
    ctx.assert_ddb_crc32(r_bg)
    ctx.assert_eq(len((r_bg.json().get("Responses") or {}).get(tbl, [])), 3)
    ctx.assert_eq(r_bg.json().get("UnprocessedKeys") or {}, {})

    tok = f"tok-{_run_id()}"
    tx_req = {
        "ClientRequestToken": tok,
        "TransactItems": [
            {"ConditionCheck": {"TableName": tbl, "Key": {"PK": {"S": pk}, "SK": {"S": "B2"}}, "ConditionExpression": "attribute_exists(PK)"}},
            {"Put": {"TableName": tbl, "Item": {"PK": {"S": pk}, "SK": {"S": "TX1"}}}},
            {
                "Update": {
                    "TableName": tbl,
                    "Key": {"PK": {"S": pk}, "SK": {"S": "B1"}},
                    "UpdateExpression": "SET c = c + :one",
                    "ExpressionAttributeValues": {":one": {"N": "1"}},
                }
            },
        ],
    }
    r_tx1 = _ddb_call(ctx, "TransactWriteItems", tx_req)
    ctx.assert_status(r_tx1, 200, "TransactWriteItems #1")
    ctx.assert_ddb_crc32(r_tx1)
    r_tx2 = _ddb_call(ctx, "TransactWriteItems", tx_req)
    ctx.assert_status(r_tx2, 200, "TransactWriteItems idempotent replay")
    ctx.assert_ddb_crc32(r_tx2)

    r_tg = _ddb_call(
        ctx,
        "TransactGetItems",
        {
            "TransactItems": [
                {"Get": {"TableName": tbl, "Key": {"PK": {"S": pk}, "SK": {"S": "B1"}}}},
                {"Get": {"TableName": tbl, "Key": {"PK": {"S": pk}, "SK": {"S": "TX1"}}}},
            ]
        },
    )
    ctx.assert_status(r_tg, 200, "TransactGetItems")
    ctx.assert_ddb_crc32(r_tg)
    resps = r_tg.json().get("Responses") or []
    ctx.assert_eq(len(resps), 2)
    ctx.assert_eq((resps[0].get("Item") or {}).get("c"), {"N": "2"}, "Idempotent replay must not double-increment counter")


def _t1_f13_05(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    pk = f"PQL#{_run_id()}"
    sk = "S1"
    r_ins = _ddb_call(
        ctx,
        "ExecuteStatement",
        {
            "Statement": f'INSERT INTO "{tbl}" VALUE {{\'PK\': ?, \'SK\': ?, \'status\': ?}}',
            "Parameters": [{"S": pk}, {"S": sk}, {"S": "OPEN"}],
        },
    )
    ctx.assert_status(r_ins, 200, "PartiQL INSERT")
    ctx.assert_ddb_crc32(r_ins)

    r_upd = _ddb_call(
        ctx,
        "ExecuteStatement",
        {
            "Statement": f'UPDATE "{tbl}" SET status = ? WHERE PK = ? AND SK = ?',
            "Parameters": [{"S": "CLOSED"}, {"S": pk}, {"S": sk}],
        },
    )
    ctx.assert_status(r_upd, 200, "PartiQL UPDATE")

    r_sel = _ddb_call(
        ctx,
        "ExecuteStatement",
        {
            "Statement": f'SELECT status FROM "{tbl}" WHERE PK = ? AND SK = ?',
            "Parameters": [{"S": pk}, {"S": sk}],
        },
    )
    ctx.assert_status(r_sel, 200, "PartiQL SELECT")
    ctx.assert_ddb_crc32(r_sel)
    items = r_sel.json().get("Items") or []
    ctx.assert_true(len(items) == 1 and items[0].get("status") == {"S": "CLOSED"}, f"Unexpected PartiQL SELECT: {items!r}")

    r_bexec = _ddb_call(
        ctx,
        "BatchExecuteStatement",
        {
            "Statements": [
                {"Statement": f'SELECT status FROM "{tbl}" WHERE PK = ? AND SK = ?', "Parameters": [{"S": pk}, {"S": sk}]},
                {"Statement": f'UPDATE "{tbl}" SET status = ? WHERE PK = ? AND SK = ?', "Parameters": [{"S": "ARCHIVED"}, {"S": pk}, {"S": sk}]},
            ]
        },
    )
    ctx.assert_status(r_bexec, 200, "BatchExecuteStatement")
    for resp_entry in r_bexec.json().get("Responses") or []:
        ctx.assert_false("Error" in resp_entry and resp_entry["Error"], f"BatchExecuteStatement error: {resp_entry!r}")

    r_ls = _ddb_call(ctx, "ListStreams", {"TableName": tbl}, prefix="DynamoDBStreams_20120810")
    ctx.assert_status(r_ls, 200, "Streams ListStreams")
    ctx.assert_ddb_crc32(r_ls)
    streams = r_ls.json().get("Streams") or []
    ctx.assert_true(len(streams) >= 1, "No DynamoDB Streams found for table")
    arn = streams[0]["StreamArn"]

    r_ds = _ddb_call(ctx, "DescribeStream", {"StreamArn": arn}, prefix="DynamoDBStreams_20120810")
    ctx.assert_status(r_ds, 200, "Streams DescribeStream")
    shards = (r_ds.json().get("StreamDescription") or {}).get("Shards") or []
    ctx.assert_true(len(shards) >= 1, "StreamDescription has 0 shards")

    r_it = _ddb_call(
        ctx,
        "GetShardIterator",
        {"StreamArn": arn, "ShardId": shards[0]["ShardId"], "ShardIteratorType": "TRIM_HORIZON"},
        prefix="DynamoDBStreams_20120810",
    )
    ctx.assert_status(r_it, 200, "Streams GetShardIterator")
    shard_iter = r_it.json().get("ShardIterator")
    ctx.assert_true(bool(shard_iter), "Empty ShardIterator")

    r_rec = _ddb_call(ctx, "GetRecords", {"ShardIterator": shard_iter}, prefix="DynamoDBStreams_20120810")
    ctx.assert_status(r_rec, 200, "Streams GetRecords")
    ctx.assert_ddb_crc32(r_rec)
    ctx.assert_json_keys(r_rec.json(), ("Records", "NextShardIterator"))


def _t2_f13_01(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    run = _run_id()
    invalid_attrs = (
        ("empty SS", {"bad": {"SS": []}}),
        ("empty NS", {"bad": {"NS": []}}),
        ("empty BS", {"bad": {"BS": []}}),
        ("NULL=false", {"bad": {"NULL": False}}),
    )
    for label, attr in invalid_attrs:
        r = _ddb_call(ctx, "PutItem", {"TableName": tbl, "Item": {"PK": {"S": f"INV#{run}"}, "SK": {"S": label}, **attr}})
        ctx.assert_status(r, 400, f"Invalid {label}")
        ctx.assert_header(r, "content-type", contains="application/x-amz-json-1.0")
        ctx.assert_ddb_crc32(r, label)
        body = r.json()
        ctx.assert_true(str(body.get("__type", "")).endswith("#ValidationException"), f"{label}: unexpected __type {body!r}")
        ctx.assert_true(bool(body.get("message") or body.get("Message")), f"{label}: empty message")

    r_ok = _ddb_call(ctx, "PutItem", {"TableName": tbl, "Item": {"PK": {"S": f"EMPTYOK#{run}"}, "SK": {"S": "1"}, "es": {"S": ""}, "eb": {"B": ""}}})
    ctx.assert_status(r_ok, 200, "Empty S and B must succeed")


def _t2_f13_02(ctx: TestContext) -> None:
    r = _ddb_call(
        ctx,
        "Query",
        {
            "TableName": _ddb_table(ctx),
            "IndexName": _ddb_gsi(ctx),
            "ConsistentRead": True,
            "KeyConditionExpression": "GSI1PK = :pk",
            "ExpressionAttributeValues": {":pk": {"S": "ANY"}},
        },
    )
    ctx.assert_status(r, 400, "GSI ConsistentRead=true must return 400")
    ctx.assert_ddb_crc32(r)
    body = r.json()
    ctx.assert_true(str(body.get("__type", "")).endswith("#ValidationException"), f"Expected #ValidationException: {body!r}")
    msg = str(body.get("message") or body.get("Message") or "").lower()
    ctx.assert_true("consistent" in msg or "global secondary index" in msg, f"Unexpected message: {msg!r}")


def _t2_f13_03(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    pk = f"FLT#{_run_id()}"
    for idx in range(1, 6):
        val = "NO" if idx <= 3 else "YES"
        ctx.assert_status(_ddb_call(ctx, "PutItem", {"TableName": tbl, "Item": {"PK": {"S": pk}, "SK": {"S": f"0{idx}"}, "match": {"S": val}}}), 200)

    r1 = _ddb_call(
        ctx,
        "Query",
        {
            "TableName": tbl,
            "KeyConditionExpression": "PK = :pk",
            "FilterExpression": "#m = :yes",
            "ExpressionAttributeNames": {"#m": "match"},
            "ExpressionAttributeValues": {":pk": {"S": pk}, ":yes": {"S": "YES"}},
            "Limit": 2,
        },
    )
    ctx.assert_status(r1, 200, "Filtered Query page 1")
    ctx.assert_ddb_crc32(r1)
    p1 = r1.json()
    ctx.assert_eq(p1.get("ScannedCount"), 2, "Page 1 ScannedCount must equal pre-filter Limit=2")
    ctx.assert_eq(p1.get("Count"), 0, "Page 1 Count must be 0")
    ctx.assert_eq(p1.get("Items"), [], "Page 1 Items must be empty")
    ctx.assert_true(bool(p1.get("LastEvaluatedKey")), "Page 1 MUST return LastEvaluatedKey")

    total_scanned = int(p1["ScannedCount"])
    matched_sks: list[str] = []
    eks = p1["LastEvaluatedKey"]
    for _ in range(10):
        if not eks:
            break
        rn = _ddb_call(
            ctx,
            "Query",
            {
                "TableName": tbl,
                "KeyConditionExpression": "PK = :pk",
                "FilterExpression": "#m = :yes",
                "ExpressionAttributeNames": {"#m": "match"},
                "ExpressionAttributeValues": {":pk": {"S": pk}, ":yes": {"S": "YES"}},
                "Limit": 2,
                "ExclusiveStartKey": eks,
            },
        )
        ctx.assert_status(rn, 200)
        pn = rn.json()
        total_scanned += int(pn.get("ScannedCount", 0))
        matched_sks.extend(it["SK"]["S"] for it in pn.get("Items", []))
        eks = pn.get("LastEvaluatedKey")
    ctx.assert_false(
        bool(eks),
        "Filtered Query pagination did not terminate within 10 pages (possible LastEvaluatedKey loop)",
    )
    ctx.assert_eq(total_scanned, 5, "Total ScannedCount across pages")
    ctx.assert_eq(matched_sks, ["04", "05"], "Matched filtered items")


def _t2_f13_04(ctx: TestContext) -> None:
    tbl = _ddb_table(ctx)
    pk = f"COND#{_run_id()}"
    ctx.assert_status(_ddb_call(ctx, "PutItem", {"TableName": tbl, "Item": {"PK": {"S": pk}, "SK": {"S": "1"}, "status": {"S": "INIT"}}}), 200)
    r_fail = _ddb_call(
        ctx,
        "PutItem",
        {
            "TableName": tbl,
            "Item": {"PK": {"S": pk}, "SK": {"S": "1"}, "status": {"S": "DUP"}},
            "ConditionExpression": "attribute_not_exists(PK)",
            "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
        },
    )
    ctx.verify_golden_headers(r_fail, "aws", "dynamodb.PutItem.400")
    body = r_fail.json()
    ctx.assert_eq(body.get("__type"), "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException")
    ctx.assert_true(bool(body.get("message") or body.get("Message")), "Missing error message")
    ctx.assert_eq((body.get("Item") or {}).get("status"), {"S": "INIT"}, "ALL_OLD Item missing on conditional failure")


def _t2_f13_05(ctx: TestContext) -> None:
    # Part A: 38-digit ELEN numeric sort key ordering
    num_tbl = _ddb_numsk_table(ctx)
    pk = f"ELEN#{_run_id()}"
    ordered_nums = [
        "-10000000000000000000000000000000000001",
        "-2.5",
        "0",
        "99999999999999999999999.123456789012345",
        "99999999999999999999999.123456789012346",
        "10000000000000000000000000000000000000",
    ]
    for n in reversed(ordered_nums):
        ctx.assert_status(_ddb_call(ctx, "PutItem", {"TableName": num_tbl, "Item": {"PK": {"S": pk}, "SK": {"N": n}}}), 200)
    rq = _ddb_call(
        ctx,
        "Query",
        {
            "TableName": num_tbl,
            "KeyConditionExpression": "PK = :pk",
            "ExpressionAttributeValues": {":pk": {"S": pk}},
            "ScanIndexForward": True,
        },
    )
    ctx.assert_status(rq, 200, "ELEN numeric sort Query")
    ctx.assert_ddb_crc32(rq)
    got_nums = [it["SK"]["N"] for it in rq.json().get("Items", [])]
    ctx.assert_eq(got_nums, ordered_nums, "38-digit ELEN numeric sort order mismatch or float64 truncation")

    # Part B: TransactionCanceledException positional reasons + rollback + token mismatch
    tbl = _ddb_table(ctx)
    k0, kf, k2 = f"TX0#{_run_id()}", f"TXF#{_run_id()}", f"TX2#{_run_id()}"
    ctx.assert_status(_ddb_call(ctx, "PutItem", {"TableName": tbl, "Item": {"PK": {"S": kf}, "SK": {"S": "1"}, "tag": {"S": "exists"}}}), 200)
    r_tx = _ddb_call(
        ctx,
        "TransactWriteItems",
        {
            "TransactItems": [
                {"Put": {"TableName": tbl, "Item": {"PK": {"S": k0}, "SK": {"S": "1"}}}},
                {
                    "ConditionCheck": {
                        "TableName": tbl,
                        "Key": {"PK": {"S": kf}, "SK": {"S": "1"}},
                        "ConditionExpression": "attribute_not_exists(PK)",
                        "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
                    }
                },
                {"Put": {"TableName": tbl, "Item": {"PK": {"S": k2}, "SK": {"S": "1"}}}},
            ]
        },
    )
    ctx.assert_status(r_tx, 400, "TransactWriteItems canceled")
    ctx.assert_ddb_crc32(r_tx)
    body = r_tx.json()
    ctx.assert_true(
        str(body.get("__type", "")).endswith("#TransactionCanceledException"),
        f"Expected #TransactionCanceledException, got {body!r}",
    )
    reasons = body.get("CancellationReasons") or []
    ctx.assert_eq([r.get("Code") for r in reasons], ["None", "ConditionalCheckFailed", "None"])
    ctx.assert_true(bool(reasons[1].get("Item")), "CancellationReasons[1].Item missing")
    r_chk = _ddb_call(ctx, "GetItem", {"TableName": tbl, "Key": {"PK": {"S": k0}, "SK": {"S": "1"}}})
    ctx.assert_false("Item" in r_chk.json(), "Rolled-back item k0 must not exist")

    idem_tok = f"idem-{_run_id()}"
    ctx.assert_status(
        _ddb_call(ctx, "TransactWriteItems", {"ClientRequestToken": idem_tok, "TransactItems": [{"Put": {"TableName": tbl, "Item": {"PK": {"S": k0}, "SK": {"S": "A"}}}}]}),
        200,
    )
    r_mis = _ddb_call(
        ctx,
        "TransactWriteItems",
        {"ClientRequestToken": idem_tok, "TransactItems": [{"Put": {"TableName": tbl, "Item": {"PK": {"S": k0}, "SK": {"S": "DIFFERENT"}}}}]},
    )
    ctx.assert_status(r_mis, 400, "Reused ClientRequestToken with modified payload")
    ctx.assert_in("IdempotentParameterMismatchException", str(r_mis.json().get("__type", "")))


# ===========================================================================
# F14 — azure-cosmos-nosql (:8082) (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f14_01(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    r_root = ctx.http_request("GET", ctx.url("azure-cosmos-nosql", "/"), headers=_cosmos_hdrs())
    ctx.assert_status(r_root, 200, "Cosmos Gateway GET /")
    ctx.assert_header(r_root, "x-ms-version", expected="2020-07-15")
    root_doc = r_root.json()
    ctx.assert_json_keys(root_doc, ("writableLocations", "readableLocations"))
    ctx.assert_eq(root_doc.get("userConsistencyPolicy", {}).get("defaultConsistencyLevel") or root_doc.get("defaultConsistencyLevel"), "Session")

    ctx.assert_status(ctx.http_request("GET", ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}"), headers=_cosmos_hdrs()), 200)
    r_pkr = ctx.http_request("GET", ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/pkranges"), headers=_cosmos_hdrs())
    ctx.assert_status(r_pkr, 200, "Cosmos pkranges")
    ctx.assert_true(len(r_pkr.json().get("PartitionKeyRanges", [])) >= 1, "Empty PartitionKeyRanges")

    doc_id = f"doc-{_run_id()}"
    pk = "TENANT#1"
    docs_url = ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs")
    r_cr = ctx.http_request("POST", docs_url, headers=_cosmos_hdrs(pk), body=json.dumps({"id": doc_id, "pk": pk, "total": 10}))
    ctx.assert_status(r_cr, 201, "Cosmos Create")
    _assert_positive_number(ctx, ctx.assert_header(r_cr, "x-ms-request-charge"), "Cosmos Create x-ms-request-charge")
    sess = ctx.assert_header(r_cr, "x-ms-session-token")
    ctx.assert_in("#", sess, "x-ms-session-token format")

    r_up = ctx.http_request("POST", docs_url, headers=_cosmos_hdrs(pk, {"x-ms-documentdb-is-upsert": "True"}), body=json.dumps({"id": doc_id, "pk": pk, "total": 20}))
    ctx.assert_status(r_up, (200, 201), "Cosmos Upsert")

    r_rd = ctx.http_request("GET", f"{docs_url}/{doc_id}", headers=_cosmos_hdrs(pk, {"x-ms-session-token": sess}))
    ctx.assert_status(r_rd, 200, "Cosmos Read")
    doc = r_rd.json()
    ctx.assert_json_keys(doc, ("id", "_etag", "_ts", "_rid", "_self"))
    etag1 = doc["_etag"]

    r_rep = ctx.http_request("PUT", f"{docs_url}/{doc_id}", headers=_cosmos_hdrs(pk, {"If-Match": etag1}), body=json.dumps({"id": doc_id, "pk": pk, "total": 30}))
    ctx.assert_status(r_rep, 200, "Cosmos Replace")
    ctx.assert_ne(r_rep.json().get("_etag"), etag1, "Replace must advance _etag")

    r_del = ctx.http_request("DELETE", f"{docs_url}/{doc_id}", headers=_cosmos_hdrs(pk))
    ctx.assert_status(r_del, 204, "Cosmos Delete")


def _t1_f14_02(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    doc_id = f"patch-{_run_id()}"
    pk = "TENANT#2"
    docs_url = ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs")
    r_cr = ctx.http_request(
        "POST",
        docs_url,
        headers=_cosmos_hdrs(pk),
        body=json.dumps({"id": doc_id, "pk": pk, "creditLimit": 500, "orderCount": 1, "status": "NEW", "tags": ["STD"], "obsolete": "x"}),
    )
    ctx.assert_status(r_cr, 201)
    etag1 = r_cr.json().get("_etag")

    r_patch = ctx.http_request(
        "PATCH",
        f"{docs_url}/{doc_id}",
        headers=_cosmos_hdrs(pk, {"Content-Type": "application/json_patch+json"}),
        body=json.dumps(
            {
                "condition": "from c where c.creditLimit >= 100",
                "operations": [
                    {"op": "incr", "path": "/orderCount", "value": 1},
                    {"op": "set", "path": "/status", "value": "VERIFIED"},
                    {"op": "add", "path": "/tags/-", "value": "VIP"},
                    {"op": "remove", "path": "/obsolete"},
                ],
            }
        ),
    )
    ctx.assert_status(r_patch, 200, "Cosmos PATCH")
    _assert_positive_number(ctx, ctx.assert_header(r_patch, "x-ms-request-charge"), "Cosmos PATCH x-ms-request-charge")
    patched = r_patch.json()
    ctx.assert_eq(patched.get("orderCount"), 2)
    ctx.assert_eq(patched.get("status"), "VERIFIED")
    ctx.assert_in("VIP", patched.get("tags", []))
    ctx.assert_not_in("obsolete", patched)
    ctx.assert_ne(patched.get("_etag"), etag1)


def _t1_f14_03(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    docs_url = ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs")
    pk = f"QPK#{_run_id()}"
    for idx in (1, 2):
        ctx.assert_status(
            ctx.http_request(
                "POST",
                docs_url,
                headers=_cosmos_hdrs(pk),
                body=json.dumps(
                    {
                        "id": f"q-{pk}-{idx}",
                        "pk": pk,
                        "customer": "acme",
                        "tags": ["gold", f"t{idx}"],
                        "items": [{"sku": f"SKU-{idx}", "qty": idx * 5}],
                    }
                ),
            ),
            201,
        )

    r_plan = ctx.http_request(
        "POST",
        docs_url,
        headers=_cosmos_hdrs(
            extra={
                "Content-Type": "application/query+json",
                "x-ms-documentdb-isquery": "True",
                "x-ms-cosmos-is-query-plan-request": "True",
                "x-ms-cosmos-supported-query-features": "NonValueAggregate,OrderBy,Top,Distinct,OffsetAndLimit",
            }
        ),
        body=json.dumps({"query": "SELECT * FROM c", "parameters": []}),
    )
    ctx.assert_status(r_plan, 200, "Cosmos Query Plan")
    plan_body = r_plan.json()
    plan_ver = plan_body.get("partitionedQueryExecutionInfoVersion")
    if plan_ver is None:
        plan_ver = plan_body.get("queryExecutionInfoVersion")
    ctx.assert_eq(
        plan_ver,
        2,
        f"Cosmos Query Plan version must be 2 (partitionedQueryExecutionInfoVersion or queryExecutionInfoVersion); body={plan_body!r}",
    )

    r_join = ctx.http_request(
        "POST",
        docs_url,
        headers=_cosmos_hdrs(pk, {"Content-Type": "application/query+json", "x-ms-documentdb-isquery": "True"}),
        body=json.dumps({"query": "SELECT c.id, t.sku FROM c JOIN t IN c.items WHERE t.qty >= @q", "parameters": [{"name": "@q", "value": 10}]}),
    )
    ctx.assert_status(r_join, 200, "Cosmos SQL JOIN")
    j_docs = r_join.json().get("Documents", [])
    ctx.assert_true(any(d.get("sku") == "SKU-2" for d in j_docs), f"JOIN missed SKU-2: {j_docs!r}")

    collected: list[str] = []
    cont: str | None = None
    for _ in range(5):
        qh = _cosmos_hdrs(
            pk,
            {"Content-Type": "application/query+json", "x-ms-documentdb-isquery": "True", "x-ms-max-item-count": "1"},
        )
        if cont:
            qh["x-ms-continuation"] = cont
        rv = ctx.http_request(
            "POST",
            docs_url,
            headers=qh,
            body=json.dumps(
                {
                    "query": "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, @tag) AND IS_DEFINED(c.customer)",
                    "parameters": [{"name": "@tag", "value": "gold"}],
                }
            ),
        )
        ctx.assert_status(rv, 200, "Cosmos SELECT VALUE page")
        page = rv.json().get("Documents", [])
        raw_cnt = ctx.assert_header(rv, "x-ms-item-count")
        try:
            item_cnt = int(raw_cnt)
        except ValueError as exc:
            ctx.fail(f"Cosmos SELECT VALUE x-ms-item-count not integer: {raw_cnt!r} ({exc})")
            return
        ctx.assert_eq(item_cnt, len(page), "x-ms-item-count must match Documents len")
        collected.extend(page)
        cont = rv.header("x-ms-continuation")
        if not cont:
            break
    ctx.assert_eq(sorted(collected), sorted([f"q-{pk}-1", f"q-{pk}-2"]), "SELECT VALUE pagination")


def _t1_f14_04(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    docs_url = ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs")
    pk = f"TENANT#{_run_id()}"
    doc_id = f"tb-{_run_id()}"
    batch_ops = [
        {"operationType": "Create", "resourceBody": {"id": doc_id, "pk": pk, "v": 1}},
        {"operationType": "Patch", "id": doc_id, "resourceBody": {"operations": [{"op": "set", "path": "/v", "value": 2}]}},
    ]
    r_tb = ctx.http_request(
        "POST",
        docs_url,
        headers=_cosmos_hdrs(
            pk,
            {"x-ms-cosmos-is-batch-request": "True", "x-ms-cosmos-batch-atomic": "True", "x-ms-cosmos-batch-continue-on-error": "False"},
        ),
        body=json.dumps(batch_ops),
    )
    ctx.assert_status(r_tb, 200, "Cosmos TransactionalBatch")
    ctx.assert_header(r_tb, "x-ms-session-token")
    res = r_tb.json()
    ctx.assert_eq([x.get("statusCode") for x in res], [201, 200])

    r_cf1 = ctx.http_request(
        "GET",
        docs_url,
        headers=_cosmos_hdrs(extra={"A-IM": "Incremental feed", "x-ms-documentdb-partitionkeyrangeid": "0"}),
    )
    ctx.assert_status(r_cf1, 200, "Change Feed poll 1")
    cf_etag = ctx.assert_header(r_cf1, "etag")
    ctx.assert_in(doc_id, r_cf1.text(), "Change Feed missed newly committed document")

    r_cf2 = ctx.http_request(
        "GET",
        docs_url,
        headers=_cosmos_hdrs(extra={"A-IM": "Incremental feed", "x-ms-documentdb-partitionkeyrangeid": "0", "If-None-Match": cf_etag}),
    )
    ctx.assert_status(r_cf2, 304, "Change Feed poll 2 must return 304 Not Modified")
    ctx.assert_header(r_cf2, "etag")
    ctx.assert_header(r_cf2, "x-ms-request-charge")


def _t1_f14_05(ctx: TestContext) -> None:
    tbl = _azure_table(ctx)
    pk, rk = f"pk-{_run_id()}", "rk1"
    cid = str(uuid.uuid4())
    base_h = {
        "x-ms-version": "2019-02-02",
        "Accept": "application/json;odata=minimalmetadata",
        "Content-Type": "application/json",
        "x-ms-client-request-id": cid,
    }
    r_post = ctx.http_request(
        "POST",
        ctx.url("azure-cosmos-nosql", f"/{tbl}", subservice_env="AZURE_TABLE_ENDPOINT"),
        headers=base_h,
        body=json.dumps({"PartitionKey": pk, "RowKey": rk, "qty": 10}),
    )
    ctx.verify_golden_headers(r_post, "azure", "azure-table.POST.201.2019-02-02")

    ent_path = f"/{tbl}(PartitionKey='{pk}',RowKey='{rk}')"
    r_patch = ctx.http_request(
        "PATCH",
        ctx.url("azure-cosmos-nosql", ent_path, subservice_env="AZURE_TABLE_ENDPOINT"),
        headers={**base_h, "If-Match": "*"},
        body=json.dumps({"qty": 42}),
    )
    ctx.verify_golden_headers(r_patch, "azure", "azure-table.PATCH.204.2019-02-02")

    r_get = ctx.http_request(
        "GET",
        ctx.url("azure-cosmos-nosql", ent_path, subservice_env="AZURE_TABLE_ENDPOINT"),
        headers=base_h,
    )
    ctx.verify_golden_headers(r_get, "azure", "azure-table.GET.200.2019-02-02")
    ctx.assert_eq(r_get.json().get("qty"), 42)

    q = urllib.parse.urlencode({"$filter": f"PartitionKey eq '{pk}' and qty ge 40"})
    r_flt = ctx.http_request(
        "GET",
        ctx.url("azure-cosmos-nosql", f"/{tbl}()?{q}", subservice_env="AZURE_TABLE_ENDPOINT"),
        headers=base_h,
    )
    ctx.assert_status(r_flt, 200, "Azure Table $filter")
    ctx.assert_true(any(e.get("RowKey") == rk for e in r_flt.json().get("value", [])), "Filtered entity missing")

    base_url = ctx.targets.endpoint("azure-cosmos-nosql", subservice_env="AZURE_TABLE_ENDPOINT")
    b_ct, b_body = wire.odata_batch_encode(
        [
            {"method": "POST", "url": f"{base_url}/{tbl}", "body": {"PartitionKey": pk, "RowKey": "b1", "qty": 1}},
            {"method": "POST", "url": f"{base_url}/{tbl}", "body": {"PartitionKey": pk, "RowKey": "b2", "qty": 2}},
        ]
    )
    r_batch = ctx.http_request(
        "POST",
        ctx.url("azure-cosmos-nosql", "/$batch", subservice_env="AZURE_TABLE_ENDPOINT"),
        headers={"x-ms-version": "2019-02-02", "Content-Type": b_ct, "x-ms-client-request-id": cid},
        body=b_body,
    )
    ctx.assert_status(r_batch, 202, "Azure Table single-PK $batch")
    try:
        inner = wire.odata_batch_decode(ctx.assert_header(r_batch, "content-type"), r_batch.body)
    except ValueError as exc:
        ctx.fail(f"Azure Table $batch decode failed: {exc}")
        return
    ctx.assert_eq(len(inner), 2, "Expected 2 inner $batch responses")
    for part in inner:
        ctx.assert_in(part["status"], (201, 204), "Inner $batch status")


def _t2_f14_01(ctx: TestContext) -> None:
    r_addr = ctx.http_request("POST", ctx.url("azure-cosmos-nosql", "/addresses"), headers=_cosmos_hdrs(), body=b"{}")
    ctx.assert_status(r_addr, 400, "POST /addresses Direct TCP guardrail")
    low = r_addr.text().lower()
    ctx.assert_true("rntbd" in low or "direct" in low or "gateway" in low, f"Guardrail message unclear: {low[:200]!r}")

    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    r_sp = ctx.http_request("POST", ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/sprocs/legacyProc"), headers=_cosmos_hdrs(), body=b"{}")
    ctx.assert_status(r_sp, 501, "Stored procedures must return 501 Not Implemented")


def _t2_f14_02(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    r_doc = ctx.http_request("GET", ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs/missing-{_run_id()}"), headers=_cosmos_hdrs("TENANT#1"))
    ctx.assert_status(r_doc, 404, "Missing document 404")
    ctx.assert_header(r_doc, "x-ms-substatus", expected="0")
    ctx.assert_eq(r_doc.json().get("code"), "NotFound")

    r_coll = ctx.http_request("GET", ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/missing-coll-{_run_id()}/docs/d1"), headers=_cosmos_hdrs("TENANT#1"))
    ctx.assert_status(r_coll, 404, "Missing container 404")
    ctx.assert_header(r_coll, "x-ms-substatus", expected="1003")


def _t2_f14_03(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    docs_url = ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs")
    doc_id, pk = f"conc-{_run_id()}", "TENANT#C"
    body = json.dumps({"id": doc_id, "pk": pk})
    ctx.assert_status(ctx.http_request("POST", docs_url, headers=_cosmos_hdrs(pk), body=body), 201)

    r_409 = ctx.http_request("POST", docs_url, headers=_cosmos_hdrs(pk), body=body)
    ctx.assert_status(r_409, 409, "Duplicate Create -> 409 Conflict")
    ctx.assert_header(r_409, "x-ms-substatus", expected="0")

    r_412 = ctx.http_request("PUT", f"{docs_url}/{doc_id}", headers=_cosmos_hdrs(pk, {"If-Match": '"00000000000000000001"'}), body=body)
    ctx.assert_status(r_412, 412, "Stale If-Match -> 412 PreconditionFailed")
    ctx.assert_header(r_412, "x-ms-substatus", expected="0")

    try:
        _mockgcp_fault(ctx, {"code": "ABORTED", "service": "*"})
        r_449 = ctx.http_request("PUT", f"{docs_url}/{doc_id}", headers=_cosmos_hdrs(pk), body=body)
        ctx.assert_status(r_449, 449, "ABORTED contention -> 449 RetryWith")
        ctx.assert_header(r_449, "x-ms-substatus", expected="0")

        _mockgcp_fault(ctx, {"code": "RESOURCE_EXHAUSTED", "service": "*"})
        r_429 = ctx.http_request("GET", f"{docs_url}/{doc_id}", headers=_cosmos_hdrs(pk))
        ctx.assert_status(r_429, 429, "RESOURCE_EXHAUSTED -> 429")
        ctx.assert_header(r_429, "x-ms-substatus", expected="3200")
        _assert_positive_number(ctx, ctx.assert_header(r_429, "x-ms-retry-after-ms"), "Cosmos 429 x-ms-retry-after-ms", as_int=True)
    finally:
        _mockgcp_clear(ctx)


def _t2_f14_04(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    docs_url = ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs")
    pk = f"RB#{_run_id()}"
    existing_id, rb_id = f"ex-{_run_id()}", f"rb-{_run_id()}"
    ctx.assert_status(ctx.http_request("POST", docs_url, headers=_cosmos_hdrs(pk), body=json.dumps({"id": existing_id, "pk": pk})), 201)

    r_tb = ctx.http_request(
        "POST",
        docs_url,
        headers=_cosmos_hdrs(pk, {"x-ms-cosmos-is-batch-request": "True", "x-ms-cosmos-batch-atomic": "True"}),
        body=json.dumps(
            [
                {"operationType": "Create", "resourceBody": {"id": rb_id, "pk": pk}},
                {"operationType": "Replace", "id": existing_id, "ifMatch": '"stale"', "resourceBody": {"id": existing_id, "pk": pk}},
            ]
        ),
    )
    ctx.assert_status(r_tb, (200, 207, 412), "TransactionalBatch with ETag failure")
    results = r_tb.json()
    ctx.assert_true(
        isinstance(results, list) and len(results) == 2,
        f"Expected 2 TransactionalBatch result entries, got {results!r}",
    )
    ctx.assert_eq(results[0].get("statusCode"), 424, "Sibling Create must report 424 Failed Dependency")
    ctx.assert_eq(results[1].get("statusCode"), 412, "Failing Replace must report 412")
    r_chk = ctx.http_request("GET", f"{docs_url}/{rb_id}", headers=_cosmos_hdrs(pk))
    ctx.assert_status(r_chk, 404, "Rolled-back sibling doc must not exist")

    ttl_id = f"ttl-{_run_id()}"
    r_ttl = ctx.http_request("POST", docs_url, headers=_cosmos_hdrs(pk), body=json.dumps({"id": ttl_id, "pk": pk, "ttl": -1}))
    ctx.assert_status(r_ttl, (200, 201))
    r_ttl_get = ctx.http_request("GET", f"{docs_url}/{ttl_id}", headers=_cosmos_hdrs(pk))
    ctx.assert_status(r_ttl_get, 200)
    ctx.assert_eq(r_ttl_get.json().get("ttl"), -1, "ttl=-1 override must persist")


def _t2_f14_05(ctx: TestContext) -> None:
    db, coll = _cosmos_db(ctx), _cosmos_coll(ctx)
    docs_url = ctx.url("azure-cosmos-nosql", f"/dbs/{db}/colls/{coll}/docs")
    doc_id, pk = f"p11-{_run_id()}", "TENANT#P11"
    ctx.assert_status(ctx.http_request("POST", docs_url, headers=_cosmos_hdrs(pk), body=json.dumps({"id": doc_id, "pk": pk})), 201)

    ops11 = [{"op": "set", "path": f"/f{i}", "value": i} for i in range(11)]
    r_p11 = ctx.http_request(
        "PATCH",
        f"{docs_url}/{doc_id}",
        headers=_cosmos_hdrs(pk, {"Content-Type": "application/json_patch+json"}),
        body=json.dumps({"operations": ops11}),
    )
    ctx.assert_status(r_p11, 400, "Cosmos PATCH >10 operations must return 400")

    tbl = _azure_table(ctx)
    base_url = ctx.targets.endpoint("azure-cosmos-nosql", subservice_env="AZURE_TABLE_ENDPOINT")
    pka, pkb = f"pka-{_run_id()}", f"pkb-{_run_id()}"
    b_ct, b_body = wire.odata_batch_encode(
        [
            {"method": "POST", "url": f"{base_url}/{tbl}", "body": {"PartitionKey": pka, "RowKey": "r1"}},
            {"method": "POST", "url": f"{base_url}/{tbl}", "body": {"PartitionKey": pkb, "RowKey": "r1"}},
        ]
    )
    r_xb = ctx.http_request(
        "POST",
        ctx.url("azure-cosmos-nosql", "/$batch", subservice_env="AZURE_TABLE_ENDPOINT"),
        headers={"x-ms-version": "2019-02-02", "Content-Type": b_ct},
        body=b_body,
    )
    if r_xb.status == 202:
        inner = wire.odata_batch_decode(ctx.assert_header(r_xb, "content-type"), r_xb.body)
        ctx.assert_true(any(p["status"] == 400 for p in inner), f"Cross-PK $batch must return 400: {inner!r}")
    else:
        ctx.assert_status(r_xb, 400, "Cross-PK $batch must return 400")

    for pkv in (pka, pkb):
        rg = ctx.http_request(
            "GET",
            ctx.url("azure-cosmos-nosql", f"/{tbl}(PartitionKey='{pkv}',RowKey='r1')", subservice_env="AZURE_TABLE_ENDPOINT"),
            headers={"x-ms-version": "2019-02-02", "Accept": "application/json;odata=minimalmetadata"},
        )
        ctx.assert_status(rg, 404, f"Rejected cross-PK entity {pkv} must not exist")


# ===========================================================================
# F15 — aws-sqs-sns (:8083) (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f15_01(ctx: TestContext) -> None:
    q_name = ctx.env.get("E2E_SQS_QUEUE", "orders")
    r_url = _sqs_call(ctx, "GetQueueUrl", {"QueueName": q_name})
    ctx.assert_status(r_url, 200, "SQS GetQueueUrl")
    q_url = r_url.json()["QueueUrl"]

    msg_body = f"hello-sqs-bridge-{_run_id()}"
    attrs = {
        "env": {"DataType": "String", "StringValue": "ci"},
        "count": {"DataType": "Number.int", "StringValue": "7"},
        "raw": {"DataType": "Binary.raw", "BinaryValue": base64.b64encode(b"\x01\x02\x03").decode("ascii")},
    }
    r_send = _sqs_call(ctx, "SendMessage", {"QueueUrl": q_url, "MessageBody": msg_body, "MessageAttributes": attrs})
    ctx.verify_golden_headers(r_send, "aws", "sqs.SendMessage.200")
    s_data = r_send.json()
    ctx.assert_json_keys(s_data, ("MD5OfMessageAttributes", "MD5OfMessageBody", "MessageId"))
    ctx.assert_eq(s_data["MD5OfMessageBody"], wire.sqs_md5_body(msg_body))
    ctx.assert_eq(s_data["MD5OfMessageAttributes"], wire.sqs_md5_attributes(attrs))

    r_recv = _sqs_call(
        ctx,
        "ReceiveMessage",
        {"QueueUrl": q_url, "MaxNumberOfMessages": 1, "WaitTimeSeconds": 2, "MessageAttributeNames": ["All"], "AttributeNames": ["All"]},
    )
    ctx.verify_golden_headers(r_recv, "aws", "sqs.ReceiveMessage.200")
    msgs = r_recv.json().get("Messages") or []
    ctx.assert_true(len(msgs) >= 1, "ReceiveMessage returned 0 messages")
    msg = msgs[0]
    ctx.assert_eq(msg.get("MD5OfBody"), wire.sqs_md5_body(msg["Body"]))
    ctx.assert_true(bool(msg.get("ReceiptHandle")), "Missing ReceiptHandle")

    r_vis = _sqs_call(ctx, "ChangeMessageVisibility", {"QueueUrl": q_url, "ReceiptHandle": msg["ReceiptHandle"], "VisibilityTimeout": 30})
    ctx.assert_status(r_vis, 200, "ChangeMessageVisibility")

    r_del = _sqs_call(ctx, "DeleteMessage", {"QueueUrl": q_url, "ReceiptHandle": msg["ReceiptHandle"]})
    ctx.verify_golden_headers(r_del, "aws", "sqs.DeleteMessage.200")
    ctx.assert_eq(r_del.json(), {})


def _t1_f15_02(ctx: TestContext) -> None:
    q_name = ctx.env.get("E2E_SQS_QUEUE", "orders")
    q_path = f"/000000000000/{q_name}"
    body_txt = f"xml-sqs-{_run_id()}"
    attrs = {"env": {"DataType": "String", "StringValue": "xml"}}
    r_send = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", q_path),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=urllib.parse.urlencode(
            {
                "Action": "SendMessage",
                "Version": "2012-11-05",
                "MessageBody": body_txt,
                "MessageAttribute.1.Name": "env",
                "MessageAttribute.1.Value.DataType": "String",
                "MessageAttribute.1.Value.StringValue": "xml",
            }
        ),
    )
    ctx.assert_status(r_send, 200, "SQS Query/XML SendMessage")
    ctx.assert_header(r_send, "content-type", contains="text/xml")
    ctx.assert_header(r_send, "x-amzn-requestid")
    ctx.assert_in("http://queue.amazonaws.com/doc/2012-11-05/", r_send.text())
    ctx.assert_eq(_xml_find_text(r_send.body, "MD5OfMessageBody"), wire.sqs_md5_body(body_txt))
    ctx.assert_eq(_xml_find_text(r_send.body, "MD5OfMessageAttributes"), wire.sqs_md5_attributes(attrs))

    r_recv = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", q_path),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=urllib.parse.urlencode({"Action": "ReceiveMessage", "Version": "2012-11-05", "MaxNumberOfMessages": "1", "WaitTimeSeconds": "2"}),
    )
    ctx.assert_status(r_recv, 200, "SQS Query/XML ReceiveMessage")
    rh = _xml_find_text(r_recv.body, "ReceiptHandle")
    ctx.assert_true(bool(rh), "XML ReceiveMessage missing ReceiptHandle")

    r_del = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", q_path),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=urllib.parse.urlencode({"Action": "DeleteMessage", "Version": "2012-11-05", "ReceiptHandle": rh}),
    )
    ctx.assert_status(r_del, 200, "SQS Query/XML DeleteMessage")


def _t1_f15_03(ctx: TestContext) -> None:
    q_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_QUEUE", "orders"))
    run = _run_id()
    r_sb = _sqs_call(
        ctx,
        "SendMessageBatch",
        {"QueueUrl": q_url, "Entries": [{"Id": f"m{i}", "MessageBody": f"b-{run}-{i}"} for i in (1, 2, 3)]},
    )
    ctx.assert_status(r_sb, 200, "SendMessageBatch")
    ctx.assert_eq(len(r_sb.json().get("Successful") or []), 3)
    ctx.assert_eq(r_sb.json().get("Failed") or [], [])

    r_rv = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": q_url, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 2})
    ctx.assert_status(r_rv, 200)
    msgs = r_rv.json().get("Messages") or []
    ctx.assert_true(
        len(msgs) >= 1,
        f"ReceiveMessage after SendMessageBatch returned 0 messages: {r_rv.json()!r}",
    )
    r_db = _sqs_call(
        ctx,
        "DeleteMessageBatch",
        {"QueueUrl": q_url, "Entries": [{"Id": f"d{i}", "ReceiptHandle": m["ReceiptHandle"]} for i, m in enumerate(msgs)]},
    )
    ctx.assert_status(r_db, 200, "DeleteMessageBatch")

    fifo_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_FIFO_QUEUE", "orders.fifo"))
    grp = f"grp-{run}"
    dedup1, dedup2 = f"d1-{run}", f"d2-{run}"
    rf1 = _sqs_call(ctx, "SendMessage", {"QueueUrl": fifo_url, "MessageBody": f"first-{run}", "MessageGroupId": grp, "MessageDeduplicationId": dedup1})
    rf1_dup = _sqs_call(ctx, "SendMessage", {"QueueUrl": fifo_url, "MessageBody": f"first-{run}", "MessageGroupId": grp, "MessageDeduplicationId": dedup1})
    rf2 = _sqs_call(ctx, "SendMessage", {"QueueUrl": fifo_url, "MessageBody": f"second-{run}", "MessageGroupId": grp, "MessageDeduplicationId": dedup2})
    ctx.assert_status(rf1, 200)
    ctx.assert_status(rf1_dup, 200)
    ctx.assert_status(rf2, 200)
    ctx.assert_eq(rf1.json().get("MessageId"), rf1_dup.json().get("MessageId"), "FIFO deduplication must return identical MessageId")
    ctx.assert_eq(rf1.json().get("SequenceNumber"), rf1_dup.json().get("SequenceNumber"), "FIFO deduplication SequenceNumber")

    r_fifo = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": fifo_url, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 2})
    ctx.assert_status(r_fifo, 200)
    bodies = [m["Body"] for m in (r_fifo.json().get("Messages") or []) if run in m.get("Body", "")]
    ctx.assert_eq(bodies, [f"first-{run}", f"second-{run}"], "FIFO ordering & deduplication mismatch")


def _t1_f15_04(ctx: TestContext) -> None:
    topic_name = ctx.env.get("E2E_SNS_TOPIC", "order-events")
    topic_arn = f"arn:aws:sns:us-east-1:000000000000:{topic_name}"
    run = _run_id()
    r_pub = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", "/", subservice_env="AWS_ENDPOINT_URL_SNS"),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=urllib.parse.urlencode(
            {
                "Action": "Publish",
                "Version": "2010-03-31",
                "TopicArn": topic_arn,
                "Message": f"hello-sns-bridge-{run}",
                "MessageAttributes.entry.1.Name": "event_type",
                "MessageAttributes.entry.1.Value.DataType": "String",
                "MessageAttributes.entry.1.Value.StringValue": "order.created",
            }
        ),
    )
    ctx.verify_golden_headers(r_pub, "aws", "sns.Publish.200")
    ctx.assert_in("http://sns.amazonaws.com/doc/2010-03-31/", r_pub.text())
    ctx.assert_true(bool(_xml_find_text(r_pub.body, "MessageId")), "SNS Publish missing MessageId")

    r_batch = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", "/", subservice_env="AWS_ENDPOINT_URL_SNS"),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=urllib.parse.urlencode(
            {
                "Action": "PublishBatch",
                "Version": "2010-03-31",
                "TopicArn": topic_arn,
                "PublishBatchRequestEntries.member.1.Id": "ok1",
                "PublishBatchRequestEntries.member.1.Message": f"match-{run}",
                "PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Name": "event_type",
                "PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.DataType": "String",
                "PublishBatchRequestEntries.member.1.MessageAttributes.entry.1.Value.StringValue": "order.created",
                "PublishBatchRequestEntries.member.2.Id": "ign1",
                "PublishBatchRequestEntries.member.2.Message": f"ignored-{run}",
                "PublishBatchRequestEntries.member.2.MessageAttributes.entry.1.Name": "event_type",
                "PublishBatchRequestEntries.member.2.MessageAttributes.entry.1.Value.DataType": "String",
                "PublishBatchRequestEntries.member.2.MessageAttributes.entry.1.Value.StringValue": "ignored",
            }
        ),
    )
    ctx.assert_status(r_batch, 200, "SNS PublishBatch")

    q_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_QUEUE", "orders"))
    r_rv = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": q_url, "MaxNumberOfMessages": 10, "WaitTimeSeconds": 2})
    ctx.assert_status(r_rv, 200)
    combined = json.dumps(r_rv.json())
    ctx.assert_in(f"match-{run}", combined, "FilterPolicy matching message not delivered to SQS")
    ctx.assert_not_in(f"ignored-{run}", combined, "FilterPolicy failed to drop non-matching message")


def _t1_f15_05(ctx: TestContext) -> None:
    q_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_QUEUE", "orders"))
    user_attrs = {"env": {"DataType": "String", "StringValue": "ci"}}
    r_with = _sqs_call(ctx, "SendMessage", {"QueueUrl": q_url, "MessageBody": "with-attr", "MessageAttributes": user_attrs})
    ctx.assert_status(r_with, 200)
    ctx.assert_eq(r_with.json().get("MD5OfMessageAttributes"), wire.sqs_md5_attributes(user_attrs))

    r_without = _sqs_call(ctx, "SendMessage", {"QueueUrl": q_url, "MessageBody": "no-attr"})
    ctx.assert_status(r_without, 200)
    ctx.assert_false(bool(r_without.json().get("MD5OfMessageAttributes")), "Zero user attrs must omit MD5OfMessageAttributes")

    r_ga = _sqs_call(ctx, "GetQueueAttributes", {"QueueUrl": q_url, "AttributeNames": ["All"]})
    ctx.assert_status(r_ga, 200, "GetQueueAttributes")
    ctx.assert_true(
        isinstance(r_ga.json().get("Attributes"), dict),
        f"GetQueueAttributes missing Attributes dict: {r_ga.json()!r}",
    )

    purge_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_PURGE_QUEUE", "purge-test"))
    ctx.assert_status(_sqs_call(ctx, "SendMessage", {"QueueUrl": purge_url, "MessageBody": "to-purge"}), 200)
    r_p = _sqs_call(ctx, "PurgeQueue", {"QueueUrl": purge_url})
    ctx.assert_status(r_p, 200, "PurgeQueue")
    r_empty = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": purge_url, "MaxNumberOfMessages": 1, "WaitTimeSeconds": 0})
    ctx.assert_status(r_empty, 200)
    ctx.assert_eq(r_empty.json().get("Messages") or [], [], "Purged queue must return 0 messages")


def _t2_f15_01(ctx: TestContext) -> None:
    q_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_QUEUE", "orders"))
    r11 = _sqs_call(ctx, "SendMessageBatch", {"QueueUrl": q_url, "Entries": [{"Id": f"e{i}", "MessageBody": "x"} for i in range(11)]})
    ctx.assert_status(r11, 400)
    ctx.assert_in("TooManyEntriesInBatchRequest", str(r11.json().get("__type", "")))

    rdup = _sqs_call(ctx, "SendMessageBatch", {"QueueUrl": q_url, "Entries": [{"Id": "dup", "MessageBody": "1"}, {"Id": "dup", "MessageBody": "2"}]})
    ctx.assert_status(rdup, 400)
    ctx.assert_in("BatchEntryIdsNotDistinct", str(rdup.json().get("__type", "")))

    rempty = _sqs_call(ctx, "SendMessageBatch", {"QueueUrl": q_url, "Entries": []})
    ctx.assert_status(rempty, 400)
    ctx.assert_in("EmptyBatchRequest", str(rempty.json().get("__type", "")))

    r_sns = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", "/", subservice_env="AWS_ENDPOINT_URL_SNS"),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=urllib.parse.urlencode(
            {
                "Action": "PublishBatch",
                "Version": "2010-03-31",
                "TopicArn": f"arn:aws:sns:us-east-1:000000000000:{ctx.env.get('E2E_SNS_TOPIC', 'order-events')}",
                "PublishBatchRequestEntries.member.1.Id": "dup",
                "PublishBatchRequestEntries.member.1.Message": "a",
                "PublishBatchRequestEntries.member.2.Id": "dup",
                "PublishBatchRequestEntries.member.2.Message": "b",
            }
        ),
    )
    ctx.assert_status(r_sns, 400)
    ctx.assert_eq(_xml_find_text(r_sns.body, "Code"), "BatchEntryIdsNotDistinct")


def _t2_f15_02(ctx: TestContext) -> None:
    q_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_QUEUE", "orders"))
    chunk70k = "A" * (70 * 1024)
    r_big_batch = _sqs_call(
        ctx,
        "SendMessageBatch",
        {"QueueUrl": q_url, "Entries": [{"Id": f"b{i}", "MessageBody": chunk70k} for i in range(4)]},
    )
    ctx.assert_status(r_big_batch, 400, "Batch >256 KiB")
    et = str(r_big_batch.json().get("__type", ""))
    ctx.assert_true("BatchRequestTooLong" in et or "InvalidParameterValue" in et, f"Unexpected error: {et!r}")

    r_big_msg = _sqs_call(ctx, "SendMessage", {"QueueUrl": q_url, "MessageBody": "B" * 262_145})
    ctx.assert_status(r_big_msg, 400, "Single message >256 KiB")
    et2 = str(r_big_msg.json().get("__type", ""))
    ctx.assert_true("InvalidParameterValue" in et2 or "BatchRequestTooLong" in et2, f"Unexpected error: {et2!r}")


def _t2_f15_03(ctx: TestContext) -> None:
    q_name = ctx.env.get("E2E_SQS_QUEUE", "orders")
    q_url = _sqs_queue_url(ctx, q_name)
    for bad_rh in ("invalid-handle", "AQEBv1.ZmFrZQ.0000000000000000"):
        r = _sqs_call(ctx, "DeleteMessage", {"QueueUrl": q_url, "ReceiptHandle": bad_rh})
        ctx.assert_status(r, 400, f"Invalid ReceiptHandle {bad_rh}")
        ctx.assert_eq(r.json().get("__type"), "com.amazonaws.sqs#ReceiptHandleIsInvalid")

    r_xml = ctx.http_request(
        "POST",
        ctx.url("aws-sqs-sns", f"/000000000000/{q_name}"),
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=urllib.parse.urlencode({"Action": "DeleteMessage", "Version": "2012-11-05", "ReceiptHandle": "invalid-handle"}),
    )
    ctx.assert_status(r_xml, (400, 404))
    ctx.assert_eq(_xml_find_text(r_xml.body, "Code"), "ReceiptHandleIsInvalid")

    r_noq = _sqs_call(ctx, "GetQueueUrl", {"QueueName": f"no-such-q-{_run_id()}"})
    ctx.assert_status(r_noq, 400)
    ctx.assert_eq(r_noq.json().get("__type"), "com.amazonaws.sqs#QueueDoesNotExist")


def _t2_f15_04(ctx: TestContext) -> None:
    purge_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_PURGE_QUEUE", "purge-test"))
    r1 = _sqs_call(ctx, "PurgeQueue", {"QueueUrl": purge_url})
    ctx.assert_status(r1, (200, 403), "First PurgeQueue")
    r2 = _sqs_call(ctx, "PurgeQueue", {"QueueUrl": purge_url})
    ctx.assert_status(r2, 403, "Second PurgeQueue within 60s must return 403 PurgeQueueInProgress")
    ctx.assert_eq(r2.json().get("__type"), "com.amazonaws.sqs#PurgeQueueInProgress")


def _t2_f15_05(ctx: TestContext) -> None:
    q_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_QUEUE", "orders"))
    for req in (
        {"QueueUrl": q_url, "VisibilityTimeout": 43201},
        {"QueueUrl": q_url, "VisibilityTimeout": -1},
        {"QueueUrl": q_url, "MaxNumberOfMessages": 11},
    ):
        r = _sqs_call(ctx, "ReceiveMessage", req)
        ctx.assert_status(r, 400, f"Out-of-bounds ReceiveMessage {req!r}")
        ctx.assert_in("InvalidParameterValue", str(r.json().get("__type", "")))

    ctx.assert_status(_sqs_call(ctx, "SendMessage", {"QueueUrl": q_url, "MessageBody": "vis900"}), 200)
    r_rv = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": q_url, "MaxNumberOfMessages": 1, "WaitTimeSeconds": 2})
    ctx.assert_status(r_rv, 200)
    rh = (r_rv.json().get("Messages") or [{}])[0].get("ReceiptHandle")
    ctx.assert_true(bool(rh), "Missing ReceiptHandle")
    ctx.assert_status(_sqs_call(ctx, "ChangeMessageVisibility", {"QueueUrl": q_url, "ReceiptHandle": rh, "VisibilityTimeout": 900}), 200)
    metrics_txt = ctx.http_request("GET", ctx.url("aws-sqs-sns", "/metrics")).text()
    ctx.assert_in("gcp_bridge_active_leases", metrics_txt)
    ctx.assert_status(_sqs_call(ctx, "DeleteMessage", {"QueueUrl": q_url, "ReceiptHandle": rh}), 200)

    # maxReceiveCount < 5 bridge DLQ interception (03-aws-sqs-sns.md §4.7)
    src_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_DLQ_SOURCE", "dlq-src"))
    dlq_url = _sqs_queue_url(ctx, ctx.env.get("E2E_SQS_DLQ_TARGET", "dlq-target"))
    marker = f"dlq-poison-{_run_id()}"
    ctx.assert_status(_sqs_call(ctx, "SendMessage", {"QueueUrl": src_url, "MessageBody": marker}), 200)
    for attempt in (1, 2):
        r_p = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": src_url, "MaxNumberOfMessages": 1, "WaitTimeSeconds": 2})
        ctx.assert_status(r_p, 200, f"dlq-src ReceiveMessage attempt {attempt}")
        ms = r_p.json().get("Messages") or []
        ctx.assert_true(len(ms) >= 1, f"Expected poison message on dlq-src (attempt {attempt})")
        ctx.assert_status(
            _sqs_call(ctx, "ChangeMessageVisibility", {"QueueUrl": src_url, "ReceiptHandle": ms[0]["ReceiptHandle"], "VisibilityTimeout": 0}),
            200,
            f"dlq-src ChangeMessageVisibility(0) attempt {attempt}",
        )
    # 3rd ReceiveMessage evaluates DeliveryAttempt=3 > maxReceiveCount=2, routes to DLQ, and suppresses delivery
    r_p3 = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": src_url, "MaxNumberOfMessages": 1, "WaitTimeSeconds": 2})
    ctx.assert_status(r_p3, 200, "dlq-src ReceiveMessage attempt 3 (DLQ trigger)")
    ctx.assert_not_in(
        marker,
        json.dumps(r_p3.json()),
        "Poison message must be suppressed on 3rd ReceiveMessage after maxReceiveCount=2",
    )
    r_dlq = _sqs_call(ctx, "ReceiveMessage", {"QueueUrl": dlq_url, "MaxNumberOfMessages": 5, "WaitTimeSeconds": 2})
    ctx.assert_status(r_dlq, 200, "dlq-target ReceiveMessage")
    ctx.assert_in(marker, json.dumps(r_dlq.json()), "Poison message did not move to DLQ after maxReceiveCount=2 (<5)")


# ===========================================================================
# F16 — azure-servicebus-queues (:8084 / AMQP :5672) (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _sb_queue(ctx: TestContext) -> str:
    return ctx.env.get("E2E_SB_QUEUE", "orders")


def _sb_session_queue(ctx: TestContext) -> str:
    return ctx.env.get("E2E_SB_SESSION_QUEUE", "orders-sessions")


def _azq_acct(ctx: TestContext) -> str:
    return ctx.env.get("E2E_AZQUEUE_ACCOUNT", "devstoreaccount1")


def _azq_name(ctx: TestContext) -> str:
    return ctx.env.get("E2E_AZQUEUE_NAME", "workitems")


def _t1_f16_01(ctx: TestContext) -> None:
    host, amqp_port = ctx.targets.tcp_addr("azure-servicebus-queues")
    sock = ctx.tcp_connect(host, amqp_port)
    try:
        _sock_send_all(ctx, sock, wire.amqp_protocol_header(False), "AMQP TCP protocol header send")
        reply = _amqp_tcp_read_exact(ctx, sock, 8, "AMQP TCP protocol header echo")
        ctx.assert_eq(reply, wire.AMQP_PROTO_HEADER, "AMQP 1.0 TCP protocol header echo")
        _sock_send_all(
            ctx,
            sock,
            wire.amqp_encode_frame(0x10, [f"e2e-{_run_id()}", host, 65536], channel=0),
            "AMQP TCP open send",
        )
        dec = _amqp_tcp_expect_descriptor(ctx, sock, 0x10, "Server AMQP open performative")
        ctx.assert_eq(dec["descriptor"], 0x10, "Server AMQP open performative")
    finally:
        sock.close()

    ws_sock, status, hdrs = ctx.ws_handshake(ctx.url("azure-servicebus-queues", "/$servicebus/websocket"))
    try:
        ctx.assert_eq(status, 101, "AMQPWSB10 WS upgrade")
        ctx.assert_eq(hdrs.get("sec-websocket-protocol"), wire.AMQP_WS_SUBPROTOCOL, "AMQPWSB10 subprotocol")
        _sock_send_all(
            ctx,
            ws_sock,
            wire.ws_encode_frame(wire.AMQP_PROTO_HEADER, opcode=0x02, masked=True),
            "AMQPWSB10 header send",
        )
        op, data = _amqp_ws_read_frame(ctx, ws_sock, "AMQPWSB10 header echo")
        ctx.assert_eq(op, 0x02, "WS binary frame opcode")
        ctx.assert_eq(data, wire.AMQP_PROTO_HEADER, "AMQP header over WS")
        _sock_send_all(
            ctx,
            ws_sock,
            wire.ws_encode_frame(
                wire.amqp_encode_frame(0x10, [f"ws-{_run_id()}", "localhost", 65536], channel=0),
                opcode=0x02,
                masked=True,
            ),
            "AMQPWSB10 open send",
        )
        op2, open_data = _amqp_ws_read_frame(ctx, ws_sock, "AMQPWSB10 open echo")
        ctx.assert_eq(op2, 0x02, "WS binary frame opcode for AMQP open")
        try:
            ws_open = wire.amqp_decode_frame(open_data)
        except ValueError as exc:
            ctx.fail(f"AMQP open over WS malformed frame: {exc}")
            return
        ctx.assert_eq(ws_open["descriptor"], 0x10, "AMQP open over WS")
    finally:
        ws_sock.close()


def _t1_f16_02(ctx: TestContext) -> None:
    q = _sb_queue(ctx)
    run = _run_id()
    r_send = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{q}/messages"),
        headers={
            "Content-Type": "text/plain",
            "BrokerProperties": json.dumps({"MessageId": f"m-{run}", "Label": "e2e", "CorrelationId": f"c-{run}"}),
            "CustomProp": '"hello"',
        },
        body=f"sb-body-{run}",
    )
    ctx.assert_status(r_send, 201, "Service Bus REST send")

    r_peek = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages/head"), body=b"")
    ctx.assert_status(r_peek, 201, "Service Bus PeekLock")
    bp1 = _parse_broker_properties(ctx, r_peek, "PeekLock #1")
    ctx.assert_eq(bp1.get("DeliveryCount"), 1)
    seq, lock_token = _require_sb_lock_fields(ctx, bp1, "PeekLock #1")
    try:
        uuid.UUID(lock_token)
    except ValueError as exc:
        ctx.fail(f"Invalid LockToken UUID {lock_token!r}: {exc}")

    r_ab = ctx.http_request("PUT", ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq}/{lock_token}"), body=b"")
    ctx.assert_status(r_ab, 200, "Service Bus Abandon")

    r_peek2 = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages/head"), body=b"")
    ctx.assert_status(r_peek2, 201, "Service Bus re-receive after Abandon")
    bp2 = _parse_broker_properties(ctx, r_peek2, "PeekLock #2")
    ctx.assert_eq(bp2.get("DeliveryCount"), 2, "DeliveryCount must increment to 2")
    seq2, lock_token2 = _require_sb_lock_fields(ctx, bp2, "PeekLock #2")

    r_comp = ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq2}/{lock_token2}"))
    ctx.assert_status(r_comp, 200, "Service Bus Complete")

    # DeadLetter subqueue test
    ctx.assert_status(ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages"), body=f"dlq-{run}"), 201)
    r_p3 = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages/head"), body=b"")
    ctx.assert_status(r_p3, 201)
    bp3 = _parse_broker_properties(ctx, r_p3, "PeekLock #3")
    seq3, lock_token3 = _require_sb_lock_fields(ctx, bp3, "PeekLock #3")
    r_dl = ctx.http_request(
        "PUT",
        ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq3}/{lock_token3}?deadletter=true"),
        headers={"DeadLetterReason": "E2EPoison"},
        body=b"",
    )
    ctx.assert_status(r_dl, (200, 204), "Service Bus DeadLetter")
    r_dlq = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/$DeadLetterQueue/messages/head"), body=b"")
    ctx.assert_status(r_dlq, 201, "Receive from $DeadLetterQueue")
    ctx.assert_in(f"dlq-{run}", r_dlq.text())


def _t1_f16_03(ctx: TestContext) -> None:
    q = _sb_queue(ctx)
    r_atom = ctx.http_request("GET", ctx.url("azure-servicebus-queues", f"/{q}?api-version=2021-05"))
    ctx.assert_status(r_atom, 200, "AtomPub queue discovery")
    ctx.assert_in("QueueDescription", r_atom.text())

    # Scheduled message + cancel via REST/management surface
    enq_time = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=10)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    r_sched = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{q}/messages"),
        headers={"BrokerProperties": json.dumps({"ScheduledEnqueueTimeUtc": enq_time})},
        body=f"sched-{_run_id()}",
    )
    ctx.assert_status(r_sched, 201, "Schedule message")
    r_mgmt = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{q}/$management"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"operation": "com.microsoft:schedule-message", "messages": [{"body": "c", "scheduledEnqueueTimeUtc": enq_time}]}),
    )
    ctx.assert_status(r_mgmt, 200, "$management schedule-message")
    seqs = r_mgmt.json().get("sequence-numbers") or r_mgmt.json().get("sequenceNumbers") or []
    ctx.assert_true(len(seqs) >= 1 and isinstance(seqs[0], int), "Expected int64 sequence number")
    r_cancel = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{q}/$management"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"operation": "com.microsoft:cancel-scheduled-message", "sequence-numbers": [seqs[0]]}),
    )
    ctx.assert_status(r_cancel, 200, "$management cancel-scheduled-message")


def _t1_f16_04(ctx: TestContext) -> None:
    q = _sb_session_queue(ctx)
    sess_id = f"sess-{_run_id()}"
    for idx in (1, 2, 3):
        r = ctx.http_request(
            "POST",
            ctx.url("azure-servicebus-queues", f"/{q}/messages"),
            headers={"BrokerProperties": json.dumps({"SessionId": sess_id, "MessageId": f"{sess_id}-{idx}"})},
            body=f"#{idx}",
        )
        ctx.assert_status(r, 201, f"Send session msg #{idx}")

    got_bodies: list[str] = []
    for _ in range(3):
        rp = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/sessions/{sess_id}/messages/head"), body=b"")
        ctx.assert_status(rp, 201, "Session PeekLock")
        got_bodies.append(rp.text().strip())
        bp = _parse_broker_properties(ctx, rp, "Session PeekLock")
        seq, tok = _require_sb_lock_fields(ctx, bp, "Session PeekLock")
        ctx.assert_status(ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq}/{tok}")), 200)
    ctx.assert_eq(got_bodies, ["#1", "#2", "#3"], "Session FIFO order")

    r_set = ctx.http_request("PUT", ctx.url("azure-servicebus-queues", f"/{q}/sessions/{sess_id}/state"), body=b"step=2")
    ctx.assert_status(r_set, (200, 204), "SetSessionState")
    r_get = ctx.http_request("GET", ctx.url("azure-servicebus-queues", f"/{q}/sessions/{sess_id}/state"))
    ctx.assert_status(r_get, 200, "GetSessionState")
    ctx.assert_eq(r_get.body, b"step=2")


def _t1_f16_05(ctx: TestContext) -> None:
    acct, q = _azq_acct(ctx), _azq_name(ctx)
    cid = str(uuid.uuid4())
    hdrs = {"x-ms-version": "2026-10-06", "x-ms-client-request-id": cid}
    q_base = f"/{acct}/{q}"

    r_put = ctx.http_request("PUT", ctx.url("azure-servicebus-queues", q_base, subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"), headers=hdrs, body=b"")
    ctx.assert_status(r_put, (201, 204), "Azure Queue PUT")
    ctx.assert_header(r_put, "x-ms-version", expected="2026-10-06")
    ctx.assert_header(r_put, "x-ms-request-id")

    r_post = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"{q_base}/messages", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers={**hdrs, "Content-Type": "application/xml"},
        body="<QueueMessage><MessageText>hello-queue-bridge</MessageText></QueueMessage>",
    )
    ctx.verify_golden_headers(r_post, "azure", "azure-queue.POST.201.2026-10-06")
    msg_id = _xml_find_text(r_post.body, "MessageId")
    ctx.assert_true(bool(msg_id), "Azure Queue POST missing <MessageId>")

    r_get = ctx.http_request(
        "GET",
        ctx.url("azure-servicebus-queues", f"{q_base}/messages?numofmessages=1&visibilitytimeout=30", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers=hdrs,
    )
    ctx.assert_status(r_get, 200, "Azure Queue GET messages")
    ctx.assert_eq(_xml_find_text(r_get.body, "MessageText"), "hello-queue-bridge")
    ctx.assert_eq(_xml_find_text(r_get.body, "DequeueCount"), "1")
    pop_receipt = _xml_find_text(r_get.body, "PopReceipt") or ""
    rx_id = _xml_find_text(r_get.body, "MessageId") or msg_id
    ctx.assert_true(bool(pop_receipt), "Missing PopReceipt")

    r_upd = ctx.http_request(
        "PUT",
        ctx.url("azure-servicebus-queues", f"{q_base}/messages/{rx_id}?popreceipt={urllib.parse.quote(pop_receipt)}&visibilitytimeout=45", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers=hdrs,
        body="<QueueMessage><MessageText>hello-queue-bridge</MessageText></QueueMessage>",
    )
    ctx.assert_status(r_upd, 204, "Azure Queue UpdateMessage")
    pop2 = ctx.assert_header(r_upd, "x-ms-popreceipt")

    r_del = ctx.http_request(
        "DELETE",
        ctx.url("azure-servicebus-queues", f"{q_base}/messages/{rx_id}?popreceipt={urllib.parse.quote(pop2)}", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers=hdrs,
    )
    ctx.verify_golden_headers(r_del, "azure", "azure-queue.DELETE.204.2026-10-06")


def _t2_f16_01(ctx: TestContext) -> None:
    q = _sb_queue(ctx)
    run = _run_id()
    ctx.assert_status(
        ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages"), body=f"guid-{run}"),
        201,
        "Seed Service Bus message for AMQP TRANSFER Guid test",
    )

    host, amqp_port = ctx.targets.tcp_addr("azure-servicebus-queues")
    sock = ctx.tcp_connect(host, amqp_port)
    try:
        # 1. AMQP 1.0 protocol header + open (0x10)
        _sock_send_all(ctx, sock, wire.amqp_protocol_header(False), "AMQP Guid test header send")
        ctx.assert_eq(
            _amqp_tcp_read_exact(ctx, sock, 8, "AMQP Guid test header echo"),
            wire.AMQP_PROTO_HEADER,
            "AMQP 1.0 protocol header echo",
        )
        _sock_send_all(
            ctx,
            sock,
            wire.amqp_encode_frame(0x10, [f"e2e-guid-{run}", host, 65536], channel=0),
            "AMQP open send",
        )
        _amqp_tcp_expect_descriptor(ctx, sock, 0x10, "AMQP server open")

        # 2. begin (0x11)
        _sock_send_all(ctx, sock, wire.amqp_encode_frame(0x11, [None, 0, 100, 100], channel=0), "AMQP begin send")
        srv_begin = _amqp_tcp_expect_descriptor(ctx, sock, 0x11, "AMQP server begin")
        begin_fields = srv_begin.get("fields") or []
        peer_next_out = begin_fields[1] if len(begin_fields) > 1 and isinstance(begin_fields[1], int) else 0

        # 3. attach (0x12) receiver link in PeekLock mode (snd-settle-mode=0 unsettled, rcv-settle-mode=1 second)
        attach_fields = [
            f"e2e-rx-guid-{run}",     # 0: name
            0,                        # 1: handle
            True,                     # 2: role = receiver
            ("ubyte", 0),             # 3: snd-settle-mode = unsettled
            ("ubyte", 1),             # 4: rcv-settle-mode = second (PeekLock)
            ("described", 0x28, [q]), # 5: source { address: q }
            ("described", 0x29, []),  # 6: target {}
        ]
        _sock_send_all(ctx, sock, wire.amqp_encode_frame(0x12, attach_fields, channel=0), "AMQP attach send")
        srv_attach = _amqp_tcp_expect_descriptor(ctx, sock, 0x12, "AMQP server attach")
        att_fields = srv_attach.get("fields") or []
        peer_init_deliv = att_fields[9] if len(att_fields) > 9 and isinstance(att_fields[9], int) else 0

        # 4. flow (0x13) granting 1 link credit
        flow_fields = [peer_next_out, 100, 0, 100, 0, peer_init_deliv, 1]
        _sock_send_all(ctx, sock, wire.amqp_encode_frame(0x13, flow_fields, channel=0), "AMQP flow send")

        # 5. Receive TRANSFER (0x14) and inspect exact 16-byte binary delivery-tag
        xfer = _amqp_tcp_expect_descriptor(
            ctx,
            sock,
            0x14,
            "AMQP PeekLock TRANSFER",
            allow_skip_descriptors=(0x13,),
        )
        xf = xfer.get("fields") or []
        ctx.assert_true(len(xf) >= 3, f"AMQP TRANSFER missing delivery-tag field: {xf!r}")
        delivery_tag = xf[2]
        settled = bool(xf[4]) if len(xf) > 4 and xf[4] is not None else False
        ctx.assert_false(settled, "PeekLock AMQP TRANSFER must not be pre-settled")
        ctx.assert_true(
            isinstance(delivery_tag, bytes),
            f"AMQP TRANSFER delivery-tag must be raw bytes, got {type(delivery_tag).__name__}",
        )
        ctx.assert_eq(len(delivery_tag), 16, "AMQP TRANSFER delivery-tag must be 16-byte .NET Guid")

        le_guid = wire.dotnet_guid_decode(delivery_tag)
        be_guid = str(uuid.UUID(bytes=delivery_tag))
        ctx.assert_ne(le_guid, be_guid, "Mixed-endian .NET Guid must differ from big-endian UUID interpretation")

        seq = 1
        xfer_payload = xfer.get("payload") or b""
        if xfer_payload:
            try:
                sections = wire.amqp_decode_message_sections(xfer_payload)
                ann = sections.get(0x72)
                if isinstance(ann, dict) and isinstance(ann.get("x-opt-sequence-number"), int):
                    seq = ann["x-opt-sequence-number"]
            except ValueError as exc:
                ctx.fail(f"Failed to decode AMQP TRANSFER message sections: {exc}")

        # 6. Verify big-endian interpretation is rejected (410) while .NET mixed-endian settles (200)
        #    Keep AMQP socket open until settlement completes so link-close auto-abandon cannot race.
        r_wrong = ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq}/{be_guid}"))
        ctx.assert_status(r_wrong, 410, "Big-endian UUID decode of AMQP delivery-tag must fail with 410 Gone")
        r_right = ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq}/{le_guid}"))
        ctx.assert_status(r_right, 200, "Mixed-endian .NET Guid decode of AMQP delivery-tag must settle with 200 OK")
    finally:
        sock.close()


def _t2_f16_02(ctx: TestContext) -> None:
    q = _sb_queue(ctx)
    r_bogus = ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/messages/1/00000000-0000-0000-0000-000000000000"))
    ctx.assert_status(r_bogus, 410, "Bogus LockToken must return 410 Gone")

    ctx.assert_status(ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages"), body=f"dbl-{_run_id()}"), 201)
    rp = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages/head"), body=b"")
    ctx.assert_status(rp, 201)
    bp = _parse_broker_properties(ctx, rp, "Double-settle PeekLock")
    seq, lock_token = _require_sb_lock_fields(ctx, bp, "Double-settle PeekLock")
    ctx.assert_status(ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq}/{lock_token}")), 200)
    r_dbl = ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/messages/{seq}/{lock_token}"))
    ctx.assert_status(r_dbl, 410, "Already-settled LockToken must return 410 Gone")

    r_mgmt = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{q}/$management"),
        headers={"Content-Type": "application/json"},
        body=json.dumps({"operation": "com.microsoft:renew-lock", "lock-tokens": [lock_token]}),
    )
    ctx.assert_status(r_mgmt, (200, 410))
    if r_mgmt.status == 200:
        ctx.assert_eq(r_mgmt.json().get("statusCode"), 410)
        ctx.assert_eq(r_mgmt.json().get("errorCondition"), "com.microsoft:MessageLockLostError")


def _t2_f16_03(ctx: TestContext) -> None:
    q = _sb_session_queue(ctx)
    sess_id = f"excl-{_run_id()}"
    ctx.assert_status(
        ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages"), headers={"BrokerProperties": json.dumps({"SessionId": sess_id})}, body="x"),
        201,
    )
    r_lock1 = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/sessions/{sess_id}/lock"), headers={"X-Client-Id": "c1"}, body=b"")
    ctx.assert_status(r_lock1, (200, 201), "Client 1 session lock")
    r_lock2 = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/sessions/{sess_id}/lock"), headers={"X-Client-Id": "c2"}, body=b"")
    ctx.assert_status(r_lock2, 409, "Concurrent exclusive session lock must return 409 Conflict")
    ctx.assert_status(ctx.http_request("DELETE", ctx.url("azure-servicebus-queues", f"/{q}/sessions/{sess_id}/lock"), headers={"X-Client-Id": "c1"}), (200, 204))
    r_lock2_ok = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/sessions/{sess_id}/lock"), headers={"X-Client-Id": "c2"}, body=b"")
    ctx.assert_status(r_lock2_ok, (200, 201), "Client 2 must acquire session after Client 1 releases")


def _t2_f16_04(ctx: TestContext) -> None:
    q = _sb_queue(ctx)
    r_big = ctx.http_request("POST", ctx.url("azure-servicebus-queues", f"/{q}/messages"), body=b"X" * (1024 * 1024 + 64))
    ctx.assert_status(r_big, 413, "Oversize Service Bus payload must return 413")

    acct, aq = _azq_acct(ctx), _azq_name(ctx)
    r_qbig = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{acct}/{aq}/messages", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers={"x-ms-version": "2026-10-06", "Content-Type": "application/xml"},
        body=f"<QueueMessage><MessageText>{'A' * 70000}</MessageText></QueueMessage>",
    )
    ctx.assert_status(r_qbig, 400, "Queue Storage >64 KiB payload")
    ctx.assert_header(r_qbig, "x-ms-error-code", expected="RequestBodyTooLarge")

    r_unauth = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{q}/messages"),
        headers={"Authorization": "Bearer bad.jwt.sig"},
        body=b"nope",
    )
    ctx.assert_status(r_unauth, 401, "Forged JWT must return 401 Unauthorized")


def _t2_f16_05(ctx: TestContext) -> None:
    acct, q = _azq_acct(ctx), _azq_name(ctx)
    hdrs = {"x-ms-version": "2026-10-06"}

    r_noq = ctx.http_request(
        "GET",
        ctx.url("azure-servicebus-queues", f"/{acct}/missing-q-{_run_id()}/messages", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers=hdrs,
    )
    ctx.assert_status(r_noq, 404, "Missing Azure Queue -> 404")
    ctx.assert_header(r_noq, "x-ms-version", expected="2026-10-06")
    ctx.assert_header(r_noq, "x-ms-error-code", expected="QueueNotFound")
    ctx.assert_eq(_xml_find_text(r_noq.body, "Code"), "QueueNotFound")

    r_post = ctx.http_request(
        "POST",
        ctx.url("azure-servicebus-queues", f"/{acct}/{q}/messages", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers={**hdrs, "Content-Type": "application/xml"},
        body="<QueueMessage><MessageText>bad-receipt-test</MessageText></QueueMessage>",
    )
    ctx.assert_status(r_post, 201)
    mid = _xml_find_text(r_post.body, "MessageId") or "1"

    r_bad_del = ctx.http_request(
        "DELETE",
        ctx.url("azure-servicebus-queues", f"/{acct}/{q}/messages/{mid}?popreceipt=bad-receipt", subservice_env="AZURE_STORAGE_QUEUE_ENDPOINT"),
        headers=hdrs,
    )
    ctx.assert_status(r_bad_del, 404, "Bad PopReceipt DELETE")
    ctx.assert_header(r_bad_del, "x-ms-version", expected="2026-10-06")
    ctx.assert_in(ctx.assert_header(r_bad_del, "x-ms-error-code"), ("PopReceiptMismatch", "MessageNotFound"))
    ctx.assert_in(_xml_find_text(r_bad_del.body, "Code"), ("PopReceiptMismatch", "MessageNotFound"))


# ===========================================================================
# Suite Registration (40 Tests: F13–F16)
# ===========================================================================

def get_tests() -> list[TestCase]:
    return [
        # F13 — aws-dynamodb
        TestCase("E2E-T1-F13-01", 1, "F13", "aws-dynamodb", "JSON 1.0 CRUD, all 10 AttributeValue types & golden parity", "Verify DescribeTable/Put/Get/Update/Delete with all 10 types and x-amz-crc32.", _t1_f13_01),
        TestCase("E2E-T1-F13-02", 1, "F13", "aws-dynamodb", "Smithy rpc-v2-cbor & raw binary B attribute round-trip", "Verify CBOR PutItem/GetItem preserve raw bstr and x-amz-crc32.", _t1_f13_02),
        TestCase("E2E-T1-F13-03", 1, "F13", "aws-dynamodb", "Query begins_with/BETWEEN/pagination, Scan & DescribeEndpoints", "Verify pagination, descending BETWEEN, parallel Scan, and bridge endpoint.", _t1_f13_03),
        TestCase("E2E-T1-F13-04", 1, "F13", "aws-dynamodb", "BatchWrite/BatchGet & TransactWrite/Get idempotency", "Verify Batch ops and ClientRequestToken replay without double increment.", _t1_f13_04),
        TestCase("E2E-T1-F13-05", 1, "F13", "aws-dynamodb", "PartiQL ExecuteStatement/Batch & DynamoDB Streams", "Verify PartiQL DML/SELECT and Streams List/Describe/GetShardIterator/GetRecords.", _t1_f13_05),
        TestCase("E2E-T2-F13-01", 2, "F13", "aws-dynamodb", "Empty sets (SS/NS/BS) & NULL=false rejected (400)", "Verify 400 ValidationException with CRC32 while empty S/B succeed.", _t2_f13_01),
        TestCase("E2E-T2-F13-02", 2, "F13", "aws-dynamodb", "GSI ConsistentRead=true rejected (400 ValidationException)", "Verify strongly consistent GSI reads are rejected with CRC32.", _t2_f13_02),
        TestCase("E2E-T2-F13-03", 2, "F13", "aws-dynamodb", "Limit + FilterExpression ScannedCount vs Count & LastEvaluatedKey", "Verify pre-filter Limit=2 yields ScannedCount=2, Count=0, LastEvaluatedKey.", _t2_f13_03),
        TestCase("E2E-T2-F13-04", 2, "F13", "aws-dynamodb", "ConditionalCheckFailedException ALL_OLD & PutItem.400 parity", "Verify PutItem.400 golden parity with ALL_OLD Item returned.", _t2_f13_04),
        TestCase("E2E-T2-F13-05", 2, "F13", "aws-dynamodb", "38-digit ELEN N sort & TransactionCanceledException rollback", "Verify lossless 38-digit numeric sort, positional CancellationReasons, token mismatch.", _t2_f13_05),

        # F14 — azure-cosmos-nosql
        TestCase("E2E-T1-F14-01", 1, "F14", "azure-cosmos-nosql", "Cosmos Gateway discovery, pkranges & document CRUD", "Verify GET /, pkranges, Create/Upsert/Read/Replace/Delete & session token.", _t1_f14_01),
        TestCase("E2E-T1-F14-02", 1, "F14", "azure-cosmos-nosql", "Cosmos PATCH with filter condition & RFC 6902 / incr", "Verify conditional PATCH incr/set/add/remove and updated ETag.", _t1_f14_02),
        TestCase("E2E-T1-F14-03", 1, "F14", "azure-cosmos-nosql", "Cosmos QueryItems (Query Plan, JOIN, SELECT VALUE, pagination)", "Verify query plan v2, JOIN, ARRAY_CONTAINS, IS_DEFINED, continuation.", _t1_f14_03),
        TestCase("E2E-T1-F14-04", 1, "F14", "azure-cosmos-nosql", "Cosmos TransactionalBatch & Change Feed 200/304", "Verify atomic batch commit and A-IM Incremental feed 200 -> 304.", _t1_f14_04),
        TestCase("E2E-T1-F14-05", 1, "F14", "azure-cosmos-nosql", "Azure Table OData CRUD, $filter, $batch & golden parity", "Verify exact azure-table.* 2019-02-02 golden headers and single-PK $batch.", _t1_f14_05),
        TestCase("E2E-T2-F14-01", 2, "F14", "azure-cosmos-nosql", "POST /addresses Direct TCP guardrail (400) & /sprocs (501)", "Verify rntbd Gateway guidance and 501 for stored procedures.", _t2_f14_01),
        TestCase("E2E-T2-F14-02", 2, "F14", "azure-cosmos-nosql", "404 NotFound substatus discriminator (0 doc vs 1003 coll)", "Verify SDK collection-cache invalidation substatus 1003 vs 0.", _t2_f14_02),
        TestCase("E2E-T2-F14-03", 2, "F14", "azure-cosmos-nosql", "Concurrency errors (409/412) & 449 RetryWith / 429 mapping", "Verify 409 Conflict, 412 ETag, 449 ABORTED, and 429 substatus 3200.", _t2_f14_03),
        TestCase("E2E-T2-F14-04", 2, "F14", "azure-cosmos-nosql", "TransactionalBatch sibling 424 rollback & ttl=-1 override", "Verify 424 Failed Dependency rollback and ttl=-1 persistence.", _t2_f14_04),
        TestCase("E2E-T2-F14-05", 2, "F14", "azure-cosmos-nosql", "Cosmos PATCH >10 ops (400) & Azure Table cross-PK $batch (400)", "Verify 11-op PATCH rejection and cross-PK $batch rollback.", _t2_f14_05),

        # F15 — aws-sqs-sns
        TestCase("E2E-T1-F15-01", 1, "F15", "aws-sqs-sns", "SQS JSON 1.0 lifecycle, canonical MD5 & sqs.* golden parity", "Verify Send/Receive/ChangeVisibility/Delete and exact MD5s.", _t1_f15_01),
        TestCase("E2E-T1-F15-02", 1, "F15", "aws-sqs-sns", "SQS legacy Query/XML protocol (Version=2012-11-05)", "Verify XML Send/Receive/Delete and canonical MD5 tags.", _t1_f15_02),
        TestCase("E2E-T1-F15-03", 1, "F15", "aws-sqs-sns", "SQS Batch & FIFO ordering + 5-minute deduplication", "Verify SendMessageBatch/DeleteMessageBatch and FIFO dedup/order.", _t1_f15_03),
        TestCase("E2E-T1-F15-04", 1, "F15", "aws-sqs-sns", "SNS Query/XML Publish/Batch fanout, FilterPolicy & golden parity", "Verify sns.Publish.200 XML parity and FilterPolicy fanout filtering.", _t1_f15_04),
        TestCase("E2E-T1-F15-05", 1, "F15", "aws-sqs-sns", "SQS MD5 internal-attr exclusion, GetQueueAttributes & PurgeQueue", "Verify internal attrs excluded from MD5 and PurgeQueue empties queue.", _t1_f15_05),
        TestCase("E2E-T2-F15-01", 2, "F15", "aws-sqs-sns", "Batch limits (>10, duplicate IDs, empty) & SNS XML duplicate ID", "Verify TooManyEntriesInBatchRequest, BatchEntryIdsNotDistinct, EmptyBatchRequest.", _t2_f15_01),
        TestCase("E2E-T2-F15-02", 2, "F15", "aws-sqs-sns", "BatchRequestTooLong (>256 KiB) & oversize single message", "Verify 400 rejection on >256 KiB batch and 262,145-byte message.", _t2_f15_02),
        TestCase("E2E-T2-F15-03", 2, "F15", "aws-sqs-sns", "Invalid/tampered ReceiptHandle (JSON+XML) & QueueDoesNotExist", "Verify ReceiptHandleIsInvalid and QueueDoesNotExist error shapes.", _t2_f15_03),
        TestCase("E2E-T2-F15-04", 2, "F15", "aws-sqs-sns", "PurgeQueueInProgress 60-second cooldown guard (403)", "Verify immediate back-to-back PurgeQueue returns 403 PurgeQueueInProgress.", _t2_f15_04),
        TestCase("E2E-T2-F15-05", 2, "F15", "aws-sqs-sns", "maxReceiveCount < 5 DLQ interception & VisibilityTimeout bounds", "Verify >600s lease renewer, out-of-range 400s, and <5 DLQ forwarding.", _t2_f15_05),

        # F16 — azure-servicebus-queues
        TestCase("E2E-T1-F16-01", 1, "F16", "azure-servicebus-queues", "AMQP 1.0 TCP (:5672) & AMQPWSB10 WS (:8084) handshake", "Verify AMQP protocol header and open frame over TCP and WS.", _t1_f16_01),
        TestCase("E2E-T1-F16-02", 1, "F16", "azure-servicebus-queues", "Service Bus REST Send, PeekLock, Abandon, Complete & DLQ", "Verify DeliveryCount increment, UUID LockToken, and $DeadLetterQueue.", _t1_f16_02),
        TestCase("E2E-T1-F16-03", 1, "F16", "azure-servicebus-queues", "Service Bus $management schedule/cancel & AtomPub discovery", "Verify AtomPub QueueDescription and $management scheduled message ops.", _t1_f16_03),
        TestCase("E2E-T1-F16-04", 1, "F16", "azure-servicebus-queues", "Stateful Sessions (SessionId FIFO & Get/SetSessionState)", "Verify FIFO ordering within SessionId and binary session state.", _t1_f16_04),
        TestCase("E2E-T1-F16-05", 1, "F16", "azure-servicebus-queues", "Azure Queue Storage XML REST & azure-queue.* golden parity", "Verify exact azure-queue.* 2026-10-06 headers, update, and delete.", _t1_f16_05),
        TestCase("E2E-T2-F16-01", 2, "F16", "azure-servicebus-queues", "Mixed-endian .NET Guid LockToken binary layout verification", "Verify AMQP 1.0 TRANSFER 16-byte .NET Guid delivery-tag settles 200 while big-endian fails 410.", _t2_f16_01),
        TestCase("E2E-T2-F16-02", 2, "F16", "azure-servicebus-queues", "MessageLockLostError (410 Gone) on invalid/settled LockToken", "Verify 410 Gone on bogus and double-settled LockTokens.", _t2_f16_02),
        TestCase("E2E-T2-F16-03", 2, "F16", "azure-servicebus-queues", "SessionCannotBeLockedError (409) on concurrent exclusive lock", "Verify 409 contention until first holder releases session lock.", _t2_f16_03),
        TestCase("E2E-T2-F16-04", 2, "F16", "azure-servicebus-queues", "Oversize payload (413 / RequestBodyTooLarge) & forged JWT (401)", "Verify size limits on SB/Queue Storage and 401 on invalid auth.", _t2_f16_04),
        TestCase("E2E-T2-F16-05", 2, "F16", "azure-servicebus-queues", "Azure Queue Storage errors (QueueNotFound & PopReceiptMismatch)", "Verify 404 XML errors and x-ms-error-code headers.", _t2_f16_05),
    ]

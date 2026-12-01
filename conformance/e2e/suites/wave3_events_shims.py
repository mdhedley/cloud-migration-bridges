"""Wave 3 Event Buses, Streaming & Serverless Shims Opaque-Box E2E Tests: Features F20–F24 (50 tests).

Covers:
  - F20: aws-eventbridge (:8085) — 5 Tier 1 + 5 Tier 2 (matching live events.PutEvents.200)
  - F21: azure-eventgrid (:8086) — 5 Tier 1 + 5 Tier 2
  - F22: aws-kinesis (:8087) — 5 Tier 1 + 5 Tier 2 (CBOR, JSON, KPL, EFO EventStream, CloudWatch)
  - F23: azure-eventhubs (:8088 / AMQP :5673) — 5 Tier 1 + 5 Tier 2 (REST, AMQP TCP/WS, $cbs, $management, epoch)
  - F24: serverless-runtime-shims (:8080 / Lambda Runtime :9001) — 5 Tier 1 + 5 Tier 2

Pure Python 3.12 stdlib; zero internal Go imports; zero dummy/mock passes.
"""

from __future__ import annotations

import base64
import binascii
import datetime
import hashlib
import http.client
import json
import re
import socket
import ssl
import struct
import sys
import threading
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from typing import Any, Callable

sys.dont_write_bytecode = True

from .. import wire
from ..framework import HttpResponse, TestCase, TestContext


# ---------------------------------------------------------------------------
# Shared Wave 3 Helpers
# ---------------------------------------------------------------------------

def _run_id() -> str:
    return uuid.uuid4().hex[:8]


def _iso_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _valid_test_oidc_jwt(subject: str = "wave3-e2e@corp.com") -> str:
    now = int(time.time())
    return wire.make_test_jwt(
        {
            "iss": "https://issuer.e2e.local",
            "sub": subject,
            "email": subject,
            "aud": "cloud-migration-bridges",
            "iat": now - 10,
            "exp": now + 3600,
        },
        kid="e2e-test-key",
        alg="HS256",
    )


def _assert_no_internal_leak(ctx: TestContext, resp: HttpResponse, label: str) -> None:
    txt = resp.text()
    ctx.assert_not_in("goroutine ", txt, f"{label}: leaked Go stack trace")
    ctx.assert_not_in("rpc error: code =", txt, f"{label}: leaked gRPC error")


def _safe_cbor_decode(ctx: TestContext, raw: bytes, label: str) -> Any:
    try:
        return wire.cbor_decode(raw)
    except Exception as exc:
        ctx.fail(f"{label}: CBOR decode error: {exc}; raw={raw[:160]!r}")
        raise AssertionError("unreachable")


def _xml_find_text(xml_bytes: bytes, local_name: str, label: str = "XML") -> str | None:
    try:
        root = ET.fromstring(xml_bytes)
    except ET.ParseError as exc:
        raise AssertionError(f"Malformed {label}: {exc}; raw={xml_bytes[:300]!r}") from exc
    for el in root.iter():
        tag = el.tag.split("}", 1)[-1] if "}" in el.tag else el.tag
        if tag == local_name and el.text is not None:
            return el.text.strip()
    return None


def _b64_decode(ctx: TestContext, raw: Any, label: str) -> bytes:
    if isinstance(raw, bytes):
        return raw
    if not isinstance(raw, str):
        ctx.fail(f"{label}: expected base64 str/bytes, got {type(raw).__name__}")
        raise AssertionError("unreachable")
    try:
        return base64.b64decode(raw)
    except (ValueError, TypeError, binascii.Error) as exc:
        ctx.fail(f"{label}: invalid base64: {exc}")
        raise AssertionError("unreachable")


def _safe_int(ctx: TestContext, val: Any, label: str) -> int:
    if isinstance(val, bool):
        ctx.fail(f"{label}: expected integer, got bool {val!r}")
        raise AssertionError("unreachable")
    try:
        return int(val)
    except (ValueError, TypeError) as exc:
        ctx.fail(f"{label}: expected integer, got {val!r} ({exc})")
        raise AssertionError("unreachable")


def _safe_ws_decode(ctx: TestContext, sock: socket.socket, label: str) -> tuple[int, bytes]:
    try:
        return wire.ws_decode_frame(sock)
    except (EOFError, ValueError, OSError, TimeoutError) as exc:
        ctx.fail(f"{label}: WebSocket frame decode failed: {exc}")
        raise AssertionError("unreachable")


def _safe_amqp_decode(ctx: TestContext, raw: bytes, label: str) -> dict[str, Any]:
    try:
        frame = wire.amqp_decode_frame(raw)
    except (ValueError, TypeError) as exc:
        ctx.fail(f"{label}: AMQP frame decode failed: {exc}")
        raise AssertionError("unreachable")
    ctx.assert_true(isinstance(frame, dict), f"{label}: expected AMQP frame dict")
    return frame


def _as_dict(val: Any) -> dict[str, Any]:
    return val if isinstance(val, dict) else {}


def _as_list(val: Any) -> list[Any]:
    return val if isinstance(val, list) else []


def _extract_ce_types(obj: Any) -> list[str]:
    found: list[str] = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            kl = str(k).lower()
            if kl in ("ce-type", "type") and isinstance(v, str):
                found.append(v)
            else:
                found.extend(_extract_ce_types(v))
    elif isinstance(obj, list):
        for item in obj:
            found.extend(_extract_ce_types(item))
    return found


def _assert_eg_publish_body(ctx: TestContext, resp: HttpResponse, label: str, *, require_empty: bool = False) -> None:
    if not resp.body:
        return
    if require_empty:
        ctx.fail(f"{label}: expected empty HTTP 200 body per Event Grid spec, got {len(resp.body)}B: {resp.body[:120]!r}")
    try:
        decoded = resp.body.decode("utf-8")
    except UnicodeDecodeError as exc:
        ctx.fail(f"{label}: response body is not valid UTF-8: {exc}")
        return
    if decoded.strip():
        resp.json_dict()


# ---- EventBridge Helpers --------------------------------------------------

def _eb_bus(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EB_BUS", "default")


def _eb_call(
    ctx: TestContext,
    op: str,
    payload: dict[str, Any],
    *,
    content_type: str = "application/x-amz-json-1.1",
    extra_headers: dict[str, str] | None = None,
) -> HttpResponse:
    hdrs = {
        "Content-Type": content_type,
        "X-Amz-Target": f"AWSEvents.{op}",
    }
    if extra_headers:
        hdrs.update(extra_headers)
    return ctx.http_request(
        "POST",
        ctx.url("aws-eventbridge", "/", subservice_env="AWS_ENDPOINT_URL_EVENTBRIDGE"),
        headers=hdrs,
        body=json.dumps(payload, separators=(",", ":")),
    )


# ---- Event Grid Helpers ---------------------------------------------------

def _eg_topic(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EG_TOPIC", "orders-topic")


def _eg_ns_topic(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EG_NS_TOPIC", "orders-ns")


def _eg_ns_sub(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EG_NS_SUB", "orders-pull-sub")


def _eg_filtered_sub(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EG_FILTERED_SUB", "orders-us-high")


def _eg_domain(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EG_DOMAIN", "orders-domain")


def _eg_auth_hdrs(extra: dict[str, str] | None = None) -> dict[str, str]:
    h = {"Authorization": f"Bearer {_valid_test_oidc_jwt('eg-user@corp.com')}"}
    if extra:
        h.update(extra)
    return h


# ---- Kinesis & KPL & Streaming EventStream Helpers ------------------------

def _kin_stream(ctx: TestContext) -> str:
    return ctx.env.get("E2E_KINESIS_STREAM", "e2e-stream")


def _kinesis_json(
    ctx: TestContext,
    op: str,
    payload: dict[str, Any],
    *,
    extra_headers: dict[str, str] | None = None,
) -> HttpResponse:
    hdrs = {
        "Content-Type": "application/x-amz-json-1.1",
        "Accept": "application/x-amz-json-1.1",
        "X-Amz-Target": f"Kinesis_20131202.{op}",
    }
    if extra_headers:
        hdrs.update(extra_headers)
    return ctx.http_request(
        "POST",
        ctx.url("aws-kinesis", "/", subservice_env="AWS_ENDPOINT_URL_KINESIS"),
        headers=hdrs,
        body=json.dumps(payload, separators=(",", ":")),
    )


def _kinesis_cbor(
    ctx: TestContext,
    op: str,
    payload: dict[str, Any],
    *,
    extra_headers: dict[str, str] | None = None,
) -> HttpResponse:
    hdrs = {
        "Content-Type": "application/x-amz-cbor-1.1",
        "Accept": "application/x-amz-cbor-1.1",
        "X-Amz-Target": f"Kinesis_20131202.{op}",
    }
    if extra_headers:
        hdrs.update(extra_headers)
    return ctx.http_request(
        "POST",
        ctx.url("aws-kinesis", "/", subservice_env="AWS_ENDPOINT_URL_KINESIS"),
        headers=hdrs,
        body=wire.cbor_encode(payload),
    )


def _encode_pb_varint(n: int) -> bytes:
    out = bytearray()
    val = n
    while True:
        b = val & 0x7F
        val >>= 7
        if val:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _encode_pb_len_field(field_num: int, data: bytes) -> bytes:
    tag = (field_num << 3) | 2
    return _encode_pb_varint(tag) + _encode_pb_varint(len(data)) + data


def _encode_kpl_aggregated_record(records: list[tuple[str, bytes]]) -> bytes:
    """Pure-Python AWS KPL AggregatedRecord (magic 0xF3899AC2 + protobuf + MD5)."""
    pk_table: list[str] = []
    pk_index: dict[str, int] = {}
    proto = bytearray()
    for pk, _ in records:
        if pk not in pk_index:
            pk_index[pk] = len(pk_table)
            pk_table.append(pk)
            proto.extend(_encode_pb_len_field(1, pk.encode("utf-8")))
    for pk, data in records:
        inner = bytearray()
        inner.extend(_encode_pb_varint((1 << 3) | 0))  # partition_key_index (field 1, varint)
        inner.extend(_encode_pb_varint(pk_index[pk]))
        inner.extend(_encode_pb_len_field(3, data))    # data (field 3, bytes)
        proto.extend(_encode_pb_len_field(3, bytes(inner)))  # records (field 3)
    proto_bytes = bytes(proto)
    return b"\xf3\x89\x9a\xc2" + proto_bytes + hashlib.md5(proto_bytes).digest()


def _read_streaming_eventstream_frames(
    ctx: TestContext,
    url: str,
    method: str,
    headers: dict[str, str],
    body: bytes,
    *,
    min_frames: int = 1,
    timeout: float | None = None,
) -> tuple[int, dict[str, str], list[tuple[dict[str, Any], bytes]]]:
    """Read AWS Binary EventStream frames incrementally without blocking for full stream close."""
    parsed = urllib.parse.urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    eff_timeout = ctx.timeout if timeout is None else float(timeout)
    conn: http.client.HTTPConnection | None = None
    try:
        if parsed.scheme == "https":
            conn = http.client.HTTPSConnection(host, port, timeout=eff_timeout, context=ssl.create_default_context())
        else:
            conn = http.client.HTTPConnection(host, port, timeout=eff_timeout)
        req_hdrs = dict(headers)
        req_hdrs.setdefault("Content-Length", str(len(body)))
        conn.request(method.upper(), path, body=body, headers=req_hdrs)
        resp = conn.getresponse()
        hdr_map = {k.lower(): v for k, v in resp.getheaders()}
        if resp.status != 200:
            raw_err = resp.read()
            ctx.fail(f"Streaming EventStream HTTP {resp.status}: {raw_err[:300]!r}")
        buf = bytearray()
        frames: list[tuple[dict[str, Any], bytes]] = []
        deadline = time.monotonic() + eff_timeout
        while len(frames) < min_frames and time.monotonic() < deadline:
            chunk = resp.read1(4096) if hasattr(resp, "read1") else resp.read(4096)
            if not chunk:
                break
            buf.extend(chunk)
            while len(buf) >= 16:
                total_len = struct.unpack(">I", buf[:4])[0]
                if total_len < 16 or total_len > 16 * 1024 * 1024:
                    ctx.fail(f"Invalid EventStream frame total_len={total_len}")
                if len(buf) < total_len:
                    break
                frame_raw = bytes(buf[:total_len])
                del buf[:total_len]
                try:
                    decoded = wire.eventstream_decode(frame_raw)
                except ValueError as exc:
                    ctx.fail(f"Corrupted EventStream frame: {exc}")
                    raise AssertionError("unreachable")
                frames.extend(decoded)
        return resp.status, hdr_map, frames
    except (OSError, http.client.HTTPException) as exc:
        ctx.fail(f"Streaming EventStream connection failed for {url}: {exc}")
        raise AssertionError("unreachable")
    finally:
        if conn is not None:
            try:
                conn.close()
            except OSError:
                pass


# ---- AMQP 1.0 TCP & WS Helpers (Event Hubs) -------------------------------

def _eh_name(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EVENTHUB_NAME", "e2e-eh")


def _eh_cg(ctx: TestContext) -> str:
    return ctx.env.get("E2E_EH_CONSUMER_GROUP", "analytics")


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
                ctx.fail(f"{label}: TCP closed after {len(buf)}/{n} bytes")
            buf.extend(chunk)
    except (OSError, TimeoutError) as exc:
        ctx.fail(f"{label}: TCP read failed: {exc}")
    return bytes(buf)


def _amqp_tcp_read_frame(ctx: TestContext, sock: Any, label: str) -> dict[str, Any]:
    size_bytes = _amqp_tcp_read_exact(ctx, sock, 4, f"{label} frame size")
    size = struct.unpack(">I", size_bytes)[0]
    ctx.assert_true(8 <= size <= 1024 * 1024, f"{label}: invalid AMQP frame size {size}")
    body = _amqp_tcp_read_exact(ctx, sock, size - 4, f"{label} frame body")
    try:
        return wire.amqp_decode_frame(size_bytes + body)
    except ValueError as exc:
        ctx.fail(f"{label}: AMQP decode error: {exc}")
        raise AssertionError("unreachable")


def _amqp_tcp_expect(ctx: TestContext, sock: Any, expected_desc: int, label: str, max_frames: int = 8) -> dict[str, Any]:
    seen: list[Any] = []
    for _ in range(max_frames):
        fr = _amqp_tcp_read_frame(ctx, sock, label)
        desc = fr.get("descriptor")
        if desc is None:
            continue
        if desc == expected_desc:
            return fr
        seen.append(desc)
    ctx.fail(f"{label}: expected AMQP descriptor {hex(expected_desc)}, saw {seen!r}")
    raise AssertionError("unreachable")


def _amqp_open_session(ctx: TestContext, sock: Any, container_id: str, host: str) -> int:
    _sock_send_all(ctx, sock, wire.amqp_protocol_header(False), "AMQP proto header")
    hdr_resp = _amqp_tcp_read_exact(ctx, sock, 8, "AMQP server proto header")
    ctx.assert_eq(hdr_resp, wire.AMQP_PROTO_HEADER, "AMQP 1.0 protocol header echo")
    _sock_send_all(ctx, sock, wire.amqp_encode_frame(0x10, [container_id, host, ("uint", 65536)], channel=0), "AMQP OPEN")
    _amqp_tcp_expect(ctx, sock, 0x10, "AMQP server OPEN")
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(0x11, [None, ("uint", 0), ("uint", 100), ("uint", 100)], channel=0),
        "AMQP BEGIN",
    )
    beg = _amqp_tcp_expect(ctx, sock, 0x11, "AMQP server BEGIN")
    fields = beg.get("fields") or []
    return int(fields[1]) if len(fields) > 1 and isinstance(fields[1], int) else 0


def _amqp_cbs_put_token(
    ctx: TestContext,
    sock: Any,
    peer_next_out: int,
    token_type: str,
    audience: str,
    token: str,
    *,
    tx_handle: int = 10,
    rx_handle: int = 11,
) -> dict[str, Any]:
    reply_to = f"cbs-reply-{_run_id()}"
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(
            0x12,
            [f"cbs-tx-{_run_id()}", ("uint", tx_handle), False, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, [reply_to]), ("described", 0x29, ["$cbs"]), None, None, ("uint", 0)],
            channel=0,
        ),
        "AMQP CBS tx ATTACH",
    )
    _amqp_tcp_expect(ctx, sock, 0x12, "AMQP CBS tx server ATTACH")
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(
            0x12,
            [f"cbs-rx-{_run_id()}", ("uint", rx_handle), True, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, ["$cbs"]), ("described", 0x29, [reply_to])],
            channel=0,
        ),
        "AMQP CBS rx ATTACH",
    )
    _amqp_tcp_expect(ctx, sock, 0x12, "AMQP CBS rx server ATTACH")
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(
            0x13,
            [("uint", peer_next_out), ("uint", 100), ("uint", 0), ("uint", 100), ("uint", rx_handle), ("uint", 0), ("uint", 10)],
            channel=0,
        ),
        "AMQP CBS rx FLOW",
    )
    props_sec = wire._amqp_encode_value(("described", 0x73, [f"cbs-{_run_id()}", None, "$cbs", None, reply_to]))
    app_sec = wire._amqp_encode_value(
        ("described", 0x74, {"operation": "put-token", "type": token_type, "name": audience})
    )
    val_sec = wire._amqp_encode_value(("described", 0x77, token))
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(0x14, [("uint", tx_handle), ("uint", 0), b"\x01\x00\x00\x00", ("uint", 0), True], channel=0, payload=props_sec + app_sec + val_sec),
        "AMQP CBS put-token TRANSFER",
    )
    xfer = _amqp_tcp_expect(ctx, sock, 0x14, "AMQP CBS response TRANSFER", max_frames=12)
    try:
        secs = wire.amqp_decode_message_sections(xfer.get("payload") or b"")
    except ValueError as exc:
        ctx.fail(f"AMQP CBS response decode error: {exc}")
        raise AssertionError("unreachable")
    app = secs.get(0x74)
    ctx.assert_true(isinstance(app, dict), f"CBS response missing application-properties: {secs!r}")
    return app


def _amqp_mgmt_read(
    ctx: TestContext,
    sock: Any,
    peer_next_out: int,
    entity_type: str,
    name: str,
    *,
    partition: str | None = None,
    tx_handle: int = 20,
    rx_handle: int = 21,
) -> tuple[dict[str, Any], Any]:
    reply_to = f"mgmt-reply-{_run_id()}"
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(
            0x12,
            [f"mgmt-tx-{_run_id()}", ("uint", tx_handle), False, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, [reply_to]), ("described", 0x29, ["$management"]), None, None, ("uint", 0)],
            channel=0,
        ),
        "AMQP $management tx ATTACH",
    )
    _amqp_tcp_expect(ctx, sock, 0x12, "AMQP $management tx server ATTACH")
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(
            0x12,
            [f"mgmt-rx-{_run_id()}", ("uint", rx_handle), True, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, ["$management"]), ("described", 0x29, [reply_to])],
            channel=0,
        ),
        "AMQP $management rx ATTACH",
    )
    _amqp_tcp_expect(ctx, sock, 0x12, "AMQP $management rx server ATTACH")
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(
            0x13,
            [("uint", peer_next_out), ("uint", 100), ("uint", 0), ("uint", 100), ("uint", rx_handle), ("uint", 0), ("uint", 10)],
            channel=0,
        ),
        "AMQP $management rx FLOW",
    )
    app_props: dict[str, Any] = {"operation": "READ", "type": entity_type, "name": name}
    if partition is not None:
        app_props["partition"] = partition
    props_sec = wire._amqp_encode_value(("described", 0x73, [f"mgmt-{_run_id()}", None, "$management", None, reply_to]))
    app_sec = wire._amqp_encode_value(("described", 0x74, app_props))
    _sock_send_all(
        ctx,
        sock,
        wire.amqp_encode_frame(0x14, [("uint", tx_handle), ("uint", 1), b"\x02\x00\x00\x00", ("uint", 0), True], channel=0, payload=props_sec + app_sec),
        "AMQP $management READ TRANSFER",
    )
    xfer = _amqp_tcp_expect(ctx, sock, 0x14, "AMQP $management READ response", max_frames=12)
    try:
        secs = wire.amqp_decode_message_sections(xfer.get("payload") or b"")
    except ValueError as exc:
        ctx.fail(f"AMQP $management response decode error: {exc}")
        raise AssertionError("unreachable")
    app = secs.get(0x74)
    ctx.assert_true(isinstance(app, dict), f"$management response missing application-properties: {secs!r}")
    return app, secs.get(0x77)


def _amqp_receive_eventhub_messages(
    ctx: TestContext,
    hub: str,
    partition: str,
    *,
    consumer_group: str = "$Default",
    filter_expr: str | None = None,
    count: int = 1,
) -> list[tuple[dict[str, Any], bytes]]:
    host, port = ctx.targets.tcp_addr("azure-eventhubs")
    sock = ctx.tcp_connect(host, port)
    out: list[tuple[dict[str, Any], bytes]] = []
    try:
        peer_next = _amqp_open_session(ctx, sock, f"eh-rx-{_run_id()}", host)
        src_fields: list[Any] = [f"{hub}/ConsumerGroups/{consumer_group}/Partitions/{partition}"]
        if filter_expr is not None:
            # source fields: [address, durable, expiry-policy, timeout, dynamic, dynamic-node-properties, distribution-mode, filter]
            src_fields = [
                f"{hub}/ConsumerGroups/{consumer_group}/Partitions/{partition}",
                None,
                None,
                None,
                False,
                None,
                None,
                {
                    ("symbol", "apache.org:selector-filter:string"): (
                        "described",
                        0x0000468C00000004,
                        filter_expr,
                    )
                },
            ]
        _sock_send_all(
            ctx,
            sock,
            wire.amqp_encode_frame(
                0x12,
                [f"rx-{_run_id()}", ("uint", 0), True, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, src_fields), ("described", 0x29, [])],
                channel=0,
            ),
            "EventHubs rx ATTACH",
        )
        _amqp_tcp_expect(ctx, sock, 0x12, "EventHubs rx server ATTACH")
        _sock_send_all(
            ctx,
            sock,
            wire.amqp_encode_frame(
                0x13,
                [("uint", peer_next), ("uint", 100), ("uint", 0), ("uint", 100), ("uint", 0), ("uint", 0), ("uint", max(count, 4))],
                channel=0,
            ),
            "EventHubs rx FLOW",
        )
        for _ in range(count):
            xfer = _amqp_tcp_expect(ctx, sock, 0x14, "EventHubs rx TRANSFER", max_frames=12)
            try:
                secs = wire.amqp_decode_message_sections(xfer.get("payload") or b"")
            except ValueError as exc:
                ctx.fail(f"EventHubs TRANSFER section decode error: {exc}")
                raise AssertionError("unreachable")
            ann = secs.get(0x72) if isinstance(secs.get(0x72), dict) else {}
            raw = secs.get(0x75)
            if isinstance(raw, list):
                body = b"".join(x if isinstance(x, bytes) else str(x).encode("utf-8") for x in raw)
            elif isinstance(raw, bytes):
                body = raw
            elif 0x77 in secs:
                val = secs[0x77]
                body = val if isinstance(val, bytes) else json.dumps(val).encode("utf-8")
            else:
                body = b""
            out.append((ann, body))
    finally:
        sock.close()
    return out


# ---- Serverless Runtime Shim Helpers (F24) --------------------------------

def _lambda_ric_roundtrip(
    ctx: TestContext,
    ingress_fn: Callable[[], HttpResponse],
    handler_fn: Callable[[dict[str, str], Any], tuple[str, dict[str, str], bytes]],
    *,
    expected_invocations: int = 1,
    concurrent_workers: int = 1,
) -> tuple[HttpResponse, list[dict[str, Any]]]:
    """Run bounded Lambda RIC worker thread(s) against :9001 while invoking :8080 ingress."""
    # Fail fast if runtime API or ingress host port is completely unreachable
    rt_url = ctx.url("serverless-lambda-runtime", "/2018-06-01/runtime/invocation/next")
    parsed_rt = urllib.parse.urlparse(rt_url)
    probe_sock = ctx.tcp_connect(parsed_rt.hostname or "127.0.0.1", parsed_rt.port or 9001, timeout=min(ctx.timeout, 2.0))
    probe_sock.close()

    captured: list[dict[str, Any]] = []
    captured_lock = threading.Lock()
    worker_err: list[BaseException] = []
    worker_err_lock = threading.Lock()
    num_workers = max(1, min(concurrent_workers, expected_invocations))
    base_count, extra = divmod(expected_invocations, num_workers)
    started_evt = threading.Event()
    started_count = [0]

    def _worker(invocations: int) -> None:
        with captured_lock:
            started_count[0] += 1
            if started_count[0] >= num_workers:
                started_evt.set()
        try:
            for _ in range(invocations):
                r_next = ctx.http_request("GET", rt_url, timeout=ctx.timeout)
                ctx.assert_status(r_next, 200, "Lambda Runtime API /invocation/next")
                req_id = ctx.assert_header(r_next, "lambda-runtime-aws-request-id")
                event_obj = r_next.json_dict() if r_next.body.strip() else {}
                with captured_lock:
                    captured.append({"headers": dict(r_next.headers), "event": event_obj, "request_id": req_id})
                mode, extra_hdrs, resp_bytes = handler_fn(r_next.headers, event_obj)
                post_url = ctx.url(
                    "serverless-lambda-runtime",
                    f"/2018-06-01/runtime/invocation/{urllib.parse.quote(req_id, safe='')}/{mode}",
                )
                post_hdrs = {"Content-Type": "application/json", **extra_hdrs}
                r_post = ctx.http_request("POST", post_url, headers=post_hdrs, body=resp_bytes, timeout=ctx.timeout)
                ctx.assert_status(r_post, 202, f"Lambda Runtime API /{mode}")
        except BaseException as exc:  # noqa: BLE001
            with worker_err_lock:
                worker_err.append(exc)

    workers: list[threading.Thread] = []
    for idx in range(num_workers):
        inv_cnt = base_count + (1 if idx < extra else 0)
        th = threading.Thread(target=_worker, args=(inv_cnt,), daemon=True)
        th.start()
        workers.append(th)

    if num_workers > 1:
        started_evt.wait(timeout=0.5)
        time.sleep(0.02)

    ingress_resp: HttpResponse | None = None
    ingress_err: BaseException | None = None
    try:
        ingress_resp = ingress_fn()
    except BaseException as exc:  # noqa: BLE001
        ingress_err = exc
    finally:
        for th in workers:
            th.join(timeout=max(ctx.timeout, 2.0))

    if worker_err:
        err = worker_err[0]
        if isinstance(err, AssertionError):
            raise err
        ctx.fail(f"Lambda RIC worker failed: {err}")
    if ingress_err is not None:
        if isinstance(ingress_err, AssertionError):
            raise ingress_err
        ctx.fail(f"Lambda ingress request failed: {ingress_err}")
    assert ingress_resp is not None
    ctx.assert_eq(len(captured), expected_invocations, "Expected Lambda invocation count")
    return ingress_resp, captured


# ===========================================================================
# F20 — aws-eventbridge (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f20_01(ctx: TestContext) -> None:
    run = _run_id()
    bus = _eb_bus(ctx)
    r = _eb_call(
        ctx,
        "PutEvents",
        {
            "Entries": [
                {
                    "Source": "com.acme.orders",
                    "DetailType": "OrderCreated",
                    "Detail": json.dumps({"orderId": f"ord-{run}-1", "amount": 42}),
                    "Time": int(time.time()),
                    "Resources": ["arn:aws:s3:::acme-orders"],
                    "EventBusName": bus,
                },
                {
                    "Source": "com.acme.orders",
                    "DetailType": "OrderCreated",
                    "Detail": json.dumps({"orderId": f"ord-{run}-2", "amount": 99}),
                    "Time": int(time.time()),
                    "EventBusName": bus,
                },
            ]
        },
    )
    ctx.verify_golden_headers(r, "aws", "events.PutEvents.200")
    if r.header("x-amz-crc32") is not None:
        ctx.assert_eq(r.header("x-amz-crc32"), wire.crc32_ieee_decimal(r.body), "Optional EventBridge x-amz-crc32")
    doc = r.json_dict()
    ctx.assert_json_keys(doc, ("Entries", "FailedEntryCount"), "EventBridge PutEvents")
    ctx.assert_eq(doc["FailedEntryCount"], 0, "PutEvents FailedEntryCount")
    entries = _as_list(doc["Entries"])
    ctx.assert_eq(len(entries), 2, "PutEvents Entries length")
    for idx, ent in enumerate(entries):
        ctx.assert_true(isinstance(ent, dict), f"Entry[{idx}] must be JSON object")
        ctx.assert_true(isinstance(ent.get("EventId"), str) and bool(ent["EventId"]), f"Entry[{idx}] missing EventId")
        ctx.assert_not_in("ErrorCode", ent, f"Entry[{idx}] unexpected ErrorCode")

    r_bus = _eb_call(ctx, "DescribeEventBus", {"Name": bus})
    ctx.assert_status(r_bus, 200, "EventBridge DescribeEventBus")
    ctx.assert_json_keys(r_bus.json_dict(), ("Name", "Arn"), "DescribeEventBus")


def _t1_f20_02(ctx: TestContext) -> None:
    run = _run_id()
    cbor_body = wire.cbor_encode(
        {
            "Entries": [
                {
                    "Source": "com.acme.cbor",
                    "DetailType": "CborTest",
                    "Detail": json.dumps({"cbor": True, "run": run}),
                    "Time": wire.CborTag(1, int(time.time())),
                    "EventBusName": _eb_bus(ctx),
                }
            ]
        }
    )
    r = ctx.http_request(
        "POST",
        ctx.url("aws-eventbridge", "/service/AWSEvents/operation/PutEvents", subservice_env="AWS_ENDPOINT_URL_EVENTBRIDGE"),
        headers={
            "Content-Type": "application/cbor",
            "Accept": "application/cbor",
            "smithy-protocol": "rpc-v2-cbor",
        },
        body=cbor_body,
    )
    ctx.assert_status(r, 200, "EventBridge Smithy rpc-v2-cbor PutEvents")
    ctx.assert_header(r, "content-type", contains="cbor")
    ctx.assert_header(r, "x-amzn-requestid")
    doc = _safe_cbor_decode(ctx, r.body, "EventBridge CBOR response")
    ctx.assert_true(isinstance(doc, dict), "EventBridge CBOR body must be map")
    ctx.assert_eq(doc.get("FailedEntryCount"), 0, "CBOR PutEvents FailedEntryCount")
    entries = _as_list(doc.get("Entries"))
    ctx.assert_true(
        len(entries) == 1 and isinstance(entries[0], dict) and bool(entries[0].get("EventId")),
        f"CBOR PutEvents Entry missing EventId: {doc!r}",
    )


def _t1_f20_03(ctx: TestContext) -> None:
    cases = [
        ("numeric", {"detail": {"amount": [{"numeric": [">=", 100, "<", 5000]}]}}, {"detail": {"amount": 250}}, {"detail": {"amount": 5000}}),
        ("prefix", {"detail": {"sku": [{"prefix": "PRO-"}]}}, {"detail": {"sku": "PRO-900"}}, {"detail": {"sku": "STD-900"}}),
        ("suffix", {"detail": {"sku": [{"suffix": "-XL"}]}}, {"detail": {"sku": "SHIRT-XL"}}, {"detail": {"sku": "SHIRT-SM"}}),
        ("anything-but", {"detail": {"env": [{"anything-but": ["dev", "test"]}]}}, {"detail": {"env": "prod"}}, {"detail": {"env": "dev"}}),
        ("exists", {"detail": {"coupon": [{"exists": False}]}}, {"detail": {"amount": 10}}, {"detail": {"coupon": "SAVE10"}}),
        ("cidr", {"detail": {"ip": [{"cidr": "10.0.0.0/8"}]}}, {"detail": {"ip": "10.42.1.9"}}, {"detail": {"ip": "192.168.1.5"}}),
    ]
    for label, pattern, pos_ev, neg_ev in cases:
        base_ev = {"id": f"ev-{_run_id()}", "source": "com.acme.test", "detail-type": "Check", "account": "000000000000", "region": "us-east-1", "time": _iso_now()}
        r_pos = _eb_call(ctx, "TestEventPattern", {"EventPattern": json.dumps(pattern), "Event": json.dumps({**base_ev, **pos_ev})})
        ctx.assert_status(r_pos, 200, f"TestEventPattern positive ({label})")
        ctx.assert_true(r_pos.json_dict().get("Result") is True, f"TestEventPattern ({label}) positive must return Result=True")

        r_neg = _eb_call(ctx, "TestEventPattern", {"EventPattern": json.dumps(pattern), "Event": json.dumps({**base_ev, **neg_ev})})
        ctx.assert_status(r_neg, 200, f"TestEventPattern negative ({label})")
        ctx.assert_true(r_neg.json_dict().get("Result") is False, f"TestEventPattern ({label}) negative must return Result=False")


def _t1_f20_04(ctx: TestContext) -> None:
    run = _run_id()
    bus = _eb_bus(ctx)
    rule_name = f"e2e-rule-{run}"
    pattern = json.dumps({"source": ["com.acme.orders"], "detail-type": ["OrderPlaced"], "detail": {"amount": [{"numeric": [">=", 10]}]}})
    r_pr = _eb_call(ctx, "PutRule", {"Name": rule_name, "EventBusName": bus, "State": "ENABLED", "EventPattern": pattern})
    if r_pr.status == 200:
        ctx.assert_json_keys(r_pr.json_dict(), ("RuleArn",), "PutRule")
        r_pt = _eb_call(
            ctx,
            "PutTargets",
            {
                "Rule": rule_name,
                "EventBusName": bus,
                "Targets": [{"Id": "t1", "Arn": "arn:aws:sqs:us-east-1:000000000000:e2e-orders"}],
            },
        )
        ctx.assert_status(r_pt, 200, "PutTargets")
        ctx.assert_eq(r_pt.json_dict().get("FailedEntryCount"), 0, "PutTargets FailedEntryCount")
    elif r_pr.status in (400, 403) and "AccessDeniedException" in r_pr.text():
        rule_name = ctx.env.get("E2E_EB_RULE", "orders-rule")
    else:
        ctx.fail(f"PutRule unexpected HTTP {r_pr.status}: {r_pr.text()[:300]!r}")

    r_lr = _eb_call(ctx, "ListRules", {"EventBusName": bus})
    ctx.assert_status(r_lr, 200, "ListRules")
    rules = _as_list(r_lr.json_dict().get("Rules"))
    matched = [rl for rl in rules if isinstance(rl, dict) and rl.get("Name") == rule_name]
    ctx.assert_true(len(matched) >= 1, f"Rule {rule_name!r} not found in ListRules: {rules!r}")
    ctx.assert_eq(matched[0].get("State"), "ENABLED", "Rule State must be ENABLED")

    r_lt = _eb_call(ctx, "ListTargetsByRule", {"Rule": rule_name, "EventBusName": bus})
    ctx.assert_status(r_lt, 200, "ListTargetsByRule")
    targets = _as_list(r_lt.json_dict().get("Targets"))
    ctx.assert_true(len(targets) >= 1, f"Expected >=1 target for rule {rule_name!r}")


def _t1_f20_05(ctx: TestContext) -> None:
    run = _run_id()
    xray = "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7;Parent=53995c3f42cd8ad8;Sampled=1"
    expected_trace = wire.xray_to_w3c_trace_id(xray)
    r = _eb_call(
        ctx,
        "PutEvents",
        {
            "Entries": [
                {
                    "Source": "com.acme.checkout",
                    "DetailType": "Order Completed",
                    "TraceHeader": xray,
                    "Detail": json.dumps({"orderId": f"eb-{run}"}),
                    "EventBusName": _eb_bus(ctx),
                }
            ]
        },
    )
    ctx.assert_status(r, 200, "PutEvents with spaces in DetailType & TraceHeader")
    ctx.assert_eq(r.json_dict().get("FailedEntryCount"), 0, "PutEvents FailedEntryCount")

    # Inspect mockgcp capture for normalized ce-type & W3C traceparent
    found_capture = False
    for path in ("/_debug/eventarc", "/_debug/events", "/_debug/audit-logs", "/_debug/audit"):
        rm = ctx.http_request("GET", ctx.url("mockgcp", path))
        if rm.status != 200:
            continue
        raw_txt = rm.text()
        if f"eb-{run}" in raw_txt or expected_trace in raw_txt:
            ctx.assert_in(expected_trace, raw_txt, "Downstream capture must contain W3C trace ID from X-Ray header")
            ce_types: list[str] = []
            try:
                parsed = json.loads(raw_txt)
            except ValueError:
                parsed = None
            if isinstance(parsed, list):
                matched_recs = [
                    item for item in parsed
                    if f"eb-{run}" in json.dumps(item) or expected_trace in json.dumps(item)
                ]
                ce_types = _extract_ce_types(matched_recs or parsed)
            elif isinstance(parsed, dict):
                ce_types = _extract_ce_types(parsed)
            else:
                ce_types = re.findall(r'"(?:ce-type|type)"\s*:\s*"([^"]*)"', raw_txt, re.IGNORECASE)
            ctx.assert_true(
                len(ce_types) >= 1,
                f"Downstream capture for eb-{run} missing CloudEvent type/ce-type field",
            )
            for ce_t in ce_types:
                ctx.assert_false(
                    any(ch.isspace() for ch in ce_t),
                    f"CloudEvent ce-type/type must not contain whitespace: {ce_t!r}",
                )
            ctx.assert_true(
                any("Order_Completed" in ce_t for ce_t in ce_types),
                f"Expected normalized token 'Order_Completed' in CloudEvent ce-type/type, got {ce_types!r}",
            )
            found_capture = True
            break
    ctx.assert_true(found_capture, f"Could not verify downstream ce-type/traceparent capture for eb-{run} on mockgcp")


def _t2_f20_01(ctx: TestContext) -> None:
    base_entry: dict[str, Any] = {
        "Time": 1764266400.0,
        "Source": "com.acme.limit",
        "DetailType": "SizeBoundary",
        "Resources": ["arn:aws:s3:::b"],
        "TraceHeader": "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7",
        "Detail": '{"p":""}',
        "EventBusName": _eb_bus(ctx),
    }
    overhead = wire.eventbridge_entry_size(base_entry)
    pad_len = wire.EVENTBRIDGE_MAX_BATCH_BYTES - overhead
    ctx.assert_true(pad_len > 0, f"Unexpected EventBridge overhead {overhead}")

    entry_ok = dict(base_entry, Detail='{"p":"' + ("A" * pad_len) + '"}')
    ctx.assert_eq(wire.eventbridge_entry_size(entry_ok), 262_144, "Exact 262,144 byte boundary")
    r_ok = _eb_call(ctx, "PutEvents", {"Entries": [entry_ok]})
    ctx.assert_status(r_ok, 200, "EventBridge exact 262,144B entry must succeed")
    ctx.assert_eq(r_ok.json_dict().get("FailedEntryCount"), 0, "Exact 262,144B FailedEntryCount")

    entry_over = dict(base_entry, Detail='{"p":"' + ("A" * (pad_len + 1)) + '"}')
    ctx.assert_eq(wire.eventbridge_entry_size(entry_over), 262_145, "Exact 262,145 byte overflow")
    r_over = _eb_call(ctx, "PutEvents", {"Entries": [entry_over]})
    ctx.assert_status(r_over, 400, "EventBridge 262,145B entry must fail 400")
    ctx.assert_in("ValidationException", str(r_over.json_dict().get("__type", "")), "Overflow error __type")


def _t2_f20_02(ctx: TestContext) -> None:
    r = _eb_call(
        ctx,
        "PutEvents",
        {
            "Entries": [
                {"Source": "com.acme.ok", "DetailType": "Good", "Detail": '{"ok":true}', "EventBusName": _eb_bus(ctx)},
                {"Source": "com.acme.bad", "DetailType": "BadDetail", "Detail": "NOT_A_JSON_OBJECT", "EventBusName": _eb_bus(ctx)},
                {"DetailType": "MissingSource", "Detail": '{"x":1}', "EventBusName": _eb_bus(ctx)},
            ]
        },
    )
    ctx.assert_status(r, 200, "Partial failure PutEvents must return HTTP 200")
    doc = r.json_dict()
    ctx.assert_eq(doc.get("FailedEntryCount"), 2, "Partial batch FailedEntryCount")
    entries = _as_list(doc.get("Entries"))
    ctx.assert_eq(len(entries), 3, "Partial batch returns all 3 entry results")
    for idx, ent in enumerate(entries):
        ctx.assert_true(isinstance(ent, dict), f"Partial batch Entry[{idx}] must be JSON object")
    ctx.assert_true(bool(entries[0].get("EventId")) and "ErrorCode" not in entries[0], f"Entry[0] should succeed: {entries[0]!r}")
    ctx.assert_eq(entries[1].get("ErrorCode"), "MalformedDetail", f"Entry[1] MalformedDetail: {entries[1]!r}")
    ctx.assert_true(bool(entries[1].get("ErrorMessage")), "Entry[1] missing ErrorMessage")
    ctx.assert_eq(entries[2].get("ErrorCode"), "InvalidArgument", f"Entry[2] InvalidArgument: {entries[2]!r}")
    ctx.assert_true(bool(entries[2].get("ErrorMessage")), "Entry[2] missing ErrorMessage")


def _t2_f20_03(ctx: TestContext) -> None:
    eleven = [
        {"Source": "com.acme.card", "DetailType": "Ping", "Detail": json.dumps({"i": i}), "EventBusName": _eb_bus(ctx)}
        for i in range(11)
    ]
    r_11 = _eb_call(ctx, "PutEvents", {"Entries": eleven})
    ctx.assert_status(r_11, 400, "PutEvents >10 entries must return 400")
    ctx.assert_in("ValidationException", str(r_11.json_dict().get("__type", "")), ">10 entries ValidationException")

    r_0 = _eb_call(ctx, "PutEvents", {"Entries": []})
    ctx.assert_status(r_0, 400, "PutEvents 0 entries must return 400")
    ctx.assert_in("ValidationException", str(r_0.json_dict().get("__type", "")), "0 entries ValidationException")


def _t2_f20_04(ctx: TestContext) -> None:
    ev = json.dumps({"id": "1", "source": "s", "detail-type": "t", "detail": {"x": 1}})
    for label, bad_pat in (
        ("malformed JSON", "{bad"),
        ("unknown operator", json.dumps({"detail": {"x": [{"bogus-op": 1}]}})),
        ("invalid numeric bound", json.dumps({"detail": {"x": [{"numeric": ["==", "notnum"]}]}})),
    ):
        r = _eb_call(ctx, "TestEventPattern", {"EventPattern": bad_pat, "Event": ev})
        ctx.assert_status(r, 400, f"Invalid EventPattern ({label})")
        ctx.assert_header(r, "content-type", contains="application/x-amz-json-1.1")
        err_type = str(r.json_dict().get("__type", ""))
        ctx.assert_true(
            "InvalidEventPatternException" in err_type or "ValidationException" in err_type,
            f"Invalid EventPattern ({label}): unexpected __type {err_type!r}",
        )
        _assert_no_internal_leak(ctx, r, f"EventPattern {label}")


def _t2_f20_05(ctx: TestContext) -> None:
    missing = f"no-such-bus-{_run_id()}"
    for op, body in (("DescribeEventBus", {"Name": missing}), ("ListRules", {"EventBusName": missing})):
        r = _eb_call(ctx, op, body)
        ctx.assert_status(r, 400, f"{op} missing bus must return 400")
        ctx.assert_header(r, "content-type", contains="application/x-amz-json-1.1")
        ctx.assert_header(r, "x-amzn-requestid")
        doc = r.json_dict()
        ctx.assert_in("ResourceNotFoundException", str(doc.get("__type", "")), f"{op} __type")
        msg = doc.get("message") or doc.get("Message") or ""
        ctx.assert_true(bool(str(msg).strip()), f"{op} missing error message")
        _assert_no_internal_leak(ctx, r, f"EventBridge {op}")


# ===========================================================================
# F21 — azure-eventgrid (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f21_01(ctx: TestContext) -> None:
    run = _run_id()
    events = [
        {
            "id": f"eg-{run}-1",
            "subject": f"/orders/{run}/1",
            "eventType": "Acme.Orders.OrderCreated",
            "eventTime": _iso_now(),
            "data": {"orderId": f"o-{run}-1"},
            "dataVersion": "1.0",
        },
        {
            "id": f"eg-{run}-2",
            "subject": f"/orders/{run}/2",
            "eventType": "Acme.Orders.OrderCreated",
            "eventTime": _iso_now(),
            "data": {"orderId": f"o-{run}-2"},
            "dataVersion": "1.0",
        },
    ]
    r = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_topic(ctx)}/api/events?api-version=2018-01-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json; charset=utf-8"}),
        body=json.dumps(events),
    )
    ctx.assert_status(r, 200, "EventGridEvent array publish")
    ctx.assert_header(r, "x-ms-request-id")
    _assert_eg_publish_body(ctx, r, "EventGridEvent array publish", require_empty=True)


def _t1_f21_02(ctx: TestContext) -> None:
    run = _run_id()
    batch = [
        {
            "specversion": "1.0",
            "id": f"ce-{run}-1",
            "source": "/acme/orders",
            "type": "com.acme.order.created",
            "subject": f"order-{run}-1",
            "time": _iso_now(),
            "datacontenttype": "application/json",
            "data": {"n": 1},
        },
        {
            "specversion": "1.0",
            "id": f"ce-{run}-2",
            "source": "/acme/orders",
            "type": "com.acme.order.created",
            "subject": f"order-{run}-2",
            "time": _iso_now(),
            "datacontenttype": "application/json",
            "data": {"n": 2},
        },
    ]
    r_b = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_ns_topic(ctx)}:publish?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/cloudevents-batch+json"}),
        body=json.dumps(batch),
    )
    ctx.assert_status(r_b, 200, "Event Grid CloudEvents batch publish")
    ctx.assert_header(r_b, "x-ms-request-id")
    _assert_eg_publish_body(ctx, r_b, "Event Grid CloudEvents batch publish", require_empty=False)

    # Drain the 2 batch events published to _eg_ns_topic so _t1_f21_05 observes a clean pull subscription.
    r_drain = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_ns_topic(ctx)}/eventsubscriptions/{_eg_ns_sub(ctx)}:receive?api-version=2024-06-01&maxEvents=2&maxWaitTime=2"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=b"{}",
    )
    if r_drain.status == 200:
        drain_toks = [
            str(_as_dict(_as_dict(v).get("brokerProperties")).get("lockToken", ""))
            for v in _as_list(r_drain.json_dict().get("value"))
        ]
        drain_toks = [t for t in drain_toks if t]
        if drain_toks:
            ctx.http_request(
                "POST",
                ctx.url("azure-eventgrid", f"/topics/{_eg_ns_topic(ctx)}/eventsubscriptions/{_eg_ns_sub(ctx)}:acknowledge?api-version=2024-06-01"),
                headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
                body=json.dumps({"lockTokens": drain_toks}),
            )

    r_bin = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_topic(ctx)}/api/events?api-version=2018-01-01"),
        headers=_eg_auth_hdrs(
            {
                "Content-Type": "application/json",
                "ce-specversion": "1.0",
                "ce-id": f"ce-bin-{run}",
                "ce-type": "com.acme.order.binary",
                "ce-source": "/acme/orders",
                "ce-subject": f"bin-{run}",
                "ce-time": _iso_now(),
            }
        ),
        body=json.dumps({"binaryMode": True}),
    )
    ctx.assert_status(r_bin, 200, "Event Grid CloudEvents HTTP Binary mode publish")
    ctx.assert_header(r_bin, "x-ms-request-id")
    _assert_eg_publish_body(ctx, r_bin, "Event Grid CloudEvents HTTP Binary mode publish", require_empty=True)


def _t1_f21_03(ctx: TestContext) -> None:
    run = _run_id()
    domain = _eg_domain(ctx)
    alpha_id = f"dom-alpha-{run}"
    beta_id = f"dom-beta-{run}"
    events = [
        {
            "id": alpha_id,
            "topic": "tenant-alpha",
            "subject": f"/alpha/{run}",
            "eventType": "Acme.TenantEvent",
            "eventTime": _iso_now(),
            "data": {"tenant": "alpha"},
            "dataVersion": "1.0",
        },
        {
            "id": beta_id,
            "topic": "tenant-beta",
            "subject": f"/beta/{run}",
            "eventType": "Acme.TenantEvent",
            "eventTime": _iso_now(),
            "data": {"tenant": "beta"},
            "dataVersion": "1.0",
        },
    ]
    r_pub = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/domains/{domain}/api/events?api-version=2018-01-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps(events),
    )
    ctx.assert_status(r_pub, 200, "Event Domains batch publish")

    r_recv = ctx.http_request(
        "POST",
        ctx.url(
            "azure-eventgrid",
            f"/topics/tenant-alpha/eventsubscriptions/{_eg_ns_sub(ctx)}:receive?api-version=2024-06-01&maxEvents=10&maxWaitTime=2",
        ),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=b"{}",
    )
    ctx.assert_status(r_recv, 200, "Event Domain tenant-alpha receive")
    items = _as_list(r_recv.json_dict().get("value"))
    ids = [str(_as_dict(it.get("event")).get("id", "")) for it in items if isinstance(it, dict)]
    ctx.assert_in(alpha_id, ids, "tenant-alpha subscription must receive tenant-alpha event")
    ctx.assert_not_in(beta_id, ids, "tenant-alpha subscription must NOT receive tenant-beta event")


def _t1_f21_04(ctx: TestContext) -> None:
    code = str(uuid.uuid4())
    payload = [
        {
            "id": str(uuid.uuid4()),
            "eventType": "Microsoft.EventGrid.SubscriptionValidationEvent",
            "subject": "",
            "eventTime": _iso_now(),
            "data": {"validationCode": code, "validationUrl": "https://rp.eventgrid.local/validate"},
            "dataVersion": "1.0",
        }
    ]
    r_val = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", "/_shim/webhook"),
        headers={"Content-Type": "application/json", "aeg-event-type": "SubscriptionValidation"},
        body=json.dumps(payload),
    )
    ctx.assert_status(r_val, 200, "Event Grid SubscriptionValidationEvent handshake")
    ctx.assert_eq(r_val.json_dict().get("validationResponse"), code, "validationResponse echo")

    r_opt = ctx.http_request(
        "OPTIONS",
        ctx.url("azure-eventgrid", "/_shim/webhook"),
        headers={"WebHook-Request-Origin": "eventgrid.azure.net"},
    )
    ctx.assert_status(r_opt, 200, "CloudEvents Webhook OPTIONS abuse protection")
    allowed = ctx.assert_header(r_opt, "webhook-allowed-origin")
    ctx.assert_in(allowed, ("*", "eventgrid.azure.net"), "WebHook-Allowed-Origin")


def _t1_f21_05(ctx: TestContext) -> None:
    run = _run_id()
    topic = _eg_ns_topic(ctx)
    sub = _eg_ns_sub(ctx)
    batch = [
        {"specversion": "1.0", "id": f"pull-{run}-1", "source": "/e2e", "type": "com.acme.pull", "data": {"i": 1}},
        {"specversion": "1.0", "id": f"pull-{run}-2", "source": "/e2e", "type": "com.acme.pull", "data": {"i": 2}},
    ]
    r_pub = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}:publish?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/cloudevents-batch+json"}),
        body=json.dumps(batch),
    )
    ctx.assert_status(r_pub, 200, "Namespaces Pull publish")

    r_rcv = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:receive?api-version=2024-06-01&maxEvents=2&maxWaitTime=5"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=b"{}",
    )
    ctx.assert_status(r_rcv, 200, "Namespaces :receive")
    vals = _as_list(r_rcv.json_dict().get("value"))
    ctx.assert_true(len(vals) >= 2, f"Expected >=2 received events, got {len(vals)}")
    bp0 = _as_dict(_as_dict(vals[0]).get("brokerProperties"))
    bp1 = _as_dict(_as_dict(vals[1]).get("brokerProperties"))
    tok1 = str(bp0.get("lockToken", ""))
    tok2 = str(bp1.get("lockToken", ""))
    ctx.assert_true(tok1.startswith("EgV1.") and tok2.startswith("EgV1."), f"Expected EgV1. lockTokens, got {tok1!r}, {tok2!r}")
    ctx.assert_true(_safe_int(ctx, bp0.get("deliveryCount", 0), "deliveryCount") >= 1, "deliveryCount >= 1")
    ctx.assert_eq(_as_dict(_as_dict(vals[0]).get("event")).get("specversion"), "1.0", "CloudEvent specversion")

    r_ren = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:renewLock?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps({"lockTokens": [tok1]}),
    )
    ctx.assert_status(r_ren, 200, "Namespaces :renewLock")
    ctx.assert_in(tok1, _as_list(r_ren.json_dict().get("succeededLockTokens")), "renewLock succeededLockTokens")

    r_rel = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:release?api-version=2024-06-01&releaseDelayInSeconds=0"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps({"lockTokens": [tok1]}),
    )
    ctx.assert_status(r_rel, 200, "Namespaces :release")
    ctx.assert_in(tok1, _as_list(r_rel.json_dict().get("succeededLockTokens")), "release succeededLockTokens")

    r_rcv2 = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:receive?api-version=2024-06-01&maxEvents=1&maxWaitTime=5"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=b"{}",
    )
    ctx.assert_status(r_rcv2, 200, "Namespaces re-:receive after release")
    vals2 = _as_list(r_rcv2.json_dict().get("value"))
    ctx.assert_true(len(vals2) >= 1, "Expected redelivered event")
    bp_red = _as_dict(_as_dict(vals2[0]).get("brokerProperties"))
    ctx.assert_true(_safe_int(ctx, bp_red.get("deliveryCount", 0), "Redelivered deliveryCount") >= 2, "Redelivered event deliveryCount >= 2")
    tok_red = str(bp_red.get("lockToken", ""))

    r_ack = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:acknowledge?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps({"lockTokens": [tok_red]}),
    )
    ctx.assert_status(r_ack, 200, "Namespaces :acknowledge")
    ctx.assert_in(tok_red, _as_list(r_ack.json_dict().get("succeededLockTokens")), "acknowledge succeededLockTokens")

    r_rej = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:reject?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps({"lockTokens": [tok2]}),
    )
    ctx.assert_status(r_rej, 200, "Namespaces :reject")
    ctx.assert_in(tok2, _as_list(r_rej.json_dict().get("succeededLockTokens")), "reject succeededLockTokens")


def _t2_f21_01(ctx: TestContext) -> None:
    big_data = "X" * (1_048_576 + 2048)
    r1 = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_topic(ctx)}/api/events?api-version=2018-01-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps([{"id": "big-1", "subject": "/big", "eventType": "Big", "eventTime": _iso_now(), "data": {"b": big_data}, "dataVersion": "1.0"}]),
    )
    ctx.assert_status(r1, 413, "EventGridEvent >1 MiB must return 413")
    ctx.assert_eq(_as_dict(r1.json_dict().get("error")).get("code"), "PayloadTooLarge", "413 error.code")

    r2 = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_ns_topic(ctx)}:publish?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/cloudevents+json"}),
        body=json.dumps({"specversion": "1.0", "id": "big-ce", "source": "/big", "type": "com.acme.big", "data": {"b": big_data}}),
    )
    ctx.assert_status(r2, 413, "CloudEvent >1 MiB must return 413")
    ctx.assert_eq(_as_dict(r2.json_dict().get("error")).get("code"), "PayloadTooLarge", "CloudEvent 413 error.code")


def _t2_f21_02(ctx: TestContext) -> None:
    ev = json.dumps([{"id": "auth-1", "subject": "/s", "eventType": "T", "eventTime": _iso_now(), "data": {}, "dataVersion": "1.0"}])
    url = ctx.url("azure-eventgrid", f"/topics/{_eg_topic(ctx)}/api/events?api-version=2018-01-01")
    r_jwt = ctx.http_request("POST", url, headers={"Content-Type": "application/json", "Authorization": "Bearer bad.jwt.sig"}, body=ev)
    ctx.assert_status(r_jwt, (401, 403), "Forged Bearer JWT rejected")
    _assert_no_internal_leak(ctx, r_jwt, "Event Grid forged JWT")

    r_sas = ctx.http_request("POST", url, headers={"Content-Type": "application/json", "aeg-sas-key": "wrong-key-000"}, body=ev)
    ctx.assert_status(r_sas, (401, 403), "Invalid aeg-sas-key rejected")
    _assert_no_internal_leak(ctx, r_sas, "Event Grid wrong SAS key")


def _t2_f21_03(ctx: TestContext) -> None:
    bogus = "EgV1.bogus-expired-token-000"
    r = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_ns_topic(ctx)}/eventsubscriptions/{_eg_ns_sub(ctx)}:acknowledge?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps({"lockTokens": [bogus]}),
    )
    ctx.assert_status(r, (200, 400, 404), "Bogus lockToken acknowledge")
    doc = r.json_dict()
    failed = _as_list(doc.get("failedLockTokens"))
    succeeded = _as_list(doc.get("succeededLockTokens"))
    ctx.assert_not_in(bogus, succeeded, "Bogus lockToken must not succeed")
    ctx.assert_true(
        any(isinstance(x, dict) and x.get("lockToken") == bogus and bool(_as_dict(x.get("error")).get("code")) for x in failed),
        f"Expected bogus lockToken in failedLockTokens with error.code: {doc!r}",
    )


def _t2_f21_04(ctx: TestContext) -> None:
    r_bad_ev = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_topic(ctx)}/api/events?api-version=2018-01-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=json.dumps([{"subject": "/incomplete"}]),
    )
    ctx.assert_status(r_bad_ev, 400, "EventGridEvent missing mandatory fields")
    ctx.assert_in(_as_dict(r_bad_ev.json_dict().get("error")).get("code"), ("BadRequest", "InvalidRequest"), "Bad EventGridEvent error.code")

    r_bad_ce = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{_eg_ns_topic(ctx)}:publish?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "text/plain"}),
        body=b"not-cloudevent",
    )
    ctx.assert_status(r_bad_ce, (400, 415), "Unsupported Event Grid Content-Type")

    r_missing = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/nonexistent-topic-{_run_id()}:publish?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/cloudevents+json"}),
        body=json.dumps({"specversion": "1.0", "id": "m-1", "source": "/s", "type": "com.acme.m", "data": {}}),
    )
    ctx.assert_status(r_missing, (400, 404), "Unknown Event Grid topic")


def _t2_f21_05(ctx: TestContext) -> None:
    run = _run_id()
    topic = _eg_ns_topic(ctx)
    sub = _eg_filtered_sub(ctx)
    id_match = f"flt-match-{run}"
    id_miss = f"flt-miss-{run}"
    batch = [
        {"specversion": "1.0", "id": id_match, "source": "/orders", "type": "com.acme.order", "subject": f"/orders/us/ord-{run}", "data": {"amount": 250}},
        {"specversion": "1.0", "id": id_miss, "source": "/orders", "type": "com.acme.order", "subject": f"/orders/eu/ord-{run}", "data": {"amount": 10}},
    ]
    r_pub = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}:publish?api-version=2024-06-01"),
        headers=_eg_auth_hdrs({"Content-Type": "application/cloudevents-batch+json"}),
        body=json.dumps(batch),
    )
    ctx.assert_status(r_pub, 200, "Publish filtered & non-matching events")

    r_rcv = ctx.http_request(
        "POST",
        ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:receive?api-version=2024-06-01&maxEvents=10&maxWaitTime=3"),
        headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
        body=b"{}",
    )
    ctx.assert_status(r_rcv, 200, "Receive from filtered subscription")
    vals = _as_list(r_rcv.json_dict().get("value"))
    ids = [str(_as_dict(v.get("event")).get("id", "")) for v in vals if isinstance(v, dict)]
    ctx.assert_in(id_match, ids, "Matching event must be delivered to filtered subscription")
    ctx.assert_not_in(id_miss, ids, "Non-matching event must be filtered out")
    toks = [
        str(_as_dict(v.get("brokerProperties")).get("lockToken", ""))
        for v in vals
        if isinstance(v, dict) and _as_dict(v.get("brokerProperties")).get("lockToken")
    ]
    if toks:
        ctx.http_request(
            "POST",
            ctx.url("azure-eventgrid", f"/topics/{topic}/eventsubscriptions/{sub}:acknowledge?api-version=2024-06-01"),
            headers=_eg_auth_hdrs({"Content-Type": "application/json"}),
            body=json.dumps({"lockTokens": toks}),
        )


# ===========================================================================
# F22 — aws-kinesis (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f22_01(ctx: TestContext) -> None:
    run = _run_id()
    stream = _kin_stream(ctx)

    # CBOR PutRecord & PutRecords
    r_cp = _kinesis_cbor(ctx, "PutRecord", {"StreamName": stream, "PartitionKey": f"pk-{run}", "Data": b"cbor-rec-" + run.encode("ascii")})
    ctx.assert_status(r_cp, 200, "Kinesis CBOR PutRecord")
    ctx.assert_header(r_cp, "content-type", contains="cbor")
    cp_doc = _safe_cbor_decode(ctx, r_cp.body, "Kinesis CBOR PutRecord")
    ctx.assert_true(isinstance(cp_doc, dict), f"Kinesis CBOR PutRecord must be map, got {cp_doc!r}")
    ctx.assert_true(str(cp_doc.get("ShardId", "")).startswith("shardId-"), f"Expected shardId-*, got {cp_doc!r}")
    ctx.assert_true(str(cp_doc.get("SequenceNumber", "")).isdigit(), f"Expected numeric SequenceNumber: {cp_doc!r}")

    r_cps = _kinesis_cbor(
        ctx,
        "PutRecords",
        {
            "StreamName": stream,
            "Records": [
                {"PartitionKey": f"pk-{run}-{i}", "Data": f"cbor-batch-{run}-{i}".encode("ascii")}
                for i in range(3)
            ],
        },
    )
    ctx.assert_status(r_cps, 200, "Kinesis CBOR PutRecords")
    cps_doc = _safe_cbor_decode(ctx, r_cps.body, "Kinesis CBOR PutRecords")
    ctx.assert_true(isinstance(cps_doc, dict), f"Kinesis CBOR PutRecords must be map, got {cps_doc!r}")
    ctx.assert_eq(cps_doc.get("FailedRecordCount"), 0, "CBOR PutRecords FailedRecordCount")
    ctx.assert_eq(len(_as_list(cps_doc.get("Records"))), 3, "CBOR PutRecords count")

    # JSON 1.1 PutRecord & PutRecords
    r_jp = _kinesis_json(
        ctx,
        "PutRecord",
        {"StreamName": stream, "PartitionKey": f"jpk-{run}", "Data": base64.b64encode(b"json-rec-" + run.encode("ascii")).decode("ascii")},
    )
    ctx.assert_status(r_jp, 200, "Kinesis JSON PutRecord")
    ctx.assert_header(r_jp, "content-type", contains="application/x-amz-json-1.1")
    ctx.assert_json_keys(r_jp.json_dict(), ("ShardId", "SequenceNumber"), "Kinesis JSON PutRecord")

    r_jps = _kinesis_json(
        ctx,
        "PutRecords",
        {
            "StreamName": stream,
            "Records": [
                {"PartitionKey": f"jpk-{run}-{i}", "Data": base64.b64encode(f"jb-{i}".encode("ascii")).decode("ascii")}
                for i in range(2)
            ],
        },
    )
    ctx.assert_status(r_jps, 200, "Kinesis JSON PutRecords")
    ctx.assert_eq(r_jps.json_dict().get("FailedRecordCount"), 0, "JSON PutRecords FailedRecordCount")


def _t1_f22_02(ctx: TestContext) -> None:
    run = _run_id()
    stream = _kin_stream(ctx)
    payload = f"kin-{run}".encode("ascii")
    r_put = _kinesis_json(
        ctx,
        "PutRecord",
        {"StreamName": stream, "PartitionKey": f"pk-{run}", "Data": base64.b64encode(payload).decode("ascii")},
    )
    ctx.assert_status(r_put, 200, "Kinesis seed PutRecord")
    put_doc = r_put.json_dict()
    ctx.assert_json_keys(put_doc, ("ShardId", "SequenceNumber"), "Kinesis seed PutRecord")
    shard_id = put_doc["ShardId"]
    seq = put_doc["SequenceNumber"]

    for it_type in ("TRIM_HORIZON", "LATEST"):
        r_it = _kinesis_json(ctx, "GetShardIterator", {"StreamName": stream, "ShardId": shard_id, "ShardIteratorType": it_type})
        ctx.assert_status(r_it, 200, f"GetShardIterator {it_type}")
        ctx.assert_true(bool(r_it.json_dict().get("ShardIterator")), f"Empty ShardIterator for {it_type}")

    r_at = _kinesis_json(
        ctx,
        "GetShardIterator",
        {"StreamName": stream, "ShardId": shard_id, "ShardIteratorType": "AT_SEQUENCE_NUMBER", "StartingSequenceNumber": seq},
    )
    ctx.assert_status(r_at, 200, "GetShardIterator AT_SEQUENCE_NUMBER")
    it1 = r_at.json_dict().get("ShardIterator")
    ctx.assert_true(bool(it1), "Missing AT_SEQUENCE_NUMBER ShardIterator")

    r_gr1 = _kinesis_json(ctx, "GetRecords", {"ShardIterator": it1, "Limit": 25})
    ctx.assert_status(r_gr1, 200, "GetRecords #1")
    d1 = r_gr1.json_dict()
    ctx.assert_json_keys(d1, ("Records", "NextShardIterator", "MillisBehindLatest"), "GetRecords")
    ctx.assert_true(isinstance(d1["MillisBehindLatest"], int) and not isinstance(d1["MillisBehindLatest"], bool) and d1["MillisBehindLatest"] >= 0, "MillisBehindLatest >= 0")
    recs1 = _as_list(d1["Records"])
    decoded_payloads = [_b64_decode(ctx, _as_dict(rec).get("Data"), "Kinesis Record Data") for rec in recs1]
    ctx.assert_in(payload, decoded_payloads, "Expected seeded record in GetRecords")

    r_gr2 = _kinesis_json(ctx, "GetRecords", {"ShardIterator": d1["NextShardIterator"], "Limit": 25})
    ctx.assert_status(r_gr2, 200, "GetRecords #2 (ack-on-advance)")
    decoded2 = [_b64_decode(ctx, _as_dict(rec).get("Data"), "Kinesis Record #2 Data") for rec in _as_list(r_gr2.json_dict().get("Records"))]
    ctx.assert_not_in(payload, decoded2, "Advancing NextShardIterator must not redeliver acked record")


def _t1_f22_03(ctx: TestContext) -> None:
    run = _run_id()
    stream = _kin_stream(ctx)
    pk = f"kpl-pk-{run}"
    inner = [
        (pk, json.dumps({"n": 1, "run": run}).encode("utf-8")),
        (pk, json.dumps({"n": 2, "run": run}).encode("utf-8")),
        (pk, json.dumps({"n": 3, "run": run}).encode("utf-8")),
    ]
    kpl_blob = _encode_kpl_aggregated_record(inner)
    r_put = _kinesis_cbor(ctx, "PutRecord", {"StreamName": stream, "PartitionKey": pk, "Data": kpl_blob})
    ctx.assert_status(r_put, 200, "Kinesis CBOR PutRecord KPL aggregate")
    pdoc = _safe_cbor_decode(ctx, r_put.body, "KPL PutRecord response")
    ctx.assert_json_keys(pdoc, ("ShardId", "SequenceNumber"), "KPL PutRecord response")
    shard_id = pdoc["ShardId"]
    seq = pdoc["SequenceNumber"]

    r_it = _kinesis_json(
        ctx,
        "GetShardIterator",
        {"StreamName": stream, "ShardId": shard_id, "ShardIteratorType": "AT_SEQUENCE_NUMBER", "StartingSequenceNumber": seq},
    )
    ctx.assert_status(r_it, 200, "KPL GetShardIterator")
    it_doc = r_it.json_dict()
    ctx.assert_json_keys(it_doc, ("ShardIterator",), "KPL GetShardIterator")
    r_gr = _kinesis_json(ctx, "GetRecords", {"ShardIterator": it_doc["ShardIterator"], "Limit": 50})
    ctx.assert_status(r_gr, 200, "KPL GetRecords")
    seen_bodies = [_b64_decode(ctx, _as_dict(rec).get("Data"), "KPL record") for rec in _as_list(r_gr.json_dict().get("Records"))]
    for b in seen_bodies:
        ctx.assert_false(b.startswith(b"\xf3\x89\x9a\xc2"), "KPL record must be de-aggregated (not raw 0xF3899AC2)")
    for _, expected_body in inner:
        ctx.assert_in(expected_body, seen_bodies, "Missing de-aggregated inner KPL record")


def _t1_f22_04(ctx: TestContext) -> None:
    run = _run_id()
    stream = _kin_stream(ctx)
    consumer_arn = ctx.env.get("E2E_KINESIS_EFO_CONSUMER_ARN", "").strip()
    if not consumer_arn:
        r_desc = _kinesis_json(ctx, "DescribeStreamSummary", {"StreamName": stream})
        ctx.assert_status(r_desc, 200, "Kinesis DescribeStreamSummary for EFO")
        s_arn = _as_dict(r_desc.json_dict().get("StreamDescriptionSummary")).get("StreamARN", "")
        ctx.assert_true(bool(s_arn), "StreamARN missing from DescribeStreamSummary")
        r_lc = _kinesis_json(ctx, "ListStreamConsumers", {"StreamARN": s_arn})
        consumers = _as_list(r_lc.json_dict().get("Consumers")) if r_lc.status == 200 else []
        if consumers and isinstance(consumers[0], dict) and consumers[0].get("ConsumerARN"):
            consumer_arn = str(consumers[0]["ConsumerARN"])
        else:
            r_reg = _kinesis_json(ctx, "RegisterStreamConsumer", {"StreamARN": s_arn, "ConsumerName": f"efo-{run}"})
            ctx.assert_status(r_reg, 200, "RegisterStreamConsumer")
            consumer_arn = str(_as_dict(r_reg.json_dict().get("Consumer")).get("ConsumerARN", ""))
    ctx.assert_true(bool(consumer_arn), "Unable to resolve EFO ConsumerARN")

    r_put = _kinesis_json(
        ctx,
        "PutRecord",
        {"StreamName": stream, "PartitionKey": f"efo-{run}", "Data": base64.b64encode(f"efo-{run}".encode("ascii")).decode("ascii")},
    )
    ctx.assert_status(r_put, 200, "Seed record for SubscribeToShard")
    put_doc = r_put.json_dict()
    ctx.assert_json_keys(put_doc, ("ShardId", "SequenceNumber"), "Seed record for SubscribeToShard")
    shard_id = put_doc["ShardId"]
    seq = put_doc["SequenceNumber"]

    status, hdrs, frames = _read_streaming_eventstream_frames(
        ctx,
        ctx.url("aws-kinesis", "/", subservice_env="AWS_ENDPOINT_URL_KINESIS"),
        "POST",
        {
            "Content-Type": "application/x-amz-json-1.1",
            "Accept": "application/vnd.amazon.eventstream",
            "X-Amz-Target": "Kinesis_20131202.SubscribeToShard",
        },
        json.dumps(
            {
                "ConsumerARN": consumer_arn,
                "ShardId": shard_id,
                "StartingPosition": {"Type": "AT_SEQUENCE_NUMBER", "SequenceNumber": seq},
            }
        ).encode("utf-8"),
        min_frames=1,
    )
    ctx.assert_eq(status, 200, "SubscribeToShard HTTP status")
    ctx.assert_in("application/vnd.amazon.eventstream", hdrs.get("content-type", ""), "SubscribeToShard Content-Type")
    ctx.assert_true(len(frames) >= 1, "Expected >=1 EventStream frame from SubscribeToShard")
    ev_frames = [f for f in frames if f[0].get(":message-type") == "event" and f[0].get(":event-type") == "SubscribeToShardEvent"]
    ctx.assert_true(len(ev_frames) >= 1, f"Expected SubscribeToShardEvent frame, got {[f[0] for f in frames]!r}")
    f_hdrs, f_body = ev_frames[0]
    if "cbor" in str(f_hdrs.get(":content-type", "")).lower():
        ev_doc = _safe_cbor_decode(ctx, f_body, "SubscribeToShardEvent CBOR")
    else:
        try:
            ev_doc = json.loads(f_body.decode("utf-8"))
        except Exception as exc:
            ctx.fail(f"SubscribeToShardEvent JSON decode failed: {exc}")
            return
    ctx.assert_json_keys(ev_doc, ("Records", "ContinuationSequenceNumber"), "SubscribeToShardEvent payload")


def _t1_f22_05(ctx: TestContext) -> None:
    cw_url = ctx.url("aws-kinesis", "/", subservice_env="AWS_ENDPOINT_URL_CLOUDWATCH")
    form = urllib.parse.urlencode(
        {
            "Action": "PutMetricData",
            "Version": "2010-08-01",
            "Namespace": "KCL-E2E",
            "MetricData.member.1.MetricName": "MillisBehindLatest",
            "MetricData.member.1.Value": "42",
            "MetricData.member.1.Unit": "Milliseconds",
        }
    )
    r_xml = ctx.http_request(
        "POST",
        cw_url,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        body=form.encode("utf-8"),
    )
    ctx.assert_status(r_xml, 200, "CloudWatch Query/XML PutMetricData")
    ctx.assert_in("PutMetricDataResponse", r_xml.text(), "PutMetricDataResponse XML")

    r_json = ctx.http_request(
        "POST",
        cw_url,
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "GraniteServiceVersion20100801.PutMetricData",
        },
        body=json.dumps({"Namespace": "KCL-E2E", "MetricData": [{"MetricName": "RecordsProcessed", "Value": 10}]}),
    )
    ctx.assert_status(r_json, 200, "CloudWatch JSON PutMetricData")

    r_met = ctx.http_request("GET", ctx.url("aws-kinesis", "/metrics"))
    ctx.assert_status(r_met, 200, "Kinesis /metrics endpoint")


def _t2_f22_01(ctx: TestContext) -> None:
    stream = _kin_stream(ctx)
    pk = "pk"
    oversize = b"X" * (1_048_577 - len(pk))
    r_cbor = _kinesis_cbor(ctx, "PutRecord", {"StreamName": stream, "PartitionKey": pk, "Data": oversize})
    ctx.assert_status(r_cbor, 400, "Kinesis CBOR >1 MiB must return 400")
    cdoc = _safe_cbor_decode(ctx, r_cbor.body, "Kinesis >1 MiB CBOR error")
    err_t = str(cdoc.get("__type", "")) if isinstance(cdoc, dict) else ""
    ctx.assert_true("ValidationException" in err_t or "InvalidArgumentException" in err_t, f"Unexpected >1 MiB error: {cdoc!r}")

    r_empty_pk = _kinesis_json(ctx, "PutRecord", {"StreamName": stream, "PartitionKey": "", "Data": base64.b64encode(b"hi").decode("ascii")})
    ctx.assert_status(r_empty_pk, 400, "Kinesis empty PartitionKey must return 400")


def _t2_f22_02(ctx: TestContext) -> None:
    recs = [{"PartitionKey": f"p{i}", "Data": base64.b64encode(b"x").decode("ascii")} for i in range(501)]
    r = _kinesis_json(ctx, "PutRecords", {"StreamName": _kin_stream(ctx), "Records": recs})
    ctx.assert_status(r, 400, "Kinesis PutRecords >500 records must return 400")
    err_t = str(r.json_dict().get("__type", ""))
    ctx.assert_true("ValidationException" in err_t or "InvalidArgumentException" in err_t, f"Unexpected >500 error: {err_t!r}")


def _t2_f22_03(ctx: TestContext) -> None:
    missing = f"no-such-stream-{_run_id()}"
    r1 = _kinesis_json(ctx, "DescribeStream", {"StreamName": missing})
    ctx.assert_status(r1, 400, "DescribeStream missing stream")
    ctx.assert_in("ResourceNotFoundException", str(r1.json_dict().get("__type", "")), "DescribeStream ResourceNotFoundException")

    r2 = _kinesis_cbor(ctx, "GetShardIterator", {"StreamName": missing, "ShardId": "shardId-000000000000", "ShardIteratorType": "TRIM_HORIZON"})
    ctx.assert_status(r2, 400, "CBOR GetShardIterator missing stream")
    ctx.assert_header(r2, "content-type", contains="cbor")
    d2 = _safe_cbor_decode(ctx, r2.body, "CBOR ResourceNotFoundException")
    ctx.assert_in("ResourceNotFoundException", str(d2.get("__type", "") if isinstance(d2, dict) else ""), "CBOR ResourceNotFoundException")


def _t2_f22_04(ctx: TestContext) -> None:
    r = _kinesis_json(ctx, "GetRecords", {"ShardIterator": "bogus-tampered-iterator-xyz"})
    ctx.assert_status(r, 400, "Tampered ShardIterator must return 400")
    err_t = str(r.json_dict().get("__type", ""))
    ctx.assert_true(
        "ExpiredIteratorException" in err_t or "InvalidArgumentException" in err_t,
        f"Unexpected bogus ShardIterator error: {err_t!r}",
    )


def _t2_f22_05(ctx: TestContext) -> None:
    stream = _kin_stream(ctx)
    good = bytearray(_encode_kpl_aggregated_record([("pk1", b"hello"), ("pk1", b"world")]))
    good[-1] ^= 0xFF
    r_md5 = _kinesis_cbor(ctx, "PutRecord", {"StreamName": stream, "PartitionKey": "pk1", "Data": bytes(good)})
    ctx.assert_status(r_md5, 400, "Corrupted KPL MD5 trailer must return 400")

    trunc = b"\xf3\x89\x9a\xc2" + b"\x0a\x50truncated" + (b"\x00" * 16)
    r_tr = _kinesis_cbor(ctx, "PutRecord", {"StreamName": stream, "PartitionKey": "pk1", "Data": trunc})
    ctx.assert_status(r_tr, 400, "Truncated KPL protobuf must return 400")

    r_live = ctx.http_request("GET", ctx.url("aws-kinesis", "/healthz/live"))
    ctx.assert_status(r_live, 200, "Kinesis bridge must stay live after malformed KPL")


# ===========================================================================
# F23 — azure-eventhubs (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f23_01(ctx: TestContext) -> None:
    hub = _eh_name(ctx)
    auth = {"Authorization": f"Bearer {_valid_test_oidc_jwt('eh-pub@corp.com')}"}
    r1 = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{hub}/messages?timeout=60&api-version=2014-01"),
        headers={**auth, "Content-Type": "application/json", "BrokerProperties": json.dumps({"PartitionKey": "sensor-1"})},
        body=json.dumps({"temp": 72.4}),
    )
    ctx.assert_status(r1, 201, "Event Hubs REST single message")

    r2 = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{hub}/messages?timeout=60&api-version=2014-01"),
        headers={**auth, "Content-Type": "application/vnd.microsoft.servicebus.json"},
        body=json.dumps([{"Body": '{"n":1}', "UserProperties": {"k": "v1"}}, {"Body": '{"n":2}'}]),
    )
    ctx.assert_status(r2, 201, "Event Hubs REST batch servicebus.json")


def _t1_f23_02(ctx: TestContext) -> None:
    hub = _eh_name(ctx)
    host, port = ctx.targets.tcp_addr("azure-eventhubs")
    sock = ctx.tcp_connect(host, port)
    try:
        peer_next = _amqp_open_session(ctx, sock, f"eh-t1-02-{_run_id()}", host)
        cbs_app = _amqp_cbs_put_token(
            ctx, sock, peer_next, "jwt", f"amqp://{host}/{hub}", _valid_test_oidc_jwt("eh-cbs@corp.com")
        )
        ctx.assert_in(cbs_app.get("status-code"), (200, 202), "Event Hubs $cbs status-code")

        eh_app, eh_body = _amqp_mgmt_read(ctx, sock, peer_next, "com.microsoft:eventhub", hub)
        ctx.assert_eq(eh_app.get("status-code"), 200, "$management READ eventhub status")
        ctx.assert_true(isinstance(eh_body, dict), f"$management eventhub body must be map: {eh_body!r}")
        ctx.assert_true(_safe_int(ctx, eh_body.get("partition_count", 0), "partition_count") >= 1, "partition_count >= 1")
        ctx.assert_true(isinstance(eh_body.get("partition_ids"), list) and len(eh_body["partition_ids"]) >= 1, "partition_ids list")

        p_app, p_body = _amqp_mgmt_read(ctx, sock, peer_next, "com.microsoft:partition", hub, partition="0", tx_handle=22, rx_handle=23)
        ctx.assert_eq(p_app.get("status-code"), 200, "$management READ partition 0 status")
        ctx.assert_true(isinstance(p_body, dict), f"$management partition body must be map: {p_body!r}")
        ctx.assert_in("last_enqueued_offset", p_body, "partition last_enqueued_offset")
        ctx.assert_in("last_enqueued_sequence_number", p_body, "partition last_enqueued_sequence_number")
    finally:
        sock.close()

    ws_sock, status, hdrs = ctx.ws_handshake(ctx.url("azure-eventhubs", "/$servicebus/websocket"))
    try:
        ctx.assert_eq(status, 101, "Event Hubs AMQPWSB10 WS status")
        ctx.assert_eq(hdrs.get("sec-websocket-protocol"), wire.AMQP_WS_SUBPROTOCOL, "Event Hubs WS subprotocol")
        _sock_send_all(ctx, ws_sock, wire.ws_encode_frame(wire.AMQP_PROTO_HEADER, opcode=0x02, masked=True), "WS AMQP header")
        op, data = _safe_ws_decode(ctx, ws_sock, "WS AMQP protocol header reply")
        ctx.assert_eq(op, 0x02, "WS binary opcode")
        ctx.assert_eq(data, wire.AMQP_PROTO_HEADER, "WS AMQP protocol header echo")
        _sock_send_all(
            ctx,
            ws_sock,
            wire.ws_encode_frame(wire.amqp_encode_frame(0x10, [f"eh-ws-{_run_id()}", host, ("uint", 65536)], channel=0), opcode=0x02, masked=True),
            "WS AMQP OPEN",
        )
        _, open_raw = _safe_ws_decode(ctx, ws_sock, "WS AMQP server OPEN reply")
        ctx.assert_eq(_safe_amqp_decode(ctx, open_raw, "WS AMQP server OPEN").get("descriptor"), 0x10, "WS AMQP server OPEN")
    finally:
        ws_sock.close()


def _t1_f23_03(ctx: TestContext) -> None:
    run = _run_id()
    hub = _eh_name(ctx)
    auth = {"Authorization": f"Bearer {_valid_test_oidc_jwt('eh-part@corp.com')}"}
    m1 = f"p1-first-{run}".encode("ascii")
    m2 = f"p1-second-{run}".encode("ascii")
    for body in (m1, m2):
        r = ctx.http_request("POST", ctx.url("azure-eventhubs", f"/{hub}/partitions/1/messages?api-version=2014-01"), headers=auth, body=body)
        ctx.assert_status(r, 201, "Explicit partition 1 publish")

    msgs = _amqp_receive_eventhub_messages(ctx, hub, "1", filter_expr="amqp.annotation.x-opt-offset > '-1'", count=2)
    bodies = [b for _, b in msgs]
    ctx.assert_true(m1 in bodies and m2 in bodies, f"Expected partition-1 FIFO messages, got {bodies!r}")
    ctx.assert_true(bodies.index(m1) < bodies.index(m2), "Partition-1 messages must preserve FIFO order")

    # Verify sticky PartitionKey routing end-to-end: both sticky events must land on the exact same partition in FIFO order
    host, port = ctx.targets.tcp_addr("azure-eventhubs")
    before_seq: dict[str, int] = {}
    before_off: dict[str, str] = {}
    partition_ids: list[str] = ["0", "1"]
    sock = ctx.tcp_connect(host, port)
    try:
        peer_next = _amqp_open_session(ctx, sock, f"eh-sticky-pre-{_run_id()}", host)
        eh_app, eh_body = _amqp_mgmt_read(ctx, sock, peer_next, "com.microsoft:eventhub", hub)
        if eh_app.get("status-code") == 200 and isinstance(eh_body, dict) and isinstance(eh_body.get("partition_ids"), list) and eh_body["partition_ids"]:
            partition_ids = [str(p) for p in eh_body["partition_ids"]]
        tx_h = 22
        for pid in partition_ids:
            p_app, p_body = _amqp_mgmt_read(ctx, sock, peer_next, "com.microsoft:partition", hub, partition=pid, tx_handle=tx_h, rx_handle=tx_h + 1)
            tx_h += 2
            if p_app.get("status-code") == 200 and isinstance(p_body, dict):
                raw_seq = p_body.get("last_enqueued_sequence_number", -1)
                before_seq[pid] = _safe_int(ctx, raw_seq, f"partition {pid} pre-seq") if raw_seq is not None else -1
                before_off[pid] = str(p_body.get("last_enqueued_offset", "-1"))
    finally:
        sock.close()

    sticky_pk = f"sticky-{run}"
    s1 = f"sticky-{run}-1".encode("ascii")
    s2 = f"sticky-{run}-2".encode("ascii")
    for idx, sb in enumerate((s1, s2), 1):
        r = ctx.http_request(
            "POST",
            ctx.url("azure-eventhubs", f"/{hub}/messages?api-version=2014-01"),
            headers={**auth, "BrokerProperties": json.dumps({"PartitionKey": sticky_pk})},
            body=sb,
        )
        ctx.assert_status(r, 201, f"PartitionKey sticky publish #{idx}")

    advanced_pids: list[str] = []
    sock2 = ctx.tcp_connect(host, port)
    try:
        peer_next2 = _amqp_open_session(ctx, sock2, f"eh-sticky-post-{_run_id()}", host)
        tx_h = 22
        for pid in partition_ids:
            p_app, p_body = _amqp_mgmt_read(ctx, sock2, peer_next2, "com.microsoft:partition", hub, partition=pid, tx_handle=tx_h, rx_handle=tx_h + 1)
            tx_h += 2
            if p_app.get("status-code") == 200 and isinstance(p_body, dict):
                raw_seq = p_body.get("last_enqueued_sequence_number", -1)
                after_s = _safe_int(ctx, raw_seq, f"partition {pid} post-seq") if raw_seq is not None else -1
                if after_s > before_seq.get(pid, -1):
                    advanced_pids.append(pid)
    finally:
        sock2.close()

    ctx.assert_true(
        len(advanced_pids) >= 1,
        f"Sticky PartitionKey events did not advance any partition in {partition_ids!r}",
    )
    sticky_verified = False
    for pid in advanced_pids:
        seek_off = before_off.get(pid, "-1")
        s_msgs = _amqp_receive_eventhub_messages(
            ctx,
            hub,
            pid,
            filter_expr=f"amqp.annotation.x-opt-offset > '{seek_off}'",
            count=2,
        )
        s_bodies = [b for _, b in s_msgs]
        if s1 in s_bodies and s2 in s_bodies:
            ctx.assert_true(
                s_bodies.index(s1) < s_bodies.index(s2),
                f"Sticky PartitionKey events on partition {pid} must preserve FIFO order",
            )
            sticky_verified = True
            break
    ctx.assert_true(
        sticky_verified,
        f"Both sticky PartitionKey events ({s1!r}, {s2!r}) must land on the exact same partition; advanced={advanced_pids!r}",
    )


def _t1_f23_04(ctx: TestContext) -> None:
    run = _run_id()
    hub = _eh_name(ctx)
    marker = f"seek-{run}".encode("ascii")
    r_pub = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{hub}/partitions/0/messages?api-version=2014-01"),
        headers={"Authorization": f"Bearer {_valid_test_oidc_jwt('eh-seek@corp.com')}"},
        body=marker,
    )
    ctx.assert_status(r_pub, 201, "Publish seek marker event")

    first_batch = _amqp_receive_eventhub_messages(ctx, hub, "0", filter_expr="amqp.annotation.x-opt-offset > '-1'", count=1)
    ann0, _ = first_batch[0]
    offset = ann0.get("x-opt-offset")
    enq_ms = ann0.get("x-opt-enqueued-time")
    ctx.assert_true(offset is not None and enq_ms is not None, f"Missing x-opt-offset/x-opt-enqueued-time in {ann0!r}")

    rep_off = _amqp_receive_eventhub_messages(ctx, hub, "0", filter_expr=f"amqp.annotation.x-opt-offset >= '{offset}'", count=1)
    ctx.assert_true(len(rep_off) == 1, "Offset seek replay must return event")

    rep_ts = _amqp_receive_eventhub_messages(ctx, hub, "0", filter_expr=f"amqp.annotation.x-opt-enqueued-time >= {enq_ms}", count=1)
    ctx.assert_true(len(rep_ts) == 1, "Enqueued-time seek replay must return event")


def _t1_f23_05(ctx: TestContext) -> None:
    run = _run_id()
    hub = _eh_name(ctx)
    marker = f"cg-{run}".encode("ascii")
    r_pub = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{hub}/partitions/0/messages?api-version=2014-01"),
        headers={"Authorization": f"Bearer {_valid_test_oidc_jwt('eh-cg@corp.com')}"},
        body=marker,
    )
    ctx.assert_status(r_pub, 201, "Publish consumer-group isolation marker")

    m_def = _amqp_receive_eventhub_messages(ctx, hub, "0", consumer_group="$Default", filter_expr="amqp.annotation.x-opt-offset > '-1'", count=1)
    m_cus = _amqp_receive_eventhub_messages(ctx, hub, "0", consumer_group=_eh_cg(ctx), filter_expr="amqp.annotation.x-opt-offset > '-1'", count=1)
    ctx.assert_true(len(m_def) >= 1 and len(m_cus) >= 1, "Both $Default and custom consumer groups must independently receive events")


def _t2_f23_01(ctx: TestContext) -> None:
    hub = _eh_name(ctx)
    host, port = ctx.targets.tcp_addr("azure-eventhubs")
    addr = f"{hub}/ConsumerGroups/$Default/Partitions/0"
    s1 = ctx.tcp_connect(host, port)
    s2 = None
    s3 = None
    try:
        _amqp_open_session(ctx, s1, f"epoch-a-{_run_id()}", host)
        _sock_send_all(
            ctx,
            s1,
            wire.amqp_encode_frame(
                0x12,
                [f"rx-a-{_run_id()}", ("uint", 0), True, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, [addr]), ("described", 0x29, []), None, None, None, None, None, None, {("symbol", "com.microsoft:epoch"): ("long", 5)}],
                channel=0,
            ),
            "Epoch 5 ATTACH",
        )
        _amqp_tcp_expect(ctx, s1, 0x12, "Epoch 5 server ATTACH")

        # Lower epoch 3 must be rejected with DETACH amqp:link:stolen
        s2 = ctx.tcp_connect(host, port)
        _amqp_open_session(ctx, s2, f"epoch-b-{_run_id()}", host)
        _sock_send_all(
            ctx,
            s2,
            wire.amqp_encode_frame(
                0x12,
                [f"rx-b-{_run_id()}", ("uint", 0), True, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, [addr]), ("described", 0x29, []), None, None, None, None, None, None, {("symbol", "com.microsoft:epoch"): ("long", 3)}],
                channel=0,
            ),
            "Epoch 3 ATTACH",
        )
        det_b = _amqp_tcp_expect(ctx, s2, 0x16, "Lower epoch 3 DETACH", max_frames=6)
        ctx.assert_in("amqp:link:stolen", repr(det_b), "Lower epoch must be fenced with amqp:link:stolen")

        # Higher epoch 10 must succeed and evict receiver A
        s3 = ctx.tcp_connect(host, port)
        _amqp_open_session(ctx, s3, f"epoch-c-{_run_id()}", host)
        _sock_send_all(
            ctx,
            s3,
            wire.amqp_encode_frame(
                0x12,
                [f"rx-c-{_run_id()}", ("uint", 0), True, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, [addr]), ("described", 0x29, []), None, None, None, None, None, None, {("symbol", "com.microsoft:epoch"): ("long", 10)}],
                channel=0,
            ),
            "Epoch 10 ATTACH",
        )
        _amqp_tcp_expect(ctx, s3, 0x12, "Epoch 10 server ATTACH")
        det_a = _amqp_tcp_expect(ctx, s1, 0x16, "Evicted epoch 5 DETACH", max_frames=6)
        ctx.assert_in("amqp:link:stolen", repr(det_a), "Evicted receiver A must receive amqp:link:stolen")
    finally:
        for s in (s1, s2, s3):
            if s is not None:
                s.close()


def _t2_f23_02(ctx: TestContext) -> None:
    hub = _eh_name(ctx)
    auth = {"Authorization": f"Bearer {_valid_test_oidc_jwt('eh-size@corp.com')}"}
    r1 = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{hub}/messages?api-version=2014-01"),
        headers={**auth, "Content-Type": "application/octet-stream"},
        body=b"E" * (1_048_576 + 64),
    )
    ctx.assert_status(r1, 413, "Event Hubs single >1 MiB must return 413")

    r2 = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{hub}/messages?api-version=2014-01"),
        headers={**auth, "Content-Type": "application/vnd.microsoft.servicebus.json"},
        body=json.dumps([{"Body": "B" * 600_000}, {"Body": "C" * 600_000}]),
    )
    ctx.assert_status(r2, 413, "Event Hubs batch >1 MiB must return 413")


def _t2_f23_03(ctx: TestContext) -> None:
    hub = _eh_name(ctx)
    auth = {"Authorization": f"Bearer {_valid_test_oidc_jwt('eh-badpart@corp.com')}"}
    for pid in ("999", "-1"):
        r = ctx.http_request(
            "POST",
            ctx.url("azure-eventhubs", f"/{hub}/partitions/{pid}/messages?api-version=2014-01"),
            headers=auth,
            body=b"test",
        )
        ctx.assert_status(r, (400, 404), f"Invalid partition {pid} must return 400/404")

    host, port = ctx.targets.tcp_addr("azure-eventhubs")
    sock = ctx.tcp_connect(host, port)
    try:
        peer_next = _amqp_open_session(ctx, sock, f"eh-bp-{_run_id()}", host)
        app, _ = _amqp_mgmt_read(ctx, sock, peer_next, "com.microsoft:partition", hub, partition="999")
        ctx.assert_in(app.get("status-code"), (400, 404), "$management READ invalid partition 999")
    finally:
        sock.close()


def _t2_f23_04(ctx: TestContext) -> None:
    hub = _eh_name(ctx)
    r_rest = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{hub}/messages?api-version=2014-01"),
        headers={"Authorization": "Bearer bad.jwt.sig"},
        body=b"unauth",
    )
    ctx.assert_status(r_rest, 401, "Event Hubs REST invalid JWT must return 401")

    host, port = ctx.targets.tcp_addr("azure-eventhubs")
    sock = ctx.tcp_connect(host, port)
    try:
        peer_next = _amqp_open_session(ctx, sock, f"eh-cbs-neg-{_run_id()}", host)
        cbs_app = _amqp_cbs_put_token(ctx, sock, peer_next, "jwt", f"amqp://{host}/{hub}", "bad.expired.jwt")
        ctx.assert_eq(cbs_app.get("status-code"), 401, "$cbs bad JWT must return status-code 401")
    finally:
        sock.close()


def _t2_f23_05(ctx: TestContext) -> None:
    run = _run_id()
    bad_hub = f"no-such-hub-{run}"
    r_rest = ctx.http_request(
        "POST",
        ctx.url("azure-eventhubs", f"/{bad_hub}/messages?api-version=2014-01"),
        headers={"Authorization": f"Bearer {_valid_test_oidc_jwt('eh-nf@corp.com')}"},
        body=b"test",
    )
    ctx.assert_status(r_rest, 404, "Event Hubs REST missing hub must return 404")

    host, port = ctx.targets.tcp_addr("azure-eventhubs")
    for label, target_addr in (
        ("missing hub", f"{bad_hub}/ConsumerGroups/$Default/Partitions/0"),
        ("missing consumer group", f"{_eh_name(ctx)}/ConsumerGroups/no-such-cg-{run}/Partitions/0"),
    ):
        sock = ctx.tcp_connect(host, port)
        try:
            _amqp_open_session(ctx, sock, f"eh-nf-{_run_id()}", host)
            _sock_send_all(
                ctx,
                sock,
                wire.amqp_encode_frame(
                    0x12,
                    [f"rx-nf-{_run_id()}", ("uint", 0), True, ("ubyte", 0), ("ubyte", 0), ("described", 0x28, [target_addr]), ("described", 0x29, [])],
                    channel=0,
                ),
                f"ATTACH {label}",
            )
            det = _amqp_tcp_expect(ctx, sock, 0x16, f"DETACH {label}", max_frames=6)
            rep = repr(det)
            ctx.assert_true(
                "amqp:not-found" in rep or "MessagingEntityNotFoundError" in rep,
                f"Expected not-found on {label}, got {rep!r}",
            )
        finally:
            sock.close()


# ===========================================================================
# F24 — serverless-runtime-shims (10 Tests: 5 T1 + 5 T2)
# ===========================================================================

def _t1_f24_01(ctx: TestContext) -> None:
    trace_hex = "4bf92f3577b34da6a3ce929d0e0e4736"
    now_ms = int(time.time() * 1000)

    def _handler(hdrs: dict[str, str], _ev: Any) -> tuple[str, dict[str, str], bytes]:
        deadline_s = hdrs.get("lambda-runtime-deadline-ms", "0")
        try:
            deadline_val = int(deadline_s)
        except ValueError as exc:
            ctx.fail(f"Non-integer Lambda-Runtime-Deadline-Ms: {deadline_s!r} ({exc})")
            raise AssertionError("unreachable")
        ctx.assert_true(deadline_val > now_ms, f"Deadline {deadline_val} must exceed {now_ms}")
        arn = hdrs.get("lambda-runtime-invoked-function-arn", "")
        ctx.assert_true(arn.startswith("arn:aws:lambda:"), f"Expected arn:aws:lambda:*, got {arn!r}")
        tr = hdrs.get("lambda-runtime-trace-id", "")
        ctx.assert_in(trace_hex[:8], tr.lower(), "X-Ray trace epoch missing")
        ctx.assert_in(trace_hex[8:], tr.lower(), "X-Ray trace random suffix missing")
        return "response", {}, json.dumps({"statusCode": 200, "headers": {"x-shim": "ok"}, "body": '{"msg":"hi"}'}).encode("utf-8")

    resp, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "GET",
            ctx.url("serverless-runtime-shims", "/hello?a=1"),
            headers={"traceparent": f"00-{trace_hex}-00f067aa0ba902b7-01"},
        ),
        _handler,
    )
    ctx.assert_status(resp, 200, "Lambda shim HTTP ingress response")
    ctx.assert_header(resp, "x-shim", expected="ok")
    ctx.assert_eq(resp.json_dict().get("msg"), "hi", "Lambda shim body")


def _t1_f24_02(ctx: TestContext) -> None:
    raw_bin = b"\x00\x01\xff"

    def _h_v2(_hdrs: dict[str, str], ev: Any) -> tuple[str, dict[str, str], bytes]:
        ctx.assert_eq(ev.get("version"), "2.0", "APIGW v2 version")
        ctx.assert_eq(ev.get("rawQueryString"), "k=v", "APIGW v2 rawQueryString")
        ctx.assert_eq(ev.get("cookies"), ["s=1", "t=2"], "APIGW v2 cookies")
        ctx.assert_eq(_as_dict(_as_dict(ev.get("requestContext")).get("http")).get("method"), "POST", "APIGW v2 method")
        ctx.assert_true(ev.get("isBase64Encoded") is True, "Binary body must be base64-encoded")
        ctx.assert_eq(_b64_decode(ctx, ev.get("body"), "APIGW v2 body"), raw_bin, "Binary body bytes")
        # Return shorthand JSON without statusCode -> shim auto-wraps as 200 application/json
        return "response", {}, json.dumps({"shorthand": True}).encode("utf-8")

    r_v2, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "POST",
            ctx.url("serverless-runtime-shims", "/bin?k=v"),
            headers={"Content-Type": "application/octet-stream", "Cookie": "s=1; t=2"},
            body=raw_bin,
        ),
        _h_v2,
    )
    ctx.assert_status(r_v2, 200, "APIGW v2 shorthand auto-wrap 200")
    ctx.assert_header(r_v2, "content-type", contains="application/json")
    ctx.assert_true(r_v2.json_dict().get("shorthand") is True, "Shorthand JSON body")

    def _h_v1(_hdrs: dict[str, str], ev: Any) -> tuple[str, dict[str, str], bytes]:
        ctx.assert_eq(ev.get("httpMethod"), "GET", "APIGW v1/ALB httpMethod")
        ctx.assert_true(isinstance(ev.get("multiValueHeaders"), dict), "APIGW v1/ALB multiValueHeaders")
        return "response", {}, json.dumps({"statusCode": 200, "body": "v1-ok"}).encode("utf-8")

    r_v1, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "GET",
            ctx.url("serverless-runtime-shims", "/v1-check"),
            headers={"X-Shim-Http-Format": "APIGW_V1"},
        ),
        _h_v1,
    )
    ctx.assert_status(r_v1, 200, "APIGW v1 response")


def _t1_f24_03(ctx: TestContext) -> None:
    def _pubsub_body(mid: str) -> bytes:
        return json.dumps(
            {
                "message": {
                    "data": base64.b64encode(b"order-1").decode("ascii"),
                    "messageId": mid,
                    "orderingKey": "grp-1",
                    "attributes": {"k": "v"},
                },
                "subscription": "projects/p/subscriptions/s",
            }
        ).encode("utf-8")

    def _h_ok(_hdrs: dict[str, str], ev: Any) -> tuple[str, dict[str, str], bytes]:
        recs = _as_list(ev.get("Records"))
        ctx.assert_true(len(recs) == 1 and isinstance(recs[0], dict), f"Expected 1 SQS record, got {ev!r}")
        ctx.assert_eq(recs[0].get("eventSource"), "aws:sqs", "eventSource aws:sqs")
        ctx.assert_eq(recs[0].get("body"), "order-1", "SQS decoded body")
        ctx.assert_eq(recs[0].get("messageId"), "m-1", "SQS messageId")
        ctx.assert_eq(_as_dict(recs[0].get("attributes")).get("MessageGroupId"), "grp-1", "orderingKey -> MessageGroupId")
        return "response", {}, json.dumps({"batchItemFailures": []}).encode("utf-8")

    r_ok, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "POST",
            ctx.url("serverless-runtime-shims", "/"),
            headers={"Content-Type": "application/json", "X-Shim-Pubsub-Target": "SQS"},
            body=_pubsub_body("m-1"),
        ),
        _h_ok,
    )
    ctx.assert_status(r_ok, 200, "Pub/Sub -> SQS empty batchItemFailures -> 200")

    r_fail, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "POST",
            ctx.url("serverless-runtime-shims", "/"),
            headers={"Content-Type": "application/json", "X-Shim-Pubsub-Target": "SQS"},
            body=_pubsub_body("m-2"),
        ),
        lambda _h, _e: ("response", {}, json.dumps({"batchItemFailures": [{"itemIdentifier": "m-2"}]}).encode("utf-8")),
    )
    ctx.assert_status(r_fail, 500, "Pub/Sub -> SQS non-empty batchItemFailures -> 500 NACK")


def _t1_f24_04(ctx: TestContext) -> None:
    # (a) Eventarc GCS finalized -> aws:s3 with URL-encoded key (+ -> %2B)
    def _h_s3(_hdrs: dict[str, str], ev: Any) -> tuple[str, dict[str, str], bytes]:
        recs = _as_list(ev.get("Records"))
        ctx.assert_true(len(recs) == 1 and isinstance(recs[0], dict), "Expected 1 S3 record")
        ctx.assert_eq(recs[0].get("eventSource"), "aws:s3", "S3 eventSource")
        ctx.assert_eq(recs[0].get("eventName"), "ObjectCreated:Put", "S3 eventName")
        s3 = _as_dict(recs[0].get("s3"))
        ctx.assert_eq(_as_dict(s3.get("bucket")).get("name"), "uploads", "S3 bucket name")
        enc_key = str(_as_dict(s3.get("object")).get("key", ""))
        ctx.assert_in("%2B", enc_key.upper(), "Literal '+' in S3 key must be percent-encoded as %2B")
        ctx.assert_eq(urllib.parse.unquote_plus(enc_key), "dir/a+b c/café.txt", "URL-decoded S3 object key")
        return "response", {}, b"{}"

    r_s3, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "POST",
            ctx.url("serverless-runtime-shims", "/"),
            headers={
                "Content-Type": "application/json",
                "ce-specversion": "1.0",
                "ce-type": "google.cloud.storage.object.v1.finalized",
                "ce-id": f"ce-s3-{_run_id()}",
                "ce-source": "//storage.googleapis.com/projects/_/buckets/uploads",
            },
            body=json.dumps({"bucket": "uploads", "name": "dir/a+b c/café.txt", "size": "12", "generation": "1"}),
        ),
        _h_s3,
    )
    ctx.assert_status(r_s3, 200, "Eventarc GCS -> S3 translation")

    # (b) Eventarc Firestore written -> aws:dynamodb
    def _h_ddb(_hdrs: dict[str, str], ev: Any) -> tuple[str, dict[str, str], bytes]:
        recs = _as_list(ev.get("Records"))
        ctx.assert_true(len(recs) == 1 and isinstance(recs[0], dict), "Expected 1 DDB stream record")
        ctx.assert_eq(recs[0].get("eventSource"), "aws:dynamodb", "DDB eventSource")
        new_img = _as_dict(_as_dict(recs[0].get("dynamodb")).get("NewImage"))
        ctx.assert_eq(_as_dict(new_img.get("status")).get("S"), "PAID", "DDB JSON NewImage attribute")
        return "response", {}, b"{}"

    r_ddb, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "POST",
            ctx.url("serverless-runtime-shims", "/"),
            headers={
                "Content-Type": "application/json",
                "ce-specversion": "1.0",
                "ce-type": "google.cloud.firestore.document.v1.written",
                "ce-id": f"ce-fs-{_run_id()}",
                "ce-source": "//firestore.googleapis.com/projects/p/databases/(default)",
            },
            body=json.dumps({"value": {"name": "projects/p/databases/(default)/documents/Orders/1", "fields": {"status": {"stringValue": "PAID"}}}}),
        ),
        _h_ddb,
    )
    ctx.assert_status(r_ddb, 200, "Eventarc Firestore -> DDB Streams translation")

    # (c) Custom CloudEvent -> EventBridge envelope
    def _h_eb(_hdrs: dict[str, str], ev: Any) -> tuple[str, dict[str, str], bytes]:
        ctx.assert_eq(ev.get("version"), "0", "EventBridge version 0")
        ctx.assert_true(bool(ev.get("detail-type")) and bool(ev.get("source")) and isinstance(ev.get("detail"), dict), f"Invalid EB event: {ev!r}")
        return "response", {}, b"{}"

    r_eb, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "POST",
            ctx.url("serverless-runtime-shims", "/"),
            headers={
                "Content-Type": "application/json",
                "ce-specversion": "1.0",
                "ce-type": "com.acme.orders.placed",
                "ce-id": f"ce-eb-{_run_id()}",
                "ce-source": "com.acme.orders",
            },
            body=json.dumps({"orderId": "o-1"}),
        ),
        _h_eb,
    )
    ctx.assert_status(r_eb, 200, "Custom CloudEvent -> EventBridge translation")


def _t1_f24_05(ctx: TestContext) -> None:
    # (a) Extensions API /2020-01-01/extension/register & event/next
    r_reg = ctx.http_request(
        "POST",
        ctx.url("serverless-lambda-runtime", "/2020-01-01/extension/register"),
        headers={"Content-Type": "application/json", "Lambda-Extension-Name": f"e2e-ext-{_run_id()}"},
        body=json.dumps({"events": ["INVOKE", "SHUTDOWN"]}),
    )
    ctx.assert_status(r_reg, 200, "Extensions API /register")
    ext_id = ctx.assert_header(r_reg, "lambda-extension-identifier")

    ext_events: list[dict[str, Any]] = []
    ext_err: list[BaseException] = []

    def _ext_poll() -> None:
        try:
            r_ev = ctx.http_request(
                "GET",
                ctx.url("serverless-lambda-runtime", "/2020-01-01/extension/event/next"),
                headers={"Lambda-Extension-Identifier": ext_id},
                timeout=ctx.timeout,
            )
            ctx.assert_status(r_ev, 200, "Extensions API /event/next")
            ext_events.append(r_ev.json_dict())
        except BaseException as exc:  # noqa: BLE001
            ext_err.append(exc)

    th = threading.Thread(target=_ext_poll, daemon=True)
    th.start()
    try:
        r_inv, _ = _lambda_ric_roundtrip(
            ctx,
            lambda: ctx.http_request("GET", ctx.url("serverless-runtime-shims", "/ext-ping")),
            lambda _h, _e: ("response", {}, json.dumps({"statusCode": 200, "body": "ok"}).encode("utf-8")),
        )
        ctx.assert_status(r_inv, 200, "Extension trigger invocation")
    finally:
        th.join(timeout=max(ctx.timeout, 2.0))
    if ext_err:
        if isinstance(ext_err[0], AssertionError):
            raise ext_err[0]
        ctx.fail(f"Extension poll error: {ext_err[0]}")
    ctx.assert_true(len(ext_events) == 1 and ext_events[0].get("eventType") == "INVOKE", f"Expected INVOKE extension event: {ext_events!r}")

    # (b) Telemetry API subscription
    r_tel = ctx.http_request(
        "PUT",
        ctx.url("serverless-lambda-runtime", "/2022-07-01/telemetry"),
        headers={"Content-Type": "application/json", "Lambda-Extension-Identifier": ext_id},
        body=json.dumps({"schemaVersion": "2022-07-01", "types": ["platform"], "destination": {"protocol": "HTTP", "URI": "http://127.0.0.1:9999/tel"}}),
    )
    ctx.assert_status(r_tel, (200, 202), "Telemetry API subscribe")

    # (c) azure-functions-shim HTTP dispatch
    az_base = ctx.env.get("AZURE_FUNCTIONS_SHIM_ENDPOINT", "").strip()
    az_url = f"{az_base.rstrip('/')}/api/health" if az_base else ctx.url("serverless-runtime-shims", "/_shim/azure/api/health")
    r_az = ctx.http_request("POST", az_url, headers={"Content-Type": "application/json"}, body=json.dumps({"ping": True}))
    ctx.assert_status(r_az, 200, "azure-functions-shim dispatch")


def _t2_f24_01(ctx: TestContext) -> None:
    err_payload = json.dumps({"errorMessage": "boom", "errorType": "ValueError"}).encode("utf-8")
    err_hdrs = {"Lambda-Runtime-Function-Error-Type": "Runtime.UnhandledException"}

    r_http, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request("GET", ctx.url("serverless-runtime-shims", "/err-http")),
        lambda _h, _e: ("error", err_hdrs, err_payload),
    )
    ctx.assert_status(r_http, 502, "Lambda /invocation/{id}/error on HTTP trigger -> 502")
    _assert_no_internal_leak(ctx, r_http, "Lambda 502 error")

    r_async, _ = _lambda_ric_roundtrip(
        ctx,
        lambda: ctx.http_request(
            "POST",
            ctx.url("serverless-runtime-shims", "/"),
            headers={
                "Content-Type": "application/json",
                "ce-specversion": "1.0",
                "ce-type": "google.cloud.pubsub.topic.v1.messagePublished",
                "ce-id": f"ce-err-{_run_id()}",
                "ce-source": "//pubsub.googleapis.com/projects/p/topics/t",
            },
            body=json.dumps({"message": {"data": base64.b64encode(b"x").decode("ascii"), "messageId": "m-err"}}),
        ),
        lambda _h, _e: ("error", err_hdrs, err_payload),
    )
    ctx.assert_status(r_async, 500, "Lambda /invocation/{id}/error on async CloudEvent -> 500")


def _t2_f24_02(ctx: TestContext) -> None:
    r = ctx.http_request(
        "POST",
        ctx.url("serverless-lambda-runtime", "/2018-06-01/runtime/init/error"),
        headers={"Content-Type": "application/json", "Lambda-Runtime-Function-Error-Type": "Runtime.ImportModuleError"},
        body=json.dumps({"errorMessage": "bad import", "errorType": "ImportError"}),
    )
    ctx.assert_status(r, 202, "Lambda /runtime/init/error accepted (202)")
    # After fatal init error, readiness probe must fail (500/503) or process must exit cleanly (connection refused)
    r_ready: HttpResponse | None = None
    try:
        r_ready = ctx.http_request("GET", ctx.url("serverless-runtime-shims", "/_shim/readyz"), timeout=min(ctx.timeout, 2.0))
    except AssertionError as exc:
        if "Target unreachable" in str(exc):
            return  # Process exited cleanly after fatal init error
        raise
    ctx.assert_status(r_ready, (500, 503), "Shim /_shim/readyz must fail after /init/error")


def _t2_f24_03(ctx: TestContext) -> None:
    for suffix in ("response", "error"):
        r = ctx.http_request(
            "POST",
            ctx.url("serverless-lambda-runtime", f"/2018-06-01/runtime/invocation/unknown-req-0000/{suffix}"),
            headers={"Content-Type": "application/json"},
            body=b"{}",
        )
        ctx.assert_status(r, 404, f"Unknown AwsRequestId on /{suffix} must return 404")
        _assert_no_internal_leak(ctx, r, f"Unknown req /{suffix}")


def _t2_f24_04(ctx: TestContext) -> None:
    # (a) concurrency=1 serialization: 2 concurrent RIC pollers + 2 concurrent ingress requests;
    # req 1 holds 150ms so a non-serializing (concurrency>1) shim dispatches both concurrently (max_concurrent==2 -> FAIL)
    active = [0]
    max_concurrent = [0]
    lock = threading.Lock()
    results: list[HttpResponse] = []
    errs: list[BaseException] = []

    def _serial_handler(_hdrs: dict[str, str], _ev: Any) -> tuple[str, dict[str, str], bytes]:
        with lock:
            active[0] += 1
            max_concurrent[0] = max(max_concurrent[0], active[0])
        time.sleep(0.15)
        with lock:
            active[0] -= 1
        return "response", {}, json.dumps({"statusCode": 200, "body": "serial"}).encode("utf-8")

    def _fire_two() -> HttpResponse:
        def _req(path: str) -> None:
            try:
                resp = ctx.http_request("GET", ctx.url("serverless-runtime-shims", path))
                with lock:
                    results.append(resp)
            except BaseException as exc:  # noqa: BLE001
                with lock:
                    errs.append(exc)

        t1 = threading.Thread(target=_req, args=("/c1-a",), daemon=True)
        t2 = threading.Thread(target=_req, args=("/c1-b",), daemon=True)
        t1.start()
        t2.start()
        t1.join(timeout=max(ctx.timeout, 3.0))
        t2.join(timeout=max(ctx.timeout, 3.0))
        if errs:
            if isinstance(errs[0], AssertionError):
                raise errs[0]
            ctx.fail(f"Concurrent ingress error: {errs[0]}")
        ctx.assert_eq(len(results), 2, "Both serialized requests must complete")
        return results[0]

    r_ser, _ = _lambda_ric_roundtrip(
        ctx,
        _fire_two,
        _serial_handler,
        expected_invocations=2,
        concurrent_workers=2,
    )
    ctx.assert_status(r_ser, 200, "Serialized invocation 200")
    ctx.assert_eq(max_concurrent[0], 1, "concurrency=1 must never dispatch overlapping invocations")

    # (b) Deadline timeout -> 504 Gateway Timeout
    r_to = ctx.http_request(
        "GET",
        ctx.url("serverless-runtime-shims", "/slow-timeout"),
        headers={"X-Serverless-Timeout": "1"},
        timeout=max(ctx.timeout, 3.0),
    )
    ctx.assert_status(r_to, 504, "Unanswered Lambda invocation must return 504 Gateway Timeout")


def _t2_f24_05(ctx: TestContext) -> None:
    r_big = ctx.http_request(
        "POST",
        ctx.url("serverless-runtime-shims", "/invoke"),
        headers={"Content-Type": "application/octet-stream"},
        body=b"Z" * (6 * 1024 * 1024 + 1024),
    )
    ctx.assert_status(r_big, 413, "Synchronous payload >6 MiB must return 413")
    _assert_no_internal_leak(ctx, r_big, "Lambda shim >6 MiB")

    r_bad = ctx.http_request(
        "POST",
        ctx.url("serverless-runtime-shims", "/"),
        headers={"Content-Type": "application/cloudevents+json"},
        body=b"{bad",
    )
    ctx.assert_status(r_bad, 400, "Malformed CloudEvent JSON must return 400")
    _assert_no_internal_leak(ctx, r_bad, "Lambda shim malformed CloudEvent")


# ===========================================================================
# Suite Registration (50 Tests: F20–F24)
# ===========================================================================

def get_tests() -> list[TestCase]:
    return [
        # F20 — aws-eventbridge (5 T1 + 5 T2)
        TestCase("E2E-T1-F20-01", 1, "F20", "aws-eventbridge", "PutEvents JSON 1.1 & events.PutEvents.200 golden parity", "Verify EventBridge PutEvents golden headers, EventId generation, and DescribeEventBus.", _t1_f20_01),
        TestCase("E2E-T1-F20-02", 1, "F20", "aws-eventbridge", "PutEvents Smithy rpc-v2-cbor wire framing", "Send CBOR rpc-v2-cbor PutEvents with Tag 1 timestamp and verify decoded CBOR response.", _t1_f20_02),
        TestCase("E2E-T1-F20-03", 1, "F20", "aws-eventbridge", "TestEventPattern local AST/CEL evaluator (6 operators)", "Verify numeric, prefix, suffix, anything-but, exists, and cidr pattern matching.", _t1_f20_03),
        TestCase("E2E-T1-F20-04", 1, "F20", "aws-eventbridge", "PutRule, PutTargets & ListRules (EventPattern -> CEL)", "Verify EventBridge rule/target creation or discovery via ListRules & ListTargetsByRule.", _t1_f20_04),
        TestCase("E2E-T1-F20-05", 1, "F20", "aws-eventbridge", "DetailType -> ce-type normalization & X-Ray -> W3C traceparent", "Verify space-containing DetailType normalization and X-Ray TraceHeader propagation.", _t1_f20_05),
        TestCase("E2E-T2-F20-01", 2, "F20", "aws-eventbridge", "Exact 256 KiB EventBridge size formula (262,144 pass vs 262,145 fail)", "Verify exact 262,144B passes and 262,145B fails with 400 ValidationException.", _t2_f20_01),
        TestCase("E2E-T2-F20-02", 2, "F20", "aws-eventbridge", "Partial batch failure (MalformedDetail & missing Source)", "Verify PutEvents returns 200 with per-entry EventId/MalformedDetail/InvalidArgument.", _t2_f20_02),
        TestCase("E2E-T2-F20-03", 2, "F20", "aws-eventbridge", "Batch cardinality limits (>10 entries & 0 entries -> 400 ValidationException)", "Verify 11 entries and empty entries list both return 400 ValidationException.", _t2_f20_03),
        TestCase("E2E-T2-F20-04", 2, "F20", "aws-eventbridge", "Invalid EventPattern JSON / bad operator -> 400 InvalidEventPatternException", "Verify malformed JSON, unknown operator, and invalid numeric bounds return 400.", _t2_f20_04),
        TestCase("E2E-T2-F20-05", 2, "F20", "aws-eventbridge", "Missing EventBus -> 400 ResourceNotFoundException JSON 1.1 envelope", "Verify DescribeEventBus/ListRules on missing bus return 400 ResourceNotFoundException.", _t2_f20_05),
        # F21 — azure-eventgrid (5 T1 + 5 T2)
        TestCase("E2E-T1-F21-01", 1, "F21", "azure-eventgrid", "EventGridEvent schema array publish (2018-01-01)", "Publish 2-element EventGridEvent[] array and verify 200 OK with x-ms-request-id.", _t1_f21_01),
        TestCase("E2E-T1-F21-02", 1, "F21", "azure-eventgrid", "CloudEvents v1.0 batch & HTTP binary mode publish", "Publish application/cloudevents-batch+json and HTTP Binary mode ce-* CloudEvents.", _t1_f21_02),
        TestCase("E2E-T1-F21-03", 1, "F21", "azure-eventgrid", "Event Domains single-bus egdomaintopic muxing", "Publish multi-tenant Event Domain batch and verify per-topic isolation.", _t1_f21_03),
        TestCase("E2E-T1-F21-04", 1, "F21", "azure-eventgrid", "Push Receiver Webhook validation handshake (SubscriptionValidationEvent & OPTIONS)", "Verify validationResponse echo and WebHook-Allowed-Origin OPTIONS handshake.", _t1_f21_04),
        TestCase("E2E-T1-F21-05", 1, "F21", "azure-eventgrid", "Namespaces Pull Delivery lifecycle (:publish/:receive/:renewLock/:release/:ack/:reject)", "Exercise complete EgV1 lockToken pull delivery lifecycle.", _t1_f21_05),
        TestCase("E2E-T2-F21-01", 2, "F21", "azure-eventgrid", "Oversized payload (>1 MiB -> 413 PayloadTooLarge)", "Verify >1 MiB EventGridEvent and CloudEvent payloads return 413 PayloadTooLarge.", _t2_f21_01),
        TestCase("E2E-T2-F21-02", 2, "F21", "azure-eventgrid", "Invalid aeg-sas-key / forged Bearer JWT -> 401/403", "Verify forged Bearer JWT and invalid aeg-sas-key are rejected with 401/403.", _t2_f21_02),
        TestCase("E2E-T2-F21-03", 2, "F21", "azure-eventgrid", "Invalid/expired EgV1 lockToken on :acknowledge -> failedLockTokens", "Verify bogus EgV1 lockToken is reported in failedLockTokens with error.code.", _t2_f21_03),
        TestCase("E2E-T2-F21-04", 2, "F21", "azure-eventgrid", "Unknown topic/domain & invalid event schema -> 400/404/415", "Verify missing fields, bad Content-Type, and nonexistent topic are rejected.", _t2_f21_04),
        TestCase("E2E-T2-F21-05", 2, "F21", "azure-eventgrid", "Filter evaluation mismatch (subjectBeginsWith & numeric filter)", "Verify non-matching CloudEvents are excluded from filtered subscription.", _t2_f21_05),
        # F22 — aws-kinesis (5 T1 + 5 T2)
        TestCase("E2E-T1-F22-01", 1, "F22", "aws-kinesis", "PutRecord & PutRecords in x-amz-cbor-1.1 AND x-amz-json-1.1", "Verify both CBOR 1.1 and JSON 1.1 PutRecord/PutRecords round-trips.", _t1_f22_01),
        TestCase("E2E-T1-F22-02", 1, "F22", "aws-kinesis", "GetShardIterator (TRIM_HORIZON/LATEST/AT_SEQUENCE_NUMBER) & GetRecords ack-on-advance", "Verify shard iterators, record retrieval, and NextShardIterator ack-on-advance.", _t1_f22_02),
        TestCase("E2E-T1-F22-03", 1, "F22", "aws-kinesis", "KPL aggregated record (0xF3899AC2) transparent de-aggregation", "Verify KPL protobuf + MD5 aggregate record is transparently de-aggregated.", _t1_f22_03),
        TestCase("E2E-T1-F22-04", 1, "F22", "aws-kinesis", "Enhanced Fan-Out SubscribeToShard AWS Binary EventStream framing", "Verify SubscribeToShard returns CRC-verified SubscribeToShardEvent frames.", _t1_f22_04),
        TestCase("E2E-T1-F22-05", 1, "F22", "aws-kinesis", "Built-in CloudWatch PutMetricData KCL sink on :8087", "Verify Query/XML and JSON PutMetricData sink and Prometheus /metrics on :8087.", _t1_f22_05),
        TestCase("E2E-T2-F22-01", 2, "F22", "aws-kinesis", "Record Data + PartitionKey > 1 MiB & empty PartitionKey rejected (400)", "Verify >1 MiB record and empty PartitionKey fail with 400 ValidationException.", _t2_f22_01),
        TestCase("E2E-T2-F22-02", 2, "F22", "aws-kinesis", "PutRecords > 500 records rejected (400 ValidationException)", "Verify 501-record PutRecords batch fails with 400 ValidationException.", _t2_f22_02),
        TestCase("E2E-T2-F22-03", 2, "F22", "aws-kinesis", "DescribeStream & GetShardIterator on missing stream -> 400 ResourceNotFoundException", "Verify JSON and CBOR missing stream calls return 400 ResourceNotFoundException.", _t2_f22_03),
        TestCase("E2E-T2-F22-04", 2, "F22", "aws-kinesis", "Invalid/tampered ShardIterator -> 400 ExpiredIteratorException/InvalidArgumentException", "Verify bogus ShardIterator returns 400 structured Kinesis error.", _t2_f22_04),
        TestCase("E2E-T2-F22-05", 2, "F22", "aws-kinesis", "KPL corrupted MD5 trailer & truncated protobuf rejected cleanly", "Verify malformed KPL frames return 400 without crashing bridge liveness.", _t2_f22_05),
        # F23 — azure-eventhubs (5 T1 + 5 T2)
        TestCase("E2E-T1-F23-01", 1, "F23", "azure-eventhubs", "REST POST /{hub}/messages single & servicebus.json batch", "Verify Event Hubs REST single and batch publish return 201 Created.", _t1_f23_01),
        TestCase("E2E-T1-F23-02", 1, "F23", "azure-eventhubs", "AMQP 1.0 TCP (:5673) & AMQPWSB10 WS (:8088) + $cbs + $management", "Verify AMQP TCP $cbs/$management metadata queries and AMQPWSB10 WS framing.", _t1_f23_02),
        TestCase("E2E-T1-F23-03", 1, "F23", "azure-eventhubs", "Partition-key routing & explicit /partitions/{id}/messages selection", "Verify explicit partition FIFO ordering and sticky PartitionKey routing.", _t1_f23_03),
        TestCase("E2E-T1-F23-04", 1, "F23", "azure-eventhubs", "Seek replay via x-opt-offset & x-opt-enqueued-time", "Verify re-attaching with x-opt-offset and x-opt-enqueued-time filters replays events.", _t1_f23_04),
        TestCase("E2E-T1-F23-05", 1, "F23", "azure-eventhubs", "Consumer group isolation ($Default vs custom consumer group)", "Verify independent event delivery across $Default and custom consumer groups.", _t1_f23_05),
        TestCase("E2E-T2-F23-01", 2, "F23", "azure-eventhubs", "com.microsoft:epoch receiver fencing (amqp:link:stolen)", "Verify lower epoch is rejected and higher epoch steals link with amqp:link:stolen.", _t2_f23_01),
        TestCase("E2E-T2-F23-02", 2, "F23", "azure-eventhubs", "Payload > 1 MiB rejected (HTTP 413)", "Verify single and batch Event Hubs payloads >1 MiB return HTTP 413.", _t2_f23_02),
        TestCase("E2E-T2-F23-03", 2, "F23", "azure-eventhubs", "Invalid partition ID rejected (400 / 404)", "Verify out-of-range/negative partition IDs fail on REST and AMQP $management.", _t2_f23_03),
        TestCase("E2E-T2-F23-04", 2, "F23", "azure-eventhubs", "Invalid/expired JWT on $cbs & REST -> 401", "Verify forged JWT returns 401 on REST publish and AMQP $cbs put-token.", _t2_f23_04),
        TestCase("E2E-T2-F23-05", 2, "F23", "azure-eventhubs", "Non-existent Event Hub or Consumer Group -> 404 / amqp:not-found", "Verify unknown hub/consumer group fails with 404 on REST and amqp:not-found on AMQP.", _t2_f23_05),
        # F24 — serverless-runtime-shims (5 T1 + 5 T2)
        TestCase("E2E-T1-F24-01", 1, "F24", "serverless-runtime-shims", "aws-lambda-shim full Runtime API 2018-06-01 cycle", "Verify /invocation/next headers, W3C->X-Ray trace conversion, and /response forwarding.", _t1_f24_01),
        TestCase("E2E-T1-F24-02", 1, "F24", "serverless-runtime-shims", "APIGW v2/v1 & Function URL HTTP payload/shorthand translation", "Verify binary base64 encoding, cookies, shorthand 200 auto-wrap, and APIGW v1 format.", _t1_f24_02),
        TestCase("E2E-T1-F24-03", 1, "F24", "serverless-runtime-shims", "Pub/Sub Push -> SQS event & batchItemFailures partial batch contract", "Verify Pub/Sub push maps to aws:sqs and non-empty batchItemFailures returns 500.", _t1_f24_03),
        TestCase("E2E-T1-F24-04", 1, "F24", "serverless-runtime-shims", "Eventarc S3 URL-encoded key (+/%2B/UTF-8), DDB Streams & EventBridge translation", "Verify GCS->S3 %2B encoding, Firestore->DynamoDB JSON, and CloudEvent->EventBridge.", _t1_f24_04),
        TestCase("E2E-T1-F24-05", 1, "F24", "serverless-runtime-shims", "Extensions API (/2020-01-01), Telemetry API & azure-functions-shim dispatch", "Verify extension registration/INVOKE event, telemetry subscription, and Azure Functions shim.", _t1_f24_05),
        TestCase("E2E-T2-F24-01", 2, "F24", "serverless-runtime-shims", "Lambda /invocation/{id}/error -> HTTP 502 (HTTP) & 500 (async)", "Verify Runtime API error endpoint maps to 502 for HTTP and 500 for async CloudEvents.", _t2_f24_01),
        TestCase("E2E-T2-F24-02", 2, "F24", "serverless-runtime-shims", "Fatal /2018-06-01/runtime/init/error handling", "Verify /init/error accepts 202 and transitions shim readiness out of 200.", _t2_f24_02),
        TestCase("E2E-T2-F24-03", 2, "F24", "serverless-runtime-shims", "Unknown AwsRequestId on /response and /error -> 404", "Verify unknown request IDs return 404 on both /response and /error.", _t2_f24_03),
        TestCase("E2E-T2-F24-04", 2, "F24", "serverless-runtime-shims", "concurrency=1 serialization & deadline timeout (504)", "Verify concurrent ingress serializes strictly and unanswered invocations time out with 504.", _t2_f24_04),
        TestCase("E2E-T2-F24-05", 2, "F24", "serverless-runtime-shims", "Oversized >6 MiB synchronous payload (413) & malformed CloudEvent (400)", "Verify >6 MiB payload returns 413 and truncated CloudEvent JSON returns 400.", _t2_f24_05),
    ]

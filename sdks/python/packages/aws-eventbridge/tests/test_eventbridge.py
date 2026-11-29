"""Offline unit tests for Stage 2 gcp_migration_bridges.aws.eventbridge."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import grpc
import pytest
from gcp_migration_bridges.core import (
    ATTR_CE_ACTOR_SUBJECT,
    METADATA_REQUEST_REASON,
    AuditActor,
    AuthMode,
    SchemaMode,
)
from google.api_core import exceptions as gcp_exceptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1

from gcp_migration_bridges.aws.eventbridge import (
    MAX_PUT_EVENTS_BYTES,
    EventBridgeClient,
    InvalidEventPatternException,
    ResourceNotFoundException,
    TransientServiceException,
    ValidationException,
    entry_byte_size,
    is_already_exists_error,
)
from gcp_migration_bridges.aws.events import EventBridgeClient as AliasEventBridgeClient


class _FakeFuture:
    def __init__(self, msg_id: str) -> None:
        self._msg_id = msg_id

    def result(self, timeout: float | None = None) -> str:
        del timeout
        return self._msg_id


@dataclass
class _FakeTopic:
    name: str


class _FakeRpcError(grpc.RpcError):
    def __init__(self, status_code: grpc.StatusCode) -> None:
        self._code = status_code

    def code(self) -> grpc.StatusCode:
        return self._code


class _FakePublisher:
    def __init__(self) -> None:
        self.published: list[dict[str, Any]] = []
        self.topics: set[str] = {"projects/proj-py/topics/eb-default"}
        self.fail_with: Exception | None = None

    def create_topic(self, *, request: dict[str, Any], metadata: Any = None) -> _FakeTopic:
        del metadata
        if self.fail_with:
            raise self.fail_with
        name = request["name"]
        if name in self.topics:
            raise gcp_exceptions.AlreadyExists("already exists")
        self.topics.add(name)
        return _FakeTopic(name=name)

    def delete_topic(self, *, request: dict[str, Any], metadata: Any = None) -> None:
        del metadata
        name = request["topic"]
        if name not in self.topics:
            raise gcp_exceptions.NotFound("missing")
        self.topics.remove(name)

    def get_topic(self, *, request: dict[str, Any], metadata: Any = None) -> _FakeTopic:
        del metadata
        name = request["topic"]
        if name not in self.topics:
            raise gcp_exceptions.NotFound("missing")
        return _FakeTopic(name=name)

    def list_topics(self, *, request: dict[str, Any], metadata: Any = None) -> list[_FakeTopic]:
        del request, metadata
        return [_FakeTopic(name=n) for n in sorted(self.topics)]

    def publish(self, topic: str, data: bytes, metadata: Any = None, **attrs: str) -> _FakeFuture:
        if self.fail_with:
            raise self.fail_with
        if topic not in self.topics:
            raise gcp_exceptions.NotFound(f"missing {topic}")
        self.published.append({"topic": topic, "data": data, "metadata": list(metadata or ()), "attrs": attrs})
        return _FakeFuture(f"py-msg-{len(self.published)}")


def test_native_escape_hatch_and_audit_actor_propagation() -> None:
    assert AliasEventBridgeClient is EventBridgeClient
    real_pub = pubsub_v1.PublisherClient(credentials=AnonymousCredentials())
    base_real = EventBridgeClient(real_pub, project_id="proj-real")
    assert base_real.native is real_pub

    fake = _FakePublisher()
    client = EventBridgeClient(fake, project_id="proj-py")
    actor = AuditActor(
        actor="arn:aws:sts::123456789012:assumed-role/app/py",
        oidc_token="eyJhbGciOiJSUzI1NiJ9.py-secret-jwt",
        auth_mode=AuthMode.FEDERATED_PRINCIPAL,
        reason="checkout",
    )

    scoped = client.for_audit_actor(actor)
    assert scoped is not client

    resp = scoped.put_events(
        Entries=[
            {
                "Source": "com.acme.checkout",
                "DetailType": "Order Completed",
                "Detail": '{"orderId":"ord-1","total":42.5}',
                "TraceHeader": "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7;Parent=53995c3f42cd8ad8;Sampled=1",
                "Resources": ["arn:aws:s3:::orders"],
                "Time": 1764266400,
                "EventBusName": "default",
            }
        ]
    )
    assert resp["FailedEntryCount"] == 0
    assert len(resp["Entries"]) == 1 and resp["Entries"][0]["EventId"]

    rec = fake.published[0]
    assert rec["attrs"][ATTR_CE_ACTOR_SUBJECT] == actor.actor
    assert rec["attrs"]["ce-type"] == "eb.com.acme.checkout.Order_Completed"
    assert rec["attrs"]["ebdetailtype"] == "Order Completed"
    assert "67475e2012a4b8c9d0e1f2a3b4c5d6e7" in rec["attrs"]["traceparent"]
    assert "py-secret-jwt" not in str(rec["attrs"])
    assert "py-secret-jwt" not in repr(actor)
    assert any(k == METADATA_REQUEST_REASON and "src=events.PutEvents" in v for k, v in rec["metadata"])
    assert json.loads(rec["data"]) == {"orderId": "ord-1", "total": 42.5}

    with client.with_audit_actor(AuditActor(actor="scoped-ctx@corp.com")):
        client.put_events(Entries=[{"Source": "s", "DetailType": "t", "Detail": '{"k":1}'}])
    assert fake.published[1]["attrs"][ATTR_CE_ACTOR_SUBJECT] == "scoped-ctx@corp.com"


def test_strict_envelope_256kib_and_partial_failures() -> None:
    fake = _FakePublisher()
    client = EventBridgeClient(fake, project_id="proj-py", schema_mode=SchemaMode.STRICT_ENVELOPE)

    # Exact 262,144B boundary vs 262,145B overflow
    base = {
        "Time": 1764266400.0,
        "Source": "com.acme.limit",
        "DetailType": "SizeBoundary",
        "Resources": ["arn:aws:s3:::b"],
        "TraceHeader": "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7",
        "Detail": '{"p":""}',
        "EventBusName": "custom-ignored-in-size",
    }
    overhead = entry_byte_size(base)
    pad = MAX_PUT_EVENTS_BYTES - overhead
    ok_entry = dict(base, EventBusName="default", Detail='{"p":"' + ("A" * pad) + '"}')
    assert entry_byte_size(ok_entry) == 262_144
    res_ok = client.put_events(Entries=[ok_entry])
    assert res_ok["FailedEntryCount"] == 0
    strict_payload = json.loads(fake.published[0]["data"])
    assert strict_payload["version"] == "0"
    assert strict_payload["detail-type"] == "SizeBoundary"

    over_entry = dict(ok_entry, Detail='{"p":"' + ("A" * (pad + 1)) + '"}')
    with pytest.raises(ValidationException):
        client.put_events(Entries=[over_entry])

    with pytest.raises(ValidationException):
        client.put_events(Entries=[])
    with pytest.raises(ValidationException):
        client.put_events(Entries=[{"Source": "s", "DetailType": "t", "Detail": "{}"}] * 11)

    # Partial failure indices
    partial = client.put_events(
        Entries=[
            {"Source": "com.acme.ok", "DetailType": "Good", "Detail": '{"ok":true}'},
            {"Source": "com.acme.bad", "DetailType": "Bad", "Detail": "NOT_JSON_OBJECT"},
            {"DetailType": "MissingSource", "Detail": '{"x":1}'},
        ]
    )
    assert partial["FailedEntryCount"] == 2
    assert "EventId" in partial["Entries"][0]
    assert partial["Entries"][1]["ErrorCode"] == "MalformedDetail"
    assert partial["Entries"][2]["ErrorCode"] == "InvalidArgument"


def test_event_pattern_engine_and_control_plane_errors() -> None:
    fake = _FakePublisher()
    client = EventBridgeClient(fake, project_id="proj-py")

    patterns = [
        ({"detail": {"amount": [{"numeric": [">=", 100, "<", 5000]}]}}, {"detail": {"amount": 250}}, {"detail": {"amount": 5000}}),
        ({"detail": {"sku": [{"prefix": "PRO-"}]}}, {"detail": {"sku": "PRO-9"}}, {"detail": {"sku": "STD-9"}}),
        ({"detail": {"sku": [{"suffix": "-XL"}]}}, {"detail": {"sku": "A-XL"}}, {"detail": {"sku": "A-SM"}}),
        ({"detail": {"env": [{"anything-but": ["dev", "test"]}]}}, {"detail": {"env": "prod"}}, {"detail": {"env": "dev"}}),
        ({"detail": {"coupon": [{"exists": False}]}}, {"detail": {"x": 1}}, {"detail": {"coupon": "SAVE"}}),
        ({"detail": {"ip": [{"cidr": "10.0.0.0/8"}]}}, {"detail": {"ip": "10.4.5.6"}}, {"detail": {"ip": "192.168.1.1"}}),
        ({"detail": {"path": [{"wildcard": "/api/*/v1"}]}}, {"detail": {"path": "/api/orders/v1"}}, {"detail": {"path": "/api/orders/v2"}}),
        ({"$or": [{"detail": {"tier": ["VIP"]}}, {"detail": {"code": [{"equals-ignore-case": "gold"}]}}]}, {"detail": {"code": "GOLD"}}, {"detail": {"code": "silver"}}),
    ]
    for pat, pos, neg in patterns:
        assert client.test_event_pattern(EventPattern=json.dumps(pat), Event=json.dumps(pos))["Result"] is True
        assert client.test_event_pattern(EventPattern=json.dumps(pat), Event=json.dumps(neg))["Result"] is False

    for bad in ("{bad", '{"detail":{"x":[{"bogus-op":1}]}}', '{"detail":{"x":[{"numeric":["==","bad"]}]}}'):
        with pytest.raises(InvalidEventPatternException):
            client.test_event_pattern(EventPattern=bad, Event='{"detail":{"x":1}}')

    cidr_cases = [
        ("::ffff:192.0.2.0/120", "::ffff:192.0.2.1", True),
        ("::ffff:192.0.2.0/120", "::ffff:c000:0201", True),
        ("::ffff:192.0.2.0/120", "::ffff:192.0.3.1", False),
        ("::ffff:192.0.2.0/120", "192.0.2.1", False),
        ("::ffff:0:0/96", "::ffff:192.0.2.1", True),
        ("::ffff:0:0/96", "::ffff:c000:0201", True),
        ("::ffff:0:0/96", "192.0.2.1", False),
        ("10.0.0.0/8", "::ffff:10.1.2.3", False),
        ("::/0", "2001:db8::1", True),
        ("::/0", "10.0.0.1", False),
        ("64:ff9b::/96", "64:ff9b::192.0.2.1", True),
        ("64:ff9b::/96", "64:ff9b::c000:0201", True),
        ("64:ff9b::/96", "192.0.2.1", False),
        ("0.0.0.0/0", "10.0.0.1", True),
        ("0.0.0.0/0", "::1", False),
        ("192.0.2.1/32", "192.0.2.1", True),
        ("192.0.2.1/32", "192.0.2.2", False),
        ("2001:db8::1/128", "2001:db8::1", True),
        ("2001:db8::1/128", "2001:db8::2", False),
        ("fe80::/64", "fe80::1%eth0", False),
        ("8.0.0.0/8", "010.0.0.1", False),
        ("10.0.0.0/8", "010.0.0.1", False),
        ("10.0.0.0/8", "10.1", False),
        ("0.0.0.0/8", "12345", False),
    ]
    for cidr, cand_ip, expected in cidr_cases:
        assert (
            client.test_event_pattern(
                EventPattern=json.dumps({"detail": {"ip": [{"cidr": cidr}]}}),
                Event=json.dumps({"detail": {"ip": cand_ip}}),
            )["Result"]
            is expected
        )

    for bad_cidr in (
        "::ffff:192.0.2.0/129",
        ":::/64",
        "1::2::3/64",
        "1:2:3:4:5:6:7::8/64",
        "fe80::1%eth0/64",
        "localhost/32",
        "192.0.2.1",
        "192.0.2.0/+24",
        "010.0.0.0/8",
        "12345/32",
        "10.1/16",
        "10.0.0.0/08",
        "10.0.0.0/00",
        "192.0.2.0/255.255.255.0",
    ):
        with pytest.raises(InvalidEventPatternException):
            client.test_event_pattern(
                EventPattern=json.dumps({"detail": {"ip": [{"cidr": bad_cidr}]}}),
                Event='{"detail":{"ip":"10.0.0.1"}}',
            )

    # Bus lifecycle & error mapping
    bus = client.create_event_bus(Name="commerce-bus")
    assert bus["EventBusArn"].endswith(":event-bus/commerce-bus")
    # Idempotent create on AlreadyExists
    client.create_event_bus(Name="commerce-bus")
    assert client.describe_event_bus(Name="commerce-bus")["Name"] == "commerce-bus"
    listed = client.list_event_buses(NamePrefix="comm")["EventBuses"]
    assert len(listed) == 1 and listed[0]["Name"] == "commerce-bus"

    client.delete_event_bus(Name="commerce-bus")
    with pytest.raises(ResourceNotFoundException):
        client.describe_event_bus(Name="commerce-bus")

    assert is_already_exists_error(_FakeRpcError(grpc.StatusCode.ALREADY_EXISTS)) is True
    assert is_already_exists_error(_FakeRpcError(grpc.StatusCode.NOT_FOUND)) is False

    fake.fail_with = gcp_exceptions.ServiceUnavailable("down")
    with pytest.raises(TransientServiceException):
        client.put_events(Entries=[{"Source": "s", "DetailType": "t", "Detail": "{}"}])

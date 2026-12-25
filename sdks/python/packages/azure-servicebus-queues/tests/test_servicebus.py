"""Offline unit tests for Stage 2 cloud_migration_bridges.azure.servicebus."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any
from unittest.mock import MagicMock

import grpc
import pytest
from cloud_migration_bridges.core import (
    ATTR_CE_ACTOR_SUBJECT,
    AuditActor,
    AuthMode,
    METADATA_REQUEST_REASON,
)
from google.api_core import exceptions as gcp_exceptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1
from google.pubsub_v1.types import PublishResponse

from cloud_migration_bridges.azure.servicebus import (
    AccessDeniedError,
    InvalidArgumentError,
    MessageLockLostError,
    MessageSizeExceededError,
    MessagingEntityNotFoundError,
    PopReceiptMismatchError,
    QueueClient,
    ServiceBusClient,
    ServiceBusMessage,
    TransientServiceError,
    dotnet_guid_bytes_to_uuid,
    uuid_to_dotnet_guid_bytes,
)
from cloud_migration_bridges.azure.storage_queue import QueueClient as StorageQueueAliasClient


class _FakeFuture:
    def __init__(self, msg_id: str) -> None:
        self._msg_id = msg_id

    def result(self, timeout: float | None = None) -> str:
        del timeout
        return self._msg_id


@dataclass
class _FakePubMessage:
    message_id: str
    data: bytes
    attributes: dict[str, str]
    ordering_key: str = ""


@dataclass
class _FakeReceivedMessage:
    ack_id: str
    message: _FakePubMessage
    delivery_attempt: int = 1


@dataclass
class _FakePullResponse:
    received_messages: list[_FakeReceivedMessage]


class _FakePublisher:
    def __init__(self) -> None:
        self.published: list[dict[str, Any]] = []
        self.topics: list[str] = []
        self.raise_on_create_topic: BaseException | None = None
        self.raise_on_publish: BaseException | None = None
        self._seq = 0

    def create_topic(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
        del metadata
        if self.raise_on_create_topic is not None:
            raise self.raise_on_create_topic
        self.topics.append(request["name"])
        return {"name": request["name"]}

    def publish(
        self,
        topic: str,
        data: bytes,
        ordering_key: str = "",
        retry: Any = None,
        timeout: Any = None,
        **attrs: Any,
    ) -> _FakeFuture:
        del retry, timeout
        if self.raise_on_publish is not None:
            raise self.raise_on_publish
        self._seq += 1
        msg_id = f"msg-{self._seq}"
        self.published.append(
            {
                "topic": topic,
                "data": data,
                "ordering_key": ordering_key,
                "attrs": dict(attrs),
            }
        )
        return _FakeFuture(msg_id)


class _FakeSubscriber:
    def __init__(self) -> None:
        self.subscriptions: list[dict[str, Any]] = []
        self.queued: list[_FakeReceivedMessage] = []
        self.acked: list[tuple[str, list[str], Any]] = []
        self.mod_ack: list[tuple[str, list[str], int, Any]] = []
        self.raise_on_create_sub: BaseException | None = None
        self.raise_on_pull: BaseException | None = None
        self.raise_on_mod_ack: BaseException | None = None

    def create_subscription(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
        del metadata
        if self.raise_on_create_sub is not None:
            raise self.raise_on_create_sub
        self.subscriptions.append(dict(request))
        return dict(request)

    def pull(self, *, request: dict[str, Any], metadata: Any = None) -> _FakePullResponse:
        del metadata
        if self.raise_on_pull is not None:
            raise self.raise_on_pull
        max_n = int(request.get("max_messages", 1))
        batch = self.queued[:max_n]
        self.queued = self.queued[max_n:]
        return _FakePullResponse(received_messages=batch)

    def acknowledge(self, *, request: dict[str, Any], metadata: Any = None) -> None:
        self.acked.append((request["subscription"], list(request["ack_ids"]), metadata))

    def modify_ack_deadline(self, *, request: dict[str, Any], metadata: Any = None) -> None:
        if self.raise_on_mod_ack is not None:
            raise self.raise_on_mod_ack
        self.mod_ack.append(
            (request["subscription"], list(request["ack_ids"]), int(request["ack_deadline_seconds"]), metadata)
        )


def test_native_escape_hatch_and_pep420_alias() -> None:
    assert StorageQueueAliasClient is QueueClient
    pub = pubsub_v1.PublisherClient(credentials=AnonymousCredentials())
    sub = pubsub_v1.SubscriberClient(credentials=AnonymousCredentials())
    sb = ServiceBusClient(pub, sub, project_id="test-proj")
    qc = QueueClient(pub, sub, project_id="test-proj", queue_name="workitems")
    assert sb.native is pub
    assert sb.subscriber is sub
    assert qc.native is pub
    sb.close()
    qc.close()


def test_mixed_endian_dotnet_guid_and_clamping_and_settlement() -> None:
    u = uuid.UUID("11223344-5566-7788-99aa-bbccddeeff00")
    raw = uuid_to_dotnet_guid_bytes(u)
    assert raw[:8] == bytes([0x44, 0x33, 0x22, 0x11, 0x66, 0x55, 0x88, 0x77])
    assert dotnet_guid_bytes_to_uuid(raw) == u

    pub = _FakePublisher()
    sub = _FakeSubscriber()
    sb = ServiceBusClient(pub, sub, project_id="p")  # type: ignore[arg-type]
    sub.queued.append(
        _FakeReceivedMessage(
            ack_id="ack-1",
            message=_FakePubMessage(message_id="m1", data=b"hello", attributes={"_sb_id": "m1"}, ordering_key="s1"),
        )
    )
    rx = sb.get_queue_receiver("orders", lock_duration_seconds=1800)
    msgs = rx.receive_messages(max_message_count=1)
    assert len(msgs) == 1
    assert sub.mod_ack[-1][2] == 600
    assert len(msgs[0].delivery_tag) == 16
    assert dotnet_guid_bytes_to_uuid(msgs[0].delivery_tag) == uuid.UUID(msgs[0].lock_token)

    rx.renew_message_lock(msgs[0], lock_duration_seconds=1200)
    assert sub.mod_ack[-1][2] == 600

    rx.complete_message(msgs[0])
    assert sub.acked[-1][1] == ["ack-1"]
    with pytest.raises(MessageLockLostError):
        rx.complete_message(msgs[0])


def test_actor_cloning_and_oidc_redaction_and_queue_client() -> None:
    pub = _FakePublisher()
    sub = _FakeSubscriber()
    actor = AuditActor(
        actor="alice@contoso.com",
        oidc_token="eyJhbGciOiJSUzI1NiJ9.secret-jwt",
        auth_mode=AuthMode.FEDERATED_PRINCIPAL,
        reason="dispatch",
    )
    sb = ServiceBusClient(pub, sub, project_id="p")  # type: ignore[arg-type]
    scoped_sb = sb.for_audit_actor(actor)
    assert isinstance(scoped_sb, ServiceBusClient)
    assert scoped_sb is not sb

    scoped_sb.get_queue_sender("orders").send_messages(
        ServiceBusMessage("order-payload", subject="OrderCreated", session_id="s-1")
    )
    sent = pub.published[-1]
    assert sent["attrs"][ATTR_CE_ACTOR_SUBJECT] == "alice@contoso.com"
    assert sent["ordering_key"] == "s-1"
    assert "secret-jwt" not in repr(sent)

    with sb.with_audit_actor(actor):
        sb.get_topic_sender("order-events").send_messages(ServiceBusMessage("ev"))
        assert pub.published[-1]["attrs"][ATTR_CE_ACTOR_SUBJECT] == "alice@contoso.com"

    sub.queued.append(
        _FakeReceivedMessage(ack_id="ack-meta-1", message=_FakePubMessage(message_id="mm1", data=b"x", attributes={}))
    )
    meta_msgs = scoped_sb.get_queue_receiver("orders").receive_messages(1)
    assert any(k == METADATA_REQUEST_REASON for k, _ in sub.mod_ack[-1][3])
    scoped_sb.get_queue_receiver("orders").complete_message(meta_msgs[0])
    assert any(k == METADATA_REQUEST_REASON for k, _ in sub.acked[-1][2])

    qc = QueueClient(pub, sub, project_id="p", queue_name="workitems")  # type: ignore[arg-type]
    scoped_qc = qc.for_audit_actor(actor)
    assert isinstance(scoped_qc, QueueClient)
    scoped_qc.send_message("job-1")
    assert pub.published[-1]["attrs"][ATTR_CE_ACTOR_SUBJECT] == "alice@contoso.com"

    with pytest.raises(MessageSizeExceededError):
        qc.send_message("A" * 70_000)

    sub.queued.append(
        _FakeReceivedMessage(ack_id="ack-q1", message=_FakePubMessage(message_id="qm1", data=b"job-1", attributes={}))
    )
    qmsgs = qc.receive_messages(messages_per_page=1, visibility_timeout=1800)
    assert sub.mod_ack[-1][2] == 600
    updated = qc.update_message(qmsgs[0].id, qmsgs[0].pop_receipt, visibility_timeout=900)
    assert sub.mod_ack[-1][2] == 600
    with pytest.raises(PopReceiptMismatchError):
        qc.delete_message(qmsgs[0].id, qmsgs[0].pop_receipt)
    qc.delete_message(qmsgs[0].id, updated.pop_receipt)


def test_error_propagation_never_swallowed() -> None:
    class _FakeGrpcRpcError(grpc.RpcError):
        def __init__(self, status: grpc.StatusCode) -> None:
            super().__init__()
            self._status = status

        def code(self) -> grpc.StatusCode:
            return self._status

    pub = _FakePublisher()
    sub = _FakeSubscriber()
    sb = ServiceBusClient(pub, sub, project_id="p")  # type: ignore[arg-type]

    pub.raise_on_create_topic = gcp_exceptions.AlreadyExists("exists")
    sub.raise_on_create_sub = gcp_exceptions.AlreadyExists("exists")
    sb.ensure_queue("orders")

    pub.raise_on_create_topic = gcp_exceptions.PermissionDenied("denied")
    with pytest.raises(AccessDeniedError):
        sb.ensure_queue("orders")

    pub.raise_on_create_topic = gcp_exceptions.ServiceUnavailable("unavailable")
    with pytest.raises(TransientServiceError):
        sb.ensure_queue("orders")

    pub.raise_on_create_topic = RuntimeError("boom")
    with pytest.raises(RuntimeError, match="boom"):
        sb.ensure_queue("orders")

    raw_grpc = _FakeGrpcRpcError(grpc.StatusCode.DEADLINE_EXCEEDED)
    pub.raise_on_create_topic = raw_grpc
    with pytest.raises(grpc.RpcError) as exc_info:
        sb.ensure_queue("orders")
    assert exc_info.value is raw_grpc

    pub.raise_on_create_topic = None
    pub.raise_on_publish = gcp_exceptions.NotFound("missing")
    with pytest.raises(MessagingEntityNotFoundError):
        sb.get_queue_sender("missing").send_messages(ServiceBusMessage("x"))

    # modify_ack_deadline inside receive_messages maps Pub/Sub errors cleanly
    pub.raise_on_publish = None
    sub.queued.append(
        _FakeReceivedMessage(ack_id="ack-err-1", message=_FakePubMessage(message_id="me1", data=b"x", attributes={}))
    )
    sub.raise_on_mod_ack = gcp_exceptions.ServiceUnavailable("mod-ack down")  # type: ignore[attr-defined]
    with pytest.raises(TransientServiceError):
        sb.get_queue_receiver("orders").receive_messages(1)

    qc = QueueClient(pub, sub, project_id="p", queue_name="workitems")  # type: ignore[arg-type]
    sub.queued.append(
        _FakeReceivedMessage(ack_id="ack-err-2", message=_FakePubMessage(message_id="me2", data=b"x", attributes={}))
    )
    sub.raise_on_mod_ack = gcp_exceptions.PermissionDenied("mod-ack denied")  # type: ignore[attr-defined]
    with pytest.raises(AccessDeniedError):
        qc.receive_messages(messages_per_page=1)


def test_real_pubsub_publisher_client_publish_regression() -> None:
    pub = pubsub_v1.PublisherClient(credentials=AnonymousCredentials())
    sub = _FakeSubscriber()
    actor = AuditActor(actor="alice@contoso.com", oidc_token="secret-jwt", reason="real-pub")
    published_reqs: list[Any] = []

    def _fake_gapic_publish(request: Any = None, **kwargs: Any) -> PublishResponse:
        del kwargs
        published_reqs.append(request)
        return PublishResponse(message_ids=[f"real-id-{len(published_reqs)}"])

    pub._gapic_publish = MagicMock(side_effect=_fake_gapic_publish)  # type: ignore[method-assign]
    try:
        sb = ServiceBusClient(pub, sub, project_id="real-proj", bound_audit_actor=actor)  # type: ignore[arg-type]
        ids = sb.get_queue_sender("orders").send_messages(ServiceBusMessage("hello", subject="Created"))
        assert ids == ["real-id-1"]

        sub.queued.append(
            _FakeReceivedMessage(
                ack_id="ack-real-1",
                message=_FakePubMessage(message_id="m-real", data=b"dead", attributes={"_sb_id": "m-real"}),
            )
        )
        rx = sb.get_queue_receiver("orders")
        msgs = rx.receive_messages(1)
        assert len(msgs) == 1
        rx.dead_letter_message(msgs[0], reason="Poison", error_description="bad")
        assert sub.acked[-1][1] == ["ack-real-1"]

        qc = QueueClient(pub, sub, project_id="real-proj", queue_name="workitems", bound_audit_actor=actor)  # type: ignore[arg-type]
        qmsg = qc.send_message("queue-hello")
        assert qmsg.id == "real-id-3"
        assert len(published_reqs) == 3
    finally:
        pub.stop()

    default_reqs: list[dict[str, Any]] = []

    def _fake_default_gapic_publish(request: Any = None, **kwargs: Any) -> PublishResponse:
        default_reqs.append({"request": request, **kwargs})
        return PublishResponse(message_ids=[f"def-id-{len(default_reqs)}"])

    default_sb = ServiceBusClient(project_id="p")
    default_sb.native._gapic_publish = MagicMock(side_effect=_fake_default_gapic_publish)  # type: ignore[method-assign]
    try:
        sess_ids = default_sb.get_queue_sender("q").send_messages(ServiceBusMessage("hi", session_id="s1"))
        pk_ids = default_sb.get_queue_sender("q").send_messages(ServiceBusMessage("hi-pk", partition_key="pk1"))
        assert sess_ids == ["def-id-1"]
        assert pk_ids == ["def-id-2"]
        assert len(default_reqs) == 2
        assert default_reqs[0]["messages"][0].ordering_key == "s1"
        assert default_reqs[1]["messages"][0].ordering_key == "pk1"

        # Write-side reserved ApplicationProperty guard rejects _sb_id and _bridge_envelope before publish.
        for reserved_key in ("_sb_id", "_bridge_envelope", "_bridge_meta", "ce-id"):
            with pytest.raises(InvalidArgumentError):
                default_sb.get_queue_sender("q").send_messages(
                    ServiceBusMessage("blocked", application_properties={reserved_key: "spoof"})
                )
        assert len(default_reqs) == 2
    finally:
        default_sb.native.stop()
        default_sb.subscriber.close()


def test_strict_envelope_roundtrip_large_header_and_fail_closed() -> None:
    import base64
    import json
    from cloud_migration_bridges.core import SchemaMode
    from google.pubsub_v1.types import PubsubMessage, PullResponse, ReceivedMessage

    large_val = "x" * 1500
    binary_body = b"\x00\x01\xfe\xffhello-strict"
    captured: list[dict[str, Any]] = []

    def _fake_publish(request: Any = None, **kwargs: Any) -> PublishResponse:
        captured.append({"request": request, **kwargs})
        return PublishResponse(message_ids=[f"strict-{len(captured)}"])

    strict_sb = ServiceBusClient(project_id="p", schema_mode=SchemaMode.STRICT_ENVELOPE)
    strict_sb.native._gapic_publish = MagicMock(side_effect=_fake_publish)  # type: ignore[method-assign]
    try:
        ids = strict_sb.get_queue_sender("orders").send_messages(
            ServiceBusMessage(
                binary_body,
                message_id="mid-155",
                subject="order.created",
                content_type="application/octet-stream",
                correlation_id="corr-155",
                session_id="sess-155",
                partition_key="pk-155",
                reply_to="replies",
                to="orders",
                application_properties={"small": "ok", "big": large_val, "count": 7},
            )
        )
        assert ids == ["strict-1"]
        pm = captured[0]["messages"][0]
        assert pm.attributes["_bridge_envelope"] == "strict"
        assert pm.attributes["small"] == "ok"
        assert "big" not in pm.attributes
        env = json.loads(pm.data.decode("utf-8"))
        assert base64.b64decode(env["body_b64"]) == binary_body
        assert env["properties"]["MessageId"] == "mid-155"
        assert env["properties"]["Subject"] == "order.created"
        assert env["properties"]["Label"] == "order.created"
        assert env["properties"]["SessionId"] == "sess-155"
        assert env["app_props"]["big"] == large_val
        assert env["app_props"]["count"] == 7

        # Both STRICT_ENVELOPE and BILINGUAL_NATIVE receivers decode transparently (incl. Stage 1 envelopes).
        stage1_env = json.dumps(
            {
                "body_b64": base64.b64encode(binary_body).decode("ascii"),
                "properties": {
                    "MessageId": "mid-s1",
                    "Label": "s1.evt",
                    "ContentType": "application/octet-stream",
                    "CorrelationId": "corr-s1",
                    "SessionId": "sess-s1",
                    "SequenceNumber": 42,
                },
                "app_props": {"big": large_val, "flag": True},
            }
        ).encode("utf-8")

        for mode in (SchemaMode.STRICT_ENVELOPE, SchemaMode.BILINGUAL_NATIVE):
            recv_client = ServiceBusClient(project_id="p", schema_mode=mode)
            recv_client.subscriber.pull = MagicMock(  # type: ignore[method-assign]
                return_value=PullResponse(
                    received_messages=[
                        ReceivedMessage(
                            ack_id="ack-1",
                            delivery_attempt=2,
                            message=PubsubMessage(
                                message_id="ps-1",
                                data=stage1_env,
                                attributes={"_bridge_envelope": "strict", "extra": "from-attr"},
                            ),
                        )
                    ]
                )
            )
            recv_client.subscriber.modify_ack_deadline = MagicMock()  # type: ignore[method-assign]
            try:
                got = recv_client.get_queue_receiver("orders", session_id="sess-s1").receive_messages(1)
                assert len(got) == 1
                assert got[0].body == binary_body
                assert got[0].message_id == "mid-s1"
                assert got[0].subject == "s1.evt"
                assert got[0].correlation_id == "corr-s1"
                assert got[0].session_id == "sess-s1"
                assert got[0].sequence_number == 42
                assert got[0].application_properties["big"] == large_val
                assert got[0].application_properties["flag"] is True
                assert got[0].application_properties["extra"] == "from-attr"
            finally:
                recv_client.native.stop()
                recv_client.subscriber.close()

        # Corrupt envelope fails closed with InvalidArgumentError.
        bad_client = ServiceBusClient(project_id="p", schema_mode=SchemaMode.STRICT_ENVELOPE)
        bad_client.subscriber.pull = MagicMock(  # type: ignore[method-assign]
            return_value=PullResponse(
                received_messages=[
                    ReceivedMessage(
                        ack_id="ack-bad",
                        message=PubsubMessage(
                            message_id="ps-bad",
                            data=b"{not-json",
                            attributes={"_bridge_envelope": "strict"},
                        ),
                    )
                ]
            )
        )
        bad_client.subscriber.modify_ack_deadline = MagicMock()  # type: ignore[method-assign]
        try:
            with pytest.raises(InvalidArgumentError, match="STRICT_ENVELOPE"):
                bad_client.get_queue_receiver("orders").receive_messages(1)
        finally:
            bad_client.native.stop()
            bad_client.subscriber.close()
    finally:
        strict_sb.native.stop()
        strict_sb.subscriber.close()

"""Offline unit tests for Stage 2 cloud_migration_bridges.aws.sqs_sns."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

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

from cloud_migration_bridges.aws.sns import SNSBridgeClient as SnsAliasClient
from cloud_migration_bridges.aws.sqs import SQSBridgeClient as SqsAliasClient
from cloud_migration_bridges.aws.sqs_sns import (
    AccessDeniedException,
    BatchEntryIdsNotDistinctException,
    BatchRequestTooLongException,
    EmptyBatchRequestException,
    InvalidParameterValueException,
    MAX_MESSAGE_BYTES,
    PurgeQueueInProgressException,
    QueueDoesNotExistException,
    ReceiptCodec,
    ReceiptHandleIsInvalidException,
    ReceiptPayload,
    SNSBridgeClient,
    SQSBridgeClient,
    TooManyEntriesInBatchRequestException,
    TopicNotFoundException,
    TransientServiceException,
    compile_pubsub_filter,
    is_internal_sqs_attribute,
    matches_filter_policy,
    md5_of_message_attributes,
    md5_of_message_body,
)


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
        self.raise_on_publish: BaseException | None = None
        self._seq = 0

    def create_topic(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
        del metadata
        self.topics.append(request["name"])
        return {"name": request["name"]}

    def publish(self, topic: str, data: bytes, metadata: Any = None, **attrs: Any) -> _FakeFuture:
        if self.raise_on_publish is not None:
            raise self.raise_on_publish
        self._seq += 1
        msg_id = f"msg-{self._seq}"
        self.published.append(
            {
                "topic": topic,
                "data": data,
                "metadata": metadata,
                "attrs": dict(attrs),
            }
        )
        return _FakeFuture(msg_id)

    def list_topics(self, *, request: dict[str, Any], metadata: Any = None) -> list[Any]:
        del request, metadata
        return [type("_T", (), {"name": t})() for t in self.topics]


class _FakeSubscriber:
    def __init__(self) -> None:
        self.subscriptions: list[dict[str, Any]] = []
        self.queued: list[_FakeReceivedMessage] = []
        self.acked: list[tuple[str, list[str], Any]] = []
        self.mod_ack: list[tuple[str, list[str], int, Any]] = []
        self.raise_on_pull: BaseException | None = None

    def create_subscription(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
        del metadata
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
        self.mod_ack.append(
            (
                request["subscription"],
                list(request["ack_ids"]),
                int(request["ack_deadline_seconds"]),
                metadata,
            )
        )


def test_namespace_aliases_and_real_pubsub_native_client() -> None:
    assert SqsAliasClient is SQSBridgeClient
    assert SnsAliasClient is SNSBridgeClient

    pub = pubsub_v1.PublisherClient(credentials=AnonymousCredentials())
    sub = pubsub_v1.SubscriberClient(credentials=AnonymousCredentials())
    sqs = SQSBridgeClient(pub, sub, project_id="test-proj")
    sns = SNSBridgeClient(pub, sub, project_id="test-proj")
    assert sqs.native is pub
    assert sqs.subscriber is sub
    assert sns.native is pub
    sqs.close()


def test_actor_cloning_audit_stamping_and_oidc_redaction() -> None:
    pub = _FakePublisher()
    sub = _FakeSubscriber()
    base = SQSBridgeClient(pub, sub, project_id="proj-a")  # type: ignore[arg-type]
    actor = AuditActor(
        actor="arn:aws:sts::123456789012:assumed-role/app/s1",
        oidc_token="eyJhbGciOiJSUzI1NiJ9.super-secret-jwt",
        auth_mode=AuthMode.FEDERATED_PRINCIPAL,
        reason="order-checkout",
    )
    scoped = base.for_audit_actor(actor)
    assert isinstance(scoped, SQSBridgeClient)
    assert scoped is not base
    assert base.bound_audit_actor is None

    res = scoped.send_message(
        QueueUrl="http://localhost:8083/000000000000/orders",
        MessageBody='{"orderId":"1"}',
        MessageAttributes={
            "event_type": {"DataType": "String", "StringValue": "order.created"},
        },
    )
    assert res["MD5OfMessageBody"] == md5_of_message_body('{"orderId":"1"}')
    assert "MD5OfMessageAttributes" in res

    sent = pub.published[-1]
    assert sent["attrs"][ATTR_CE_ACTOR_SUBJECT] == "arn:aws:sts::123456789012:assumed-role/app/s1"
    assert "super-secret-jwt" not in repr(sent)
    assert any(k == METADATA_REQUEST_REASON for k, _ in sent["metadata"])

    with base.with_audit_actor(actor):
        base.send_message(
            QueueUrl="http://localhost:8083/000000000000/orders",
            MessageBody="ambient",
        )
        assert pub.published[-1]["attrs"][ATTR_CE_ACTOR_SUBJECT] == actor.actor

    sns_base = SNSBridgeClient(pub, project_id="proj-a")  # type: ignore[arg-type]
    sns_scoped = sns_base.for_audit_actor(actor)
    assert isinstance(sns_scoped, SNSBridgeClient)
    sns_scoped.publish(TopicArn="arn:aws:sns:us-east-1:000000000000:order-events", Message="hi")
    assert pub.published[-1]["attrs"][ATTR_CE_ACTOR_SUBJECT] == actor.actor
    assert "super-secret-jwt" not in str(actor)


def test_md5_and_internal_attribute_exclusion() -> None:
    for internal in (
        "_bridge_schema_mode",
        "googclient_bridge_audit_actor",
        "x-bridge-audit-actor",
        "_t.foo",
        "_sqs_deliver_after_ms",
        "_dedup_id",
        "_dlq_source_sub",
        "ce-actorsubject",
    ):
        assert is_internal_sqs_attribute(internal) is True
    assert is_internal_sqs_attribute("event_type") is False

    attrs_with_only_internal = {
        "_bridge_x": {"DataType": "String", "StringValue": "1"},
        "ce-actorsubject": {"DataType": "String", "StringValue": "alice"},
        "_dlq_source_sub": {"DataType": "String", "StringValue": "sub"},
    }
    assert md5_of_message_attributes(attrs_with_only_internal) == ""

    user_only = {"k": {"DataType": "String", "StringValue": "v"}}
    mixed = {**user_only, **attrs_with_only_internal}
    assert md5_of_message_attributes(mixed) == md5_of_message_attributes(user_only)

    pub = _FakePublisher()
    sub = _FakeSubscriber()
    sqs = SQSBridgeClient(pub, sub, project_id="p")  # type: ignore[arg-type]
    sub.queued.append(
        _FakeReceivedMessage(
            ack_id="ack-1",
            message=_FakePubMessage(
                message_id="m1",
                data=b"hello",
                attributes={
                    "ce-actorsubject": "alice",
                    "googclient_bridge_audit_actor": "alice",
                    "_bridge_meta": "1",
                    "_dlq_source_sub": "sub-1",
                },
            ),
        )
    )
    out = sqs.receive_message(QueueUrl="http://localhost:8083/000000000000/orders")
    assert len(out["Messages"]) == 1
    msg = out["Messages"][0]
    assert msg["MD5OfBody"] == hashlib.md5(b"hello").hexdigest()
    assert "MessageAttributes" not in msg
    assert "MD5OfMessageAttributes" not in msg


def test_sqs_limits_fifo_receipts_and_purge_cooldown() -> None:
    pub = _FakePublisher()
    sub = _FakeSubscriber()
    sqs = SQSBridgeClient(pub, sub, project_id="p")  # type: ignore[arg-type]

    # Exact 256 KiB succeeds; 256 KiB + 1 fails
    sqs.send_message(QueueUrl="orders", MessageBody="a" * MAX_MESSAGE_BYTES)
    with pytest.raises(InvalidParameterValueException):
        sqs.send_message(QueueUrl="orders", MessageBody="a" * (MAX_MESSAGE_BYTES + 1))

    # Non-FIFO rejects MessageGroupId; FIFO requires MessageGroupId and maps ordering_key
    with pytest.raises(InvalidParameterValueException):
        sqs.send_message(QueueUrl="orders", MessageBody="x", MessageGroupId="g1")
    with pytest.raises(InvalidParameterValueException):
        sqs.send_message(QueueUrl="orders.fifo", MessageBody="x")

    sqs.send_message(
        QueueUrl="orders.fifo",
        MessageBody="x",
        MessageGroupId="grp-1",
        MessageDeduplicationId="dedup-1",
    )
    assert pub.published[-1]["attrs"]["ordering_key"] == "grp-1"

    # Batch validation
    with pytest.raises(EmptyBatchRequestException):
        sqs.send_message_batch(QueueUrl="orders", Entries=[])
    with pytest.raises(TooManyEntriesInBatchRequestException):
        sqs.send_message_batch(
            QueueUrl="orders",
            Entries=[{"Id": str(i), "MessageBody": "x"} for i in range(11)],
        )
    with pytest.raises(BatchEntryIdsNotDistinctException):
        sqs.send_message_batch(
            QueueUrl="orders",
            Entries=[{"Id": "a", "MessageBody": "1"}, {"Id": "a", "MessageBody": "2"}],
        )
    with pytest.raises(BatchRequestTooLongException):
        sqs.send_message_batch(
            QueueUrl="orders",
            Entries=[
                {"Id": "1", "MessageBody": "a" * 200_000},
                {"Id": "2", "MessageBody": "b" * 70_000},
            ],
        )

    # Receipt validation + tamper detection
    codec = ReceiptCodec("secret")
    rh = codec.encode(ReceiptPayload("orders", "lease-1", 123456, "ack-99"))
    assert rh.startswith("AQEBv1.")
    assert codec.decode(rh, "orders").ack_id == "ack-99"
    with pytest.raises(ReceiptHandleIsInvalidException):
        codec.decode(rh[:-1] + ("0" if rh[-1] != "0" else "1"), "orders")
    with pytest.raises(ReceiptHandleIsInvalidException):
        codec.decode(rh, "other-queue")

    # Purge cooldown
    sqs.purge_queue(QueueUrl="purge-test")
    with pytest.raises(PurgeQueueInProgressException):
        sqs.purge_queue(QueueUrl="purge-test")


def test_transient_grpc_errors_not_swallowed_as_not_found() -> None:
    pub = _FakePublisher()
    sub = _FakeSubscriber()
    sqs = SQSBridgeClient(pub, sub, project_id="p")  # type: ignore[arg-type]
    sns = SNSBridgeClient(pub, project_id="p")  # type: ignore[arg-type]

    pub.raise_on_publish = gcp_exceptions.ServiceUnavailable("pubsub unavailable")
    with pytest.raises(TransientServiceException):
        sqs.send_message(QueueUrl="orders", MessageBody="hi")
    with pytest.raises(TransientServiceException):
        sns.publish(TopicArn="order-events", Message="hi")

    pub.raise_on_publish = gcp_exceptions.NotFound("missing topic")
    with pytest.raises(QueueDoesNotExistException):
        sqs.send_message(QueueUrl="missing", MessageBody="hi")
    with pytest.raises(TopicNotFoundException):
        sns.publish(TopicArn="missing", Message="hi")

    sub.raise_on_pull = gcp_exceptions.DeadlineExceeded("timed out")
    with pytest.raises(TransientServiceException):
        sqs.receive_message(QueueUrl="orders")


def test_sns_filter_policy_and_pubsub_compiler() -> None:
    assert (
        compile_pubsub_filter({"event_type": ["order.created", "order.paid"]})
        == '(attributes.event_type = "order.created" OR attributes.event_type = "order.paid" OR attributes."_t.event_type" = "String.Array")'
    )
    assert matches_filter_policy(
        {
            "event_type": [{"prefix": "order."}],
            "region": [{"anything-but": "eu-west-1"}],
            "amount": [{"numeric": [">=", 10, "<", 100]}],
            "ip": [{"cidr": "10.0.0.0/8"}],
            "tag": [{"exists": True}],
        },
        {
            "event_type": {"DataType": "String", "StringValue": "order.created"},
            "region": {"DataType": "String", "StringValue": "us-east-1"},
            "amount": {"DataType": "Number", "StringValue": "42"},
            "ip": {"DataType": "String", "StringValue": "10.1.2.3"},
            "tag": {"DataType": "String", "StringValue": "v1"},
        },
    )
    assert not matches_filter_policy(
        {"event_type": ["order.created"]},
        {"event_type": {"DataType": "String", "StringValue": "order.deleted"}},
    )
    assert matches_filter_policy(
        {"$or": [{"a": ["1"]}, {"b": [{"suffix": ".ok"}]}]},
        {"b": {"DataType": "String", "StringValue": "job.ok"}},
    )
    assert matches_filter_policy(
        {"nested": {"kind": ["vip"]}},
        body='{"nested":{"kind":"vip"}}',
        scope="MessageBody",
    )
    # Non-object / null / malformed JSON policy & body guards (New Blocking C)
    assert not matches_filter_policy("null", {"a": "1"})
    assert not matches_filter_policy("[1]", {"a": "1"})
    assert not matches_filter_policy("123", {"a": "1"})
    assert not matches_filter_policy("{bad-json", {"a": "1"})
    assert not matches_filter_policy('{"a":["1"]}', {}, body="null", scope="MessageBody")
    assert not matches_filter_policy('{"a":["1"]}', {}, body="[1]", scope="MessageBody")
    assert not matches_filter_policy(
        {"n": [{"numeric": [">=", "bad-bound"]}]},
        {"n": {"DataType": "Number", "StringValue": "10"}},
    )
    assert matches_filter_policy(
        {"n": [{"numeric": ["!=", 10]}]},
        {"n": {"DataType": "Number", "StringValue": "42"}},
    )
    assert not matches_filter_policy(
        {"n": [{"numeric": ["!=", 10]}]},
        {"n": {"DataType": "Number", "StringValue": "10"}},
    )
    assert matches_filter_policy(
        {"n": [{"numeric": [">=", 10, "!=", 20]}]},
        {"n": {"DataType": "Number", "StringValue": "42"}},
    )
    assert not matches_filter_policy(
        {"n": [{"numeric": [">=", 10, "!=", 20]}]},
        {"n": {"DataType": "Number", "StringValue": "20"}},
    )
    assert not matches_filter_policy(
        {"n": [{"numeric": ["<>", 10]}]},
        {"n": {"DataType": "Number", "StringValue": "42"}},
    )
    assert not matches_filter_policy(
        {"n": [{"numeric": [123, 10]}]},
        {"n": {"DataType": "Number", "StringValue": "42"}},
    )
    assert not matches_filter_policy(
        {"n": [{"numeric": [">=", True]}]},
        {"n": {"DataType": "Number", "StringValue": "42"}},
    )
    assert compile_pubsub_filter("null") == ""
    assert compile_pubsub_filter("[1]") == ""
    assert compile_pubsub_filter("{bad-json") == ""


def test_receive_message_clamps_visibility_timeout_to_600() -> None:
    pub = _FakePublisher()
    sub = _FakeSubscriber()
    sqs = SQSBridgeClient(pub, sub, project_id="p")  # type: ignore[arg-type]
    sub.queued.append(
        _FakeReceivedMessage(
            ack_id="ack-vis-1800",
            message=_FakePubMessage(message_id="m-vis", data=b"long-vis", attributes={}),
        )
    )

    out = sqs.receive_message(QueueUrl="orders", VisibilityTimeout=1800)
    assert len(out["Messages"]) == 1
    assert len(sub.mod_ack) == 1
    _, ack_ids, deadline_secs, _ = sub.mod_ack[0]
    assert ack_ids == ["ack-vis-1800"]
    assert deadline_secs == 600


def test_create_queue_create_topic_ignores_already_exists_and_propagates_errors() -> None:
    class _CreateTopicFakePublisher(_FakePublisher):
        def __init__(self) -> None:
            super().__init__()
            self.raise_on_create_topic: BaseException | None = None

        def create_topic(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
            if self.raise_on_create_topic is not None:
                raise self.raise_on_create_topic
            return super().create_topic(request=request, metadata=metadata)

    class _CreateSubFakeSubscriber(_FakeSubscriber):
        def __init__(self) -> None:
            super().__init__()
            self.raise_on_create_sub: BaseException | None = None

        def create_subscription(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
            if self.raise_on_create_sub is not None:
                raise self.raise_on_create_sub
            return super().create_subscription(request=request, metadata=metadata)

    pub = _CreateTopicFakePublisher()
    sub = _CreateSubFakeSubscriber()
    sqs = SQSBridgeClient(pub, sub, project_id="p")  # type: ignore[arg-type]

    # AlreadyExists on topic and subscription is idempotently ignored.
    pub.raise_on_create_topic = gcp_exceptions.AlreadyExists("topic exists")
    sub.raise_on_create_sub = gcp_exceptions.AlreadyExists("sub exists")
    res = sqs.create_queue(QueueName="orders")
    assert res["QueueUrl"].endswith("/orders")

    # gRPC code 6 AlreadyExists is also ignored.
    class _GrpcAlreadyExists(Exception):
        code = 6

    pub.raise_on_create_topic = _GrpcAlreadyExists("already exists")
    sub.raise_on_create_sub = None
    assert sqs.create_queue(QueueName="orders")["QueueUrl"].endswith("/orders")

    # Non-AlreadyExists errors MUST propagate via map_pubsub_error.
    pub.raise_on_create_topic = gcp_exceptions.PermissionDenied("denied")
    with pytest.raises(AccessDeniedException):
        sqs.create_queue(QueueName="orders")

    pub.raise_on_create_topic = gcp_exceptions.ServiceUnavailable("unavailable")
    with pytest.raises(TransientServiceException):
        sqs.create_queue(QueueName="orders")

    pub.raise_on_create_topic = gcp_exceptions.InvalidArgument("bad topic")
    with pytest.raises(InvalidParameterValueException):
        sqs.create_queue(QueueName="orders")

    pub.raise_on_create_topic = RuntimeError("unexpected queue failure")
    with pytest.raises(RuntimeError, match="unexpected queue failure"):
        sqs.create_queue(QueueName="orders")


def test_sns_create_topic_and_subscribe_already_exists_and_error_propagation() -> None:
    class _CreateTopicFakePublisher(_FakePublisher):
        def __init__(self) -> None:
            super().__init__()
            self.raise_on_create_topic: BaseException | None = None

        def create_topic(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
            if self.raise_on_create_topic is not None:
                raise self.raise_on_create_topic
            return super().create_topic(request=request, metadata=metadata)

    class _CreateSubFakeSubscriber(_FakeSubscriber):
        def __init__(self) -> None:
            super().__init__()
            self.raise_on_create_sub: BaseException | None = None

        def create_subscription(self, *, request: dict[str, Any], metadata: Any = None) -> dict[str, Any]:
            if self.raise_on_create_sub is not None:
                raise self.raise_on_create_sub
            return super().create_subscription(request=request, metadata=metadata)

    class _FakeGrpcRpcError(grpc.RpcError):
        def __init__(self, status: grpc.StatusCode, details_text: str = "") -> None:
            super().__init__()
            self._status = status
            self._details = details_text

        def code(self) -> grpc.StatusCode:
            return self._status

        def details(self) -> str:
            return self._details

    class _CodeIntAlreadyExists(Exception):
        code = 6

    pub = _CreateTopicFakePublisher()
    sub = _CreateSubFakeSubscriber()
    sns = SNSBridgeClient(pub, sub, project_id="p")  # type: ignore[arg-type]

    # create_topic succeeds idempotently on AlreadyExists, gRPC StatusCode.ALREADY_EXISTS, and code=6.
    pub.raise_on_create_topic = gcp_exceptions.AlreadyExists("topic exists")
    assert sns.create_topic(Name="orders") == {
        "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders"
    }

    pub.raise_on_create_topic = _FakeGrpcRpcError(grpc.StatusCode.ALREADY_EXISTS, "exists")
    assert sns.create_topic(Name="orders") == {
        "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders"
    }

    pub.raise_on_create_topic = _CodeIntAlreadyExists("exists")
    assert sns.create_topic(Name="orders") == {
        "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders"
    }

    # create_topic propagates mapped GoogleAPIError and unmapped exceptions (never swallowed).
    pub.raise_on_create_topic = gcp_exceptions.PermissionDenied("denied")
    with pytest.raises(AccessDeniedException):
        sns.create_topic(Name="orders")

    pub.raise_on_create_topic = gcp_exceptions.ServiceUnavailable("unavailable")
    with pytest.raises(TransientServiceException):
        sns.create_topic(Name="orders")

    pub.raise_on_create_topic = gcp_exceptions.InvalidArgument("invalid")
    with pytest.raises(InvalidParameterValueException):
        sns.create_topic(Name="orders")

    pub.raise_on_create_topic = RuntimeError("boom")
    with pytest.raises(RuntimeError, match="boom"):
        sns.create_topic(Name="orders")

    raw_grpc_err = _FakeGrpcRpcError(grpc.StatusCode.PERMISSION_DENIED, "raw grpc denied")
    pub.raise_on_create_topic = raw_grpc_err
    with pytest.raises(grpc.RpcError) as exc_info:
        sns.create_topic(Name="orders")
    assert exc_info.value is raw_grpc_err

    # subscribe succeeds idempotently on AlreadyExists / gRPC ALREADY_EXISTS / code=6 and propagates errors.
    sub.raise_on_create_sub = gcp_exceptions.AlreadyExists("sub exists")
    sub_res = sns.subscribe(TopicArn="orders", Protocol="sqs", Endpoint="http://localhost/q")
    assert sub_res["SubscriptionArn"].startswith("arn:aws:sns:us-east-1:000000000000:orders:")

    sub.raise_on_create_sub = _FakeGrpcRpcError(grpc.StatusCode.ALREADY_EXISTS, "exists")
    assert sns.subscribe(TopicArn="orders", Protocol="sqs", Endpoint="http://localhost/q")[
        "SubscriptionArn"
    ].startswith("arn:aws:sns:us-east-1:000000000000:orders:")

    sub.raise_on_create_sub = _CodeIntAlreadyExists("exists")
    assert sns.subscribe(TopicArn="orders", Protocol="sqs", Endpoint="http://localhost/q")[
        "SubscriptionArn"
    ].startswith("arn:aws:sns:us-east-1:000000000000:orders:")

    sub.raise_on_create_sub = gcp_exceptions.NotFound("missing topic")
    with pytest.raises(TopicNotFoundException):
        sns.subscribe(TopicArn="missing", Protocol="sqs", Endpoint="http://localhost/q")

    sub.raise_on_create_sub = gcp_exceptions.PermissionDenied("denied")
    with pytest.raises(AccessDeniedException):
        sns.subscribe(TopicArn="orders", Protocol="sqs", Endpoint="http://localhost/q")

    sub.raise_on_create_sub = gcp_exceptions.ServiceUnavailable("unavailable")
    with pytest.raises(TransientServiceException):
        sns.subscribe(TopicArn="orders", Protocol="sqs", Endpoint="http://localhost/q")

    sub.raise_on_create_sub = RuntimeError("sub boom")
    with pytest.raises(RuntimeError, match="sub boom"):
        sns.subscribe(TopicArn="orders", Protocol="sqs", Endpoint="http://localhost/q")

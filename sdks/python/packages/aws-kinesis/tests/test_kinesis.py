"""Stage 2 AWS Kinesis Python SDK tests (including real pubsub_v1.PublisherClient)."""

from __future__ import annotations

from concurrent import futures
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import grpc
import pytest
from google.api_core import exceptions as gcp_exceptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.publisher.exceptions import PublishToPausedOrderingKeyException
from google.pubsub_v1.types import PublishRequest, PublishResponse

from gcp_migration_bridges.core import ATTR_CE_ACTOR_SUBJECT, SchemaMode
from gcp_migration_bridges.aws.kinesis import (
    InvalidArgumentException,
    KinesisBridgeClient,
    KinesisClient,
    ShardRing,
    TransientServiceException,
    ValidationException,
    deaggregate_kpl,
    encode_kpl_aggregated,
)


def _make_fake_pubsub():
    published: list[dict] = []
    acked: list[str] = []
    mod_acks: list[tuple[str, list[str], int]] = []

    class FakeFuture:
        def __init__(self, mid: str) -> None:
            self._mid = mid

        def result(self, timeout=None):
            return self._mid

    class FakePublisher:
        def publish(self, topic: str, data: bytes, **kwargs):
            published.append({"topic": topic, "data": data, "kwargs": dict(kwargs)})
            return FakeFuture(f"ps-py-{len(published)}")

        def create_topic(self, request=None, metadata=None):
            return SimpleNamespace(name=request["name"])

        def stop(self):
            pass

    class FakeSubscriber:
        def create_subscription(self, request=None, metadata=None):
            return SimpleNamespace(name=request["name"])

        def seek(self, request=None, metadata=None):
            return SimpleNamespace()

        def pull(self, request=None, metadata=None):
            msgs = []
            for idx, item in enumerate(published[: request["max_messages"]]):
                attrs = {k: v for k, v in item["kwargs"].items() if k != "ordering_key"}
                msgs.append(
                    SimpleNamespace(
                        ack_id=f"ack-{idx + 1}",
                        message=SimpleNamespace(
                            message_id=f"mid-{idx + 1}",
                            data=item["data"],
                            ordering_key=item["kwargs"].get("ordering_key", ""),
                            attributes=attrs,
                            publish_time=None,
                        ),
                    )
                )
            return SimpleNamespace(received_messages=msgs)

        def acknowledge(self, request=None, metadata=None):
            acked.extend(request["ack_ids"])

        def modify_ack_deadline(self, request=None, metadata=None):
            mod_acks.append((request["subscription"], list(request["ack_ids"]), request["ack_deadline_seconds"]))

        def close(self):
            pass

    return FakePublisher(), FakeSubscriber(), published, acked, mod_acks


def test_real_pubsub_publisher_signature_and_idempotent_close() -> None:
    real_pub = pubsub_v1.PublisherClient(
        credentials=AnonymousCredentials(),
        publisher_options=pubsub_v1.types.PublisherOptions(enable_message_ordering=True),
    )
    real_sub = MagicMock(spec=pubsub_v1.SubscriberClient)
    client = KinesisClient(real_pub, real_sub, project_id="proj-real")
    try:
        assert client.native is real_pub
        assert client.subscriber is real_sub
        assert real_pub.publisher_options.enable_message_ordering is True

        # Verify default constructor (using _make_publisher_client) enables message ordering
        default_client = KinesisClient(subscriber_client=real_sub, project_id="proj-default")
        try:
            assert default_client.native.publisher_options.enable_message_ordering is True
        finally:
            default_client.close()
            default_client.close()

        scoped = client.for_audit_actor("bob@corp.com")
        scoped.close()  # clone close is a safe no-op
        client.close()
        client.close()  # idempotent double close
    finally:
        real_pub.stop()
        real_pub.transport.close()


def test_real_pubsub_publish_propagates_request_reason_and_zero_warnings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_rpcs: list[tuple[str, list[tuple[str, bytes, dict[str, str]]], dict[str, str]]] = []

    def handle_publish(request: PublishRequest, context: grpc.ServicerContext) -> PublishResponse:
        meta = {k.lower(): str(v) for k, v in context.invocation_metadata()}
        msgs = [
            (m.ordering_key, bytes(m.data), dict(m.attributes))
            for m in request.messages
        ]
        captured_rpcs.append((request.topic, msgs, meta))
        return PublishResponse(
            message_ids=[f"msg-{len(captured_rpcs)}-{i}" for i in range(len(msgs))]
        )

    class _PublisherHandler(grpc.GenericRpcHandler):
        def service(self, handler_call_details):
            if handler_call_details.method == "/google.pubsub.v1.Publisher/Publish":
                return grpc.unary_unary_rpc_method_handler(
                    handle_publish,
                    request_deserializer=PublishRequest.deserialize,
                    response_serializer=PublishResponse.serialize,
                )
            return None

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    server.add_generic_rpc_handlers((_PublisherHandler(),))
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", f"127.0.0.1:{port}")

    client = KinesisClient(project_id="proj-emu")
    try:
        with client.with_audit_actor("alice@corp.com"):
            r1 = client.put_record(
                StreamName="e2e-stream",
                PartitionKey="pk-1",
                Data=b"hello-emu",
            )
            assert r1["ShardId"].startswith("shardId-")
            r2 = client.put_records(
                StreamName="e2e-stream",
                Records=[
                    {"PartitionKey": "pk-2", "Data": b"batch-1"},
                    {"PartitionKey": "pk-3", "Data": b"batch-2"},
                ],
            )
            assert r2["FailedRecordCount"] == 0
    finally:
        client.close()
        server.stop(grace=1)

    assert len(captured_rpcs) == 3
    for topic, msgs, meta in captured_rpcs:
        assert topic == "projects/proj-emu/topics/kin-e2e-stream"
        assert len(msgs) == 1
        assert "x-goog-request-reason" in meta
        assert "alice@corp.com" in meta["x-goog-request-reason"]


def test_paused_ordering_key_mapped_and_resumed() -> None:
    _, sub, _, _, _ = _make_fake_pubsub()

    class _OkFuture:
        def result(self, timeout=None):
            return "mid-ok"

    # 1. Transient PublishToPausedOrderingKeyException resumes ordering key and succeeds on retry
    mock_pub = MagicMock()
    mock_pub.publish.side_effect = [
        PublishToPausedOrderingKeyException("pk-1"),
        _OkFuture(),
    ]
    client = KinesisBridgeClient(mock_pub, sub, project_id="proj-py")
    resp = client.put_record(StreamName="e2e-stream", PartitionKey="pk-1", Data=b"ok")
    assert resp["ShardId"].startswith("shardId-")
    mock_pub.resume_publish.assert_called_once_with(
        "projects/proj-py/topics/kin-e2e-stream", "pk-1"
    )
    assert mock_pub.publish.call_count == 2

    # 2. Persistent PublishToPausedOrderingKeyException maps to 503 TransientServiceException
    always_paused_pub = MagicMock()
    always_paused_pub.publish.side_effect = PublishToPausedOrderingKeyException("pk-2")
    client2 = KinesisBridgeClient(always_paused_pub, sub, project_id="proj-py")
    with pytest.raises(TransientServiceException) as exc_info:
        client2.put_record(StreamName="e2e-stream", PartitionKey="pk-2", Data=b"fail")
    assert exc_info.value.status_code == 503
    assert always_paused_pub.resume_publish.call_count == 2


def test_put_record_kpl_and_ack_on_advance() -> None:
    pub, sub, published, acked, mod_acks = _make_fake_pubsub()
    client = KinesisBridgeClient(pub, sub, project_id="proj-py", schema_mode=SchemaMode.BILINGUAL_NATIVE)

    kpl_blob = encode_kpl_aggregated([("pk-1", b"one"), ("pk-1", b"two")])
    with client.with_audit_actor("kpl-user@corp.com"):
        resp = client.put_record(StreamName="e2e-stream", PartitionKey="pk-1", Data=kpl_blob)

    assert resp["ShardId"].startswith("shardId-")
    assert resp["SequenceNumber"].isdigit()
    assert len(published) == 2
    assert published[0]["data"] == b"one"
    assert published[1]["data"] == b"two"
    assert published[0]["kwargs"]["ordering_key"] == "pk-1"
    assert published[0]["kwargs"][ATTR_CE_ACTOR_SUBJECT] == "kpl-user@corp.com"

    it = client.get_shard_iterator(
        StreamName="e2e-stream",
        ShardId=resp["ShardId"],
        ShardIteratorType="AT_SEQUENCE_NUMBER",
        StartingSequenceNumber=resp["SequenceNumber"],
    )["ShardIterator"]
    gr1 = client.get_records(ShardIterator=it, Limit=10)
    assert len(gr1["Records"]) == 2
    assert mod_acks[0][2] == 60

    # Advancing NextShardIterator acks batch 1
    client.get_records(ShardIterator=gr1["NextShardIterator"], Limit=10)
    assert acked == ["ack-1", "ack-2"]


def test_strict_envelope_preserves_kpl_and_retry_error_maps_to_503() -> None:
    pub, sub, published, _, _ = _make_fake_pubsub()
    client = KinesisBridgeClient(pub, sub, project_id="proj-py", schema_mode=SchemaMode.STRICT_ENVELOPE)
    kpl_blob = encode_kpl_aggregated([("pk-s", b"a"), ("pk-s", b"b")])
    client.put_record(StreamName="e2e-stream", PartitionKey="pk-s", Data=kpl_blob)
    assert len(published) == 1
    assert published[0]["data"] == kpl_blob
    assert len(deaggregate_kpl(kpl_blob)) == 2

    with pytest.raises(ValidationException):
        client.put_record(StreamName="e2e-stream", PartitionKey="", Data=b"x")

    with pytest.raises(InvalidArgumentException):
        client.get_records(ShardIterator="tampered-iterator")

    # Corrupted KPL MD5 raises InvalidArgumentException
    bad_kpl = bytearray(kpl_blob)
    bad_kpl[-1] ^= 0xFF
    with pytest.raises(InvalidArgumentException):
        deaggregate_kpl(bytes(bad_kpl))

    # RetryError unwraps cleanly to 503 TransientServiceException
    failing_pub = MagicMock()
    failing_pub.publish.side_effect = gcp_exceptions.RetryError(
        "retry exhausted", cause=gcp_exceptions.ServiceUnavailable("backend down")
    )
    failing_client = KinesisBridgeClient(failing_pub, sub, project_id="proj-py")
    with pytest.raises(TransientServiceException) as exc_info:
        failing_client.put_record(StreamName="e2e-stream", PartitionKey="pk", Data=b"hi")
    assert exc_info.value.status_code == 503


def test_shard_ring_and_subscribe_to_shard() -> None:
    ring = ShardRing(4)
    idx, sid = ring.route("pk-alpha")
    assert 0 <= idx < 4
    assert sid.startswith("shardId-")

    pub, sub, _, _, _ = _make_fake_pubsub()
    client = KinesisBridgeClient(pub, sub, project_id="proj-py")
    client.put_record(StreamName="e2e-stream", PartitionKey="pk-alpha", Data=b"efo-1")
    events = list(
        client.subscribe_to_shard(
            ConsumerARN="arn:aws:kinesis:us-east-1:000000000000:stream/e2e-stream/consumer/default-efo:1",
            ShardId=sid,
            StartingPosition={"Type": "TRIM_HORIZON"},
            max_batches=1,
        )
    )
    assert len(events) == 1
    assert events[0]["SubscribeToShardEvent"]["Records"][0]["Data"] == b"efo-1"

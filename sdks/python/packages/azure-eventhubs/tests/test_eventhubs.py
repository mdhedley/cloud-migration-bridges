"""Stage 2 Azure Event Hubs Python SDK tests (including real pubsub_v1.PublisherClient & gRPC)."""

from __future__ import annotations

from concurrent import futures
import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import grpc
import pytest
from google.api_core import exceptions as gcp_exceptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.publisher.exceptions import PublishToPausedOrderingKeyException
from google.pubsub_v1.types import PublishRequest, PublishResponse

from gcp_migration_bridges.core import ATTR_CE_ACTOR_SUBJECT
from gcp_migration_bridges.azure.eventhubs import (
    EntityAlreadyExistsError,
    EventData,
    EventHubConsumerClient,
    EventHubProducerClient,
    EventPosition,
    EventProcessorClient,
    InvalidArgumentError,
    MessageSizeExceededError,
    ServiceCommunicationError,
    map_pubsub_error,
)


def _make_fake_pubsub():
    published: list[dict] = []
    acked: list[str] = []
    seeks: list[dict] = []

    class FakeFuture:
        def __init__(self, mid: str) -> None:
            self._mid = mid

        def result(self, timeout=None):
            return self._mid

    class FakePublisher:
        def publish(self, topic: str, data: bytes, **kwargs):
            published.append({"topic": topic, "data": data, "kwargs": dict(kwargs)})
            return FakeFuture(f"ps-eh-{len(published)}")

        def create_topic(self, request=None, metadata=None):
            return SimpleNamespace(name=request["name"])

        def stop(self):
            pass

    class FakeSubscriber:
        def create_subscription(self, request=None, metadata=None):
            return SimpleNamespace(name=request["name"])

        def seek(self, request=None, metadata=None):
            seeks.append(dict(request or {}))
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
                            publish_time=datetime.datetime.now(datetime.timezone.utc),
                        ),
                    )
                )
            return SimpleNamespace(received_messages=msgs)

        def acknowledge(self, request=None, metadata=None):
            acked.extend(request["ack_ids"])

        def close(self):
            pass

    return FakePublisher(), FakeSubscriber(), published, acked, seeks


def test_real_pubsub_publisher_idempotent_close_and_zero_warnings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PUBSUB_EMULATOR_HOST", raising=False)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "/nonexistent")
    real_pub = pubsub_v1.PublisherClient(
        credentials=AnonymousCredentials(),
        publisher_options=pubsub_v1.types.PublisherOptions(enable_message_ordering=True),
    )
    real_sub = MagicMock(spec=pubsub_v1.SubscriberClient)
    producer = EventHubProducerClient(
        project_id="proj-real",
        eventhub_name="telemetry",
        publisher_client=real_pub,
        subscriber_client=real_sub,
    )
    try:
        assert producer.native is real_pub
        assert producer.get_partition_ids() == ["0", "1", "2", "3"]
        assert producer._subscription_path("$Default", "0") == "projects/proj-real/subscriptions/eh-telemetry-cg-default-p0"
        assert producer._subscription_path("$Custom", "2") == "projects/proj-real/subscriptions/eh-telemetry-cg-custom-p2"
        default_prod = EventHubProducerClient(
            project_id="proj-default",
            eventhub_name="telemetry",
            subscriber_client=real_sub,
        )
        try:
            assert default_prod.native.publisher_options.enable_message_ordering is True
            assert default_prod.native.transport._host == "127.0.0.1:1"
        finally:
            default_prod.close()
            default_prod.close()

        scoped = producer.for_audit_actor("eh-actor@corp.com")
        scoped.close()
        producer.close()
        producer.close()
    finally:
        real_pub.stop()
        real_pub.transport.close()


def test_real_pubsub_gapic_publish_and_request_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[tuple[str, list[tuple[str, bytes, dict[str, str]]], dict[str, str]]] = []

    def handle_publish(request: PublishRequest, context: grpc.ServicerContext) -> PublishResponse:
        meta = {k.lower(): str(v) for k, v in context.invocation_metadata()}
        msgs = [(m.ordering_key, bytes(m.data), dict(m.attributes)) for m in request.messages]
        captured.append((request.topic, msgs, meta))
        return PublishResponse(message_ids=[f"msg-{i}" for i in range(len(msgs))])

    class _Handler(grpc.GenericRpcHandler):
        def service(self, details):
            if details.method == "/google.pubsub.v1.Publisher/Publish":
                return grpc.unary_unary_rpc_method_handler(
                    handle_publish,
                    request_deserializer=PublishRequest.deserialize,
                    response_serializer=PublishResponse.serialize,
                )
            return None

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    server.add_generic_rpc_handlers((_Handler(),))
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", f"127.0.0.1:{port}")

    producer = EventHubProducerClient(project_id="proj-emu", eventhub_name="e2e-eh")
    try:
        with producer.with_audit_actor("alice@corp.com"):
            batch = producer.create_batch(partition_key="sensor-1")
            batch.add(EventData('{"temp": 72.4}', properties={"facility": "austin-01"}))
            ids = producer.send_batch(batch)
            assert len(ids) == 1
    finally:
        producer.close()
        server.stop(grace=1)

    assert len(captured) == 1
    topic, msgs, meta = captured[0]
    assert topic == "projects/proj-emu/topics/eh-e2e-eh"
    assert msgs[0][0] == "sensor-1"
    assert msgs[0][2]["_eh_part"] in {"0", "1", "2", "3"}
    assert msgs[0][2][ATTR_CE_ACTOR_SUBJECT] == "alice@corp.com"
    assert "alice@corp.com" in meta.get("x-goog-request-reason", "")


def test_producer_consumer_processor_seek_and_exceptions() -> None:
    pub, sub, published, acked, seeks = _make_fake_pubsub()
    producer = EventHubProducerClient(
        project_id="proj-eh",
        eventhub_name="e2e-eh",
        publisher_client=pub,
        subscriber_client=sub,
    )
    consumer = EventHubConsumerClient(
        project_id="proj-eh",
        consumer_group="$Default",
        eventhub_name="e2e-eh",
        publisher_client=pub,
        subscriber_client=sub,
    )
    processor = EventProcessorClient(
        project_id="proj-eh",
        consumer_group="analytics",
        eventhub_name="e2e-eh",
        publisher_client=pub,
        subscriber_client=sub,
    )

    consumer.ensure_topology()
    batch = producer.create_batch(partition_id="0", partition_key="pk-1")
    batch.add(EventData(b"ev-1", properties={"env": "prod"}))
    batch.add(EventData(b"ev-2"))
    producer.send_batch(batch)
    assert len(published) == 2

    seen: list[bytes] = []

    def on_batch(ctx, events):
        for ev in events:
            seen.append(ev.body)
            ctx.update_checkpoint(ev)

    received = consumer.receive_batch(
        on_batch,
        partition_id="0",
        starting_position=EventPosition.earliest(),
        max_batch_size=10,
    )
    assert len(received) == 2
    assert seen == [b"ev-1", b"ev-2"]
    assert acked == ["ack-1", "ack-2"]
    assert len(seeks) == 1

    # Processor processes partition 0 and checkpoints
    proc_seen: list[bytes] = []
    count = processor.process_once(
        lambda ctx, evs: [proc_seen.append(e.body) or ctx.update_checkpoint(e) for e in evs],
        partition_ids=["0"],
    )
    assert count == 2
    assert proc_seen == [b"ev-1", b"ev-2"]

    # Size & partition validation
    oversize_batch = producer.create_batch()
    with pytest.raises(MessageSizeExceededError):
        oversize_batch.add(EventData(b"x" * (1_048_576 + 10)))
    with pytest.raises(InvalidArgumentError):
        producer.create_batch(partition_id="99")

    # Paused ordering key & RetryError -> 503, AlreadyExists preserved
    mapped_paused = map_pubsub_error(PublishToPausedOrderingKeyException("pk-1"))
    assert isinstance(mapped_paused, ServiceCommunicationError)
    assert mapped_paused.status_code == 503

    mapped_retry = map_pubsub_error(
        gcp_exceptions.RetryError("retry failed", cause=gcp_exceptions.ServiceUnavailable("down"))
    )
    assert isinstance(mapped_retry, ServiceCommunicationError)
    assert mapped_retry.status_code == 503

    mapped_exists = map_pubsub_error(gcp_exceptions.AlreadyExists("already exists"))
    assert isinstance(mapped_exists, EntityAlreadyExistsError)
    assert mapped_exists.status_code == 409

    # DeadlineExceeded on pull returns empty slice instead of failing
    dead_sub = MagicMock()
    dead_sub.pull.side_effect = gcp_exceptions.DeadlineExceeded("poll timeout")
    empty_consumer = EventHubConsumerClient(
        project_id="proj-eh",
        consumer_group="$Default",
        eventhub_name="e2e-eh",
        publisher_client=pub,
        subscriber_client=dead_sub,
    )
    assert empty_consumer.receive_batch(partition_id="0") == []

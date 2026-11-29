from __future__ import annotations

import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from google.api_core import exceptions as api_exceptions
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1
from google.pubsub_v1.types import PublishResponse

from gcp_migration_bridges.core import ATTR_CE_ACTOR_SUBJECT, AuditActor, AuthMode, SchemaMode
from gcp_migration_bridges.azure.eventgrid import (
    CloudEvent,
    EventGridEvent,
    EventGridPublisherClient,
    EventGridReceiverClient,
    EventGridSenderClient,
    MAX_EVENT_BYTES,
    PayloadTooLargeError,
    ResourceNotFoundError,
    TransientServiceError,
    ValidationError,
    map_gcp_error,
)


class _FakeEventarcPublisher:
    def __init__(self) -> None:
        self.calls: list[tuple[object, list[tuple[str, str]]]] = []
        self.next_err: BaseException | None = None

    def publish_events(self, *, request: object, metadata: list[tuple[str, str]] = (), **kwargs: object) -> object:
        if self.next_err is not None:
            raise self.next_err
        self.calls.append((request, list(metadata)))
        return SimpleNamespace()

    def publish(self, *, request: object, metadata: list[tuple[str, str]] = (), **kwargs: object) -> object:
        if self.next_err is not None:
            raise self.next_err
        self.calls.append((request, list(metadata)))
        return SimpleNamespace()


class _FakeFuture:
    def __init__(self, msg_id: str) -> None:
        self._id = msg_id

    def result(self, timeout: float | None = None) -> str:
        return self._id


class _FakePubSubPublisher:
    def __init__(self) -> None:
        self.published: list[tuple[str, bytes, dict[str, str]]] = []

    def publish(self, topic: str, data: bytes, **kwargs: object) -> _FakeFuture:
        attrs = {k: str(v) for k, v in kwargs.items() if k != "metadata"}
        self.published.append((topic, data, attrs))
        return _FakeFuture(f"ps-{len(self.published)}")


class _FakePubSubSubscriber:
    def __init__(self, publisher: _FakePubSubPublisher) -> None:
        self.publisher = publisher
        self.acked: list[str] = []
        self.mod_acks: list[tuple[str, int]] = []
        self.closed = False

    def close(self) -> None:
        self.closed = True

    def pull(self, *, request: dict[str, object], metadata: object = None, **kwargs: object) -> object:
        items = []
        for idx, (_t, data, attrs) in enumerate(self.publisher.published[: int(request["max_messages"])]):
            items.append(
                SimpleNamespace(
                    ack_id=f"ack-{idx + 1}",
                    delivery_attempt=1,
                    message=SimpleNamespace(message_id=f"m-{idx + 1}", data=data, attributes=attrs),
                )
            )
        return SimpleNamespace(received_messages=items)

    def acknowledge(self, *, request: dict[str, object], metadata: object = None) -> None:
        self.acked.extend(list(request["ack_ids"]))  # type: ignore[arg-type]

    def modify_ack_deadline(self, *, request: dict[str, object], metadata: object = None) -> None:
        for aid in request["ack_ids"]:  # type: ignore[attr-defined]
            self.mod_acks.append((str(aid), int(request["ack_deadline_seconds"])))  # type: ignore[arg-type]


def test_publisher_native_actor_schemas_and_limits() -> None:
    fake_ea = _FakeEventarcPublisher()
    base = EventGridPublisherClient(
        project_id="proj-py",
        location="us-central1",
        topic_name="orders-topic",
        eventarc_client=fake_ea,  # type: ignore[arg-type]
    )
    assert base.native is fake_ea

    scoped = base.for_audit_actor("alice@contoso.com", oidc_token="secret-py-jwt", auth_mode=AuthMode.FEDERATED_PRINCIPAL)
    assert scoped is not base

    scoped.send([
        EventGridEvent(
            id="eg-py-1",
            subject="/orders/1",
            event_type="Acme.OrderCreated",
            data={"amount": 99},
            data_version="1.0",
            topic="/domains/orders-domain/topics/tenant-alpha",
        )
    ])
    assert len(fake_ea.calls) == 1
    req, meta = fake_ea.calls[0]
    payload = json.loads(req.json_message)  # type: ignore[attr-defined]
    assert payload["specversion"] == "1.0"
    assert payload["egdomaintopic"] == "tenant-alpha"
    assert payload["actorsubject"] == "alice@contoso.com"
    assert any(k == "x-goog-request-reason" and "alice@contoso.com" in v for k, v in meta)

    with base.with_audit_actor("ctx@contoso.com"):
        base.send(CloudEvent(id="ce-py-1", source="/acme", type="com.acme.ce", data={"ok": True}))
    ce_payload = json.loads(fake_ea.calls[1][0].json_message)  # type: ignore[attr-defined]
    assert ce_payload["actorsubject"] == "ctx@contoso.com"

    # 1 MiB payload enforcement
    with pytest.raises(PayloadTooLargeError):
        base.send(CloudEvent(id="big", source="/acme", type="com.acme.big", data={"b": "X" * (MAX_EVENT_BYTES + 100)}))

    with pytest.raises(ValidationError):
        base.send([])

    # gRPC error mapping
    fake_ea.next_err = api_exceptions.NotFound("missing bus")
    with pytest.raises(ResourceNotFoundError):
        base.send(CloudEvent(id="c1", source="/s", type="t"))
    fake_ea.next_err = api_exceptions.ServiceUnavailable("down")
    with pytest.raises(TransientServiceError):
        base.send(CloudEvent(id="c2", source="/s", type="t"))


def test_strict_envelope_and_namespace_pull_lifecycle() -> None:
    fake_pub = _FakePubSubPublisher()
    fake_sub = _FakePubSubSubscriber(fake_pub)

    sender = EventGridSenderClient(
        project_id="proj-py",
        topic_name="orders-ns",
        schema_mode=SchemaMode.STRICT_ENVELOPE,
        publisher_client=fake_pub,  # type: ignore[arg-type]
    ).for_audit_actor("ns-worker@contoso.com")
    ids = sender.send([
        CloudEvent(id="ns-1", source="/ns", type="com.acme.ns", subject="/orders/us/1", data={"amount": 250}),
        CloudEvent(id="ns-2", source="/ns", type="com.acme.ns", subject="/orders/us/2", data={"amount": 300}),
    ])
    assert len(ids) == 2
    assert fake_pub.published[0][2][ATTR_CE_ACTOR_SUBJECT] == "ns-worker@contoso.com"

    receiver = EventGridReceiverClient(
        project_id="proj-py",
        topic_name="orders-ns",
        subscription_name="orders-pull-sub",
        subscriber_client=fake_sub,  # type: ignore[arg-type]
        publisher_client=fake_pub,  # type: ignore[arg-type]
    )
    assert receiver.native is fake_sub

    batch = receiver.receive(max_events=2, max_wait_time=5)
    assert len(batch.value) == 2
    tok1 = batch.value[0].broker_properties.lock_token
    tok2 = batch.value[1].broker_properties.lock_token
    assert tok1.startswith("EgV1.")
    assert batch.value[0].event.id == "ns-1"

    ren = receiver.renew_locks([tok1])
    assert ren.succeeded_lock_tokens == [tok1]

    rel = receiver.release([tok1], release_delay_in_seconds=10)
    assert rel.succeeded_lock_tokens == [tok1]
    assert ("ack-1", 10) in fake_sub.mod_acks

    rej = receiver.reject([tok2, "EgV1.bogus"])
    assert rej.succeeded_lock_tokens == [tok2]
    assert len(rej.failed_lock_tokens) == 1
    assert rej.failed_lock_tokens[0].error.code == "TokenLost"
    assert fake_pub.published[-1][2]["_eg_rejected"] == "true"

    with pytest.raises(ValidationError):
        receiver.release([tok2], release_delay_in_seconds=99)

    receiver.close()
    assert fake_sub.closed


def test_real_pubsub_publisher_client_send_and_reject_regression() -> None:
    pub = pubsub_v1.PublisherClient(credentials=AnonymousCredentials())
    published_msgs: list[Any] = []

    def _fake_gapic_publish(request: Any = None, **kwargs: Any) -> PublishResponse:
        msgs = request.messages if request is not None else kwargs["messages"]
        published_msgs.append(list(msgs))
        return PublishResponse(message_ids=[f"real-eg-{len(published_msgs)}"])

    pub._gapic_publish = MagicMock(side_effect=_fake_gapic_publish)  # type: ignore[method-assign]
    actor = AuditActor(actor="alice@contoso.com", oidc_token="secret-jwt", reason="real-eg")

    try:
        sender = EventGridSenderClient(
            project_id="proj-real",
            topic_name="orders-ns",
            publisher_client=pub,
            bound_audit_actor=actor,
        )
        ids = sender.send(
            CloudEvent(
                id="real-ns-1",
                source="/ns",
                type="com.acme.ns",
                data={"x": 1},
                extensions={"egdomaintopic": "tenant-alpha"},
            )
        )
        assert ids == ["real-eg-1"]
        assert len(published_msgs) == 1
        assert published_msgs[0][0].attributes["egdomaintopic"] == "tenant-alpha"
        assert published_msgs[0][0].attributes[ATTR_CE_ACTOR_SUBJECT] == "alice@contoso.com"
        sender.close()
    finally:
        pub.stop()

    # Also test default PublisherClient creation on EventGridSenderClient and EventGridReceiverClient (omitted publisher_client)
    default_sender = EventGridSenderClient(project_id="proj-real", topic_name="orders-ns")
    default_sender.native._gapic_publish = MagicMock(side_effect=_fake_gapic_publish)  # type: ignore[method-assign]
    try:
        def_ids = default_sender.send(CloudEvent(id="real-ns-2", source="/ns", type="com.acme.ns"))
        assert def_ids == ["real-eg-2"]
    finally:
        default_sender.close()

    fake_pub_backing = _FakePubSubPublisher()
    fake_pub_backing.publish("t", b'{"specversion":"1.0","id":"r1","source":"/s","type":"t"}')
    fake_sub = _FakePubSubSubscriber(fake_pub_backing)
    receiver = EventGridReceiverClient(
        project_id="proj-real",
        topic_name="orders-ns",
        subscription_name="orders-pull-sub",
        subscriber_client=fake_sub,  # type: ignore[arg-type]
        bound_audit_actor=actor,
    )
    assert receiver._publisher is not None
    receiver._publisher._gapic_publish = MagicMock(side_effect=_fake_gapic_publish)  # type: ignore[method-assign]
    try:
        batch = receiver.receive(max_events=1)
        tok = batch.value[0].broker_properties.lock_token
        rej = receiver.reject([tok])
        assert rej.succeeded_lock_tokens == [tok]
        assert published_msgs[-1][0].attributes["_eg_rejected"] == "true"
        assert published_msgs[-1][0].attributes[ATTR_CE_ACTOR_SUBJECT] == "alice@contoso.com"
    finally:
        receiver.close()


def test_transient_acknowledge_error_retains_lock_token_for_retry() -> None:
    fake_pub = _FakePubSubPublisher()
    fake_pub.publish("t", b'{"specversion":"1.0","id":"r-retry","source":"/s","type":"t"}')
    fake_sub = _FakePubSubSubscriber(fake_pub)

    fail_once = {"flag": True}
    orig_ack = fake_sub.acknowledge

    def _flaky_ack(*, request: dict[str, object], metadata: object = None) -> None:
        if fail_once["flag"]:
            fail_once["flag"] = False
            raise api_exceptions.ServiceUnavailable("transient")
        orig_ack(request=request, metadata=metadata)

    fake_sub.acknowledge = _flaky_ack  # type: ignore[method-assign]

    receiver = EventGridReceiverClient(
        project_id="proj-py",
        topic_name="orders-ns",
        subscription_name="orders-pull-sub",
        subscriber_client=fake_sub,  # type: ignore[arg-type]
        publisher_client=fake_pub,  # type: ignore[arg-type]
    )
    batch = receiver.receive(max_events=1)
    tok = batch.value[0].broker_properties.lock_token

    res1 = receiver.acknowledge([tok])
    assert res1.succeeded_lock_tokens == []
    assert len(res1.failed_lock_tokens) == 1
    assert res1.failed_lock_tokens[0].error.code == "ServiceUnavailable"

    # Token MUST still be retained for retry!
    res2 = receiver.acknowledge([tok])
    assert res2.succeeded_lock_tokens == [tok]
    assert res2.failed_lock_tokens == []


def test_double_close_idempotent_with_real_clients() -> None:
    pub = EventGridPublisherClient(project_id="proj-real", topic_name="orders-topic")
    pub.for_audit_actor("a@b").close()
    pub.close()
    pub.close()

    default_sender = EventGridSenderClient(project_id="proj-real", topic_name="orders-ns")
    default_sender.for_audit_actor("a@b").close()
    default_sender.close()
    default_sender.close()

    fake_pub = _FakePubSubPublisher()
    fake_sub = _FakePubSubSubscriber(fake_pub)
    receiver = EventGridReceiverClient(
        project_id="proj-real",
        topic_name="orders-ns",
        subscription_name="orders-pull-sub",
        subscriber_client=fake_sub,  # type: ignore[arg-type]
    )
    receiver.for_audit_actor("a@b").close()
    assert not fake_sub.closed
    receiver.close()
    assert fake_sub.closed
    receiver.close()


def test_retry_error_mapping_and_ack_retry_retention() -> None:
    mapped_503 = map_gcp_error(api_exceptions.RetryError("timeout", api_exceptions.ServiceUnavailable("503")))
    assert isinstance(mapped_503, TransientServiceError)
    assert mapped_503.code == "ServiceUnavailable"
    assert mapped_503.status_code == 503

    mapped_none = map_gcp_error(api_exceptions.RetryError("timeout", None))
    assert isinstance(mapped_none, TransientServiceError)
    assert mapped_none.code == "ServiceUnavailable"
    assert mapped_none.status_code == 503

    mapped_404 = map_gcp_error(api_exceptions.RetryError("timeout", api_exceptions.NotFound("missing")))
    assert isinstance(mapped_404, ResourceNotFoundError)
    assert mapped_404.status_code == 404

    fake_pub = _FakePubSubPublisher()
    fake_pub.publish("t", b'{"specversion":"1.0","id":"r-retry-err","source":"/s","type":"t"}')
    fake_sub = _FakePubSubSubscriber(fake_pub)

    fail_once = {"flag": True}
    orig_ack = fake_sub.acknowledge

    def _retry_err_ack(*, request: dict[str, object], metadata: object = None) -> None:
        if fail_once["flag"]:
            fail_once["flag"] = False
            raise api_exceptions.RetryError("timeout", api_exceptions.ServiceUnavailable("503"))
        orig_ack(request=request, metadata=metadata)

    fake_sub.acknowledge = _retry_err_ack  # type: ignore[method-assign]

    receiver = EventGridReceiverClient(
        project_id="proj-py",
        topic_name="orders-ns",
        subscription_name="orders-pull-sub",
        subscriber_client=fake_sub,  # type: ignore[arg-type]
        publisher_client=fake_pub,  # type: ignore[arg-type]
    )
    try:
        batch = receiver.receive(max_events=1)
        tok = batch.value[0].broker_properties.lock_token

        res1 = receiver.acknowledge([tok])
        assert res1.succeeded_lock_tokens == []
        assert len(res1.failed_lock_tokens) == 1
        assert res1.failed_lock_tokens[0].error.code == "ServiceUnavailable"

        res2 = receiver.acknowledge([tok])
        assert res2.succeeded_lock_tokens == [tok]
        assert res2.failed_lock_tokens == []
    finally:
        receiver.close()

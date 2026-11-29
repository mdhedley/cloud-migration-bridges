"""Stage 2 Azure Event Hubs clients backed by Cloud Pub/Sub with 4-layer audit attribution."""

from __future__ import annotations

import datetime
import json
import os
import threading
import time
import uuid
import zlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import grpc
from gcp_migration_bridges.core import (
    METADATA_REQUEST_REASON,
    AuditActor,
    BridgeClient,
    SchemaMode,
    inject_pubsub_audit_attributes,
    parse_schema_mode,
    schema_mode_from_env,
)
from google.api_core import exceptions as gcp_exceptions
from google.auth.exceptions import DefaultCredentialsError
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.publisher.exceptions import PublishToPausedOrderingKeyException
from google.protobuf.timestamp_pb2 import Timestamp
from google.pubsub_v1.services.publisher.transports import PublisherGrpcTransport
from google.pubsub_v1.services.subscriber.transports import SubscriberGrpcTransport

from .exceptions import (
    InvalidArgumentError,
    MessageSizeExceededError,
    is_already_exists_error as _is_already_exists_error,
    map_pubsub_error,
)

MAX_EVENT_SIZE_BYTES = 1_048_576
DEFAULT_PARTITION_COUNT = 4
EPOCH_OFFSET_MS = 1_577_836_800_000  # 2020-01-01T00:00:00Z


def _make_publisher_client() -> pubsub_v1.PublisherClient:
    opts = pubsub_v1.types.PublisherOptions(enable_message_ordering=True)
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.PublisherClient(publisher_options=opts)
    try:
        return pubsub_v1.PublisherClient(publisher_options=opts)
    except (DefaultCredentialsError, Exception):
        transport = PublisherGrpcTransport(
            host="127.0.0.1:1",
            channel=grpc.insecure_channel("127.0.0.1:1"),
        )
        return pubsub_v1.PublisherClient(transport=transport, publisher_options=opts)


def _make_subscriber_client() -> pubsub_v1.SubscriberClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.SubscriberClient()
    try:
        return pubsub_v1.SubscriberClient()
    except (DefaultCredentialsError, Exception):
        transport = SubscriberGrpcTransport(
            host="127.0.0.1:1",
            channel=grpc.insecure_channel("127.0.0.1:1"),
        )
        return pubsub_v1.SubscriberClient(transport=transport)


def _sanitize_id(name: str) -> str:
    out = []
    for ch in name.strip().lower():
        if ch.isalnum() or ch in ("-", "_", "."):
            out.append(ch)
        else:
            out.append("-")
    res = "".join(out).strip("-")
    return res or "default"


def _sanitize_cg(consumer_group: str) -> str:
    trimmed = consumer_group.strip()
    if trimmed.lower() == "$default":
        return "default"
    return _sanitize_id(trimmed.lstrip("$"))


def _hash_partition_key(partition_key: str, partition_count: int) -> int:
    if partition_count <= 1:
        return 0
    return zlib.crc32(partition_key.encode("utf-8")) % partition_count


def _format_offset(seq_num: int) -> str:
    return "-1" if seq_num < 0 else f"{seq_num:019d}"


def _extract_ms_from_seq(seq_num: int) -> int:
    if seq_num <= 0:
        return EPOCH_OFFSET_MS
    return (seq_num >> 19) + EPOCH_OFFSET_MS


def _is_deadline_exceeded(exc: BaseException) -> bool:
    if isinstance(exc, gcp_exceptions.DeadlineExceeded):
        return True
    if isinstance(exc, gcp_exceptions.RetryError):
        return isinstance(getattr(exc, "cause", None), gcp_exceptions.DeadlineExceeded)
    return False


@dataclass
class EventData:
    body: bytes | bytearray | memoryview | str
    content_type: str | None = None
    message_id: str | None = None
    correlation_id: str | None = None
    properties: dict[str, Any] = field(default_factory=dict)
    partition_key: str | None = None

    def body_bytes(self) -> bytes:
        if isinstance(self.body, (bytes, bytearray, memoryview)):
            return bytes(self.body)
        if isinstance(self.body, str):
            return self.body.encode("utf-8")
        raise InvalidArgumentError("EventData body must be bytes or str.")

    def body_as_str(self, encoding: str = "utf-8") -> str:
        return self.body_bytes().decode(encoding)

    def body_as_json(self) -> Any:
        return json.loads(self.body_as_str())


@dataclass
class ReceivedEventData:
    body: bytes
    offset: str
    sequence_number: int
    enqueued_time: datetime.datetime
    partition_id: str
    partition_key: str | None = None
    content_type: str | None = None
    message_id: str | None = None
    correlation_id: str | None = None
    properties: dict[str, Any] = field(default_factory=dict)
    system_properties: dict[str, Any] = field(default_factory=dict)
    _ack_id: str = ""
    _subscription_path: str = ""

    def body_as_str(self, encoding: str = "utf-8") -> str:
        return self.body.decode(encoding)

    def body_as_json(self) -> Any:
        return json.loads(self.body_as_str())


@dataclass(frozen=True)
class EventPosition:
    kind: str
    value: Any = None
    inclusive: bool = False

    @classmethod
    def earliest(cls) -> EventPosition:
        return cls(kind="earliest")

    @classmethod
    def latest(cls) -> EventPosition:
        return cls(kind="latest")

    @classmethod
    def from_offset(cls, offset: str, *, inclusive: bool = False) -> EventPosition:
        if offset == "-1":
            return cls.earliest()
        if offset == "@latest":
            return cls.latest()
        return cls(kind="offset", value=int(offset), inclusive=inclusive)

    @classmethod
    def from_sequence_number(cls, sequence_number: int, *, inclusive: bool = False) -> EventPosition:
        if sequence_number < 0:
            return cls.earliest()
        return cls(kind="sequence_number", value=int(sequence_number), inclusive=inclusive)

    @classmethod
    def from_enqueued_time(
        cls,
        enqueued_time: datetime.datetime | int | float,
        *,
        inclusive: bool = False,
    ) -> EventPosition:
        if isinstance(enqueued_time, datetime.datetime):
            ms = int(enqueued_time.timestamp() * 1000)
        elif isinstance(enqueued_time, (int, float)):
            ms = int(enqueued_time * 1000) if enqueued_time < 1e12 else int(enqueued_time)
        else:
            raise InvalidArgumentError("enqueued_time must be datetime or numeric timestamp.")
        return cls(kind="enqueued_time", value=ms, inclusive=inclusive)

    def matches(self, ev: ReceivedEventData) -> bool:
        if self.kind in ("earliest", "latest"):
            return True
        if self.kind in ("offset", "sequence_number"):
            target = int(self.value)
            return ev.sequence_number >= target if self.inclusive else ev.sequence_number > target
        if self.kind == "enqueued_time":
            ev_ms = int(ev.enqueued_time.timestamp() * 1000)
            target = int(self.value)
            return ev_ms >= target if self.inclusive else ev_ms > target
        return True


class EventDataBatch:
    """Fixed-size EventData batch mirroring azure.eventhub.EventDataBatch."""

    def __init__(
        self,
        *,
        max_size_in_bytes: int = MAX_EVENT_SIZE_BYTES,
        partition_key: str | None = None,
        partition_id: str | None = None,
    ) -> None:
        if max_size_in_bytes <= 0 or max_size_in_bytes > 10 * 1024 * 1024:
            raise InvalidArgumentError("max_size_in_bytes out of bounds.")
        self._max_size = max_size_in_bytes
        self._partition_key = partition_key
        self._partition_id = partition_id
        self._events: list[EventData] = []
        self._size = 0

    @property
    def max_size_in_bytes(self) -> int:
        return self._max_size

    @property
    def size_in_bytes(self) -> int:
        return self._size

    @property
    def partition_key(self) -> str | None:
        return self._partition_key

    @property
    def partition_id(self) -> str | None:
        return self._partition_id

    @property
    def events(self) -> list[EventData]:
        return list(self._events)

    def __len__(self) -> int:
        return len(self._events)

    def add(self, event_data: EventData) -> None:
        raw = event_data.body_bytes()
        if self._size + len(raw) > self._max_size:
            raise MessageSizeExceededError(
                f"Adding event ({len(raw)} bytes) would exceed batch max {self._max_size} bytes."
            )
        if self._partition_key and not event_data.partition_key:
            event_data = EventData(
                body=raw,
                content_type=event_data.content_type,
                message_id=event_data.message_id,
                correlation_id=event_data.correlation_id,
                properties=dict(event_data.properties),
                partition_key=self._partition_key,
            )
        self._events.append(event_data)
        self._size += len(raw)


class PartitionContext:
    """Checkpoint handle passed to EventHubConsumerClient / EventProcessorClient callbacks."""

    def __init__(
        self,
        *,
        fully_qualified_namespace: str,
        eventhub_name: str,
        consumer_group: str,
        partition_id: str,
        ack_fn: Callable[[Sequence[ReceivedEventData]], None],
    ) -> None:
        self.fully_qualified_namespace = fully_qualified_namespace
        self.eventhub_name = eventhub_name
        self.consumer_group = consumer_group
        self.partition_id = partition_id
        self._ack_fn = ack_fn

    def update_checkpoint(self, event: ReceivedEventData | None = None) -> None:
        if event is not None:
            self._ack_fn([event])


class _BaseEventHubClient(BridgeClient[pubsub_v1.PublisherClient]):
    def __init__(
        self,
        *,
        project_id: str,
        eventhub_name: str,
        partition_count: int = DEFAULT_PARTITION_COUNT,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        _seq_state: dict[str, int] | None = None,
        _lock: threading.Lock | None = None,
        _owns_publisher: bool | None = None,
        _owns_subscriber: bool | None = None,
        _is_clone: bool = False,
    ) -> None:
        if not eventhub_name or not eventhub_name.strip():
            raise InvalidArgumentError("eventhub_name is required.")
        if partition_count <= 0 or partition_count > 1024:
            raise InvalidArgumentError("partition_count must be between 1 and 1024.")
        native = publisher_client if publisher_client is not None else _make_publisher_client()
        sub = subscriber_client if subscriber_client is not None else _make_subscriber_client()
        if schema_mode is None:
            resolved_mode = schema_mode_from_env()
        elif isinstance(schema_mode, str):
            resolved_mode = parse_schema_mode(schema_mode)
        else:
            resolved_mode = schema_mode
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._subscriber = sub
        self._project_id = project_id
        self._eventhub_name = eventhub_name.strip("/")
        self._partition_count = partition_count
        self._seq_state = _seq_state if _seq_state is not None else {"last_ms": 0, "low19": 0, "rr": 0}
        self._lock = _lock if _lock is not None else threading.Lock()
        self._owns_publisher = (publisher_client is None) if _owns_publisher is None else _owns_publisher
        self._owns_subscriber = (subscriber_client is None) if _owns_subscriber is None else _owns_subscriber
        self._is_clone = _is_clone
        self._closed = False

    @property
    def project_id(self) -> str:
        return self._project_id

    @property
    def eventhub_name(self) -> str:
        return self._eventhub_name

    @property
    def subscriber(self) -> pubsub_v1.SubscriberClient:
        return self._subscriber

    def close(self) -> None:
        if self._is_clone or self._closed:
            return
        self._closed = True
        if self._owns_publisher:
            has_sequencers = bool(getattr(self._native, "_sequencers", None))
            if hasattr(self._native, "stop"):
                try:
                    self._native.stop()
                except RuntimeError:
                    pass
            if not has_sequencers:
                transport = getattr(self._native, "transport", None)
                if transport is not None and hasattr(transport, "close"):
                    transport.close()
        if self._owns_subscriber and hasattr(self._subscriber, "close"):
            self._subscriber.close()

    def _topic_path(self) -> str:
        return f"projects/{self._project_id}/topics/eh-{_sanitize_id(self._eventhub_name)}"

    def _subscription_path(self, consumer_group: str, partition_id: str) -> str:
        self._validate_partition_id(partition_id)
        return (
            f"projects/{self._project_id}/subscriptions/"
            f"eh-{_sanitize_id(self._eventhub_name)}-cg-{_sanitize_cg(consumer_group)}-p{partition_id.strip()}"
        )

    def _validate_partition_id(self, partition_id: str) -> int:
        s = partition_id.strip()
        if not s.isdigit() or int(s) < 0 or int(s) >= self._partition_count:
            raise InvalidArgumentError(
                f"Invalid partition_id {partition_id!r} for partition_count={self._partition_count}."
            )
        return int(s)

    def _audit_metadata(self, op: str) -> list[tuple[str, str]]:
        headers = self.build_audit_headers(src_op=f"eventhubs.{op}")
        if headers.request_reason:
            return [(METADATA_REQUEST_REASON, headers.request_reason)]
        return []

    def _stamp_actor_attributes(self, attrs: dict[str, str], op: str) -> dict[str, str]:
        actor = self.effective_audit_actor()
        subject = actor.actor if actor and actor.actor else ""
        stamped = inject_pubsub_audit_attributes(attrs, subject)
        if not subject:
            headers = self.build_audit_headers(src_op=f"eventhubs.{op}")
            if headers.pubsub_attributes:
                stamped.update(headers.pubsub_attributes)
        return stamped

    def _next_seq(self) -> tuple[int, str, datetime.datetime]:
        with self._lock:
            now_ms = max(int(time.time() * 1000), EPOCH_OFFSET_MS)
            last_ms = self._seq_state["last_ms"]
            if now_ms < last_ms:
                now_ms = last_ms
            if now_ms == last_ms:
                self._seq_state["low19"] += 1
                if self._seq_state["low19"] >= (1 << 19):
                    now_ms += 1
                    self._seq_state["low19"] = 0
            else:
                self._seq_state["low19"] = 0
            self._seq_state["last_ms"] = now_ms
            seq = ((now_ms - EPOCH_OFFSET_MS) << 19) | self._seq_state["low19"]
        enq = datetime.datetime.fromtimestamp(now_ms / 1000.0, tz=datetime.timezone.utc)
        return seq, _format_offset(seq), enq

    def _next_rr_partition(self) -> str:
        with self._lock:
            idx = self._seq_state["rr"] % self._partition_count
            self._seq_state["rr"] += 1
            return str(idx)

    def get_eventhub_properties(self) -> dict[str, Any]:
        return {
            "eventhub_name": self._eventhub_name,
            "created_at": datetime.datetime.now(datetime.timezone.utc),
            "partition_ids": [str(i) for i in range(self._partition_count)],
        }

    def get_partition_ids(self) -> list[str]:
        return [str(i) for i in range(self._partition_count)]

    def get_partition_properties(self, partition_id: str) -> dict[str, Any]:
        self._validate_partition_id(partition_id)
        return {
            "eventhub_name": self._eventhub_name,
            "id": partition_id.strip(),
            "beginning_sequence_number": -1,
            "last_enqueued_sequence_number": -1,
            "last_enqueued_offset": "-1",
            "last_enqueued_time_utc": datetime.datetime.now(datetime.timezone.utc),
            "is_empty": True,
        }


class EventHubProducerClient(_BaseEventHubClient):
    """Drop-in Stage 2 EventHubProducerClient backed by Cloud Pub/Sub."""

    def _clone_with_actor(self, actor: AuditActor) -> EventHubProducerClient:
        return EventHubProducerClient(
            project_id=self._project_id,
            eventhub_name=self._eventhub_name,
            partition_count=self._partition_count,
            publisher_client=self._native,
            subscriber_client=self._subscriber,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            _seq_state=self._seq_state,
            _lock=self._lock,
            _owns_publisher=False,
            _owns_subscriber=False,
            _is_clone=True,
        )

    def create_batch(
        self,
        *,
        partition_id: str | None = None,
        partition_key: str | None = None,
        max_size_in_bytes: int | None = None,
    ) -> EventDataBatch:
        if partition_id is not None:
            self._validate_partition_id(partition_id)
        return EventDataBatch(
            max_size_in_bytes=max_size_in_bytes or MAX_EVENT_SIZE_BYTES,
            partition_key=partition_key,
            partition_id=partition_id,
        )

    def _resume_publish_quiet(self, topic: str, ordering_key: str) -> None:
        if ordering_key and hasattr(self._native, "resume_publish"):
            try:
                self._native.resume_publish(topic, ordering_key)
            except Exception:
                pass

    def _publish_messages(
        self,
        topic: str,
        messages: list[tuple[bytes, str, dict[str, str]]],
        op: str,
    ) -> list[str]:
        meta = self._audit_metadata(op)
        if isinstance(self._native, pubsub_v1.PublisherClient) and callable(
            getattr(type(self._native), "_gapic_publish", None)
        ):
            try:
                resp = self._native._gapic_publish(
                    request={
                        "topic": topic,
                        "messages": [
                            {"data": data, "ordering_key": pk, "attributes": attrs}
                            for data, pk, attrs in messages
                        ],
                    },
                    metadata=meta,
                )
                return list(getattr(resp, "message_ids", []))
            except Exception as exc:
                raise map_pubsub_error(exc) from exc

        msg_ids: list[str] = []
        for data, pk, attrs in messages:
            try:
                fut = self._native.publish(topic, data, ordering_key=pk, **attrs)
                msg_ids.append(str(fut.result()))
            except PublishToPausedOrderingKeyException as exc:
                if pk and hasattr(self._native, "resume_publish"):
                    self._resume_publish_quiet(topic, pk)
                    try:
                        fut = self._native.publish(topic, data, ordering_key=pk, **attrs)
                        msg_ids.append(str(fut.result()))
                        continue
                    except Exception as retry_exc:
                        self._resume_publish_quiet(topic, pk)
                        raise map_pubsub_error(retry_exc) from retry_exc
                raise map_pubsub_error(exc) from exc
            except Exception as exc:
                if pk:
                    self._resume_publish_quiet(topic, pk)
                raise map_pubsub_error(exc) from exc
        return msg_ids

    def send_batch(
        self,
        event_data_batch: EventDataBatch | Sequence[EventData],
        *,
        partition_key: str | None = None,
        partition_id: str | None = None,
    ) -> list[str]:
        if isinstance(event_data_batch, EventDataBatch):
            events = event_data_batch.events
            effective_pk = partition_key or event_data_batch.partition_key
            effective_pid = partition_id if partition_id is not None else event_data_batch.partition_id
        else:
            events = list(event_data_batch)
            effective_pk = partition_key
            effective_pid = partition_id

        if effective_pid is not None:
            self._validate_partition_id(effective_pid)
        if not events:
            return []

        total = sum(len(ev.body_bytes()) for ev in events)
        if total > MAX_EVENT_SIZE_BYTES:
            raise MessageSizeExceededError(f"Batch size {total} exceeds {MAX_EVENT_SIZE_BYTES} bytes.")

        topic = self._topic_path()
        rr_part: str | None = None
        prepared: list[tuple[bytes, str, dict[str, str]]] = []
        for ev in events:
            raw = ev.body_bytes()
            pk = ev.partition_key or effective_pk or ""
            if effective_pid is not None:
                pid = effective_pid.strip()
                ord_key = pk
            elif pk:
                pid = str(_hash_partition_key(pk, self._partition_count))
                ord_key = pk
            else:
                if rr_part is None:
                    rr_part = self._next_rr_partition()
                pid = rr_part
                ord_key = ""

            seq, offset, _ = self._next_seq()
            mid = ev.message_id or str(uuid.uuid4())
            attrs: dict[str, str] = {
                "_eh_part": pid,
                "_eh_seq": str(seq),
                "_eh_offset": offset,
                "ce-id": mid,
            }
            if pk:
                attrs["_eh_pk"] = pk
            if ev.content_type:
                attrs["content-type"] = ev.content_type
            if ev.correlation_id:
                attrs["correlation-id"] = ev.correlation_id
            for k, v in ev.properties.items():
                attrs[str(k)] = str(v)

            stamped = self._stamp_actor_attributes(attrs, "SendBatch")
            prepared.append((raw, ord_key, stamped))

        return self._publish_messages(topic, prepared, "SendBatch")

    def send_event(
        self,
        event_data: EventData,
        *,
        partition_key: str | None = None,
        partition_id: str | None = None,
    ) -> list[str]:
        return self.send_batch([event_data], partition_key=partition_key, partition_id=partition_id)


class EventHubConsumerClient(_BaseEventHubClient):
    """Drop-in Stage 2 EventHubConsumerClient backed by Cloud Pub/Sub."""

    def __init__(
        self,
        *,
        project_id: str,
        consumer_group: str,
        eventhub_name: str,
        partition_count: int = DEFAULT_PARTITION_COUNT,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        _seq_state: dict[str, int] | None = None,
        _lock: threading.Lock | None = None,
        _owns_publisher: bool | None = None,
        _owns_subscriber: bool | None = None,
        _is_clone: bool = False,
    ) -> None:
        super().__init__(
            project_id=project_id,
            eventhub_name=eventhub_name,
            partition_count=partition_count,
            publisher_client=publisher_client,
            subscriber_client=subscriber_client,
            schema_mode=schema_mode,
            bound_audit_actor=bound_audit_actor,
            _seq_state=_seq_state,
            _lock=_lock,
            _owns_publisher=_owns_publisher,
            _owns_subscriber=_owns_subscriber,
            _is_clone=_is_clone,
        )
        self._consumer_group = consumer_group.strip() if consumer_group.strip() else "$Default"

    @property
    def consumer_group(self) -> str:
        return self._consumer_group

    def _clone_with_actor(self, actor: AuditActor) -> EventHubConsumerClient:
        return EventHubConsumerClient(
            project_id=self._project_id,
            consumer_group=self._consumer_group,
            eventhub_name=self._eventhub_name,
            partition_count=self._partition_count,
            publisher_client=self._native,
            subscriber_client=self._subscriber,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            _seq_state=self._seq_state,
            _lock=self._lock,
            _owns_publisher=False,
            _owns_subscriber=False,
            _is_clone=True,
        )

    def ensure_topology(self) -> None:
        meta = self._audit_metadata("EnsureTopology")
        topic = self._topic_path()
        try:
            self._native.create_topic(request={"name": topic}, metadata=meta)
        except Exception as exc:
            if not _is_already_exists_error(exc):
                raise map_pubsub_error(exc) from exc
        for i in range(self._partition_count):
            pid = str(i)
            sub = self._subscription_path(self._consumer_group, pid)
            try:
                self._subscriber.create_subscription(
                    request={
                        "name": sub,
                        "topic": topic,
                        "enable_message_ordering": True,
                        "retain_acked_messages": True,
                        "filter": f'attributes._eh_part = "{pid}"',
                    },
                    metadata=meta,
                )
            except Exception as exc:
                if not _is_already_exists_error(exc):
                    raise map_pubsub_error(exc) from exc

    def _seek_for_position(self, sub_path: str, pos: EventPosition | None) -> None:
        if pos is None:
            return
        meta = self._audit_metadata("Seek")
        now_ms = int(time.time() * 1000)
        target_ms: int | None = None
        if pos.kind == "earliest":
            target_ms = now_ms - 7 * 24 * 3600 * 1000
        elif pos.kind == "latest":
            target_ms = now_ms
        elif pos.kind in ("offset", "sequence_number"):
            target_ms = max(0, _extract_ms_from_seq(int(pos.value)) - 1)
        elif pos.kind == "enqueued_time":
            target_ms = max(0, int(pos.value))

        if target_ms is not None and hasattr(self._subscriber, "seek"):
            ts = Timestamp()
            ts.FromMilliseconds(target_ms)
            try:
                self._subscriber.seek(
                    request={"subscription": sub_path, "time": ts},
                    metadata=meta,
                )
            except Exception as exc:
                raise map_pubsub_error(exc) from exc

    def _ack_events(self, sub_path: str, events: Sequence[ReceivedEventData]) -> None:
        ack_ids = [ev._ack_id for ev in events if ev._ack_id]
        if not ack_ids:
            return
        try:
            self._subscriber.acknowledge(
                request={"subscription": sub_path, "ack_ids": ack_ids},
                metadata=self._audit_metadata("UpdateCheckpoint"),
            )
        except Exception as exc:
            raise map_pubsub_error(exc) from exc

    def receive_batch(
        self,
        on_event_batch: Callable[[PartitionContext, list[ReceivedEventData]], None] | None = None,
        *,
        partition_id: str = "0",
        starting_position: EventPosition | None = None,
        max_batch_size: int = 32,
        max_wait_time: float | None = None,
    ) -> list[ReceivedEventData]:
        del max_wait_time
        if max_batch_size <= 0:
            raise InvalidArgumentError("max_batch_size must be > 0.")
        sub_path = self._subscription_path(self._consumer_group, partition_id)
        if starting_position is not None:
            self._seek_for_position(sub_path, starting_position)

        meta = self._audit_metadata("ReceiveBatch")
        try:
            resp = self._subscriber.pull(
                request={
                    "subscription": sub_path,
                    "max_messages": max_batch_size,
                    "return_immediately": True,
                },
                metadata=meta,
            )
        except Exception as exc:
            if _is_deadline_exceeded(exc):
                return []
            raise map_pubsub_error(exc) from exc

        events: list[ReceivedEventData] = []
        ack_ids: list[str] = []
        for rm in getattr(resp, "received_messages", []):
            msg = rm.message
            attrs = dict(getattr(msg, "attributes", {}))
            pub_time = datetime.datetime.now(datetime.timezone.utc)
            if getattr(msg, "publish_time", None):
                pub_time = msg.publish_time
                if isinstance(pub_time, Timestamp):
                    pub_time = pub_time.ToDatetime(tzinfo=datetime.timezone.utc)
                elif pub_time.tzinfo is None:
                    pub_time = pub_time.replace(tzinfo=datetime.timezone.utc)

            raw_seq = attrs.get("_eh_seq")
            seq_num = int(raw_seq) if raw_seq and raw_seq.lstrip("-").isdigit() else int(pub_time.timestamp() * 1000)
            offset = attrs.get("_eh_offset") or _format_offset(seq_num)
            user_props: dict[str, Any] = {}
            for k, v in attrs.items():
                if k.startswith("_eh_prop_"):
                    prop_key = k[len("_eh_prop_") :]
                    if prop_key:
                        user_props[prop_key] = v
                elif not k.startswith(("_eh_", "_bridge_", "_t.", "googclient_", "x-bridge-")) and k not in (
                    "ce-id",
                    "ce-actorsubject",
                    "content-type",
                    "correlation-id",
                ):
                    user_props[k] = v
            ev = ReceivedEventData(
                body=bytes(msg.data),
                offset=offset,
                sequence_number=seq_num,
                enqueued_time=pub_time,
                partition_id=attrs.get("_eh_part", partition_id),
                partition_key=attrs.get("_eh_pk") or (msg.ordering_key or None),
                content_type=attrs.get("content-type") or attrs.get("_eh_ct"),
                message_id=attrs.get("ce-id") or attrs.get("_eh_mid") or getattr(msg, "message_id", None),
                correlation_id=attrs.get("correlation-id") or attrs.get("_eh_cid"),
                properties=user_props,
                system_properties={
                    "x-opt-offset": offset,
                    "x-opt-sequence-number": seq_num,
                    "x-opt-enqueued-time": pub_time,
                },
                _ack_id=rm.ack_id,
                _subscription_path=sub_path,
            )
            ack_ids.append(rm.ack_id)
            if starting_position is None or starting_position.matches(ev):
                events.append(ev)

        if on_event_batch is not None:
            ctx = PartitionContext(
                fully_qualified_namespace=f"{self._project_id}.pubsub.googleapis.com",
                eventhub_name=self._eventhub_name,
                consumer_group=self._consumer_group,
                partition_id=partition_id,
                ack_fn=lambda evs: self._ack_events(sub_path, evs),
            )
            on_event_batch(ctx, events)
        elif ack_ids:
            try:
                self._subscriber.acknowledge(
                    request={"subscription": sub_path, "ack_ids": ack_ids},
                    metadata=meta,
                )
            except Exception as exc:
                raise map_pubsub_error(exc) from exc
        return events


class EventProcessorClient(EventHubConsumerClient):
    """Serverless Stage 2 EventProcessorClient backed by native Pub/Sub leases (no BlobCheckpointStore needed)."""

    def process_once(
        self,
        on_event_batch: Callable[[PartitionContext, list[ReceivedEventData]], None],
        *,
        partition_ids: Sequence[str] | None = None,
        starting_position: EventPosition | None = None,
        max_batch_size: int = 32,
    ) -> int:
        pids = list(partition_ids) if partition_ids is not None else self.get_partition_ids()
        total = 0
        for pid in pids:
            batch = self.receive_batch(
                on_event_batch,
                partition_id=pid,
                starting_position=starting_position,
                max_batch_size=max_batch_size,
            )
            total += len(batch)
        return total

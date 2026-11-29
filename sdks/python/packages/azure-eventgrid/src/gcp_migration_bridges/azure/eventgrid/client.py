"""Stage 2 EventGridPublisherClient, EventGridSenderClient, and EventGridReceiverClient."""

from __future__ import annotations

import base64
import datetime
import json
import os
import threading
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from gcp_migration_bridges.core import (
    METADATA_REQUEST_REASON,
    AuditActor,
    BridgeClient,
    SchemaMode,
    inject_pubsub_audit_attributes,
    parse_schema_mode,
    schema_mode_from_env,
)
from google.auth.credentials import AnonymousCredentials
from google.auth.exceptions import DefaultCredentialsError
from google.cloud import eventarc_publishing_v1, pubsub_v1

from .exceptions import (
    EventGridBridgeError,
    PayloadTooLargeError,
    ResourceNotFoundError,
    TokenLostError,
    ValidationError,
    map_gcp_error,
)

MAX_EVENT_BYTES = 1_048_576
MAX_LOCK_TOKENS_PER_OP = 100
MAX_PUBSUB_ACK_DEADLINE_SECONDS = 600
DEFAULT_LOCK_DURATION_SECONDS = 60
VALID_RELEASE_DELAYS = (0, 10, 60, 600, 3600)


def _make_eventarc_client() -> eventarc_publishing_v1.PublisherClient:
    if os.environ.get("EVENTARC_EMULATOR_HOST"):
        return eventarc_publishing_v1.PublisherClient(credentials=AnonymousCredentials())
    try:
        return eventarc_publishing_v1.PublisherClient()
    except DefaultCredentialsError:
        return eventarc_publishing_v1.PublisherClient(credentials=AnonymousCredentials())


def _make_pubsub_subscriber() -> pubsub_v1.SubscriberClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.SubscriberClient()
    try:
        return pubsub_v1.SubscriberClient()
    except DefaultCredentialsError:
        return pubsub_v1.SubscriberClient(credentials=AnonymousCredentials())


def _make_pubsub_publisher() -> pubsub_v1.PublisherClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.PublisherClient()
    try:
        return pubsub_v1.PublisherClient()
    except DefaultCredentialsError:
        return pubsub_v1.PublisherClient(credentials=AnonymousCredentials())


def _sanitize_id(name: str) -> str:
    return (
        name.strip()
        .lower()
        .replace(".", "-")
        .replace("_", "-")
        .replace("/", "-")
        .replace("$", "-")
        .replace(":", "-")
    )


def _extract_domain_topic(raw_topic: str) -> str:
    t = raw_topic.strip()
    if not t:
        return ""
    lower = t.lower()
    idx = lower.rfind("/topics/")
    if idx >= 0:
        rest = t[idx + len("/topics/") :].strip("/")
        if rest:
            return rest
    return t.strip("/")


def _iso_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass
class EventGridEvent:
    event_type: str
    subject: str
    data: Any
    data_version: str
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    event_time: str = field(default_factory=_iso_now)
    topic: str | None = None
    metadata_version: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "id": self.id,
            "subject": self.subject,
            "eventType": self.event_type,
            "eventTime": self.event_time,
            "data": self.data,
            "dataVersion": self.data_version,
        }
        if self.topic:
            out["topic"] = self.topic
        if self.metadata_version:
            out["metadataVersion"] = self.metadata_version
        return out


@dataclass
class CloudEvent:
    source: str
    type: str
    data: Any = None
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    specversion: str = "1.0"
    subject: str | None = None
    time: str = field(default_factory=_iso_now)
    datacontenttype: str = "application/json"
    dataschema: str | None = None
    extensions: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "specversion": self.specversion,
            "id": self.id,
            "source": self.source,
            "type": self.type,
            "time": self.time,
            "datacontenttype": self.datacontenttype,
        }
        if self.subject is not None:
            out["subject"] = self.subject
        if self.dataschema:
            out["dataschema"] = self.dataschema
        if self.data is not None:
            out["data"] = self.data
        for k, v in self.extensions.items():
            if k not in out:
                out[k] = v
        return out


@dataclass
class BrokerProperties:
    lock_token: str
    delivery_count: int = 1


@dataclass
class ReceiveDetail:
    broker_properties: BrokerProperties
    event: CloudEvent


@dataclass
class ReceiveResult:
    value: list[ReceiveDetail] = field(default_factory=list)


@dataclass
class LockTokenError:
    code: str
    message: str


@dataclass
class FailedLockToken:
    lock_token: str
    error: LockTokenError


@dataclass
class SettlementResult:
    succeeded_lock_tokens: list[str] = field(default_factory=list)
    failed_lock_tokens: list[FailedLockToken] = field(default_factory=list)


def _normalize_event_to_cloudevent(
    ev: EventGridEvent | CloudEvent | Mapping[str, Any],
    *,
    default_source: str,
    schema_mode: SchemaMode,
    actor: str | None,
) -> dict[str, Any]:
    if isinstance(ev, CloudEvent):
        if ev.specversion != "1.0" or not ev.id or not ev.source or not ev.type:
            raise ValidationError("CloudEvent requires specversion='1.0', id, source, and type.")
        ce = ev.to_dict()
        if actor and "actorsubject" not in ce:
            ce["actorsubject"] = actor
        return ce

    if isinstance(ev, EventGridEvent):
        if not ev.id or not ev.event_type or not ev.subject or not ev.data_version:
            raise ValidationError("EventGridEvent requires id, eventType, subject, and dataVersion.")
        domain_topic = _extract_domain_topic(ev.topic) if ev.topic else ""
        src = f"{default_source}/topics/{domain_topic}" if domain_topic else default_source
        payload = (
            {"schema": "gcp-bridge.eventgrid.v1", "format": "EventGridEvent", "raw": ev.to_dict()}
            if schema_mode == SchemaMode.STRICT_ENVELOPE
            else ev.data
        )
        ce = {
            "specversion": "1.0",
            "id": ev.id,
            "source": src,
            "type": ev.event_type,
            "subject": ev.subject,
            "time": ev.event_time,
            "datacontenttype": "application/json",
            "egdataversion": ev.data_version,
            "data": payload,
        }
        if domain_topic:
            ce["egdomaintopic"] = domain_topic
        if actor:
            ce["actorsubject"] = actor
        return ce

    if isinstance(ev, Mapping):
        if "specversion" in ev:
            spec = str(ev.get("specversion", ""))
            if spec != "1.0" or not ev.get("id") or not ev.get("source") or not ev.get("type"):
                raise ValidationError("CloudEvent requires specversion='1.0', id, source, and type.")
            ce = dict(ev)
            if actor and "actorsubject" not in ce:
                ce["actorsubject"] = actor
            return ce
        if not ev.get("id") or not ev.get("eventType") or not ev.get("subject") or not ev.get("dataVersion"):
            raise ValidationError("EventGridEvent requires id, eventType, subject, and dataVersion.")
        raw_topic = str(ev.get("topic") or "")
        domain_topic = _extract_domain_topic(raw_topic) if raw_topic else ""
        src = f"{default_source}/topics/{domain_topic}" if domain_topic else default_source
        payload = (
            {"schema": "gcp-bridge.eventgrid.v1", "format": "EventGridEvent", "raw": dict(ev)}
            if schema_mode == SchemaMode.STRICT_ENVELOPE
            else ev.get("data")
        )
        ce = {
            "specversion": "1.0",
            "id": str(ev["id"]),
            "source": src,
            "type": str(ev["eventType"]),
            "subject": str(ev["subject"]),
            "time": str(ev.get("eventTime") or _iso_now()),
            "datacontenttype": "application/json",
            "egdataversion": str(ev["dataVersion"]),
            "data": payload,
        }
        if domain_topic:
            ce["egdomaintopic"] = domain_topic
        if actor:
            ce["actorsubject"] = actor
        return ce

    raise ValidationError(f"Unsupported event object type: {type(ev).__name__}")


def _encode_eg_v1_token(sub_path: str, ack_id: str) -> str:
    raw = f"{sub_path}\x00{ack_id}\x00{uuid.uuid4()}".encode("utf-8")
    return "EgV1." + base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


class EventGridPublisherClient(BridgeClient[eventarc_publishing_v1.PublisherClient]):
    """Drop-in Stage 2 Azure EventGridPublisherClient backed by Eventarc Publishing v1."""

    def __init__(
        self,
        *,
        project_id: str = "gcp-migration-bridges",
        location: str = "us-central1",
        topic_name: str = "orders-topic",
        message_bus: str | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        eventarc_client: eventarc_publishing_v1.PublisherClient | None = None,
        max_event_bytes: int = MAX_EVENT_BYTES,
        _owns_eventarc: bool | None = None,
        _is_clone: bool = False,
    ) -> None:
        native = eventarc_client if eventarc_client is not None else _make_eventarc_client()
        resolved_mode = parse_schema_mode(schema_mode) if schema_mode is not None else schema_mode_from_env()
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._location = location
        self._topic_name = topic_name
        self._message_bus = message_bus or f"eg-{_sanitize_id(topic_name)}"
        self._max_event_bytes = max_event_bytes
        self._owns_eventarc = (eventarc_client is None) if _owns_eventarc is None else _owns_eventarc
        self._is_clone = _is_clone
        self._closed = False

    @property
    def project_id(self) -> str:
        return self._project_id

    @property
    def location(self) -> str:
        return self._location

    @property
    def topic_name(self) -> str:
        return self._topic_name

    @property
    def message_bus_path(self) -> str:
        return f"projects/{self._project_id}/locations/{self._location}/messageBuses/{self._message_bus}"

    def _clone_with_actor(self, actor: AuditActor) -> EventGridPublisherClient:
        return EventGridPublisherClient(
            project_id=self._project_id,
            location=self._location,
            topic_name=self._topic_name,
            message_bus=self._message_bus,
            schema_mode=self.schema_mode,
            bound_audit_actor=actor,
            eventarc_client=self.native,
            max_event_bytes=self._max_event_bytes,
            _owns_eventarc=False,
            _is_clone=True,
        )

    def close(self) -> None:
        if self._is_clone or not self._owns_eventarc or self._closed:
            return
        self._closed = True
        transport = getattr(self.native, "transport", None)
        if transport is not None and hasattr(transport, "close"):
            transport.close()

    def send(
        self,
        events: EventGridEvent | CloudEvent | Mapping[str, Any] | Sequence[EventGridEvent | CloudEvent | Mapping[str, Any]],
        *,
        timeout: float | None = None,
    ) -> None:
        batch = [events] if isinstance(events, (EventGridEvent, CloudEvent, Mapping)) else list(events)
        if not batch:
            raise ValidationError("Events batch must not be empty.")

        headers = self.build_audit_headers(src_op="eventgrid.Publish")
        actor_obj = self.effective_audit_actor()
        actor_label = actor_obj.actor if actor_obj and actor_obj.actor else None

        normalized = [
            _normalize_event_to_cloudevent(
                ev,
                default_source=f"/topics/{self._topic_name}",
                schema_mode=self.schema_mode,
                actor=actor_label,
            )
            for ev in batch
        ]
        encoded_batch = json.dumps(normalized, separators=(",", ":")).encode("utf-8")
        if len(encoded_batch) > self._max_event_bytes:
            raise PayloadTooLargeError(
                f"Event batch size {len(encoded_batch)} exceeds {self._max_event_bytes} bytes."
            )

        json_events = [json.dumps(ce, separators=(",", ":")) for ce in normalized]
        metadata = list(headers.to_grpc_metadata().items())

        try:
            kwargs: dict[str, Any] = {"metadata": metadata}
            if timeout is not None:
                kwargs["timeout"] = timeout
            for ce_json in json_events:
                req = eventarc_publishing_v1.PublishRequest(
                    message_bus=self.message_bus_path,
                    json_message=ce_json,
                )
                self.native.publish(request=req, **kwargs)
        except Exception as exc:
            raise map_gcp_error(exc) from exc


class EventGridSenderClient(BridgeClient[pubsub_v1.PublisherClient]):
    """Drop-in Stage 2 Azure EventGridSenderClient (Namespaces) backed by Cloud Pub/Sub."""

    def __init__(
        self,
        *,
        project_id: str = "gcp-migration-bridges",
        topic_name: str = "orders-ns",
        pubsub_topic: str | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        max_event_bytes: int = MAX_EVENT_BYTES,
        _owns_publisher: bool | None = None,
        _is_clone: bool = False,
    ) -> None:
        native = publisher_client if publisher_client is not None else _make_pubsub_publisher()
        resolved_mode = parse_schema_mode(schema_mode) if schema_mode is not None else schema_mode_from_env()
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._topic_name = topic_name
        self._pubsub_topic = pubsub_topic or f"eg-{_sanitize_id(topic_name)}"
        self._max_event_bytes = max_event_bytes
        self._owns_publisher = (publisher_client is None) if _owns_publisher is None else _owns_publisher
        self._is_clone = _is_clone
        self._closed = False

    @property
    def topic_path(self) -> str:
        return f"projects/{self._project_id}/topics/{self._pubsub_topic}"

    def _clone_with_actor(self, actor: AuditActor) -> EventGridSenderClient:
        return EventGridSenderClient(
            project_id=self._project_id,
            topic_name=self._topic_name,
            pubsub_topic=self._pubsub_topic,
            schema_mode=self.schema_mode,
            bound_audit_actor=actor,
            publisher_client=self.native,
            max_event_bytes=self._max_event_bytes,
            _owns_publisher=False,
            _is_clone=True,
        )

    def close(self) -> None:
        if self._is_clone or not self._owns_publisher or self._closed:
            return
        self._closed = True
        if hasattr(self.native, "stop"):
            self.native.stop()
        transport = getattr(self.native, "transport", None)
        if transport is not None and hasattr(transport, "close"):
            transport.close()

    def send(
        self,
        events: CloudEvent | Mapping[str, Any] | Sequence[CloudEvent | Mapping[str, Any]],
        *,
        timeout: float | None = None,
    ) -> list[str]:
        batch = [events] if isinstance(events, (CloudEvent, Mapping)) else list(events)
        if not batch:
            raise ValidationError("Events batch must not be empty.")
        headers = self.build_audit_headers(src_op="eventgrid.PublishNamespaceEvents")
        actor_obj = self.effective_audit_actor()
        actor_label = actor_obj.actor if actor_obj and actor_obj.actor else None

        normalized = [
            _normalize_event_to_cloudevent(
                ev,
                default_source=f"/topics/{self._topic_name}",
                schema_mode=self.schema_mode,
                actor=actor_label,
            )
            for ev in batch
        ]
        total = len(json.dumps(normalized, separators=(",", ":")).encode("utf-8"))
        if total > self._max_event_bytes:
            raise PayloadTooLargeError(f"Event batch size {total} exceeds {self._max_event_bytes} bytes.")

        msg_ids: list[str] = []
        for ce in normalized:
            attrs: dict[str, str] = {
                "ce-specversion": str(ce.get("specversion", "1.0")),
                "ce-id": str(ce["id"]),
                "ce-source": str(ce["source"]),
                "ce-type": str(ce["type"]),
            }
            if ce.get("subject"):
                attrs["ce-subject"] = str(ce["subject"])
            if ce.get("egdomaintopic"):
                attrs["egdomaintopic"] = str(ce["egdomaintopic"])
            if actor_label:
                attrs = inject_pubsub_audit_attributes(attrs, actor_label)
            elif headers.pubsub_attributes:
                attrs.update(headers.pubsub_attributes)
            data = json.dumps(ce, separators=(",", ":")).encode("utf-8")
            try:
                fut = self.native.publish(self.topic_path, data, **attrs)
                msg_ids.append(fut.result(timeout=timeout))
            except Exception as exc:
                raise map_gcp_error(exc) from exc
        return msg_ids


class EventGridReceiverClient(BridgeClient[pubsub_v1.SubscriberClient]):
    """Drop-in Stage 2 Azure EventGridReceiverClient (Namespaces Pull Delivery) backed by Cloud Pub/Sub."""

    def __init__(
        self,
        *,
        project_id: str = "gcp-migration-bridges",
        topic_name: str = "orders-ns",
        subscription_name: str = "orders-pull-sub",
        pubsub_subscription: str | None = None,
        dlq_topic: str | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        publisher_client: pubsub_v1.PublisherClient | None = None,
    ) -> None:
        native = subscriber_client if subscriber_client is not None else _make_pubsub_subscriber()
        resolved_mode = parse_schema_mode(schema_mode) if schema_mode is not None else schema_mode_from_env()
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._topic_name = topic_name
        self._subscription_name = subscription_name
        sub_short = pubsub_subscription or f"eg-{_sanitize_id(topic_name)}--{_sanitize_id(subscription_name)}"
        self._sub_short = sub_short
        self._dlq_topic = dlq_topic or f"{sub_short}-dlq"
        self._publisher = publisher_client if publisher_client is not None else _make_pubsub_publisher()
        self._owns_publisher = publisher_client is None
        self._is_clone = False
        self._closed = False
        self._lock = threading.Lock()
        self._locks: dict[str, tuple[str, dict[str, Any], dict[str, str]]] = {}

    @property
    def subscription_path(self) -> str:
        return f"projects/{self._project_id}/subscriptions/{self._sub_short}"

    @property
    def dlq_topic_path(self) -> str:
        return f"projects/{self._project_id}/topics/{self._dlq_topic}"

    def _clone_with_actor(self, actor: AuditActor) -> EventGridReceiverClient:
        clone = EventGridReceiverClient(
            project_id=self._project_id,
            topic_name=self._topic_name,
            subscription_name=self._subscription_name,
            pubsub_subscription=self._sub_short,
            dlq_topic=self._dlq_topic,
            schema_mode=self.schema_mode,
            bound_audit_actor=actor,
            subscriber_client=self.native,
            publisher_client=self._publisher,
        )
        clone._owns_publisher = False
        clone._is_clone = True
        clone._locks = self._locks
        clone._lock = self._lock
        return clone

    def close(self) -> None:
        if self._is_clone or self._closed:
            return
        self._closed = True
        self.native.close()
        if self._owns_publisher and self._publisher is not None:
            if hasattr(self._publisher, "stop"):
                self._publisher.stop()
            transport = getattr(self._publisher, "transport", None)
            if transport is not None and hasattr(transport, "close"):
                transport.close()

    def receive(self, *, max_events: int = 1, max_wait_time: float | None = None) -> ReceiveResult:
        if max_events < 1 or max_events > 100:
            raise ValidationError("max_events must be between 1 and 100.")
        headers = self.build_audit_headers(src_op="eventgrid.ReceiveCloudEvents")
        metadata = list(headers.to_grpc_metadata().items())
        try:
            kwargs: dict[str, Any] = {
                "request": {"subscription": self.subscription_path, "max_messages": max_events},
                "metadata": metadata,
            }
            if max_wait_time is not None and max_wait_time > 0:
                kwargs["timeout"] = max_wait_time
            resp = self.native.pull(**kwargs)
        except Exception as exc:
            raise map_gcp_error(exc) from exc

        details: list[ReceiveDetail] = []
        for rm in getattr(resp, "received_messages", []):
            msg = rm.message
            attrs = dict(msg.attributes)
            raw_str = msg.data.decode("utf-8", errors="replace") if msg.data else "{}"
            try:
                parsed = json.loads(raw_str)
            except Exception:
                parsed = {}
            if isinstance(parsed, dict) and parsed.get("specversion") == "1.0":
                ce = CloudEvent(
                    source=str(parsed.get("source") or attrs.get("ce-source") or "/pubsub"),
                    type=str(parsed.get("type") or attrs.get("ce-type") or "com.google.cloud.pubsub"),
                    id=str(parsed.get("id") or attrs.get("ce-id") or msg.message_id),
                    specversion="1.0",
                    subject=parsed.get("subject") or attrs.get("ce-subject"),
                    time=str(parsed.get("time") or attrs.get("ce-time") or _iso_now()),
                    datacontenttype=str(parsed.get("datacontenttype") or "application/json"),
                    data=parsed.get("data"),
                )
            else:
                ce = CloudEvent(
                    source=str(attrs.get("ce-source") or "/pubsub"),
                    type=str(attrs.get("ce-type") or "com.google.cloud.pubsub"),
                    id=str(attrs.get("ce-id") or msg.message_id),
                    subject=attrs.get("ce-subject"),
                    data=parsed if parsed else raw_str,
                )
            tok = _encode_eg_v1_token(self.subscription_path, rm.ack_id)
            attempt = max(1, int(getattr(rm, "delivery_attempt", 1) or 1))
            with self._lock:
                self._locks[tok] = (rm.ack_id, ce.to_dict(), attrs)
            details.append(
                ReceiveDetail(
                    broker_properties=BrokerProperties(lock_token=tok, delivery_count=attempt),
                    event=ce,
                )
            )
        return ReceiveResult(value=details)

    def acknowledge(self, lock_tokens: Sequence[str]) -> SettlementResult:
        return self._settle("AcknowledgeCloudEvents", lock_tokens, mode="ack")

    def release(self, lock_tokens: Sequence[str], *, release_delay_in_seconds: int = 0) -> SettlementResult:
        if release_delay_in_seconds not in VALID_RELEASE_DELAYS:
            raise ValidationError("release_delay_in_seconds must be one of 0, 10, 60, 600, 3600.")
        return self._settle("ReleaseCloudEvents", lock_tokens, mode="release", delay=release_delay_in_seconds)

    def reject(self, lock_tokens: Sequence[str]) -> SettlementResult:
        return self._settle("RejectCloudEvents", lock_tokens, mode="reject")

    def renew_locks(self, lock_tokens: Sequence[str]) -> SettlementResult:
        return self._settle("RenewCloudEventLocks", lock_tokens, mode="renew")

    def _settle(
        self,
        op: str,
        lock_tokens: Sequence[str],
        *,
        mode: str,
        delay: int = 0,
    ) -> SettlementResult:
        tokens = list(lock_tokens)
        if not tokens:
            raise ValidationError("lock_tokens must contain at least one token.")
        if len(tokens) > MAX_LOCK_TOKENS_PER_OP:
            raise ValidationError("At most 100 lock_tokens may be settled per call.")

        headers = self.build_audit_headers(src_op=f"eventgrid.{op}")
        metadata = list(headers.to_grpc_metadata().items())
        actor_obj = self.effective_audit_actor()
        actor_label = actor_obj.actor if actor_obj and actor_obj.actor else None
        succeeded: list[str] = []
        failed: list[FailedLockToken] = []

        for tok in tokens:
            with self._lock:
                entry = self._locks.get(tok)
            if entry is None:
                failed.append(
                    FailedLockToken(
                        lock_token=tok,
                        error=LockTokenError(code="TokenLost", message="Lock token has expired or is invalid."),
                    )
                )
                continue
            ack_id, ce_dict, attrs = entry
            try:
                if mode == "ack":
                    self.native.acknowledge(
                        request={"subscription": self.subscription_path, "ack_ids": [ack_id]},
                        metadata=metadata,
                    )
                elif mode == "release":
                    clamped = min(delay, MAX_PUBSUB_ACK_DEADLINE_SECONDS)
                    self.native.modify_ack_deadline(
                        request={
                            "subscription": self.subscription_path,
                            "ack_ids": [ack_id],
                            "ack_deadline_seconds": clamped,
                        },
                        metadata=metadata,
                    )
                elif mode == "renew":
                    self.native.modify_ack_deadline(
                        request={
                            "subscription": self.subscription_path,
                            "ack_ids": [ack_id],
                            "ack_deadline_seconds": DEFAULT_LOCK_DURATION_SECONDS,
                        },
                        metadata=metadata,
                    )
                elif mode == "reject":
                    if self._publisher is not None:
                        dlq_attrs = {**attrs, "_eg_rejected": "true"}
                        if actor_label:
                            dlq_attrs = inject_pubsub_audit_attributes(dlq_attrs, actor_label)
                        elif headers.pubsub_attributes:
                            dlq_attrs.update(headers.pubsub_attributes)
                        data = json.dumps(ce_dict, separators=(",", ":")).encode("utf-8")
                        self._publisher.publish(self.dlq_topic_path, data, **dlq_attrs).result()
                    self.native.acknowledge(
                        request={"subscription": self.subscription_path, "ack_ids": [ack_id]},
                        metadata=metadata,
                    )
                if mode != "renew":
                    with self._lock:
                        self._locks.pop(tok, None)
                succeeded.append(tok)
            except Exception as exc:
                mapped = map_gcp_error(exc)
                if isinstance(mapped, (ResourceNotFoundError, ValidationError, TokenLostError)):
                    with self._lock:
                        self._locks.pop(tok, None)
                failed.append(
                    FailedLockToken(
                        lock_token=tok,
                        error=LockTokenError(code=mapped.code, message=str(mapped)),
                    )
                )
        return SettlementResult(succeeded_lock_tokens=succeeded, failed_lock_tokens=failed)

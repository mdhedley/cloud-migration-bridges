"""Stage 2 ServiceBusClient & QueueClient backed by Cloud Pub/Sub with 4-layer audit attribution."""

from __future__ import annotations

import base64
import binascii
import json
import os
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from cloud_migration_bridges.core import (
    AuditActor,
    BridgeClient,
    METADATA_REQUEST_REASON,
    SchemaMode,
    inject_pubsub_audit_attributes,
    parse_schema_mode,
    schema_mode_from_env,
)
from google.auth.credentials import AnonymousCredentials
from google.auth.exceptions import DefaultCredentialsError
from google.cloud import pubsub_v1

from .exceptions import (
    InvalidArgumentError,
    MessageLockLostError,
    MessageSizeExceededError,
    PopReceiptMismatchError,
    is_already_exists_error as _is_already_exists_error,
    map_pubsub_error,
)
from .guid import uuid_to_dotnet_guid_bytes

MAX_SB_MESSAGE_BYTES = 1_048_576
MAX_QUEUE_MESSAGE_BYTES = 65_536
MAX_PUBSUB_ACK_DEADLINE_SECONDS = 600
MAX_PUBSUB_ATTR_VALUE_BYTES = 1024
DEFAULT_LOCK_DURATION_SECONDS = 60


def _encode_strict_envelope(msg: ServiceBusMessage, message_id: str) -> bytes:
    props: dict[str, Any] = {"MessageId": message_id}
    if msg.subject:
        props["Subject"] = msg.subject
        props["Label"] = msg.subject
    if msg.content_type:
        props["ContentType"] = msg.content_type
    if msg.correlation_id:
        props["CorrelationId"] = msg.correlation_id
    if msg.session_id:
        props["SessionId"] = msg.session_id
    if msg.partition_key:
        props["PartitionKey"] = msg.partition_key
    if msg.reply_to:
        props["ReplyTo"] = msg.reply_to
    if msg.to:
        props["To"] = msg.to
    envelope = {
        "body_b64": base64.b64encode(msg.body_bytes()).decode("ascii"),
        "properties": props,
        "app_props": dict(msg.application_properties),
    }
    return json.dumps(envelope, separators=(",", ":")).encode("utf-8")


def _decode_strict_envelope(raw_data: bytes) -> tuple[bytes, dict[str, Any], dict[str, Any]]:
    try:
        parsed = json.loads(raw_data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise InvalidArgumentError(f"Invalid STRICT_ENVELOPE payload: {exc}") from exc
    if not isinstance(parsed, dict):
        raise InvalidArgumentError("Invalid STRICT_ENVELOPE payload: expected JSON object")
    body_b64 = parsed.get("body_b64")
    if not isinstance(body_b64, str):
        raise InvalidArgumentError("Invalid STRICT_ENVELOPE payload: missing or non-string body_b64")
    try:
        body = base64.b64decode(body_b64, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise InvalidArgumentError(f"Invalid STRICT_ENVELOPE payload: invalid base64 body_b64: {exc}") from exc
    raw_props = parsed.get("properties")
    props: dict[str, Any] = raw_props if isinstance(raw_props, dict) else {}
    raw_app_props = parsed.get("app_props")
    app_props: dict[str, Any] = raw_app_props if isinstance(raw_app_props, dict) else {}
    return body, props, app_props


def _make_publisher_client() -> pubsub_v1.PublisherClient:
    opts = pubsub_v1.types.PublisherOptions(enable_message_ordering=True)
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.PublisherClient(publisher_options=opts)
    try:
        return pubsub_v1.PublisherClient(publisher_options=opts)
    except DefaultCredentialsError:
        return pubsub_v1.PublisherClient(credentials=AnonymousCredentials(), publisher_options=opts)


def _make_subscriber_client() -> pubsub_v1.SubscriberClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.SubscriberClient()
    try:
        return pubsub_v1.SubscriberClient()
    except DefaultCredentialsError:
        return pubsub_v1.SubscriberClient(credentials=AnonymousCredentials())


def _clamp_ack_deadline(seconds: int) -> int:
    if seconds < 10:
        return 10
    if seconds > MAX_PUBSUB_ACK_DEADLINE_SECONDS:
        return MAX_PUBSUB_ACK_DEADLINE_SECONDS
    return seconds


def _sanitize_id(name: str) -> str:
    return name.strip().lower().replace(".", "-").replace("/", "-").replace("$", "-")


def is_reserved_application_property(key: str) -> bool:
    """Return True if an ApplicationProperty key collides with bridge-internal Pub/Sub metadata."""
    return key.startswith(("_sb_", "_bridge_", "googclient_", "x-bridge-", "_t.", "_qs_")) or key in (
        "ce-actorsubject",
        "ce-id",
        "ce-subject",
        "content-type",
        "correlation-id",
    )


@dataclass
class ServiceBusMessage:
    body: bytes | str
    message_id: str | None = None
    subject: str | None = None
    content_type: str | None = None
    correlation_id: str | None = None
    session_id: str | None = None
    partition_key: str | None = None
    reply_to: str | None = None
    to: str | None = None
    application_properties: dict[str, Any] = field(default_factory=dict)

    def body_bytes(self) -> bytes:
        return self.body.encode("utf-8") if isinstance(self.body, str) else bytes(self.body)


@dataclass
class ServiceBusReceivedMessage:
    body: bytes
    message_id: str
    lock_token: str
    delivery_tag: bytes
    sequence_number: int
    delivery_count: int
    subject: str | None = None
    content_type: str | None = None
    correlation_id: str | None = None
    session_id: str | None = None
    application_properties: dict[str, Any] = field(default_factory=dict)
    _ack_id: str = ""
    _subscription_path: str = ""


@dataclass
class QueueMessage:
    id: str
    content: str
    pop_receipt: str
    dequeue_count: int = 1
    _ack_id: str = ""


class ServiceBusSender:
    def __init__(self, client: ServiceBusClient, entity_name: str) -> None:
        self._client = client
        self._entity_name = entity_name.strip("/")

    def __enter__(self) -> ServiceBusSender:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def send_messages(
        self,
        messages: ServiceBusMessage | Sequence[ServiceBusMessage],
        *,
        timeout: float | None = None,
    ) -> list[str]:
        batch = [messages] if isinstance(messages, ServiceBusMessage) else list(messages)
        for m in batch:
            for k in m.application_properties:
                key_str = str(k)
                if is_reserved_application_property(key_str):
                    raise InvalidArgumentError(
                        f"ApplicationProperty {key_str!r} is reserved for internal bridge metadata."
                    )
        total = sum(len(m.body_bytes()) for m in batch)
        if total > MAX_SB_MESSAGE_BYTES:
            raise MessageSizeExceededError(f"Batch payload {total} exceeds {MAX_SB_MESSAGE_BYTES} bytes.")
        topic_path = f"projects/{self._client.project_id}/topics/sb-{_sanitize_id(self._entity_name)}"
        msg_ids: list[str] = []
        for m in batch:
            raw = m.body_bytes()
            if len(raw) > MAX_SB_MESSAGE_BYTES:
                raise MessageSizeExceededError(f"Message payload {len(raw)} exceeds {MAX_SB_MESSAGE_BYTES} bytes.")
            mid = m.message_id or str(uuid.uuid4())
            attrs: dict[str, str] = {"ce-id": mid, "_sb_id": mid}
            if m.subject:
                attrs["ce-subject"] = m.subject
                attrs["_sb_subject"] = m.subject
            if m.content_type:
                attrs["content-type"] = m.content_type
            if m.correlation_id:
                attrs["correlation-id"] = m.correlation_id
            if m.session_id:
                attrs["_sb_session_id"] = m.session_id
            if m.reply_to:
                attrs["_sb_reply_to"] = m.reply_to
            if m.to:
                attrs["_sb_to"] = m.to
            strict_mode = self._client.schema_mode.is_strict_envelope
            for k, v in m.application_properties.items():
                key_str = str(k)
                val_str = str(v)
                if strict_mode and len(val_str.encode("utf-8")) > MAX_PUBSUB_ATTR_VALUE_BYTES:
                    continue
                attrs[key_str] = val_str
            payload = raw
            if strict_mode:
                payload = _encode_strict_envelope(m, mid)
                attrs["_bridge_envelope"] = "strict"
            stamped = self._client._stamp_actor_attributes(attrs, "SendMessage")
            ord_key = m.session_id or m.partition_key or ""
            try:
                fut = self._client.native.publish(topic_path, payload, ordering_key=ord_key, **stamped)
                msg_ids.append(str(fut.result(timeout=timeout)))
            except Exception as exc:
                mapped = map_pubsub_error(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
        return msg_ids


class ServiceBusReceiver:
    def __init__(
        self,
        client: ServiceBusClient,
        entity_name: str,
        subscription_name: str | None = None,
        *,
        lock_duration_seconds: int = DEFAULT_LOCK_DURATION_SECONDS,
        session_id: str | None = None,
    ) -> None:
        self._client = client
        self._entity_name = entity_name.strip("/")
        self._subscription_name = subscription_name.strip("/") if subscription_name else None
        self._lock_duration_seconds = lock_duration_seconds
        self._session_id = session_id

    def __enter__(self) -> ServiceBusReceiver:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def _sub_path(self, *, dlq: bool = False) -> str:
        base = f"sb-{_sanitize_id(self._entity_name)}"
        if self._subscription_name:
            name = f"{base}-sub-{_sanitize_id(self._subscription_name)}"
            if dlq:
                name += "-dlq-sub"
        else:
            name = f"{base}-dlq-sub" if dlq else f"{base}-sub"
        return f"projects/{self._client.project_id}/subscriptions/{name}"

    def _dlq_topic_path(self) -> str:
        base = f"sb-{_sanitize_id(self._entity_name)}"
        if self._subscription_name:
            return f"projects/{self._client.project_id}/topics/{base}-sub-{_sanitize_id(self._subscription_name)}-dlq"
        return f"projects/{self._client.project_id}/topics/{base}-dlq"

    def receive_messages(self, max_message_count: int = 1, *, max_wait_time: float | None = None) -> list[ServiceBusReceivedMessage]:
        del max_wait_time
        if max_message_count <= 0:
            raise InvalidArgumentError("max_message_count must be > 0")
        sub_path = self._sub_path()
        metadata = self._client._audit_metadata("ReceiveMessages")
        try:
            resp = self._client.subscriber.pull(
                request={"subscription": sub_path, "max_messages": max_message_count},
                metadata=metadata,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc

        clamped_deadline = _clamp_ack_deadline(self._lock_duration_seconds)
        out: list[ServiceBusReceivedMessage] = []
        for rm in resp.received_messages:
            msg = rm.message
            attrs = dict(msg.attributes)
            body = bytes(msg.data)
            env_props: dict[str, Any] = {}
            env_app_props: dict[str, Any] = {}
            if attrs.get("_bridge_envelope") == "strict":
                body, env_props, env_app_props = _decode_strict_envelope(body)
            resolved_session = (
                attrs.get("_sb_session_id")
                or (str(env_props["SessionId"]) if env_props.get("SessionId") else "")
                or msg.ordering_key
                or None
            )
            if self._session_id and (resolved_session or "") != self._session_id:
                try:
                    self._client.subscriber.modify_ack_deadline(
                        request={"subscription": sub_path, "ack_ids": [rm.ack_id], "ack_deadline_seconds": 0},
                        metadata=metadata,
                    )
                except Exception as exc:
                    mapped = map_pubsub_error(exc)
                    if mapped is exc:
                        raise
                    raise mapped from exc
                continue
            try:
                self._client.subscriber.modify_ack_deadline(
                    request={
                        "subscription": sub_path,
                        "ack_ids": [rm.ack_id],
                        "ack_deadline_seconds": clamped_deadline,
                    },
                    metadata=metadata,
                )
            except Exception as exc:
                mapped = map_pubsub_error(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
            lock_uuid = uuid.uuid4()
            lock_token = str(lock_uuid)
            delivery_tag = uuid_to_dotnet_guid_bytes(lock_uuid)
            self._client._register_lock(lock_token, sub_path, rm.ack_id)
            merged_app_props: dict[str, Any] = {}
            for k, v in env_app_props.items():
                key_str = str(k)
                if not is_reserved_application_property(key_str):
                    merged_app_props[key_str] = v
            for k, v in attrs.items():
                if not is_reserved_application_property(k) and k not in merged_app_props:
                    merged_app_props[k] = v
            env_seq = env_props.get("SequenceNumber")
            if isinstance(env_seq, int) and not isinstance(env_seq, bool) and env_seq > 0:
                seq_num = env_seq
            elif attrs.get("_sb_seq", "").isdigit():
                seq_num = int(attrs["_sb_seq"])
            else:
                seq_num = int(time.time() * 1_000_000)
            env_subject = env_props.get("Subject") or env_props.get("Label")
            out.append(
                ServiceBusReceivedMessage(
                    body=body,
                    message_id=str(env_props.get("MessageId") or attrs.get("_sb_id") or attrs.get("ce-id") or msg.message_id),
                    lock_token=lock_token,
                    delivery_tag=delivery_tag,
                    sequence_number=seq_num,
                    delivery_count=max(1, int(getattr(rm, "delivery_attempt", 1) or 1)),
                    subject=str(env_subject) if env_subject else (attrs.get("_sb_subject") or attrs.get("ce-subject")),
                    content_type=str(env_props["ContentType"]) if env_props.get("ContentType") else attrs.get("content-type"),
                    correlation_id=str(env_props["CorrelationId"]) if env_props.get("CorrelationId") else attrs.get("correlation-id"),
                    session_id=resolved_session,
                    application_properties=merged_app_props,
                    _ack_id=rm.ack_id,
                    _subscription_path=sub_path,
                )
            )
        return out

    def complete_message(self, message: ServiceBusReceivedMessage) -> None:
        info = self._client._consume_lock(message.lock_token)
        if info is None:
            raise MessageLockLostError()
        sub_path, ack_id = info
        metadata = self._client._audit_metadata("CompleteMessage")
        try:
            self._client.subscriber.acknowledge(
                request={"subscription": sub_path, "ack_ids": [ack_id]},
                metadata=metadata,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc

    def abandon_message(self, message: ServiceBusReceivedMessage) -> None:
        info = self._client._consume_lock(message.lock_token)
        if info is None:
            raise MessageLockLostError()
        sub_path, ack_id = info
        metadata = self._client._audit_metadata("AbandonMessage")
        try:
            self._client.subscriber.modify_ack_deadline(
                request={"subscription": sub_path, "ack_ids": [ack_id], "ack_deadline_seconds": 0},
                metadata=metadata,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc

    def dead_letter_message(
        self,
        message: ServiceBusReceivedMessage,
        *,
        reason: str | None = None,
        error_description: str | None = None,
    ) -> None:
        info = self._client._consume_lock(message.lock_token)
        if info is None:
            raise MessageLockLostError()
        sub_path, ack_id = info
        metadata = self._client._audit_metadata("DeadLetterMessage")
        attrs: dict[str, str] = {"_sb_id": message.message_id}
        if reason:
            attrs["DeadLetterReason"] = reason
        if error_description:
            attrs["DeadLetterErrorDescription"] = error_description
        stamped = self._client._stamp_actor_attributes(attrs, "DeadLetterMessage")
        try:
            self._client.native.publish(self._dlq_topic_path(), message.body, **stamped).result()
            self._client.subscriber.acknowledge(
                request={"subscription": sub_path, "ack_ids": [ack_id]},
                metadata=metadata,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc

    def renew_message_lock(self, message: ServiceBusReceivedMessage, *, lock_duration_seconds: int = DEFAULT_LOCK_DURATION_SECONDS) -> None:
        info = self._client._get_lock(message.lock_token)
        if info is None:
            raise MessageLockLostError()
        sub_path, ack_id = info
        metadata = self._client._audit_metadata("RenewMessageLock")
        try:
            self._client.subscriber.modify_ack_deadline(
                request={
                    "subscription": sub_path,
                    "ack_ids": [ack_id],
                    "ack_deadline_seconds": _clamp_ack_deadline(lock_duration_seconds),
                },
                metadata=metadata,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc


class ServiceBusClient(BridgeClient[pubsub_v1.PublisherClient]):
    """Drop-in Stage 2 Azure ServiceBusClient backed by Cloud Pub/Sub."""

    def __init__(
        self,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        *,
        project_id: str = "cloud-migration-bridges",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        _locks: dict[str, tuple[str, str]] | None = None,
    ) -> None:
        native = publisher_client or _make_publisher_client()
        sub = subscriber_client or _make_subscriber_client()
        if schema_mode is None:
            resolved_mode = schema_mode_from_env()
        elif isinstance(schema_mode, str):
            resolved_mode = parse_schema_mode(schema_mode)
        else:
            resolved_mode = schema_mode
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._subscriber = sub
        self._project_id = project_id
        self._locks: dict[str, tuple[str, str]] = _locks if _locks is not None else {}

    @property
    def project_id(self) -> str:
        return self._project_id

    @property
    def subscriber(self) -> pubsub_v1.SubscriberClient:
        return self._subscriber

    def _clone_with_actor(self, actor: AuditActor) -> ServiceBusClient:
        return type(self)(
            self._native,
            self._subscriber,
            project_id=self._project_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            _locks=self._locks,
        )

    def _register_lock(self, lock_token: str, sub_path: str, ack_id: str) -> None:
        self._locks[lock_token] = (sub_path, ack_id)

    def _get_lock(self, lock_token: str) -> tuple[str, str] | None:
        return self._locks.get(lock_token)

    def _consume_lock(self, lock_token: str) -> tuple[str, str] | None:
        return self._locks.pop(lock_token, None)

    def _audit_metadata(self, op: str) -> list[tuple[str, str]]:
        headers = self.build_audit_headers(src_op=f"servicebus.{op}")
        if headers.request_reason:
            return [(METADATA_REQUEST_REASON, headers.request_reason)]
        return []

    def _stamp_actor_attributes(self, attrs: dict[str, str], op: str) -> dict[str, str]:
        actor = self.effective_audit_actor()
        subject = actor.actor if actor and actor.actor else ""
        stamped = inject_pubsub_audit_attributes(attrs, subject)
        if not subject:
            headers = self.build_audit_headers(src_op=f"servicebus.{op}")
            if headers.pubsub_attributes:
                stamped.update(headers.pubsub_attributes)
        return stamped

    def ensure_queue(self, queue_name: str, *, requires_session: bool = False) -> str:
        short = f"sb-{_sanitize_id(queue_name)}"
        topic_path = f"projects/{self._project_id}/topics/{short}"
        sub_path = f"projects/{self._project_id}/subscriptions/{short}-sub"
        metadata = self._audit_metadata("CreateQueue")
        try:
            self._native.create_topic(request={"name": topic_path}, metadata=metadata)
        except Exception as exc:
            if not _is_already_exists_error(exc):
                mapped = map_pubsub_error(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
        try:
            self._subscriber.create_subscription(
                request={
                    "name": sub_path,
                    "topic": topic_path,
                    "enable_message_ordering": requires_session,
                },
                metadata=metadata,
            )
        except Exception as exc:
            if not _is_already_exists_error(exc):
                mapped = map_pubsub_error(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
        return topic_path

    def get_queue_sender(self, queue_name: str) -> ServiceBusSender:
        return ServiceBusSender(self, queue_name)

    def get_topic_sender(self, topic_name: str) -> ServiceBusSender:
        return ServiceBusSender(self, topic_name)

    def get_queue_receiver(
        self,
        queue_name: str,
        *,
        lock_duration_seconds: int = DEFAULT_LOCK_DURATION_SECONDS,
        session_id: str | None = None,
    ) -> ServiceBusReceiver:
        return ServiceBusReceiver(
            self,
            queue_name,
            lock_duration_seconds=lock_duration_seconds,
            session_id=session_id,
        )

    def get_subscription_receiver(
        self,
        topic_name: str,
        subscription_name: str,
        *,
        lock_duration_seconds: int = DEFAULT_LOCK_DURATION_SECONDS,
        session_id: str | None = None,
    ) -> ServiceBusReceiver:
        return ServiceBusReceiver(
            self,
            topic_name,
            subscription_name=subscription_name,
            lock_duration_seconds=lock_duration_seconds,
            session_id=session_id,
        )

    def close(self) -> None:
        return None


class QueueClient(BridgeClient[pubsub_v1.PublisherClient]):
    """Drop-in Stage 2 Azure Queue Storage QueueClient backed by Cloud Pub/Sub."""

    def __init__(
        self,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        *,
        project_id: str = "cloud-migration-bridges",
        account_name: str = "devstoreaccount1",
        queue_name: str = "workitems",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        _pop_receipts: dict[str, tuple[str, str]] | None = None,
    ) -> None:
        native = publisher_client or _make_publisher_client()
        sub = subscriber_client or _make_subscriber_client()
        if schema_mode is None:
            resolved_mode = schema_mode_from_env()
        elif isinstance(schema_mode, str):
            resolved_mode = parse_schema_mode(schema_mode)
        else:
            resolved_mode = schema_mode
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._subscriber = sub
        self._project_id = project_id
        self._account_name = account_name
        self._queue_name = queue_name
        self._pop_receipts: dict[str, tuple[str, str]] = _pop_receipts if _pop_receipts is not None else {}

    @property
    def project_id(self) -> str:
        return self._project_id

    @property
    def queue_name(self) -> str:
        return self._queue_name

    @property
    def subscriber(self) -> pubsub_v1.SubscriberClient:
        return self._subscriber

    def _clone_with_actor(self, actor: AuditActor) -> QueueClient:
        return type(self)(
            self._native,
            self._subscriber,
            project_id=self._project_id,
            account_name=self._account_name,
            queue_name=self._queue_name,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            _pop_receipts=self._pop_receipts,
        )

    def _topic_path(self) -> str:
        return f"projects/{self._project_id}/topics/azq-{_sanitize_id(self._account_name)}-{_sanitize_id(self._queue_name)}"

    def _sub_path(self) -> str:
        return f"projects/{self._project_id}/subscriptions/azq-{_sanitize_id(self._account_name)}-{_sanitize_id(self._queue_name)}-sub"

    def _audit_metadata(self, op: str) -> list[tuple[str, str]]:
        headers = self.build_audit_headers(src_op=f"storagequeue.{op}")
        if headers.request_reason:
            return [(METADATA_REQUEST_REASON, headers.request_reason)]
        return []

    def _stamp_actor_attributes(self, attrs: dict[str, str], op: str) -> dict[str, str]:
        actor = self.effective_audit_actor()
        subject = actor.actor if actor and actor.actor else ""
        stamped = inject_pubsub_audit_attributes(attrs, subject)
        if not subject:
            headers = self.build_audit_headers(src_op=f"storagequeue.{op}")
            if headers.pubsub_attributes:
                stamped.update(headers.pubsub_attributes)
        return stamped

    def create_queue(self) -> None:
        metadata = self._audit_metadata("CreateQueue")
        try:
            self._native.create_topic(request={"name": self._topic_path()}, metadata=metadata)
        except Exception as exc:
            if not _is_already_exists_error(exc):
                mapped = map_pubsub_error(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
        try:
            self._subscriber.create_subscription(
                request={"name": self._sub_path(), "topic": self._topic_path()},
                metadata=metadata,
            )
        except Exception as exc:
            if not _is_already_exists_error(exc):
                mapped = map_pubsub_error(exc)
                if mapped is exc:
                    raise
                raise mapped from exc

    def send_message(self, content: str) -> QueueMessage:
        raw = content.encode("utf-8")
        if len(raw) > MAX_QUEUE_MESSAGE_BYTES:
            raise MessageSizeExceededError(f"Queue message {len(raw)} exceeds {MAX_QUEUE_MESSAGE_BYTES} bytes.")
        stamped = self._stamp_actor_attributes({"_qs_queue": self._queue_name}, "SendMessage")
        try:
            msg_id = str(self._native.publish(self._topic_path(), raw, **stamped).result())
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc
        pop = f"pop-{uuid.uuid4().hex}"
        return QueueMessage(id=msg_id, content=content, pop_receipt=pop)

    def receive_messages(self, *, messages_per_page: int = 1, visibility_timeout: int = 30) -> list[QueueMessage]:
        if messages_per_page < 1 or messages_per_page > 32:
            raise InvalidArgumentError("messages_per_page must be between 1 and 32.")
        metadata = self._audit_metadata("ReceiveMessages")
        sub_path = self._sub_path()
        try:
            resp = self._subscriber.pull(
                request={"subscription": sub_path, "max_messages": messages_per_page},
                metadata=metadata,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc

        clamped = _clamp_ack_deadline(visibility_timeout)
        out: list[QueueMessage] = []
        for rm in resp.received_messages:
            try:
                self._subscriber.modify_ack_deadline(
                    request={"subscription": sub_path, "ack_ids": [rm.ack_id], "ack_deadline_seconds": clamped},
                    metadata=metadata,
                )
            except Exception as exc:
                mapped = map_pubsub_error(exc)
                if mapped is exc:
                    raise
                raise mapped from exc
            pop = f"pop-{uuid.uuid4().hex}"
            self._pop_receipts[f"{rm.message.message_id}:{pop}"] = (sub_path, rm.ack_id)
            out.append(
                QueueMessage(
                    id=rm.message.message_id,
                    content=rm.message.data.decode("utf-8", errors="replace"),
                    pop_receipt=pop,
                    dequeue_count=max(1, int(getattr(rm, "delivery_attempt", 1) or 1)),
                    _ack_id=rm.ack_id,
                )
            )
        return out

    def update_message(self, message_id: str, pop_receipt: str, *, visibility_timeout: int = 30) -> QueueMessage:
        info = self._pop_receipts.pop(f"{message_id}:{pop_receipt}", None)
        if info is None:
            raise PopReceiptMismatchError()
        sub_path, ack_id = info
        metadata = self._audit_metadata("UpdateMessage")
        try:
            self._subscriber.modify_ack_deadline(
                request={
                    "subscription": sub_path,
                    "ack_ids": [ack_id],
                    "ack_deadline_seconds": _clamp_ack_deadline(visibility_timeout),
                },
                metadata=metadata,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc
        new_pop = f"pop-{uuid.uuid4().hex}"
        self._pop_receipts[f"{message_id}:{new_pop}"] = (sub_path, ack_id)
        return QueueMessage(id=message_id, content="", pop_receipt=new_pop, _ack_id=ack_id)

    def delete_message(self, message_id: str, pop_receipt: str) -> None:
        info = self._pop_receipts.pop(f"{message_id}:{pop_receipt}", None)
        if info is None:
            raise PopReceiptMismatchError()
        sub_path, ack_id = info
        metadata = self._audit_metadata("DeleteMessage")
        try:
            self._subscriber.acknowledge(request={"subscription": sub_path, "ack_ids": [ack_id]}, metadata=metadata)
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is exc:
                raise
            raise mapped from exc

    def close(self) -> None:
        return None

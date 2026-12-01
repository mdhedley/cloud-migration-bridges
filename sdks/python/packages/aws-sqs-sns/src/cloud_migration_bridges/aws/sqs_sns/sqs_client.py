"""Stage 2 SQSBridgeClient backed by Cloud Pub/Sub with 4-layer audit attribution."""

from __future__ import annotations

import base64
import json
import os
import time
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from cloud_migration_bridges.core import (
    AuditActor,
    BridgeClient,
    METADATA_REQUEST_REASON,
    SchemaMode,
    extract_pubsub_actor_subject,
    inject_pubsub_audit_attributes,
    parse_schema_mode,
    schema_mode_from_env,
)
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1

from .exceptions import (
    BatchEntryIdsNotDistinctException,
    BatchRequestTooLongException,
    EmptyBatchRequestException,
    InvalidParameterValueException,
    PurgeQueueInProgressException,
    QueueDoesNotExistException,
    TooManyEntriesInBatchRequestException,
    is_already_exists_error as _is_already_exists_error,
    map_pubsub_error,
)
from .md5 import (
    is_internal_sqs_attribute,
    md5_of_message_attributes,
    md5_of_message_body,
)
from .receipt import ReceiptCodec, ReceiptPayload

MAX_MESSAGE_BYTES = 262_144
MAX_BATCH_ENTRIES = 10
MAX_VISIBILITY_TIMEOUT_SECONDS = 43_200
MAX_WAIT_TIME_SECONDS = 20
PURGE_COOLDOWN_SECONDS = 60.0
_DEFAULT_RECEIPT_SECRET = b"cloud-migration-bridges-stage2-sqs-receipt-secret"


def _make_publisher_client() -> pubsub_v1.PublisherClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.PublisherClient()
    try:
        return pubsub_v1.PublisherClient()
    except Exception:
        return pubsub_v1.PublisherClient(credentials=AnonymousCredentials())


def _make_subscriber_client() -> pubsub_v1.SubscriberClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.SubscriberClient()
    try:
        return pubsub_v1.SubscriberClient()
    except Exception:
        return pubsub_v1.SubscriberClient(credentials=AnonymousCredentials())


def _extract_queue_name(queue_url_or_name: str) -> str:
    trimmed = queue_url_or_name.strip().rstrip("/")
    if "/" in trimmed:
        return trimmed.rsplit("/", 1)[-1]
    return trimmed


def _encode_sqs_attributes_to_pubsub(
    attrs: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, str]:
    out: dict[str, str] = {}
    if not attrs:
        return out
    for name, val in attrs.items():
        if is_internal_sqs_attribute(name):
            continue
        dt = str(val.get("DataType", "String"))
        out[f"_t.{name}"] = dt
        if dt.startswith("Binary"):
            raw = val.get("BinaryValue", b"")
            raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
            out[name] = base64.b64encode(raw_bytes).decode("ascii")
        else:
            out[name] = str(val.get("StringValue", ""))
    return out


def _decode_pubsub_attributes_to_sqs(
    attrs: Mapping[str, str] | None,
    requested_names: Sequence[str] | None = None,
) -> dict[str, dict[str, Any]]:
    if not attrs:
        return {}
    decoded: dict[str, dict[str, Any]] = {}
    for k, v in attrs.items():
        if is_internal_sqs_attribute(k):
            continue
        dt = attrs.get(f"_t.{k}", "String")
        if dt.startswith("Binary"):
            try:
                raw = base64.b64decode(v)
            except Exception:
                raw = v.encode("utf-8")
            decoded[k] = {"DataType": dt, "BinaryValue": raw}
        else:
            decoded[k] = {"DataType": dt, "StringValue": v}

    if not requested_names:
        return decoded
    req = list(requested_names)
    if "All" in req or ".*" in req:
        return decoded
    out: dict[str, dict[str, Any]] = {}
    for k, v in decoded.items():
        for pattern in req:
            if pattern == k or (pattern.endswith(".*") and k.startswith(pattern[:-2])):
                out[k] = v
                break
    return out


def _attribute_byte_size(attrs: Mapping[str, Mapping[str, Any]] | None) -> int:
    if not attrs:
        return 0
    total = 0
    for k, v in attrs.items():
        total += len(k.encode("utf-8")) + len(str(v.get("DataType", "String")).encode("utf-8"))
        if str(v.get("DataType", "")).startswith("Binary"):
            raw = v.get("BinaryValue", b"")
            total += len(raw.encode("utf-8") if isinstance(raw, str) else bytes(raw))
        else:
            total += len(str(v.get("StringValue", "")).encode("utf-8"))
    return total


class SQSBridgeClient(BridgeClient[pubsub_v1.PublisherClient]):
    """Drop-in Stage 2 AWS SQS client backed by Cloud Pub/Sub."""

    def __init__(
        self,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        *,
        project_id: str = "cloud-migration-bridges",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        receipt_secret: bytes | str = _DEFAULT_RECEIPT_SECRET,
        topic_prefix: str = "sqs-",
        subscription_prefix: str = "sqs-",
        endpoint_base_url: str = "http://localhost:8083/000000000000",
        _purge_timestamps: dict[str, float] | None = None,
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
        self._receipt_secret = receipt_secret
        self._codec = ReceiptCodec(receipt_secret)
        self._topic_prefix = topic_prefix
        self._subscription_prefix = subscription_prefix
        self._endpoint_base_url = endpoint_base_url.rstrip("/")
        self._purge_timestamps = _purge_timestamps if _purge_timestamps is not None else {}

    @property
    def subscriber(self) -> pubsub_v1.SubscriberClient:
        """Native Google Cloud Pub/Sub SubscriberClient escape hatch."""
        return self._subscriber

    @property
    def native_subscriber(self) -> pubsub_v1.SubscriberClient:
        return self._subscriber

    def _clone_with_actor(self, actor: AuditActor) -> SQSBridgeClient:
        return SQSBridgeClient(
            self._native,
            self._subscriber,
            project_id=self._project_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            receipt_secret=self._receipt_secret,
            topic_prefix=self._topic_prefix,
            subscription_prefix=self._subscription_prefix,
            endpoint_base_url=self._endpoint_base_url,
            _purge_timestamps=self._purge_timestamps,
        )

    def _topic_path(self, queue_name: str) -> str:
        short = f"{self._topic_prefix}{queue_name.replace('.', '-')}"
        return f"projects/{self._project_id}/topics/{short}"

    def _subscription_path(self, queue_name: str) -> str:
        short = f"{self._subscription_prefix}{queue_name.replace('.', '-')}"
        return f"projects/{self._project_id}/subscriptions/{short}"

    def _audit_metadata(self, op: str) -> list[tuple[str, str]]:
        headers = self.build_audit_headers(src_op=f"sqs.{op}")
        if headers.request_reason:
            return [(METADATA_REQUEST_REASON, headers.request_reason)]
        return []

    def _stamp_actor_attributes(self, attrs: dict[str, str], op: str) -> dict[str, str]:
        actor = self.effective_audit_actor()
        subject = actor.actor if actor and actor.actor else ""
        stamped = inject_pubsub_audit_attributes(attrs, subject)
        if not subject:
            headers = self.build_audit_headers(src_op=f"sqs.{op}")
            if headers.pubsub_attributes:
                stamped.update(headers.pubsub_attributes)
        return stamped

    def get_queue_url(self, *, QueueName: str, **_: Any) -> dict[str, str]:
        name = _extract_queue_name(QueueName)
        return {"QueueUrl": f"{self._endpoint_base_url}/{name}"}

    def create_queue(self, *, QueueName: str, **_: Any) -> dict[str, str]:
        name = _extract_queue_name(QueueName)
        topic = self._topic_path(name)
        sub = self._subscription_path(name)
        meta = self._audit_metadata("CreateQueue")
        try:
            self._native.create_topic(request={"name": topic}, metadata=meta)
        except Exception as exc:
            if not _is_already_exists_error(exc):
                mapped = map_pubsub_error(exc)
                if mapped is not exc:
                    raise mapped from exc
                raise
        try:
            self._subscriber.create_subscription(
                request={"name": sub, "topic": topic}, metadata=meta
            )
        except Exception as exc:
            if not _is_already_exists_error(exc):
                mapped = map_pubsub_error(exc)
                if mapped is not exc:
                    raise mapped from exc
                raise
        return {"QueueUrl": f"{self._endpoint_base_url}/{name}"}

    def send_message(
        self,
        *,
        QueueUrl: str,
        MessageBody: str,
        MessageAttributes: Mapping[str, Mapping[str, Any]] | None = None,
        MessageGroupId: str | None = None,
        MessageDeduplicationId: str | None = None,
        DelaySeconds: int = 0,
        **_: Any,
    ) -> dict[str, Any]:
        qname = _extract_queue_name(QueueUrl)
        is_fifo = qname.endswith(".fifo")
        if not is_fifo and (MessageGroupId or MessageDeduplicationId):
            raise InvalidParameterValueException(
                "MessageGroupId/MessageDeduplicationId only allowed for .fifo queues."
            )
        if is_fifo and not MessageGroupId:
            raise InvalidParameterValueException("MessageGroupId is required for .fifo queues.")
        if DelaySeconds < 0 or DelaySeconds > 900:
            raise InvalidParameterValueException("DelaySeconds must be between 0 and 900.")

        total_bytes = len(MessageBody.encode("utf-8")) + _attribute_byte_size(MessageAttributes)
        if total_bytes > MAX_MESSAGE_BYTES:
            raise InvalidParameterValueException(
                f"Message length {total_bytes} exceeds maximum {MAX_MESSAGE_BYTES} bytes."
            )

        msg_attrs = _encode_sqs_attributes_to_pubsub(MessageAttributes)
        if DelaySeconds > 0:
            msg_attrs["_sqs_deliver_after_ms"] = str(int((time.time() + DelaySeconds) * 1000))
        if MessageDeduplicationId:
            msg_attrs["_dedup_id"] = MessageDeduplicationId
        stamped = self._stamp_actor_attributes(msg_attrs, "SendMessage")

        publish_kwargs: dict[str, Any] = {
            "data": MessageBody.encode("utf-8"),
            "metadata": self._audit_metadata("SendMessage"),
            **stamped,
        }
        if MessageGroupId:
            publish_kwargs["ordering_key"] = MessageGroupId

        try:
            future = self._native.publish(self._topic_path(qname), **publish_kwargs)
            msg_id = str(future.result())
        except TypeError:
            # Fallback if a native/fake publisher does not accept metadata kwarg directly.
            publish_kwargs.pop("metadata", None)
            try:
                future = self._native.publish(self._topic_path(qname), **publish_kwargs)
                msg_id = str(future.result())
            except Exception as exc:
                raise map_pubsub_error(exc) from exc
        except Exception as exc:
            raise map_pubsub_error(exc) from exc

        resp: dict[str, Any] = {
            "MessageId": msg_id,
            "MD5OfMessageBody": md5_of_message_body(MessageBody),
        }
        attr_md5 = md5_of_message_attributes(MessageAttributes or {})
        if attr_md5:
            resp["MD5OfMessageAttributes"] = attr_md5
        if is_fifo:
            resp["SequenceNumber"] = str(int(time.time_ns()))
        return resp

    def send_message_batch(
        self,
        *,
        QueueUrl: str,
        Entries: Sequence[Mapping[str, Any]],
        **_: Any,
    ) -> dict[str, Any]:
        if not Entries:
            raise EmptyBatchRequestException()
        if len(Entries) > MAX_BATCH_ENTRIES:
            raise TooManyEntriesInBatchRequestException()

        seen_ids: set[str] = set()
        total_bytes = 0
        for entry in Entries:
            eid = str(entry.get("Id", ""))
            if not eid or eid in seen_ids:
                raise BatchEntryIdsNotDistinctException(f"Duplicate or empty batch Id: {eid!r}")
            seen_ids.add(eid)
            body = str(entry.get("MessageBody", ""))
            attrs = entry.get("MessageAttributes")
            total_bytes += len(body.encode("utf-8")) + _attribute_byte_size(attrs)
        if total_bytes > MAX_MESSAGE_BYTES:
            raise BatchRequestTooLongException()

        successful: list[dict[str, Any]] = []
        failed: list[dict[str, Any]] = []
        for entry in Entries:
            eid = str(entry["Id"])
            try:
                res = self.send_message(
                    QueueUrl=QueueUrl,
                    MessageBody=str(entry.get("MessageBody", "")),
                    MessageAttributes=entry.get("MessageAttributes"),
                    MessageGroupId=entry.get("MessageGroupId"),
                    MessageDeduplicationId=entry.get("MessageDeduplicationId"),
                    DelaySeconds=int(entry.get("DelaySeconds", 0)),
                )
                item: dict[str, Any] = {
                    "Id": eid,
                    "MessageId": res["MessageId"],
                    "MD5OfMessageBody": res["MD5OfMessageBody"],
                }
                if "MD5OfMessageAttributes" in res:
                    item["MD5OfMessageAttributes"] = res["MD5OfMessageAttributes"]
                if "SequenceNumber" in res:
                    item["SequenceNumber"] = res["SequenceNumber"]
                successful.append(item)
            except InvalidParameterValueException as exc:
                failed.append(
                    {
                        "Id": eid,
                        "SenderFault": True,
                        "Code": exc.code,
                        "Message": exc.message,
                    }
                )
        return {"Successful": successful, "Failed": failed}

    def receive_message(
        self,
        *,
        QueueUrl: str,
        MaxNumberOfMessages: int = 1,
        VisibilityTimeout: int | None = None,
        WaitTimeSeconds: int = 0,
        MessageAttributeNames: Sequence[str] | None = None,
        AttributeNames: Sequence[str] | None = None,
        **_: Any,
    ) -> dict[str, Any]:
        if MaxNumberOfMessages < 1 or MaxNumberOfMessages > MAX_BATCH_ENTRIES:
            raise InvalidParameterValueException("MaxNumberOfMessages must be between 1 and 10.")
        vis = 30 if VisibilityTimeout is None else VisibilityTimeout
        if vis < 0 or vis > MAX_VISIBILITY_TIMEOUT_SECONDS:
            raise InvalidParameterValueException("VisibilityTimeout must be between 0 and 43200.")
        if WaitTimeSeconds < 0 or WaitTimeSeconds > MAX_WAIT_TIME_SECONDS:
            raise InvalidParameterValueException("WaitTimeSeconds must be between 0 and 20.")

        qname = _extract_queue_name(QueueUrl)
        sub = self._subscription_path(qname)
        meta = self._audit_metadata("ReceiveMessage")
        try:
            resp = self._subscriber.pull(
                request={
                    "subscription": sub,
                    "max_messages": MaxNumberOfMessages,
                    "return_immediately": WaitTimeSeconds == 0,
                },
                metadata=meta,
            )
        except Exception as exc:
            raise map_pubsub_error(exc) from exc

        messages: list[dict[str, Any]] = []
        for rm in getattr(resp, "received_messages", []) or []:
            msg = rm.message
            body = msg.data.decode("utf-8") if isinstance(msg.data, (bytes, bytearray)) else str(msg.data)
            raw_attrs = dict(getattr(msg, "attributes", {}) or {})
            user_attrs = _decode_pubsub_attributes_to_sqs(raw_attrs, MessageAttributeNames)
            expires_ms = int((time.time() + vis) * 1000)
            rh = self._codec.encode(
                ReceiptPayload(
                    sub_short_id=qname,
                    lease_uuid=str(uuid.uuid4()),
                    expires_epoch_ms=expires_ms,
                    ack_id=str(rm.ack_id),
                )
            )
            if vis != 30:
                try:
                    self._subscriber.modify_ack_deadline(
                        request={
                            "subscription": sub,
                            "ack_ids": [rm.ack_id],
                            "ack_deadline_seconds": min(vis, 600),
                        },
                        metadata=meta,
                    )
                except Exception as exc:
                    raise map_pubsub_error(exc) from exc

            entry: dict[str, Any] = {
                "MessageId": str(msg.message_id),
                "ReceiptHandle": rh,
                "Body": body,
                "MD5OfBody": md5_of_message_body(body),
            }
            if user_attrs:
                entry["MessageAttributes"] = user_attrs
                attr_md5 = md5_of_message_attributes(user_attrs)
                if attr_md5:
                    entry["MD5OfMessageAttributes"] = attr_md5

            actor_subject = extract_pubsub_actor_subject(raw_attrs)
            if AttributeNames and ("All" in AttributeNames or "ApproximateReceiveCount" in AttributeNames):
                sys_attrs: dict[str, str] = {
                    "ApproximateReceiveCount": str(getattr(rm, "delivery_attempt", 1) or 1),
                }
                if actor_subject:
                    sys_attrs["AWSTraceHeader"] = actor_subject
                entry["Attributes"] = sys_attrs
            messages.append(entry)
        return {"Messages": messages}

    def delete_message(self, *, QueueUrl: str, ReceiptHandle: str, **_: Any) -> dict[str, Any]:
        qname = _extract_queue_name(QueueUrl)
        payload = self._codec.decode(ReceiptHandle, expected_sub_short_id=qname)
        sub = self._subscription_path(qname)
        try:
            self._subscriber.acknowledge(
                request={"subscription": sub, "ack_ids": [payload.ack_id]},
                metadata=self._audit_metadata("DeleteMessage"),
            )
        except Exception as exc:
            raise map_pubsub_error(exc) from exc
        return {}

    def change_message_visibility(
        self,
        *,
        QueueUrl: str,
        ReceiptHandle: str,
        VisibilityTimeout: int,
        **_: Any,
    ) -> dict[str, Any]:
        if VisibilityTimeout < 0 or VisibilityTimeout > MAX_VISIBILITY_TIMEOUT_SECONDS:
            raise InvalidParameterValueException("VisibilityTimeout must be between 0 and 43200.")
        qname = _extract_queue_name(QueueUrl)
        payload = self._codec.decode(ReceiptHandle, expected_sub_short_id=qname)
        sub = self._subscription_path(qname)
        try:
            self._subscriber.modify_ack_deadline(
                request={
                    "subscription": sub,
                    "ack_ids": [payload.ack_id],
                    "ack_deadline_seconds": min(VisibilityTimeout, 600),
                },
                metadata=self._audit_metadata("ChangeMessageVisibility"),
            )
        except Exception as exc:
            raise map_pubsub_error(exc) from exc
        return {}

    def purge_queue(self, *, QueueUrl: str, **_: Any) -> dict[str, Any]:
        qname = _extract_queue_name(QueueUrl)
        now = time.monotonic()
        last = self._purge_timestamps.get(qname)
        if last is not None and (now - last) < PURGE_COOLDOWN_SECONDS:
            raise PurgeQueueInProgressException()
        self._purge_timestamps[qname] = now
        return {}

    def close(self) -> None:
        transport = getattr(self._native, "transport", None)
        if transport is not None and hasattr(transport, "close"):
            transport.close()
        sub_close = getattr(self._subscriber, "close", None)
        if callable(sub_close):
            sub_close()

    def __enter__(self) -> SQSBridgeClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

"""Stage 2 SNSBridgeClient backed by Cloud Pub/Sub with 4-layer audit attribution."""

from __future__ import annotations

import base64
import json
import os
from collections.abc import Mapping, Sequence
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
from google.cloud import pubsub_v1

from .exceptions import (
    BatchEntryIdsNotDistinctException,
    EmptyBatchRequestException,
    InvalidParameterValueException,
    TooManyEntriesInBatchRequestException,
    is_already_exists_error as _is_already_exists_error,
    map_pubsub_error,
)
from .filter import compile_pubsub_filter
from .md5 import is_internal_sqs_attribute

MAX_SNS_BATCH_ENTRIES = 10


def _make_publisher_client() -> pubsub_v1.PublisherClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.PublisherClient()
    try:
        return pubsub_v1.PublisherClient()
    except Exception:
        return pubsub_v1.PublisherClient(credentials=AnonymousCredentials())


def _extract_topic_name(topic_arn_or_name: str) -> str:
    trimmed = topic_arn_or_name.strip()
    if ":" in trimmed:
        return trimmed.rsplit(":", 1)[-1]
    if "/" in trimmed:
        return trimmed.rsplit("/", 1)[-1]
    return trimmed


class SNSBridgeClient(BridgeClient[pubsub_v1.PublisherClient]):
    """Drop-in Stage 2 AWS SNS client backed by Cloud Pub/Sub."""

    def __init__(
        self,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        *,
        project_id: str = "cloud-migration-bridges",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        topic_prefix: str = "sns-",
    ) -> None:
        native = publisher_client or _make_publisher_client()
        if schema_mode is None:
            resolved_mode = schema_mode_from_env()
        elif isinstance(schema_mode, str):
            resolved_mode = parse_schema_mode(schema_mode)
        else:
            resolved_mode = schema_mode
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._subscriber = subscriber_client
        self._project_id = project_id
        self._topic_prefix = topic_prefix

    @property
    def subscriber(self) -> pubsub_v1.SubscriberClient | None:
        return self._subscriber

    def _clone_with_actor(self, actor: AuditActor) -> SNSBridgeClient:
        return SNSBridgeClient(
            self._native,
            self._subscriber,
            project_id=self._project_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            topic_prefix=self._topic_prefix,
        )

    def _topic_path(self, topic_name: str) -> str:
        short = f"{self._topic_prefix}{topic_name.replace('.', '-')}"
        return f"projects/{self._project_id}/topics/{short}"

    def _audit_metadata(self, op: str) -> list[tuple[str, str]]:
        headers = self.build_audit_headers(src_op=f"sns.{op}")
        if headers.request_reason:
            return [(METADATA_REQUEST_REASON, headers.request_reason)]
        return []

    def create_topic(self, *, Name: str, **_: Any) -> dict[str, str]:
        name = _extract_topic_name(Name)
        try:
            self._native.create_topic(
                request={"name": self._topic_path(name)},
                metadata=self._audit_metadata("CreateTopic"),
            )
        except Exception as exc:
            if not _is_already_exists_error(exc):
                mapped = map_pubsub_error(exc, is_sns=True)
                if mapped is not exc:
                    raise mapped from exc
                raise
        return {"TopicArn": f"arn:aws:sns:us-east-1:000000000000:{name}"}

    def subscribe(
        self,
        *,
        TopicArn: str,
        Protocol: str,
        Endpoint: str,
        Attributes: Mapping[str, str] | None = None,
        **_: Any,
    ) -> dict[str, str]:
        topic = _extract_topic_name(TopicArn)
        if not topic:
            raise InvalidParameterValueException("TopicArn is required.")
        sub_id = f"{topic}-sub-{abs(hash((Protocol, Endpoint))) % 100000}"
        if self._subscriber is not None:
            sub_name = f"projects/{self._project_id}/subscriptions/sns-{sub_id}"
            req: dict[str, Any] = {
                "name": sub_name,
                "topic": self._topic_path(topic),
            }
            if Attributes and "FilterPolicy" in Attributes:
                compiled = compile_pubsub_filter(Attributes["FilterPolicy"])
                if compiled:
                    req["filter"] = compiled
            try:
                self._subscriber.create_subscription(
                    request=req, metadata=self._audit_metadata("Subscribe")
                )
            except Exception as exc:
                if not _is_already_exists_error(exc):
                    mapped = map_pubsub_error(exc, is_sns=True)
                    if mapped is not exc:
                        raise mapped from exc
                    raise
        return {"SubscriptionArn": f"arn:aws:sns:us-east-1:000000000000:{topic}:{sub_id}"}

    def publish(
        self,
        *,
        TopicArn: str | None = None,
        TargetArn: str | None = None,
        PhoneNumber: str | None = None,
        Message: str,
        Subject: str | None = None,
        MessageAttributes: Mapping[str, Mapping[str, Any]] | None = None,
        MessageGroupId: str | None = None,
        **_: Any,
    ) -> dict[str, str]:
        if PhoneNumber and not TopicArn and not TargetArn:
            raise InvalidParameterValueException(
                "SMS/mobile push has no Pub/Sub equivalent in Cloud Pub/Sub Stage 2."
            )
        arn = TopicArn or TargetArn or ""
        topic = _extract_topic_name(arn)
        if not topic:
            raise InvalidParameterValueException("TopicArn or TargetArn is required.")

        attrs: dict[str, str] = {}
        if Subject:
            attrs["Subject"] = Subject
        if MessageAttributes:
            for k, v in MessageAttributes.items():
                if is_internal_sqs_attribute(k):
                    continue
                dt = str(v.get("DataType", "String"))
                attrs[f"_t.{k}"] = dt
                if dt.startswith("Binary"):
                    raw = v.get("BinaryValue", b"")
                    raw_bytes = raw.encode("utf-8") if isinstance(raw, str) else bytes(raw)
                    attrs[k] = base64.b64encode(raw_bytes).decode("ascii")
                else:
                    attrs[k] = str(v.get("StringValue", ""))

        actor = self.effective_audit_actor()
        subject = actor.actor if actor and actor.actor else ""
        attrs = inject_pubsub_audit_attributes(attrs, subject)
        if not subject:
            headers = self.build_audit_headers(src_op="sns.Publish")
            if headers.pubsub_attributes:
                attrs.update(headers.pubsub_attributes)

        kwargs: dict[str, Any] = {
            "data": Message.encode("utf-8"),
            "metadata": self._audit_metadata("Publish"),
            **attrs,
        }
        if MessageGroupId:
            kwargs["ordering_key"] = MessageGroupId

        try:
            future = self._native.publish(self._topic_path(topic), **kwargs)
            msg_id = str(future.result())
        except TypeError:
            kwargs.pop("metadata", None)
            try:
                future = self._native.publish(self._topic_path(topic), **kwargs)
                msg_id = str(future.result())
            except Exception as exc:
                raise map_pubsub_error(exc, is_sns=True) from exc
        except Exception as exc:
            raise map_pubsub_error(exc, is_sns=True) from exc

        return {"MessageId": msg_id}

    def publish_batch(
        self,
        *,
        TopicArn: str,
        PublishBatchRequestEntries: Sequence[Mapping[str, Any]],
        **_: Any,
    ) -> dict[str, Any]:
        if not PublishBatchRequestEntries:
            raise EmptyBatchRequestException()
        if len(PublishBatchRequestEntries) > MAX_SNS_BATCH_ENTRIES:
            raise TooManyEntriesInBatchRequestException()
        seen: set[str] = set()
        for entry in PublishBatchRequestEntries:
            eid = str(entry.get("Id", ""))
            if not eid or eid in seen:
                raise BatchEntryIdsNotDistinctException(f"Duplicate or empty batch Id: {eid!r}")
            seen.add(eid)

        successful: list[dict[str, str]] = []
        failed: list[dict[str, Any]] = []
        for entry in PublishBatchRequestEntries:
            eid = str(entry["Id"])
            try:
                res = self.publish(
                    TopicArn=TopicArn,
                    Message=str(entry.get("Message", "")),
                    Subject=entry.get("Subject"),
                    MessageAttributes=entry.get("MessageAttributes"),
                    MessageGroupId=entry.get("MessageGroupId"),
                )
                successful.append({"Id": eid, "MessageId": res["MessageId"]})
            except InvalidParameterValueException as exc:
                failed.append(
                    {"Id": eid, "SenderFault": True, "Code": exc.code, "Message": exc.message}
                )
        return {"Successful": successful, "Failed": failed}

    def list_topics(self, **_: Any) -> dict[str, list[dict[str, str]]]:
        try:
            topics = self._native.list_topics(
                request={"project": f"projects/{self._project_id}"},
                metadata=self._audit_metadata("ListTopics"),
            )
            out = []
            for t in topics:
                short = str(getattr(t, "name", "")).rsplit("/", 1)[-1]
                if short.startswith(self._topic_prefix):
                    short = short[len(self._topic_prefix) :]
                out.append({"TopicArn": f"arn:aws:sns:us-east-1:000000000000:{short}"})
            return {"Topics": out}
        except Exception as exc:
            raise map_pubsub_error(exc, is_sns=True) from exc

    def close(self) -> None:
        transport = getattr(self._native, "transport", None)
        if transport is not None and hasattr(transport, "close"):
            transport.close()

    def __enter__(self) -> SNSBridgeClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

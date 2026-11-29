"""Stage 2 EventBridgeClient backed by Cloud Pub/Sub / Eventarc with 4-layer audit attribution."""

from __future__ import annotations

import datetime
import json
import os
import uuid
from collections.abc import Mapping, Sequence
from typing import Any

from gcp_migration_bridges.core import (
    METADATA_REQUEST_REASON,
    AuditActor,
    BridgeClient,
    SchemaMode,
    format_w3c_traceparent,
    inject_pubsub_audit_attributes,
    parse_schema_mode,
    parse_w3c_traceparent,
    parse_xray_trace_id,
    schema_mode_from_env,
)
from google.auth.credentials import AnonymousCredentials
from google.cloud import pubsub_v1

from .exceptions import (
    ResourceNotFoundException,
    ValidationException,
    is_already_exists_error,
    map_pubsub_error,
)
from .pattern import match_event_pattern

MAX_PUT_EVENTS_ENTRIES = 10
MAX_PUT_EVENTS_BYTES = 262_144


def _make_publisher_client() -> pubsub_v1.PublisherClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.PublisherClient()
    try:
        return pubsub_v1.PublisherClient()
    except Exception:
        return pubsub_v1.PublisherClient(credentials=AnonymousCredentials())


def _normalize_bus_name(name_or_arn: str | None) -> str:
    s = (name_or_arn or "").strip()
    if not s or s == "default":
        return "default"
    if s.startswith("arn:") and ":event-bus/" in s:
        rest = s.split(":event-bus/", 1)[1]
        if rest:
            return rest
    return s


def _sanitize_ce_token(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        return "unknown"
    return "".join(c if (c.isalnum() or c in "._-") else "_" for c in s)


def _normalize_ce_type(source: str, detail_type: str) -> str:
    return f"eb.{_sanitize_ce_token(source)}.{_sanitize_ce_token(detail_type)}"


def _resolve_traceparent(trace_header: str | None) -> str:
    raw = (trace_header or "").strip()
    if not raw:
        return ""
    for parser in (parse_xray_trace_id, parse_w3c_traceparent):
        try:
            ctx = parser(raw)
            return format_w3c_traceparent(ctx)
        except Exception:
            continue
    return ""


def entry_byte_size(entry: Mapping[str, Any]) -> int:
    """Exact AWS EventBridge PutEvents entry size (+14 when Time is set; EventBusName excluded)."""
    size = 14 if entry.get("Time") is not None else 0
    for field in ("Source", "DetailType", "Detail", "TraceHeader"):
        val = entry.get(field)
        if val:
            size += len(str(val).encode("utf-8"))
    for res in entry.get("Resources") or []:
        if res:
            size += len(str(res).encode("utf-8"))
    return size


class EventBridgeClient(BridgeClient[pubsub_v1.PublisherClient]):
    """Drop-in Stage 2 AWS EventBridge client backed by Cloud Pub/Sub / Eventarc."""

    def __init__(
        self,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        *,
        project_id: str = "gcp-migration-bridges",
        region: str = "us-central1",
        aws_region: str = "us-east-1",
        aws_account_id: str = "000000000000",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        topic_prefix: str = "eb-",
        max_put_events_bytes: int = MAX_PUT_EVENTS_BYTES,
    ) -> None:
        native = publisher_client or _make_publisher_client()
        if schema_mode is None:
            resolved_mode = schema_mode_from_env()
        elif isinstance(schema_mode, str):
            resolved_mode = parse_schema_mode(schema_mode)
        else:
            resolved_mode = schema_mode
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._region = region
        self._aws_region = aws_region
        self._aws_account_id = aws_account_id
        self._topic_prefix = topic_prefix
        self._max_put_events_bytes = max_put_events_bytes

    def _clone_with_actor(self, actor: AuditActor) -> EventBridgeClient:
        return EventBridgeClient(
            self._native,
            project_id=self._project_id,
            region=self._region,
            aws_region=self._aws_region,
            aws_account_id=self._aws_account_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            topic_prefix=self._topic_prefix,
            max_put_events_bytes=self._max_put_events_bytes,
        )

    def _topic_path(self, bus_name: str) -> str:
        norm = _normalize_bus_name(bus_name)
        short = f"{self._topic_prefix}{norm.replace('.', '-').replace('_', '-')}"
        return f"projects/{self._project_id}/topics/{short}"

    def _bus_arn(self, bus_name: str) -> str:
        norm = _normalize_bus_name(bus_name)
        return f"arn:aws:events:{self._aws_region}:{self._aws_account_id}:event-bus/{norm}"

    def _audit_metadata(self, op: str) -> list[tuple[str, str]]:
        headers = self.build_audit_headers(src_op=f"events.{op}")
        if headers.request_reason:
            return [(METADATA_REQUEST_REASON, headers.request_reason)]
        return []

    def create_event_bus(self, *, Name: str, **_: Any) -> dict[str, str]:
        name = _normalize_bus_name(Name)
        if not name or name == "default":
            raise ValidationException("Event bus name must be a non-empty custom bus name.")
        try:
            self._native.create_topic(
                request={"name": self._topic_path(name)},
                metadata=self._audit_metadata("CreateEventBus"),
            )
        except Exception as exc:
            if not is_already_exists_error(exc):
                mapped = map_pubsub_error(exc)
                if mapped is not exc:
                    raise mapped from exc
                raise
        return {"EventBusArn": self._bus_arn(name)}

    def delete_event_bus(self, *, Name: str, **_: Any) -> dict[str, Any]:
        name = _normalize_bus_name(Name)
        if name == "default":
            raise ValidationException("Cannot delete default event bus.")
        try:
            self._native.delete_topic(
                request={"topic": self._topic_path(name)},
                metadata=self._audit_metadata("DeleteEventBus"),
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is not exc:
                raise mapped from exc
            raise
        return {}

    def describe_event_bus(self, *, Name: str = "default", **_: Any) -> dict[str, str]:
        name = _normalize_bus_name(Name)
        try:
            self._native.get_topic(
                request={"topic": self._topic_path(name)},
                metadata=self._audit_metadata("DescribeEventBus"),
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is not exc:
                raise mapped from exc
            raise
        return {"Name": name, "Arn": self._bus_arn(name)}

    def list_event_buses(self, *, NamePrefix: str = "", **_: Any) -> dict[str, Any]:
        parent = f"projects/{self._project_id}"
        buses: list[dict[str, str]] = []
        try:
            resp = self._native.list_topics(
                request={"project": parent},
                metadata=self._audit_metadata("ListEventBuses"),
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if mapped is not exc:
                raise mapped from exc
            raise
        prefix_full = f"{parent}/topics/{self._topic_prefix}"
        for topic in resp:
            tname = getattr(topic, "name", str(topic))
            if not tname.startswith(prefix_full):
                continue
            logical = tname[len(prefix_full) :]
            if NamePrefix and not logical.startswith(NamePrefix):
                continue
            buses.append({"Name": logical, "Arn": self._bus_arn(logical)})
        return {"EventBuses": buses}

    def put_events(
        self,
        *,
        Entries: Sequence[Mapping[str, Any]],
        EndpointId: str | None = None,
        **_: Any,
    ) -> dict[str, Any]:
        del EndpointId
        if not Entries:
            raise ValidationException("Entries must have at least 1 entry.")
        if len(Entries) > MAX_PUT_EVENTS_ENTRIES:
            raise ValidationException(f"Entries must have at most {MAX_PUT_EVENTS_ENTRIES} entries.")

        total_bytes = sum(entry_byte_size(e) for e in Entries)
        if total_bytes > self._max_put_events_bytes:
            raise ValidationException("Total size of the entries in the request is over the limit.")

        headers = self.build_audit_headers(src_op="events.PutEvents")
        actor = self.effective_audit_actor()
        actor_str = actor.actor if actor and actor.actor else ""
        metadata = self._audit_metadata("PutEvents")

        now_utc = datetime.datetime.now(datetime.timezone.utc)
        out_entries: list[dict[str, str]] = []
        failed_count = 0

        for entry in Entries:
            src = str(entry.get("Source") or "").strip()
            dt = str(entry.get("DetailType") or "").strip()
            detail_raw = entry.get("Detail")
            if not src or not dt or detail_raw is None or not str(detail_raw).strip():
                failed_count += 1
                out_entries.append({
                    "ErrorCode": "InvalidArgument",
                    "ErrorMessage": "Source, DetailType, and Detail are required.",
                })
                continue

            try:
                detail_obj = json.loads(str(detail_raw))
            except (ValueError, TypeError):
                detail_obj = None
            if not isinstance(detail_obj, dict):
                failed_count += 1
                out_entries.append({
                    "ErrorCode": "MalformedDetail",
                    "ErrorMessage": "Detail is malformed: must be a valid JSON object.",
                })
                continue

            ev_id = str(uuid.uuid4())
            bus_name = _normalize_bus_name(entry.get("EventBusName"))
            resources = list(entry.get("Resources") or [])
            ev_time = now_utc
            if entry.get("Time") is not None:
                t_val = entry["Time"]
                if isinstance(t_val, datetime.datetime):
                    ev_time = t_val.astimezone(datetime.timezone.utc)
                elif isinstance(t_val, int | float):
                    ev_time = datetime.datetime.fromtimestamp(float(t_val), tz=datetime.timezone.utc)

            attrs: dict[str, str] = {
                "ce-specversion": "1.0",
                "ce-id": ev_id,
                "ce-source": src,
                "ce-type": _normalize_ce_type(src, dt),
                "ce-time": ev_time.isoformat().replace("+00:00", "Z"),
                "ce-datacontenttype": "application/json",
                "ebdetailtype": dt,
            }
            if resources:
                attrs["ce-subject"] = str(resources[0])
                attrs["ebresources"] = json.dumps(resources)
            tp = _resolve_traceparent(entry.get("TraceHeader"))
            if tp:
                attrs["traceparent"] = tp
            if entry.get("TraceHeader"):
                attrs["awstraceheader"] = str(entry["TraceHeader"]).strip()
            if actor_str:
                attrs = inject_pubsub_audit_attributes(attrs, actor_str)
            elif headers.pubsub_attributes:
                attrs.update(headers.pubsub_attributes)

            if self._schema_mode == SchemaMode.STRICT_ENVELOPE:
                payload_obj: Any = {
                    "version": "0",
                    "id": ev_id,
                    "detail-type": dt,
                    "source": src,
                    "account": self._aws_account_id,
                    "time": ev_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "region": self._aws_region,
                    "resources": resources,
                    "detail": detail_obj,
                }
            else:
                payload_obj = detail_obj

            data_bytes = json.dumps(payload_obj, separators=(",", ":")).encode("utf-8")
            try:
                fut = self._native.publish(
                    self._topic_path(bus_name),
                    data_bytes,
                    metadata=metadata,
                    **attrs,
                )
                fut.result(timeout=30)
            except Exception as exc:
                mapped = map_pubsub_error(exc)
                if isinstance(mapped, ResourceNotFoundException):
                    raise mapped from exc
                if mapped is not exc:
                    raise mapped from exc
                raise

            out_entries.append({"EventId": ev_id})

        return {"FailedEntryCount": failed_count, "Entries": out_entries}

    def test_event_pattern(self, *, EventPattern: str, Event: str, **_: Any) -> dict[str, bool]:
        return {"Result": match_event_pattern(EventPattern, Event)}

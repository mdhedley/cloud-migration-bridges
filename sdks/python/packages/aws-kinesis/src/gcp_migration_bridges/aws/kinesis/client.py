"""Stage 2 KinesisBridgeClient backed by Cloud Pub/Sub with 4-layer audit attribution."""

from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import json
import os
import threading
import time
import uuid
from collections.abc import Iterator, Mapping, Sequence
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
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.publisher.exceptions import PublishToPausedOrderingKeyException

from .exceptions import (
    ExpiredIteratorException,
    InvalidArgumentException,
    ValidationException,
    is_already_exists_error as _is_already_exists_error,
    map_pubsub_error,
)
from .kpl import deaggregate_kpl, is_kpl_aggregated
from .shard import ShardRing, format_sequence_number, parse_sequence_number, parse_shard_index

DEFAULT_VIRTUAL_SHARD_COUNT = 4
DEFAULT_MAX_RECORD_BYTES = 1_048_576
MAX_BATCH_RECORDS = 500
MAX_BATCH_BYTES = 5 * 1024 * 1024
ITERATOR_TTL_SECONDS = 300
_DEFAULT_ITERATOR_SECRET = b"gcp-migration-bridges-stage2-kinesis-iter-secret"


def _make_publisher_client() -> pubsub_v1.PublisherClient:
    pub_opts = pubsub_v1.types.PublisherOptions(enable_message_ordering=True)
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.PublisherClient(publisher_options=pub_opts)
    try:
        return pubsub_v1.PublisherClient(publisher_options=pub_opts)
    except (DefaultCredentialsError, Exception):
        return pubsub_v1.PublisherClient(
            credentials=AnonymousCredentials(),
            publisher_options=pub_opts,
        )


def _make_subscriber_client() -> pubsub_v1.SubscriberClient:
    if os.environ.get("PUBSUB_EMULATOR_HOST"):
        return pubsub_v1.SubscriberClient()
    try:
        return pubsub_v1.SubscriberClient()
    except (DefaultCredentialsError, Exception):
        return pubsub_v1.SubscriberClient(credentials=AnonymousCredentials())


def _sanitize_id(name: str) -> str:
    out = []
    for ch in name.strip():
        if ch.isalnum() or ch in ("-", "_", "."):
            out.append(ch)
        else:
            out.append("-")
    return "".join(out)


def _extract_stream_name(stream_name: str | None = None, stream_arn: str | None = None) -> str:
    if stream_name and stream_name.strip():
        return stream_name.strip()
    if stream_arn and ":stream/" in stream_arn:
        rest = stream_arn.split(":stream/", 1)[1].split("/", 1)[0].strip()
        if rest:
            return rest
    raise ValidationException("StreamName or StreamARN is required.")


def _extract_consumer_name(consumer_arn: str) -> tuple[str, str]:
    if "/consumer/" not in consumer_arn:
        raise ValidationException(f"Invalid ConsumerARN: {consumer_arn!r}")
    stream_part, rest = consumer_arn.split("/consumer/", 1)
    cname = rest.rsplit(":", 1)[0] if ":" in rest else rest
    stream_name = _extract_stream_name(stream_arn=stream_part)
    return stream_name, cname


def _coerce_bytes(data: bytes | bytearray | memoryview | str) -> bytes:
    if isinstance(data, (bytes, bytearray, memoryview)):
        return bytes(data)
    if isinstance(data, str):
        return data.encode("utf-8")
    raise ValidationException("Data must be bytes or str.")


class KinesisBridgeClient(BridgeClient[pubsub_v1.PublisherClient]):
    """Drop-in Stage 2 AWS Kinesis Data Streams client backed by Cloud Pub/Sub."""

    def __init__(
        self,
        publisher_client: pubsub_v1.PublisherClient | None = None,
        subscriber_client: pubsub_v1.SubscriberClient | None = None,
        *,
        project_id: str = "gcp-migration-bridges",
        aws_region: str = "us-east-1",
        aws_account_id: str = "000000000000",
        virtual_shard_count: int = DEFAULT_VIRTUAL_SHARD_COUNT,
        max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
        consumer_name: str = "default",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        iterator_secret: bytes | str = _DEFAULT_ITERATOR_SECRET,
        _pending_acks: dict[str, tuple[str, list[str]]] | None = None,
        _seq_state: dict[str, int] | None = None,
        _lock: threading.Lock | None = None,
        _owns_publisher: bool | None = None,
        _owns_subscriber: bool | None = None,
        _is_clone: bool = False,
    ) -> None:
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
        self._aws_region = aws_region
        self._aws_account_id = aws_account_id
        self._virtual_shard_count = virtual_shard_count
        self._ring = ShardRing(virtual_shard_count)
        self._max_record_bytes = max_record_bytes
        self._consumer_name = consumer_name
        self._iterator_secret = (
            iterator_secret.encode("utf-8")
            if isinstance(iterator_secret, str)
            else bytes(iterator_secret)
        )
        self._pending_acks = _pending_acks if _pending_acks is not None else {}
        self._seq_state = _seq_state if _seq_state is not None else {"seq": 0}
        self._lock = _lock if _lock is not None else threading.Lock()
        self._owns_publisher = (publisher_client is None) if _owns_publisher is None else _owns_publisher
        self._owns_subscriber = (subscriber_client is None) if _owns_subscriber is None else _owns_subscriber
        self._is_clone = _is_clone
        self._closed = False

    @property
    def subscriber(self) -> pubsub_v1.SubscriberClient:
        """Native Google Cloud Pub/Sub SubscriberClient escape hatch."""
        return self._subscriber

    @property
    def native_subscriber(self) -> pubsub_v1.SubscriberClient:
        return self._subscriber

    @property
    def shard_ring(self) -> ShardRing:
        return self._ring

    def _clone_with_actor(self, actor: AuditActor) -> KinesisBridgeClient:
        return KinesisBridgeClient(
            self._native,
            self._subscriber,
            project_id=self._project_id,
            aws_region=self._aws_region,
            aws_account_id=self._aws_account_id,
            virtual_shard_count=self._virtual_shard_count,
            max_record_bytes=self._max_record_bytes,
            consumer_name=self._consumer_name,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            iterator_secret=self._iterator_secret,
            _pending_acks=self._pending_acks,
            _seq_state=self._seq_state,
            _lock=self._lock,
            _owns_publisher=False,
            _owns_subscriber=False,
            _is_clone=True,
        )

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

    def _topic_path(self, stream_name: str) -> str:
        return f"projects/{self._project_id}/topics/kin-{_sanitize_id(stream_name)}"

    def _subscription_path(self, stream_name: str, consumer_name: str, shard_id: str) -> str:
        idx = parse_shard_index(shard_id)
        if idx is None:
            raise InvalidArgumentException(f"Invalid ShardId: {shard_id!r}")
        return (
            f"projects/{self._project_id}/subscriptions/"
            f"kin-{_sanitize_id(stream_name)}-{_sanitize_id(consumer_name)}-shard-{idx:012d}"
        )

    def _stream_arn(self, stream_name: str) -> str:
        return f"arn:aws:kinesis:{self._aws_region}:{self._aws_account_id}:stream/{stream_name}"

    def _audit_metadata(self, op: str) -> list[tuple[str, str]]:
        headers = self.build_audit_headers(src_op=f"kinesis.{op}")
        if headers.request_reason:
            return [(METADATA_REQUEST_REASON, headers.request_reason)]
        return []

    def _stamp_actor_attributes(self, attrs: dict[str, str], op: str) -> dict[str, str]:
        actor = self.effective_audit_actor()
        subject = actor.actor if actor and actor.actor else ""
        stamped = inject_pubsub_audit_attributes(attrs, subject)
        if not subject:
            headers = self.build_audit_headers(src_op=f"kinesis.{op}")
            if headers.pubsub_attributes:
                stamped.update(headers.pubsub_attributes)
        return stamped

    def _next_seq(self, shard_idx: int) -> str:
        with self._lock:
            self._seq_state["seq"] += 1
            n = self._seq_state["seq"]
        ms = int(time.time() * 1000)
        return format_sequence_number(shard_idx, ms, n)

    def _seal_iterator(self, payload: dict[str, Any]) -> str:
        body = dict(payload)
        body["v"] = 1
        body.setdefault("exp", int(time.time()) + ITERATOR_TTL_SECONDS)
        raw = json.dumps(body, separators=(",", ":"), sort_keys=True).encode("utf-8")
        sig = hmac.new(self._iterator_secret, raw, hashlib.sha256).digest()
        return (
            base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")
            + "."
            + base64.urlsafe_b64encode(sig).rstrip(b"=").decode("ascii")
        )

    def _unseal_iterator(self, token: str) -> dict[str, Any]:
        parts = token.split(".")
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise InvalidArgumentException("Invalid ShardIterator format.")
        try:
            raw = base64.urlsafe_b64decode(parts[0] + "=" * (-len(parts[0]) % 4))
            sig = base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4))
        except Exception as exc:
            raise InvalidArgumentException("Malformed ShardIterator encoding.") from exc
        expected = hmac.new(self._iterator_secret, raw, hashlib.sha256).digest()
        if not hmac.compare_digest(sig, expected):
            raise InvalidArgumentException("Invalid ShardIterator signature.")
        try:
            doc = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise InvalidArgumentException("Malformed ShardIterator payload.") from exc
        if not isinstance(doc, dict) or doc.get("v") != 1:
            raise InvalidArgumentException("Unsupported ShardIterator version.")
        if time.time() > float(doc.get("exp", 0)):
            raise ExpiredIteratorException("ShardIterator has expired.")
        return doc

    def _validate_and_prepare(
        self,
        partition_key: str,
        raw_data: bytes,
        explicit_hash_key: str | None = None,
    ) -> list[tuple[int, str, str, str, bytes]]:
        if not partition_key or len(partition_key) > 256:
            raise ValidationException("PartitionKey must be between 1 and 256 characters.")
        if len(raw_data) + len(partition_key.encode("utf-8")) > self._max_record_bytes:
            raise ValidationException(
                f"Record size exceeds maximum {self._max_record_bytes} bytes."
            )
        if explicit_hash_key:
            try:
                self._ring.route(partition_key, explicit_hash_key)
            except ValueError as exc:
                raise InvalidArgumentException(str(exc)) from exc

        if is_kpl_aggregated(raw_data):
            inner = deaggregate_kpl(raw_data)
            if self.schema_mode == SchemaMode.BILINGUAL_NATIVE:
                prepared: list[tuple[int, str, str, str, bytes]] = []
                for rec in inner:
                    if not rec.partition_key or len(rec.partition_key) > 256:
                        raise ValidationException("Inner KPL PartitionKey invalid.")
                    if len(rec.data) + len(rec.partition_key.encode("utf-8")) > self._max_record_bytes:
                        raise ValidationException("Inner KPL record exceeds maximum size.")
                    ehk = rec.explicit_hash_key or (explicit_hash_key or "")
                    try:
                        sh_idx, sh_id = self._ring.route(rec.partition_key, ehk or None)
                    except ValueError as exc:
                        raise InvalidArgumentException(str(exc)) from exc
                    prepared.append((sh_idx, sh_id, rec.partition_key, ehk, rec.data))
                return prepared

        sh_idx, sh_id = self._ring.route(partition_key, explicit_hash_key)
        return [(sh_idx, sh_id, partition_key, explicit_hash_key or "", raw_data)]

    def create_stream(self, *, StreamName: str, ShardCount: int | None = None, **_: Any) -> dict[str, Any]:
        name = _extract_stream_name(StreamName)
        topic = self._topic_path(name)
        meta = self._audit_metadata("CreateStream")
        try:
            self._native.create_topic(request={"name": topic}, metadata=meta)
        except Exception as exc:
            if not _is_already_exists_error(exc):
                raise map_pubsub_error(exc) from exc
        shards = ShardCount or self._virtual_shard_count
        for i in range(shards):
            sid = f"shardId-{i:012d}"
            sub = self._subscription_path(name, self._consumer_name, sid)
            try:
                self._subscriber.create_subscription(
                    request={
                        "name": sub,
                        "topic": topic,
                        "enable_message_ordering": True,
                        "retain_acked_messages": True,
                        "filter": f'attributes._kin_shard = "{sid}"',
                    },
                    metadata=meta,
                )
            except Exception as exc:
                if not _is_already_exists_error(exc):
                    raise map_pubsub_error(exc) from exc
        return {}

    def list_shards(
        self,
        *,
        StreamName: str | None = None,
        StreamARN: str | None = None,
        ExclusiveStartShardId: str | None = None,
        MaxResults: int | None = None,
        **_: Any,
    ) -> dict[str, Any]:
        _extract_stream_name(StreamName, StreamARN)
        shards = self._ring.shards()
        if ExclusiveStartShardId:
            shards = [s for s in shards if str(s["ShardId"]) > ExclusiveStartShardId]
        if MaxResults and MaxResults > 0:
            shards = shards[:MaxResults]
        return {"Shards": shards}

    def describe_stream_summary(
        self, *, StreamName: str | None = None, StreamARN: str | None = None, **_: Any
    ) -> dict[str, Any]:
        name = _extract_stream_name(StreamName, StreamARN)
        return {
            "StreamDescriptionSummary": {
                "StreamName": name,
                "StreamARN": self._stream_arn(name),
                "StreamStatus": "ACTIVE",
                "StreamModeDetails": {"StreamMode": "PROVISIONED"},
                "RetentionPeriodHours": 24,
                "OpenShardCount": self._virtual_shard_count,
                "EncryptionType": "KMS",
            }
        }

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
    ) -> None:
        meta = self._audit_metadata(op)
        if isinstance(self._native, pubsub_v1.PublisherClient) and callable(
            getattr(type(self._native), "_gapic_publish", None)
        ):
            try:
                self._native._gapic_publish(
                    request={
                        "topic": topic,
                        "messages": [
                            {"data": data, "ordering_key": pk, "attributes": attrs}
                            for data, pk, attrs in messages
                        ],
                    },
                    metadata=meta,
                )
            except Exception as exc:
                raise map_pubsub_error(exc) from exc
            return

        for data, pk, attrs in messages:
            try:
                self._native.publish(topic, data, ordering_key=pk, **attrs).result()
            except PublishToPausedOrderingKeyException as exc:
                if pk and hasattr(self._native, "resume_publish"):
                    self._resume_publish_quiet(topic, pk)
                    try:
                        self._native.publish(topic, data, ordering_key=pk, **attrs).result()
                        continue
                    except Exception as retry_exc:
                        self._resume_publish_quiet(topic, pk)
                        raise map_pubsub_error(retry_exc) from retry_exc
                raise map_pubsub_error(exc) from exc
            except Exception as exc:
                if pk:
                    self._resume_publish_quiet(topic, pk)
                raise map_pubsub_error(exc) from exc

    def put_record(
        self,
        *,
        Data: bytes | bytearray | memoryview | str,
        PartitionKey: str,
        StreamName: str | None = None,
        StreamARN: str | None = None,
        ExplicitHashKey: str | None = None,
        **_: Any,
    ) -> dict[str, Any]:
        name = _extract_stream_name(StreamName, StreamARN)
        raw = _coerce_bytes(Data)
        prepared = self._validate_and_prepare(PartitionKey, raw, ExplicitHashKey)
        topic = self._topic_path(name)
        first_shard = ""
        first_seq = ""
        messages: list[tuple[bytes, str, dict[str, str]]] = []
        for idx, (sh_idx, sh_id, pk, ehk, rec_data) in enumerate(prepared):
            seq = self._next_seq(sh_idx)
            attrs: dict[str, str] = {"_kin_shard": sh_id, "_kin_seq": seq}
            if ehk:
                attrs["_kin_ehk"] = ehk
            stamped = self._stamp_actor_attributes(attrs, "PutRecord")
            messages.append((rec_data, pk, stamped))
            if idx == 0:
                first_shard = sh_id
                first_seq = seq
        self._publish_messages(topic, messages, "PutRecord")
        return {"ShardId": first_shard, "SequenceNumber": first_seq, "EncryptionType": "KMS"}

    def put_records(
        self,
        *,
        Records: Sequence[Mapping[str, Any]],
        StreamName: str | None = None,
        StreamARN: str | None = None,
        **_: Any,
    ) -> dict[str, Any]:
        name = _extract_stream_name(StreamName, StreamARN)
        if not Records or len(Records) > MAX_BATCH_RECORDS:
            raise ValidationException(f"PutRecords requires 1..{MAX_BATCH_RECORDS} records.")
        total_bytes = 0
        prepared_entries: list[list[tuple[int, str, str, str, bytes]]] = []
        for entry in Records:
            pk = str(entry.get("PartitionKey", ""))
            raw = _coerce_bytes(entry.get("Data", b""))
            total_bytes += len(raw) + len(pk.encode("utf-8"))
            ehk = entry.get("ExplicitHashKey")
            prepared_entries.append(
                self._validate_and_prepare(pk, raw, str(ehk) if ehk is not None else None)
            )
        if total_bytes > MAX_BATCH_BYTES:
            raise InvalidArgumentException("PutRecords total batch size exceeds 5 MiB limit.")

        topic = self._topic_path(name)
        out_records: list[dict[str, str]] = []
        failed_count = 0
        for preps in prepared_entries:
            try:
                first_shard = ""
                first_seq = ""
                messages: list[tuple[bytes, str, dict[str, str]]] = []
                for idx, (sh_idx, sh_id, pk, ehk, rec_data) in enumerate(preps):
                    seq = self._next_seq(sh_idx)
                    attrs: dict[str, str] = {"_kin_shard": sh_id, "_kin_seq": seq}
                    if ehk:
                        attrs["_kin_ehk"] = ehk
                    stamped = self._stamp_actor_attributes(attrs, "PutRecords")
                    messages.append((rec_data, pk, stamped))
                    if idx == 0:
                        first_shard = sh_id
                        first_seq = seq
                self._publish_messages(topic, messages, "PutRecords")
                out_records.append({"ShardId": first_shard, "SequenceNumber": first_seq})
            except Exception as exc:
                mapped = map_pubsub_error(exc)
                failed_count += 1
                code = getattr(mapped, "code", "InternalFailure")
                out_records.append({"ErrorCode": code, "ErrorMessage": str(mapped)})
        return {"FailedRecordCount": failed_count, "Records": out_records, "EncryptionType": "KMS"}

    def get_shard_iterator(
        self,
        *,
        ShardId: str,
        ShardIteratorType: str,
        StreamName: str | None = None,
        StreamARN: str | None = None,
        StartingSequenceNumber: str | None = None,
        Timestamp: datetime.datetime | float | int | None = None,
        ConsumerName: str | None = None,
        **_: Any,
    ) -> dict[str, str]:
        name = _extract_stream_name(StreamName, StreamARN)
        sh_idx = parse_shard_index(ShardId)
        if sh_idx is None or sh_idx >= self._virtual_shard_count:
            raise InvalidArgumentException(f"Invalid ShardId {ShardId!r}")
        cname = ConsumerName or self._consumer_name
        sub = self._subscription_path(name, cname, ShardId)
        meta = self._audit_metadata("GetShardIterator")

        seek_time: datetime.datetime | None = None
        if ShardIteratorType == "LATEST":
            seek_time = datetime.datetime.now(datetime.timezone.utc)
        elif ShardIteratorType == "TRIM_HORIZON":
            seek_time = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=24)
        elif ShardIteratorType == "AT_TIMESTAMP":
            if Timestamp is None:
                raise InvalidArgumentException("Timestamp is required for AT_TIMESTAMP.")
            if isinstance(Timestamp, (int, float)):
                seek_time = datetime.datetime.fromtimestamp(float(Timestamp), tz=datetime.timezone.utc)
            else:
                seek_time = Timestamp.astimezone(datetime.timezone.utc)
        elif ShardIteratorType in ("AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER"):
            if not StartingSequenceNumber or not StartingSequenceNumber.isdigit():
                raise InvalidArgumentException("StartingSequenceNumber must be numeric.")
            parsed = parse_sequence_number(StartingSequenceNumber)
            if parsed is not None and parsed[1] > 0:
                seek_time = datetime.datetime.fromtimestamp(
                    (parsed[1] - 1000) / 1000.0, tz=datetime.timezone.utc
                )
        else:
            raise InvalidArgumentException(f"Unsupported ShardIteratorType: {ShardIteratorType!r}")

        if seek_time is not None:
            try:
                self._subscriber.seek(request={"subscription": sub, "time": seek_time}, metadata=meta)
            except Exception:
                pass

        tok = self._seal_iterator(
            {
                "s": name,
                "sh": ShardId,
                "c": cname,
                "t": ShardIteratorType,
                "seq": StartingSequenceNumber or "",
                "ts": int(seek_time.timestamp() * 1000) if seek_time else 0,
                "ack": "",
            }
        )
        return {"ShardIterator": tok}

    def get_records(
        self,
        *,
        ShardIterator: str,
        Limit: int = 100,
        **_: Any,
    ) -> dict[str, Any]:
        if Limit < 1 or Limit > 10_000:
            raise InvalidArgumentException("Limit must be between 1 and 10000.")
        tok = self._unseal_iterator(ShardIterator)
        stream_name = str(tok["s"])
        shard_id = str(tok["sh"])
        cname = str(tok.get("c") or self._consumer_name)
        sub = self._subscription_path(stream_name, cname, shard_id)
        meta = self._audit_metadata("GetRecords")

        prev_batch = str(tok.get("ack") or "")
        if prev_batch:
            with self._lock:
                ack_entry = self._pending_acks.pop(prev_batch, None)
            if ack_entry and ack_entry[1]:
                try:
                    self._subscriber.acknowledge(
                        request={"subscription": ack_entry[0], "ack_ids": ack_entry[1]},
                        metadata=meta,
                    )
                except Exception as exc:
                    raise map_pubsub_error(exc) from exc

        try:
            resp = self._subscriber.pull(
                request={"subscription": sub, "max_messages": Limit, "return_immediately": True},
                metadata=meta,
            )
        except Exception as exc:
            mapped = map_pubsub_error(exc)
            if isinstance(mapped, Exception) and getattr(mapped, "code", "") == "ServiceUnavailable":
                # DeadlineExceeded on empty return_immediately pull -> empty batch if deadline
                if "DeadlineExceeded" in type(exc).__name__ or "deadline" in str(exc).lower():
                    resp = None
                else:
                    raise mapped from exc
            else:
                raise mapped from exc

        records: list[dict[str, Any]] = []
        ack_ids: list[str] = []
        last_seq = str(tok.get("seq") or "")
        it_type = str(tok.get("t") or "TRIM_HORIZON")

        if resp is not None:
            for rm in getattr(resp, "received_messages", []) or []:
                msg = getattr(rm, "message", None)
                if msg is None:
                    continue
                attrs = dict(getattr(msg, "attributes", {}) or {})
                seq = attrs.get("_kin_seq") or str(getattr(msg, "message_id", ""))
                if it_type == "AT_SEQUENCE_NUMBER" and last_seq and seq < last_seq:
                    continue
                if it_type == "AFTER_SEQUENCE_NUMBER" and last_seq and seq <= last_seq:
                    continue
                data_bytes = bytes(getattr(msg, "data", b"") or b"")
                pk = str(getattr(msg, "ordering_key", "") or "")
                pub_time = getattr(msg, "publish_time", None)
                arrival = (
                    pub_time
                    if isinstance(pub_time, datetime.datetime)
                    else datetime.datetime.now(datetime.timezone.utc)
                )
                records.append(
                    {
                        "SequenceNumber": seq,
                        "ApproximateArrivalTimestamp": arrival,
                        "Data": data_bytes,
                        "PartitionKey": pk,
                        "EncryptionType": "KMS",
                    }
                )
                ack_ids.append(str(rm.ack_id))
                last_seq = seq

        next_ack = ""
        if ack_ids:
            try:
                self._subscriber.modify_ack_deadline(
                    request={"subscription": sub, "ack_ids": ack_ids, "ack_deadline_seconds": 60},
                    metadata=meta,
                )
            except Exception:
                pass
            next_ack = str(uuid.uuid4())
            with self._lock:
                self._pending_acks[next_ack] = (sub, ack_ids)

        next_tok = self._seal_iterator(
            {
                "s": stream_name,
                "sh": shard_id,
                "c": cname,
                "t": "AFTER_SEQUENCE_NUMBER" if records else it_type,
                "seq": last_seq,
                "ts": tok.get("ts", 0),
                "ack": next_ack,
            }
        )
        return {
            "Records": records,
            "NextShardIterator": next_tok,
            "MillisBehindLatest": 0,
        }

    def subscribe_to_shard(
        self,
        *,
        ConsumerARN: str,
        ShardId: str,
        StartingPosition: Mapping[str, Any],
        max_batches: int = 1,
    ) -> Iterator[dict[str, Any]]:
        stream_name, cname = _extract_consumer_name(ConsumerARN)
        it_resp = self.get_shard_iterator(
            StreamName=stream_name,
            ShardId=ShardId,
            ShardIteratorType=str(StartingPosition.get("Type", "TRIM_HORIZON")),
            StartingSequenceNumber=StartingPosition.get("SequenceNumber"),
            Timestamp=StartingPosition.get("Timestamp"),
            ConsumerName=cname,
        )
        iterator = it_resp["ShardIterator"]
        for _ in range(max_batches):
            batch = self.get_records(ShardIterator=iterator, Limit=100)
            iterator = batch["NextShardIterator"]
            recs = batch["Records"]
            cont_seq = recs[-1]["SequenceNumber"] if recs else str(StartingPosition.get("SequenceNumber") or "0")
            yield {
                "SubscribeToShardEvent": {
                    "Records": recs,
                    "ContinuationSequenceNumber": cont_seq,
                    "MillisBehindLatest": batch["MillisBehindLatest"],
                }
            }


KinesisClient = KinesisBridgeClient

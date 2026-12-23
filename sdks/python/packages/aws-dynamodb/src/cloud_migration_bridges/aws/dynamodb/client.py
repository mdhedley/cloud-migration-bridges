"""Stage 2 DynamoDBBridgeClient & DynamoDBBridgeResource backed by Cloud Firestore."""

from __future__ import annotations

import base64
import binascii
import os
import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from decimal import Decimal
from typing import Any

from cloud_migration_bridges.core import (
    AuditActor,
    AuditActorScope,
    AuthMode,
    BridgeClient,
    CompileResult,
    KeyRange,
    METADATA_REQUEST_REASON,
    SchemaMode,
    WasmKernelError,
    compile_query,
    enforce_residual_scan_limit,
    max_residual_scan_docs_from_env,
    parse_schema_mode,
    schema_mode_from_env,
)
from google.auth.credentials import AnonymousCredentials
from google.cloud import firestore

from ._expr import (
    apply_ddb_projection,
    apply_ddb_update_expression,
    compile_ddb_expression,
    eval_ddb_condition,
    eval_ddb_residual_stream,
    extract_partiql_table_name,
    map_wasm_error_to_ddb,
)
from .codec import (
    document_fields_to_item,
    encode_doc_key_component,
    encode_elen,
    encode_ordered_string_key,
    item_to_document_fields,
    marshal_plain_value,
    unmarshal_typed_item,
)
from .errors import (
    CancellationReason,
    ConditionalCheckFailedException,
    IdempotentParameterMismatchException,
    ResourceNotFoundException,
    TransactionCanceledException,
    ValidationException,
)

_CURRENT_REQUEST_REASON: ContextVar[str] = ContextVar(
    "cloud_migration_bridges_ddb_request_reason", default=""
)


def current_request_reason() -> str:
    """Return active x-goog-request-reason metadata for the current async task/thread."""
    return _CURRENT_REQUEST_REASON.get()


class _AuditedFirestoreClient(firestore.Client):
    """firestore.Client subclass attaching Layer 2 x-goog-request-reason per RPC."""

    @property
    def _rpc_metadata(self) -> list[tuple[str, str]]:
        base = list(super()._rpc_metadata)
        reason = _CURRENT_REQUEST_REASON.get()
        if reason:
            base.append((METADATA_REQUEST_REASON, reason))
        return base


def _make_firestore_client(
    project_id: str | None,
    database: str,
    emulator_host: str | None,
) -> firestore.Client:
    if emulator_host:
        os.environ.setdefault("FIRESTORE_EMULATOR_HOST", emulator_host)
    if os.environ.get("FIRESTORE_EMULATOR_HOST"):
        return _AuditedFirestoreClient(
            project=project_id or "emulator-project", database=database
        )
    try:
        return _AuditedFirestoreClient(project=project_id, database=database)
    except Exception:  # noqa: BLE001
        # Fallback to anonymous credentials when offline without GCE/ADC metadata server
        # so client instantiation and .native wiring stay deterministic in offline unit tests.
        return _AuditedFirestoreClient(
            project=project_id or "cloud-migration-bridges",
            database=database,
            credentials=AnonymousCredentials(),
        )


def _encode_key_av(av: dict[str, Any], *, is_sort_key: bool) -> str:
    if not isinstance(av, dict) or len(av) != 1:
        raise ValidationException("Key AttributeValue must be a single-key dict")
    if "S" in av:
        if not isinstance(av["S"], str):
            raise ValidationException("Key AttributeValue 'S' must be a string")
        s = av["S"]
        return encode_ordered_string_key(s) if is_sort_key else encode_doc_key_component(s)
    if "N" in av:
        if not isinstance(av["N"], str):
            raise ValidationException("Key AttributeValue 'N' must be a string")
        return encode_elen(av["N"])
    if "B" in av:
        raw = av["B"]
        if isinstance(raw, (bytes, bytearray)):
            return bytes(raw).hex()
        if not isinstance(raw, str):
            raise ValidationException("Key AttributeValue 'B' must be bytes or a base64 string")
        try:
            return base64.b64decode(raw, validate=True).hex()
        except (ValueError, binascii.Error) as exc:
            raise ValidationException(f"Invalid base64 in key AttributeValue 'B': {exc}") from exc
    raise ValidationException("Unsupported key AttributeValue type")


def _doc_id_for_key(key: dict[str, dict[str, Any]]) -> str:
    if not key:
        raise ValidationException("Key cannot be empty")
    if "PK" in key:
        pk = _encode_key_av(key["PK"], is_sort_key=False)
        if "SK" in key:
            sk = _encode_key_av(key["SK"], is_sort_key=True)
            return f"{pk}#~#{sk}"
        return pk

    # Generic deterministic single/composite key serialization when non-PK/SK names are used.
    parts: list[str] = []
    for idx, k in enumerate(sorted(key.keys())):
        parts.append(_encode_key_av(key[k], is_sort_key=idx > 0))
    return "#~#".join(parts)


def _infer_av_key_type(av: dict[str, Any]) -> str:
    if isinstance(av, dict):
        if "N" in av:
            return "N"
        if "B" in av:
            return "B"
    return "S"


def _effective_max_scan_docs() -> int:
    resolved_limit, unlimited = max_residual_scan_docs_from_env()
    return 0 if unlimited else resolved_limit


def _compute_fetch_limit(limit: int | None, max_scan_docs: int) -> int:
    if limit is not None and limit > 0:
        if max_scan_docs > 0 and limit > max_scan_docs:
            return max_scan_docs + 1
        return limit + 1
    if max_scan_docs > 0:
        return max_scan_docs + 1
    return 0


def _resolve_table_schema(
    table_name: str,
    table_schema: dict[str, Any] | None,
    *,
    kc_expr: str = "",
    exclusive_start_key: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    if table_schema is not None:
        return table_schema
    if not kc_expr and not exclusive_start_key:
        return None
    if exclusive_start_key:
        if "PK" in exclusive_start_key:
            schema: dict[str, Any] = {
                "name": table_name,
                "pk": {"name": "PK", "type": _infer_av_key_type(exclusive_start_key["PK"])},
            }
            if "SK" in exclusive_start_key:
                schema["sk"] = {"name": "SK", "type": _infer_av_key_type(exclusive_start_key["SK"])}
            return schema
        if "pk" in exclusive_start_key:
            schema = {
                "name": table_name,
                "pk": {"name": "pk", "type": _infer_av_key_type(exclusive_start_key["pk"])},
            }
            if "sk" in exclusive_start_key:
                schema["sk"] = {"name": "sk", "type": _infer_av_key_type(exclusive_start_key["sk"])}
            return schema
        keys = sorted(exclusive_start_key.keys())
        schema = {
            "name": table_name,
            "pk": {"name": keys[0], "type": _infer_av_key_type(exclusive_start_key[keys[0]])},
        }
        if len(keys) > 1:
            schema["sk"] = {"name": keys[1], "type": _infer_av_key_type(exclusive_start_key[keys[1]])}
        return schema
    if kc_expr and re.search(r"\bpk\b", kc_expr) and not re.search(r"\bPK\b", kc_expr):
        return {
            "name": table_name,
            "pk": {"name": "pk", "type": "S"},
            "sk": {"name": "sk", "type": "S"},
        }
    return {
        "name": table_name,
        "pk": {"name": "PK", "type": "S"},
        "sk": {"name": "SK", "type": "S"},
    }


def _extract_key_for_schema(
    item: dict[str, dict[str, Any]],
    schema: dict[str, Any] | None,
    index_name: str | None = None,
) -> dict[str, dict[str, Any]]:
    key: dict[str, dict[str, Any]] = {}
    if schema:
        pk_spec = schema.get("pk")
        sk_spec = schema.get("sk")
        if isinstance(pk_spec, dict) and pk_spec.get("name") in item:
            pk_name = str(pk_spec["name"])
            key[pk_name] = item[pk_name]
        if isinstance(sk_spec, dict) and sk_spec.get("name") in item:
            sk_name = str(sk_spec["name"])
            key[sk_name] = item[sk_name]
        if index_name:
            idx_spec = (schema.get("gsis") or {}).get(index_name) or (schema.get("lsis") or {}).get(index_name)
            if isinstance(idx_spec, dict):
                idx_pk = idx_spec.get("pk")
                idx_sk = idx_spec.get("sk")
                if isinstance(idx_pk, dict) and idx_pk.get("name") in item:
                    n = str(idx_pk["name"])
                    key[n] = item[n]
                if isinstance(idx_sk, dict) and idx_sk.get("name") in item:
                    n = str(idx_sk["name"])
                    key[n] = item[n]
        if key:
            return key
    if "PK" in item:
        key["PK"] = item["PK"]
        if "SK" in item:
            key["SK"] = item["SK"]
        return key
    if "pk" in item:
        key["pk"] = item["pk"]
        if "sk" in item:
            key["sk"] = item["sk"]
        return key
    return {}


def _doc_id_for_key_with_schema(
    key: dict[str, dict[str, Any]],
    schema: dict[str, Any] | None,
) -> str:
    if schema and isinstance(schema.get("pk"), dict):
        pk_name = str(schema["pk"]["name"])
        if pk_name in key:
            pk = _encode_key_av(key[pk_name], is_sort_key=False)
            sk_spec = schema.get("sk")
            if isinstance(sk_spec, dict):
                sk_name = str(sk_spec["name"])
                if sk_name in key:
                    return f"{pk}#~#{_encode_key_av(key[sk_name], is_sort_key=True)}"
            return pk
    return _doc_id_for_key(key)


def _matches_key_range(doc_id: str, kr: KeyRange) -> bool:
    if kr.prefix_id and not doc_id.startswith(kr.prefix_id):
        return False
    if kr.start_at and doc_id < kr.start_at:
        return False
    if kr.after_id and doc_id <= kr.after_id:
        return False
    if kr.end_at and doc_id > kr.end_at:
        return False
    if kr.end_before and doc_id >= kr.end_before:
        return False
    if kr.start_after:
        if kr.descending and doc_id >= kr.start_after:
            return False
        if not kr.descending and doc_id <= kr.start_after:
            return False
    return True


def _compare_scalar_av(a: dict[str, Any], b: dict[str, Any]) -> int:
    if "S" in a and "S" in b:
        sa, sb = str(a["S"]), str(b["S"])
        return -1 if sa < sb else (1 if sa > sb else 0)
    if "N" in a and "N" in b:
        da, db = Decimal(str(a["N"])), Decimal(str(b["N"]))
        return -1 if da < db else (1 if da > db else 0)
    if "B" in a and "B" in b:
        ba = bytes(a["B"]) if isinstance(a["B"], (bytes, bytearray)) else base64.b64decode(str(a["B"]))
        bb = bytes(b["B"]) if isinstance(b["B"], (bytes, bytearray)) else base64.b64decode(str(b["B"]))
        return -1 if ba < bb else (1 if ba > bb else 0)
    return 0


def _item_matches_key(item: dict[str, dict[str, Any]], key: dict[str, dict[str, Any]]) -> bool:
    for k, want in key.items():
        got = item.get(k)
        if got is None or got != want:
            return False
    return True


def _sort_key_for_schema(
    schema: dict[str, Any] | None,
    index_name: str | None = None,
) -> str | None:
    if not schema:
        return None
    if index_name:
        idx_spec = (schema.get("gsis") or {}).get(index_name) or (schema.get("lsis") or {}).get(index_name)
        if isinstance(idx_spec, dict) and isinstance(idx_spec.get("sk"), dict):
            return str(idx_spec["sk"]["name"])
        return None
    sk_spec = schema.get("sk")
    if isinstance(sk_spec, dict):
        return str(sk_spec["name"])
    return None


def _sort_scored_items(
    entries: list[tuple[str, dict[str, dict[str, Any]]]],
    *,
    sk_name: str | None,
    scan_forward: bool,
) -> None:
    from functools import cmp_to_key

    def _cmp(a: tuple[str, dict[str, dict[str, Any]]], b: tuple[str, dict[str, dict[str, Any]]]) -> int:
        cmp_val = 0
        if sk_name and sk_name in a[1] and sk_name in b[1]:
            cmp_val = _compare_scalar_av(a[1][sk_name], b[1][sk_name])
        if cmp_val == 0:
            cmp_val = -1 if a[0] < b[0] else (1 if a[0] > b[0] else 0)
        return cmp_val if scan_forward else -cmp_val

    entries.sort(key=cmp_to_key(_cmp))


class _FallbackTx:
    """Minimal transaction shim when an external fake firestore_client omits .transaction()."""

    def __init__(self) -> None:
        self._ops: list[Callable[[], None]] = []

    def set(self, doc_ref: Any, fields: dict[str, Any]) -> None:
        self._ops.append(lambda: doc_ref.set(fields))

    def delete(self, doc_ref: Any) -> None:
        self._ops.append(lambda: doc_ref.delete())

    def commit(self) -> None:
        for fn in self._ops:
            fn()


class DynamoDBBridgeClient(BridgeClient[firestore.Client]):
    """In-process Stage 2 DynamoDB typed client wrapping google.cloud.firestore.Client."""

    def __init__(
        self,
        *,
        project_id: str | None = None,
        database: str = "(default)",
        backend_profile: str = "FIRESTORE_ENTERPRISE",
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        firestore_client: firestore.Client | None = None,
        emulator_host: str | None = None,
        strict_item_limit: bool = True,
    ) -> None:
        resolved_mode = (
            schema_mode_from_env() if schema_mode is None else parse_schema_mode(schema_mode)
        )
        native_fs = (
            firestore_client
            if firestore_client is not None
            else _make_firestore_client(project_id, database, emulator_host)
        )
        super().__init__(
            native_fs,
            schema_mode=resolved_mode,
            bound_audit_actor=bound_audit_actor,
        )
        self.project_id = project_id
        self.database = database
        self.backend_profile = backend_profile
        self.strict_item_limit = strict_item_limit
        self._tx_tokens: dict[str, Any] = {}

    def _clone_with_actor(self, actor: AuditActor) -> DynamoDBBridgeClient:
        return DynamoDBBridgeClient(
            project_id=self.project_id,
            database=self.database,
            backend_profile=self.backend_profile,
            schema_mode=self.schema_mode,
            bound_audit_actor=actor,
            firestore_client=self.native,
            strict_item_limit=self.strict_item_limit,
        )

    @contextmanager
    def _audit_rpc_scope(self, op: str, table: str) -> Iterator[str]:
        headers = self.build_audit_headers(src_op=f"dynamodb.{op}", table=table)
        reason = headers.to_grpc_metadata().get(METADATA_REQUEST_REASON, "")
        token = _CURRENT_REQUEST_REASON.set(reason)
        try:
            yield reason
        finally:
            _CURRENT_REQUEST_REASON.reset(token)

    def _run_transaction(self, fn: Callable[[Any], Any]) -> Any:
        if hasattr(self.native, "transaction"):
            tx = self.native.transaction()

            @firestore.transactional
            def _runner(t: Any) -> Any:
                return fn(t)

            return _runner(tx)
        fallback = _FallbackTx()
        res = fn(fallback)
        fallback.commit()
        return res

    @staticmethod
    def _tx_get(doc_ref: Any, tx: Any) -> Any:
        if isinstance(tx, _FallbackTx):
            return doc_ref.get()
        return doc_ref.get(transaction=tx)

    def put_item(
        self,
        *,
        TableName: str,
        Item: dict[str, dict[str, Any]],
        ConditionExpression: str | None = None,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, dict[str, Any]] | None = None,
        ReturnValues: str = "NONE",
    ) -> dict[str, Any]:
        if not Item:
            raise ValidationException("Item cannot be empty")
        key_map = (
            {k: Item[k] for k in ("PK", "SK") if k in Item}
            or {next(iter(Item)): next(iter(Item.values()))}
        )
        key_id = _doc_id_for_key(key_map)
        fields = item_to_document_fields(
            Item, self.schema_mode, strict_item_limit=self.strict_item_limit
        )
        if ConditionExpression:
            compile_ddb_expression(
                filter_expr=ConditionExpression,
                names=ExpressionAttributeNames,
                values=ExpressionAttributeValues,
            )
        doc_ref = self.native.collection(TableName).document(key_id)

        with self._audit_rpc_scope("PutItem", TableName):
            if ConditionExpression or ReturnValues == "ALL_OLD":
                def _txn(tx: Any) -> dict[str, Any] | None:
                    snap = self._tx_get(doc_ref, tx)
                    exists = bool(snap.exists)
                    old_item = (
                        document_fields_to_item(snap.to_dict() or {}, self.schema_mode)
                        if exists
                        else None
                    )
                    if ConditionExpression and not eval_ddb_condition(
                        ConditionExpression,
                        old_item,
                        names=ExpressionAttributeNames,
                        values=ExpressionAttributeValues,
                        wire_items=True,
                    ):
                        raise ConditionalCheckFailedException(item=old_item)
                    tx.set(doc_ref, fields)
                    return old_item

                old_item = self._run_transaction(_txn)
            else:
                doc_ref.set(fields)
                old_item = None

        out: dict[str, Any] = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        if ReturnValues == "ALL_OLD" and old_item is not None:
            out["Attributes"] = old_item
        return out

    def get_item(
        self,
        *,
        TableName: str,
        Key: dict[str, dict[str, Any]],
        ConsistentRead: bool = False,
    ) -> dict[str, Any]:
        del ConsistentRead  # Strongly consistent by default on Firestore
        doc_ref = self.native.collection(TableName).document(_doc_id_for_key(Key))
        with self._audit_rpc_scope("GetItem", TableName):
            snap = doc_ref.get()
        out: dict[str, Any] = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        if snap.exists:
            out["Item"] = document_fields_to_item(snap.to_dict() or {}, self.schema_mode)
        return out

    def delete_item(
        self,
        *,
        TableName: str,
        Key: dict[str, dict[str, Any]],
        ConditionExpression: str | None = None,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, dict[str, Any]] | None = None,
        ReturnValues: str = "NONE",
    ) -> dict[str, Any]:
        if ConditionExpression:
            compile_ddb_expression(
                filter_expr=ConditionExpression,
                names=ExpressionAttributeNames,
                values=ExpressionAttributeValues,
            )
        doc_ref = self.native.collection(TableName).document(_doc_id_for_key(Key))
        with self._audit_rpc_scope("DeleteItem", TableName):
            if ConditionExpression or ReturnValues == "ALL_OLD":
                def _txn(tx: Any) -> dict[str, Any] | None:
                    snap = self._tx_get(doc_ref, tx)
                    exists = bool(snap.exists)
                    old_item = (
                        document_fields_to_item(snap.to_dict() or {}, self.schema_mode)
                        if exists
                        else None
                    )
                    if ConditionExpression and not eval_ddb_condition(
                        ConditionExpression,
                        old_item,
                        names=ExpressionAttributeNames,
                        values=ExpressionAttributeValues,
                        wire_items=True,
                    ):
                        raise ConditionalCheckFailedException(item=old_item)
                    if exists:
                        tx.delete(doc_ref)
                    return old_item

                old_item = self._run_transaction(_txn)
            else:
                doc_ref.delete()
                old_item = None

        out: dict[str, Any] = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        if ReturnValues == "ALL_OLD" and old_item is not None:
            out["Attributes"] = old_item
        return out

    def update_item(
        self,
        *,
        TableName: str,
        Key: dict[str, dict[str, Any]],
        UpdateExpression: str,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, dict[str, Any]] | None = None,
        ConditionExpression: str | None = None,
        ReturnValues: str = "NONE",
    ) -> dict[str, Any]:
        doc_ref = self.native.collection(TableName).document(_doc_id_for_key(Key))
        names = ExpressionAttributeNames or {}
        vals = ExpressionAttributeValues or {}
        if ConditionExpression:
            cond_names = {k: v for k, v in names.items() if k in ConditionExpression}
            cond_vals = {k: v for k, v in vals.items() if k in ConditionExpression}
            compile_ddb_expression(
                filter_expr=ConditionExpression,
                names=cond_names,
                values=cond_vals,
            )

        with self._audit_rpc_scope("UpdateItem", TableName):
            def _txn(tx: Any) -> tuple[dict[str, Any] | None, dict[str, dict[str, Any]]]:
                snap = self._tx_get(doc_ref, tx)
                exists = bool(snap.exists)
                old_item = (
                    document_fields_to_item(snap.to_dict() or {}, self.schema_mode)
                    if exists
                    else None
                )
                if ConditionExpression:
                    cond_names = {k: v for k, v in names.items() if k in ConditionExpression}
                    cond_vals = {k: v for k, v in vals.items() if k in ConditionExpression}
                    if not eval_ddb_condition(
                        ConditionExpression,
                        old_item,
                        names=cond_names,
                        values=cond_vals,
                        wire_items=True,
                    ):
                        raise ConditionalCheckFailedException(item=old_item)

                base_item = (
                    dict(old_item)
                    if old_item is not None
                    else {k: dict(v) for k, v in Key.items()}
                )
                current = apply_ddb_update_expression(
                    base_item,
                    UpdateExpression,
                    names=names,
                    values=vals,
                    check_unused_aliases=False,
                )
                tx.set(
                    doc_ref,
                    item_to_document_fields(
                        current, self.schema_mode, strict_item_limit=self.strict_item_limit
                    ),
                )
                return old_item, current

            old_item, current = self._run_transaction(_txn)

        out: dict[str, Any] = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        if ReturnValues == "ALL_NEW":
            out["Attributes"] = current
        elif ReturnValues == "ALL_OLD" and old_item is not None:
            out["Attributes"] = old_item
        return out

    def _scan_collection_range(
        self,
        collection_name: str,
        kr: KeyRange,
        *,
        max_scan_docs: int,
        limit: int | None,
    ) -> tuple[list[Any], bool]:
        fetch_limit = _compute_fetch_limit(limit, max_scan_docs)
        col = self.native.collection(collection_name)
        if hasattr(col, "where") and hasattr(col, "order_by") and hasattr(col, "limit"):
            q: Any = col
            if kr.prefix_id:
                q = q.where(
                    filter=firestore.FieldFilter("__name__", ">=", col.document(kr.prefix_id))
                ).where(
                    filter=firestore.FieldFilter("__name__", "<", col.document(kr.prefix_id + "\uf8ff"))
                )
            if kr.start_at:
                q = q.where(
                    filter=firestore.FieldFilter("__name__", ">=", col.document(kr.start_at))
                )
            if kr.after_id:
                q = q.where(
                    filter=firestore.FieldFilter("__name__", ">", col.document(kr.after_id))
                )
            if kr.end_at:
                q = q.where(
                    filter=firestore.FieldFilter("__name__", "<=", col.document(kr.end_at))
                )
            if kr.end_before:
                q = q.where(
                    filter=firestore.FieldFilter("__name__", "<", col.document(kr.end_before))
                )
            if kr.start_after:
                op = "<" if kr.descending else ">"
                q = q.where(
                    filter=firestore.FieldFilter("__name__", op, col.document(kr.start_after))
                )
            direction = firestore.Query.DESCENDING if kr.descending else firestore.Query.ASCENDING
            q = q.order_by("__name__", direction=direction)
            if fetch_limit > 0:
                q = q.limit(fetch_limit)
            snaps = list(q.stream())
        else:
            raw = [s for s in col.stream() if _matches_key_range(s.id, kr)]
            raw.sort(key=lambda s: s.id, reverse=kr.descending)
            snaps = raw[:fetch_limit] if fetch_limit > 0 else raw

        if max_scan_docs > 0 and len(snaps) > max_scan_docs:
            try:
                enforce_residual_scan_limit(len(snaps), max_scan_docs)
            except WasmKernelError as exc:
                raise map_wasm_error_to_ddb(exc) from exc

        has_more = False
        if limit is not None and limit > 0 and len(snaps) > limit:
            has_more = True
            snaps = snaps[:limit]
        return snaps, has_more

    def _compile_eval_plan(
        self,
        expr: str,
        names: dict[str, str],
        vals: dict[str, dict[str, Any]],
        fallback_plan: CompileResult,
        projection: str | None,
    ) -> tuple[CompileResult, dict[str, str], dict[str, dict[str, Any]]]:
        eval_names = {
            k: v
            for k, v in names.items()
            if re.search(rf"{re.escape(k)}(?![A-Za-z0-9_])", expr)
        }
        eval_vals = {
            k: v
            for k, v in vals.items()
            if re.search(rf"{re.escape(k)}(?![A-Za-z0-9_])", expr)
        }
        if not expr:
            return fallback_plan, eval_names, eval_vals
        eval_compile = compile_ddb_expression(
            filter_expr=expr,
            names=eval_names,
            values=eval_vals,
        )
        if projection:
            all_refs = sorted(set(eval_compile.referenced_fields) | set(fallback_plan.referenced_fields))
            eval_compile = replace(eval_compile, referenced_fields=all_refs)
        return eval_compile, eval_names, eval_vals

    def query(
        self,
        *,
        TableName: str,
        KeyConditionExpression: str | None = None,
        FilterExpression: str | None = None,
        ProjectionExpression: str | None = None,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, dict[str, Any]] | None = None,
        IndexName: str | None = None,
        ExclusiveStartKey: dict[str, dict[str, Any]] | None = None,
        Limit: int | None = None,
        ScanIndexForward: bool = True,
        Select: str | None = None,
        TableSchema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if Limit is not None and Limit <= 0:
            raise ValidationException("Limit must be greater than or equal to 1")
        names = ExpressionAttributeNames or {}
        vals = ExpressionAttributeValues or {}
        kc_expr = KeyConditionExpression or ""
        if not kc_expr and not FilterExpression and ":pk" in vals:
            kc_expr = "PK = :pk"

        schema_arg = _resolve_table_schema(
            TableName,
            TableSchema,
            kc_expr=kc_expr,
            exclusive_start_key=ExclusiveStartKey,
        )

        compile_res = compile_ddb_expression(
            filter_expr=FilterExpression or "",
            key_condition=kc_expr,
            projection=ProjectionExpression or "",
            names=names,
            values=vals,
            table_name=TableName,
            table_schema=schema_arg,
            index_name=IndexName or "",
            exclusive_start_key=ExclusiveStartKey,
            limit=Limit or 0,
            scan_forward=ScanIndexForward,
            select=Select or "",
        )

        max_scan_docs = _effective_max_scan_docs()
        plan = compile_res.pushdown_plan
        base_kr = plan.query.key_range
        collection_name = (
            base_kr.collection or plan.query.collection or TableName
            if IndexName
            else TableName
        )
        if not base_kr.collection:
            base_kr = replace(base_kr, collection=collection_name)
        if ExclusiveStartKey and not base_kr.start_after and not kc_expr:
            base_kr = replace(
                base_kr,
                start_after=_doc_id_for_key_with_schema(ExclusiveStartKey, schema_arg),
                descending=not ScanIndexForward,
            )
        elif not kc_expr and base_kr.descending != (not ScanIndexForward):
            base_kr = replace(base_kr, descending=not ScanIndexForward)

        sk_fallback = plan.fallback_reason == "unsupported_sk_hex_range"
        sup_x = plan.supplemental_x_range
        if sup_x is not None and not sup_x.collection:
            sup_x = replace(sup_x, collection=collection_name)

        range_has_more = False
        with self._audit_rpc_scope("Query", TableName):
            if sk_fallback:
                prefix_kr = KeyRange(
                    collection=collection_name,
                    prefix_id=base_kr.prefix_id,
                    descending=not ScanIndexForward,
                )
                snaps, range_has_more = self._scan_collection_range(
                    collection_name,
                    prefix_kr,
                    max_scan_docs=max_scan_docs,
                    limit=None,
                )
                seen_snaps = snaps
            else:
                primary_snaps, primary_more = self._scan_collection_range(
                    collection_name,
                    base_kr,
                    max_scan_docs=max_scan_docs,
                    limit=Limit,
                )
                range_has_more = primary_more
                if sup_x is not None:
                    x_snaps, x_more = self._scan_collection_range(
                        sup_x.collection,
                        sup_x,
                        max_scan_docs=max_scan_docs,
                        limit=Limit,
                    )
                    range_has_more = primary_more or x_more
                    by_id = {s.id: s for s in primary_snaps}
                    for s in x_snaps:
                        by_id[s.id] = s
                    seen_snaps = list(by_id.values())
                else:
                    seen_snaps = primary_snaps

        decoded_entries: list[tuple[str, dict[str, dict[str, Any]]]] = [
            (s.id, document_fields_to_item(s.to_dict() or {}, self.schema_mode))
            for s in seen_snaps
        ]

        if kc_expr:
            kc_compile, kc_names, kc_vals = self._compile_eval_plan(
                kc_expr, names, vals, compile_res, None
            )
            kc_matched_items = eval_ddb_residual_stream(
                (it for _, it in decoded_entries),
                dialect="ddb-expr",
                expr=kc_expr,
                compile_result=kc_compile,
                names=kc_names,
                values=kc_vals,
                wire_items=True,
                schema_mode=self.schema_mode,
            )
            # Re-attach doc IDs via key equality preserving order.
            remaining: dict[int, tuple[str, dict[str, dict[str, Any]]]] = {
                idx: entry for idx, entry in enumerate(decoded_entries)
            }
            entries: list[tuple[str, dict[str, dict[str, Any]]]] = []
            for matched_it in kc_matched_items:
                for idx, entry in list(remaining.items()):
                    if entry[1] == matched_it:
                        entries.append(entry)
                        del remaining[idx]
                        break
        else:
            entries = decoded_entries

        sk_name = _sort_key_for_schema(schema_arg, IndexName)
        if sk_fallback or sup_x is not None:
            _sort_scored_items(entries, sk_name=sk_name, scan_forward=ScanIndexForward)
            if ExclusiveStartKey:
                start_idx = -1
                for i, (_, it) in enumerate(entries):
                    if _item_matches_key(it, ExclusiveStartKey):
                        start_idx = i + 1
                        break
                if start_idx >= 0:
                    entries = entries[start_idx:]
                elif sup_x is not None and sk_name and sk_name in ExclusiveStartKey:
                    esk_sk = ExclusiveStartKey[sk_name]
                    cursor_id = _doc_id_for_key_with_schema(ExclusiveStartKey, schema_arg)
                    filtered_entries: list[tuple[str, dict[str, dict[str, Any]]]] = []
                    for doc_id, it in entries:
                        if sk_name in it:
                            cmp_val = _compare_scalar_av(it[sk_name], esk_sk)
                            if (ScanIndexForward and (cmp_val < 0 or (cmp_val == 0 and doc_id <= cursor_id))) or (
                                not ScanIndexForward and (cmp_val > 0 or (cmp_val == 0 and doc_id >= cursor_id))
                            ):
                                continue
                        filtered_entries.append((doc_id, it))
                    entries = filtered_entries

        # Pre-filter Limit window (matches AWS DynamoDB & Stage 1 handler_query.go).
        has_more = False
        window_entries = entries
        if Limit is not None:
            if len(entries) > Limit:
                has_more = True
                window_entries = entries[:Limit]
            elif len(entries) == Limit and range_has_more:
                has_more = True

        window_items = [it for _, it in window_entries]
        scanned_count = len(window_items)

        if FilterExpression:
            flt_compile, flt_names, flt_vals = self._compile_eval_plan(
                FilterExpression, names, vals, compile_res, ProjectionExpression
            )
            matched = eval_ddb_residual_stream(
                window_items,
                dialect="ddb-expr",
                expr=FilterExpression,
                compile_result=flt_compile,
                names=flt_names,
                values=flt_vals,
                wire_items=True,
                schema_mode=self.schema_mode,
            )
        else:
            matched = window_items

        if ProjectionExpression and (Select or "").upper() != "COUNT":
            matched = [apply_ddb_projection(it, ProjectionExpression, names) for it in matched]

        out: dict[str, Any] = {
            "Count": len(matched),
            "ScannedCount": scanned_count,
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        if (Select or "").upper() != "COUNT":
            out["Items"] = matched
        if has_more and window_items:
            lek = _extract_key_for_schema(window_items[-1], schema_arg, IndexName)
            if lek:
                out["LastEvaluatedKey"] = lek
        return out

    def scan(
        self,
        *,
        TableName: str,
        FilterExpression: str | None = None,
        ProjectionExpression: str | None = None,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, dict[str, Any]] | None = None,
        IndexName: str | None = None,
        ExclusiveStartKey: dict[str, dict[str, Any]] | None = None,
        Limit: int | None = None,
        Select: str | None = None,
        TableSchema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if Limit is not None and Limit <= 0:
            raise ValidationException("Limit must be greater than or equal to 1")
        names = ExpressionAttributeNames or {}
        vals = ExpressionAttributeValues or {}
        schema_arg = _resolve_table_schema(
            TableName,
            TableSchema,
            exclusive_start_key=ExclusiveStartKey,
        )
        compile_res = compile_ddb_expression(
            filter_expr=FilterExpression or "",
            projection=ProjectionExpression or "",
            names=names,
            values=vals,
            table_name=TableName,
            table_schema=schema_arg,
            index_name=IndexName or "",
            exclusive_start_key=ExclusiveStartKey,
            limit=Limit or 0,
            select=Select or "",
        )
        max_scan_docs = _effective_max_scan_docs()
        base_kr = compile_res.pushdown_plan.query.key_range
        collection_name = (
            base_kr.collection or compile_res.pushdown_plan.query.collection or TableName
            if IndexName
            else TableName
        )
        start_after = base_kr.start_after
        if ExclusiveStartKey and not start_after:
            start_after = _doc_id_for_key_with_schema(ExclusiveStartKey, schema_arg)
        scan_kr = KeyRange(
            collection=collection_name,
            prefix_id=base_kr.prefix_id,
            start_at=base_kr.start_at,
            after_id=base_kr.after_id,
            start_after=start_after,
            end_at=base_kr.end_at,
            end_before=base_kr.end_before,
            limit=Limit or 0,
            descending=False,
        )
        with self._audit_rpc_scope("Scan", TableName):
            snaps, range_has_more = self._scan_collection_range(
                collection_name,
                scan_kr,
                max_scan_docs=max_scan_docs,
                limit=Limit,
            )

        window_items = [
            document_fields_to_item(s.to_dict() or {}, self.schema_mode) for s in snaps
        ]
        has_more = range_has_more
        if Limit is not None and len(window_items) > Limit:
            has_more = True
            window_items = window_items[:Limit]
        scanned_count = len(window_items)

        flt_expr = FilterExpression or ""
        if flt_expr:
            flt_compile, eval_names, eval_vals = self._compile_eval_plan(
                flt_expr, names, vals, compile_res, ProjectionExpression
            )
            matched = eval_ddb_residual_stream(
                window_items,
                dialect="ddb-expr",
                expr=flt_expr,
                compile_result=flt_compile,
                names=eval_names,
                values=eval_vals,
                wire_items=True,
                schema_mode=self.schema_mode,
            )
        else:
            matched = window_items

        if ProjectionExpression and (Select or "").upper() != "COUNT":
            matched = [apply_ddb_projection(it, ProjectionExpression, names) for it in matched]

        out: dict[str, Any] = {
            "Count": len(matched),
            "ScannedCount": scanned_count,
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        if (Select or "").upper() != "COUNT":
            out["Items"] = matched
        if has_more and window_items:
            lek = _extract_key_for_schema(window_items[-1], schema_arg, IndexName)
            if lek:
                out["LastEvaluatedKey"] = lek
        return out

    def execute_statement(
        self,
        *,
        Statement: str,
        Parameters: list[dict[str, Any]] | None = None,
        ConsistentRead: bool = False,
    ) -> dict[str, Any]:
        """Execute a DynamoDB PartiQL SELECT statement via the Wasm query kernel."""
        del ConsistentRead
        params = Parameters or []
        try:
            compile_res = compile_query(
                {
                    "dialect": "ddb-partiql",
                    "query": Statement,
                    "params": params,
                }
            )
        except WasmKernelError as exc:
            raise map_wasm_error_to_ddb(exc) from exc

        table_name = extract_partiql_table_name(Statement)
        max_scan_docs = _effective_max_scan_docs()
        with self._audit_rpc_scope("ExecuteStatement", table_name):
            snaps, _ = self._scan_collection_range(
                table_name,
                KeyRange(collection=table_name),
                max_scan_docs=max_scan_docs,
                limit=None,
            )
        wire_docs = (
            document_fields_to_item(s.to_dict() or {}, self.schema_mode) for s in snaps
        )
        matched = eval_ddb_residual_stream(
            wire_docs,
            dialect="ddb-partiql",
            expr=Statement,
            compile_result=compile_res,
            params=params,
            wire_items=True,
            schema_mode=self.schema_mode,
        )
        return {
            "Items": matched,
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }

    def transact_write_items(
        self,
        *,
        TransactItems: list[dict[str, Any]],
        ClientRequestToken: str | None = None,
    ) -> dict[str, Any]:
        if ClientRequestToken:
            if ClientRequestToken in self._tx_tokens:
                if self._tx_tokens[ClientRequestToken] != TransactItems:
                    raise IdempotentParameterMismatchException()
                return {"ResponseMetadata": {"HTTPStatusCode": 200}}

        for entry in TransactItems:
            for op_key in ("Put", "Delete", "ConditionCheck"):
                if op_key in entry:
                    spec = entry[op_key]
                    cond = spec.get("ConditionExpression")
                    if cond:
                        compile_ddb_expression(
                            filter_expr=cond,
                            names=spec.get("ExpressionAttributeNames"),
                            values=spec.get("ExpressionAttributeValues"),
                        )

        with self._audit_rpc_scope("TransactWriteItems", "<transaction>"):
            def _txn(tx: Any) -> None:
                reasons: list[CancellationReason] = []
                failed = False
                staged: list[tuple[Any, dict[str, Any] | None]] = []
                for entry in TransactItems:
                    if "Put" in entry:
                        spec = entry["Put"]
                        tbl = spec["TableName"]
                        it = spec["Item"]
                        if not it:
                            raise ValidationException("Item cannot be empty")
                        key_map = (
                            {k: it[k] for k in ("PK", "SK") if k in it}
                            or {next(iter(it)): next(iter(it.values()))}
                        )
                        kid = _doc_id_for_key(key_map)
                        ref = self.native.collection(tbl).document(kid)
                        snap = self._tx_get(ref, tx)
                        old_it = (
                            document_fields_to_item(snap.to_dict() or {}, self.schema_mode)
                            if snap.exists
                            else None
                        )
                        cond = spec.get("ConditionExpression")
                        if cond and not eval_ddb_condition(
                            cond,
                            old_it,
                            names=spec.get("ExpressionAttributeNames"),
                            values=spec.get("ExpressionAttributeValues"),
                            wire_items=True,
                        ):
                            failed = True
                            reasons.append(CancellationReason("ConditionalCheckFailed", item=old_it))
                        else:
                            reasons.append(CancellationReason("None"))
                            staged.append(
                                (
                                    ref,
                                    item_to_document_fields(
                                        it, self.schema_mode, strict_item_limit=self.strict_item_limit
                                    ),
                                )
                            )
                    elif "Delete" in entry:
                        spec = entry["Delete"]
                        tbl = spec["TableName"]
                        kid = _doc_id_for_key(spec["Key"])
                        ref = self.native.collection(tbl).document(kid)
                        cond = spec.get("ConditionExpression")
                        if cond:
                            snap = self._tx_get(ref, tx)
                            old_it = (
                                document_fields_to_item(snap.to_dict() or {}, self.schema_mode)
                                if snap.exists
                                else None
                            )
                            if not eval_ddb_condition(
                                cond,
                                old_it,
                                names=spec.get("ExpressionAttributeNames"),
                                values=spec.get("ExpressionAttributeValues"),
                                wire_items=True,
                            ):
                                failed = True
                                reasons.append(CancellationReason("ConditionalCheckFailed", item=old_it))
                                continue
                        reasons.append(CancellationReason("None"))
                        staged.append((ref, None))
                    elif "ConditionCheck" in entry:
                        spec = entry["ConditionCheck"]
                        tbl = spec["TableName"]
                        kid = _doc_id_for_key(spec["Key"])
                        ref = self.native.collection(tbl).document(kid)
                        snap = self._tx_get(ref, tx)
                        old_it = (
                            document_fields_to_item(snap.to_dict() or {}, self.schema_mode)
                            if snap.exists
                            else None
                        )
                        cond = spec.get("ConditionExpression", "")
                        if cond and not eval_ddb_condition(
                            cond,
                            old_it,
                            names=spec.get("ExpressionAttributeNames"),
                            values=spec.get("ExpressionAttributeValues"),
                            wire_items=True,
                        ):
                            failed = True
                            reasons.append(CancellationReason("ConditionalCheckFailed", item=old_it))
                        else:
                            reasons.append(CancellationReason("None"))
                    else:
                        raise ValidationException("Unsupported TransactWriteItems action")

                if failed:
                    raise TransactionCanceledException(cancellation_reasons=reasons)

                for ref, fields in staged:
                    if fields is None:
                        tx.delete(ref)
                    else:
                        tx.set(ref, fields)

            self._run_transaction(_txn)

        if ClientRequestToken:
            self._tx_tokens[ClientRequestToken] = TransactItems
        return {"ResponseMetadata": {"HTTPStatusCode": 200}}


class DynamoDBBridgeTable:
    """boto3.resource('dynamodb').Table(name) compatible high-level wrapper."""

    def __init__(self, client: DynamoDBBridgeClient, name: str) -> None:
        self._client = client
        self.name = name

    @property
    def native(self) -> firestore.Client:
        return self._client.native

    @property
    def schema_mode(self) -> SchemaMode:
        return self._client.schema_mode

    def effective_audit_actor(self) -> AuditActor | None:
        return self._client.effective_audit_actor()

    def with_audit_actor(
        self,
        actor: AuditActor | str | None = None,
        *,
        oid: str = "",
        reason: str = "",
        oidc_token: str = "",
        tenant: str = "",
        src_op: str = "",
        trace_id: str = "",
        auth_mode: AuthMode | str = AuthMode.FEDERATED_PRINCIPAL,
        actor_verified: bool = False,
        cloud: str = "",
        arn: str = "",
        access_key_id: str = "",
    ) -> AuditActorScope[DynamoDBBridgeTable]:
        client_scope = self._client.with_audit_actor(
            actor,
            oid=oid,
            reason=reason,
            oidc_token=oidc_token,
            tenant=tenant,
            src_op=src_op,
            trace_id=trace_id,
            auth_mode=auth_mode,
            actor_verified=actor_verified,
            cloud=cloud,
            arn=arn,
            access_key_id=access_key_id,
        )
        return AuditActorScope(self, client_scope._actor)

    def for_audit_actor(
        self,
        actor: AuditActor | str | None = None,
        *,
        oid: str = "",
        reason: str = "",
        oidc_token: str = "",
        tenant: str = "",
        src_op: str = "",
        trace_id: str = "",
        auth_mode: AuthMode | str = AuthMode.FEDERATED_PRINCIPAL,
        actor_verified: bool = False,
        cloud: str = "",
        arn: str = "",
        access_key_id: str = "",
    ) -> DynamoDBBridgeTable:
        bound_client = self._client.for_audit_actor(
            actor,
            oid=oid,
            reason=reason,
            oidc_token=oidc_token,
            tenant=tenant,
            src_op=src_op,
            trace_id=trace_id,
            auth_mode=auth_mode,
            actor_verified=actor_verified,
            cloud=cloud,
            arn=arn,
            access_key_id=access_key_id,
        )
        return DynamoDBBridgeTable(bound_client, self.name)

    def put_item(self, *, Item: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        if not Item:
            raise ValidationException("Item cannot be empty")
        typed = {k: marshal_plain_value(v) for k, v in Item.items()}
        resp = self._client.put_item(TableName=self.name, Item=typed, **kwargs)
        if "Attributes" in resp:
            resp["Attributes"] = unmarshal_typed_item(resp["Attributes"])
        return resp

    def get_item(self, *, Key: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        typed_key = {k: marshal_plain_value(v) for k, v in Key.items()}
        resp = self._client.get_item(TableName=self.name, Key=typed_key, **kwargs)
        if "Item" in resp:
            resp["Item"] = unmarshal_typed_item(resp["Item"])
        return resp

    def delete_item(self, *, Key: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        typed_key = {k: marshal_plain_value(v) for k, v in Key.items()}
        resp = self._client.delete_item(TableName=self.name, Key=typed_key, **kwargs)
        if "Attributes" in resp:
            resp["Attributes"] = unmarshal_typed_item(resp["Attributes"])
        return resp

    def update_item(
        self,
        *,
        Key: dict[str, Any],
        UpdateExpression: str,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, Any] | None = None,
        ConditionExpression: str | None = None,
        ReturnValues: str = "NONE",
    ) -> dict[str, Any]:
        typed_key = {k: marshal_plain_value(v) for k, v in Key.items()}
        typed_vals = (
            {k: marshal_plain_value(v) for k, v in ExpressionAttributeValues.items()}
            if ExpressionAttributeValues is not None
            else None
        )
        resp = self._client.update_item(
            TableName=self.name,
            Key=typed_key,
            UpdateExpression=UpdateExpression,
            ExpressionAttributeNames=ExpressionAttributeNames,
            ExpressionAttributeValues=typed_vals,
            ConditionExpression=ConditionExpression,
            ReturnValues=ReturnValues,
        )
        if "Attributes" in resp:
            resp["Attributes"] = unmarshal_typed_item(resp["Attributes"])
        return resp

    def query(
        self,
        *,
        KeyConditionExpression: str | None = None,
        FilterExpression: str | None = None,
        ProjectionExpression: str | None = None,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, Any] | None = None,
        IndexName: str | None = None,
        ExclusiveStartKey: dict[str, Any] | None = None,
        Limit: int | None = None,
        ScanIndexForward: bool = True,
        Select: str | None = None,
        TableSchema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        typed_vals = (
            {k: marshal_plain_value(v) for k, v in ExpressionAttributeValues.items()}
            if ExpressionAttributeValues is not None
            else None
        )
        typed_esk = (
            {k: marshal_plain_value(v) for k, v in ExclusiveStartKey.items()}
            if ExclusiveStartKey is not None
            else None
        )
        resp = self._client.query(
            TableName=self.name,
            KeyConditionExpression=KeyConditionExpression,
            FilterExpression=FilterExpression,
            ProjectionExpression=ProjectionExpression,
            ExpressionAttributeNames=ExpressionAttributeNames,
            ExpressionAttributeValues=typed_vals,
            IndexName=IndexName,
            ExclusiveStartKey=typed_esk,
            Limit=Limit,
            ScanIndexForward=ScanIndexForward,
            Select=Select,
            TableSchema=TableSchema,
        )
        if "Items" in resp:
            resp["Items"] = [unmarshal_typed_item(it) for it in resp.get("Items", [])]
        if "LastEvaluatedKey" in resp:
            resp["LastEvaluatedKey"] = unmarshal_typed_item(resp["LastEvaluatedKey"])
        return resp

    def scan(
        self,
        *,
        FilterExpression: str | None = None,
        ProjectionExpression: str | None = None,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, Any] | None = None,
        IndexName: str | None = None,
        ExclusiveStartKey: dict[str, Any] | None = None,
        Limit: int | None = None,
        Select: str | None = None,
        TableSchema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        typed_vals = (
            {k: marshal_plain_value(v) for k, v in ExpressionAttributeValues.items()}
            if ExpressionAttributeValues is not None
            else None
        )
        typed_esk = (
            {k: marshal_plain_value(v) for k, v in ExclusiveStartKey.items()}
            if ExclusiveStartKey is not None
            else None
        )
        resp = self._client.scan(
            TableName=self.name,
            FilterExpression=FilterExpression,
            ProjectionExpression=ProjectionExpression,
            ExpressionAttributeNames=ExpressionAttributeNames,
            ExpressionAttributeValues=typed_vals,
            IndexName=IndexName,
            ExclusiveStartKey=typed_esk,
            Limit=Limit,
            Select=Select,
            TableSchema=TableSchema,
        )
        if "Items" in resp:
            resp["Items"] = [unmarshal_typed_item(it) for it in resp.get("Items", [])]
        if "LastEvaluatedKey" in resp:
            resp["LastEvaluatedKey"] = unmarshal_typed_item(resp["LastEvaluatedKey"])
        return resp


class DynamoDBBridgeResource:
    """Drop-in replacement for boto3.resource('dynamodb')."""

    def __init__(self, **kwargs: Any) -> None:
        self._client = DynamoDBBridgeClient(**kwargs)

    @property
    def native(self) -> firestore.Client:
        return self._client.native

    @property
    def client(self) -> DynamoDBBridgeClient:
        return self._client

    def Table(self, name: str) -> DynamoDBBridgeTable:
        if not name:
            raise ResourceNotFoundException("Table name cannot be empty")
        return DynamoDBBridgeTable(self._client, name)

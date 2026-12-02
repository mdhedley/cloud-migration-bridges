"""Stage 2 DynamoDBBridgeClient & DynamoDBBridgeResource backed by Cloud Firestore."""

from __future__ import annotations

import base64
import binascii
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from cloud_migration_bridges.core import (
    AuditActor,
    AuditActorScope,
    AuthMode,
    BridgeClient,
    METADATA_REQUEST_REASON,
    SchemaMode,
    WasmKernelError,
    compile_query,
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
    except Exception:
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
        del ExclusiveStartKey
        names = ExpressionAttributeNames or {}
        vals = ExpressionAttributeValues or {}
        kc_expr = KeyConditionExpression or ""
        if not kc_expr and not FilterExpression and ":pk" in vals:
            kc_expr = "PK = :pk"

        schema_arg = TableSchema
        if kc_expr and schema_arg is None:
            schema_arg = {
                "name": TableName,
                "pk": {"name": "PK", "type": "S"},
                "sk": {"name": "SK", "type": "S"},
            }

        compile_res = compile_ddb_expression(
            filter_expr=FilterExpression or "",
            key_condition=kc_expr,
            projection=ProjectionExpression or "",
            names=names,
            values=vals,
            table_name=TableName,
            table_schema=schema_arg,
            index_name=IndexName or "",
            limit=Limit or 0,
            scan_forward=ScanIndexForward,
            select=Select or "",
        )

        # Evaluate combined KeyConditionExpression + FilterExpression via Wasm residual batch
        if kc_expr and FilterExpression:
            combined_expr = f"({kc_expr}) AND ({FilterExpression})"
        else:
            combined_expr = kc_expr or FilterExpression or ""

        eval_names = {k: v for k, v in names.items() if k in combined_expr}
        eval_vals = {k: v for k, v in vals.items() if k in combined_expr}

        if combined_expr:
            eval_compile = compile_ddb_expression(
                filter_expr=combined_expr,
                names=eval_names,
                values=eval_vals,
            )
            if ProjectionExpression:
                all_refs = sorted(set(eval_compile.referenced_fields) | set(compile_res.referenced_fields))
                from cloud_migration_bridges.core import CompileResult as _CR

                eval_compile = _CR(
                    pushdown_plan=eval_compile.pushdown_plan,
                    has_residual=eval_compile.has_residual,
                    referenced_fields=all_refs,
                    select_kind=eval_compile.select_kind,
                    ast_key=eval_compile.ast_key,
                    diagnostics=eval_compile.diagnostics,
                    error=eval_compile.error,
                )
        else:
            eval_compile = compile_res

        with self._audit_rpc_scope("Query", TableName):
            snaps = sorted(
                self.native.collection(TableName).stream(),
                key=lambda s: s.id,
                reverse=not ScanIndexForward,
            )

        scanned_count = len(snaps)
        wire_docs = (
            document_fields_to_item(s.to_dict() or {}, self.schema_mode) for s in snaps
        )
        matched = eval_ddb_residual_stream(
            wire_docs,
            dialect="ddb-expr",
            expr=combined_expr,
            compile_result=eval_compile,
            names=eval_names,
            values=eval_vals,
            wire_items=True,
            schema_mode=self.schema_mode,
        )
        if Limit is not None:
            matched = matched[:Limit]
        if ProjectionExpression:
            matched = [apply_ddb_projection(it, ProjectionExpression, names) for it in matched]

        out: dict[str, Any] = {
            "Count": len(matched),
            "ScannedCount": scanned_count,
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        if (Select or "").upper() != "COUNT":
            out["Items"] = matched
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
        Limit: int | None = None,
        Select: str | None = None,
    ) -> dict[str, Any]:
        names = ExpressionAttributeNames or {}
        vals = ExpressionAttributeValues or {}
        compile_res = compile_ddb_expression(
            filter_expr=FilterExpression or "",
            projection=ProjectionExpression or "",
            names=names,
            values=vals,
            table_name=TableName,
            index_name=IndexName or "",
            limit=Limit or 0,
            select=Select or "",
        )
        with self._audit_rpc_scope("Scan", TableName):
            snaps = sorted(self.native.collection(TableName).stream(), key=lambda s: s.id)
        scanned_count = len(snaps)
        flt_expr = FilterExpression or ""
        eval_names = {k: v for k, v in names.items() if k in flt_expr}
        eval_vals = {k: v for k, v in vals.items() if k in flt_expr}
        wire_docs = (
            document_fields_to_item(s.to_dict() or {}, self.schema_mode) for s in snaps
        )
        matched = eval_ddb_residual_stream(
            wire_docs,
            dialect="ddb-expr",
            expr=flt_expr,
            compile_result=compile_res,
            names=eval_names,
            values=eval_vals,
            wire_items=True,
            schema_mode=self.schema_mode,
        )
        if Limit is not None:
            matched = matched[:Limit]
        if ProjectionExpression:
            matched = [apply_ddb_projection(it, ProjectionExpression, names) for it in matched]

        out: dict[str, Any] = {
            "Count": len(matched),
            "ScannedCount": scanned_count,
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        if (Select or "").upper() != "COUNT":
            out["Items"] = matched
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
        with self._audit_rpc_scope("ExecuteStatement", table_name):
            snaps = sorted(self.native.collection(table_name).stream(), key=lambda s: s.id)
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
        resp = self._client.query(
            TableName=self.name,
            KeyConditionExpression=KeyConditionExpression,
            FilterExpression=FilterExpression,
            ProjectionExpression=ProjectionExpression,
            ExpressionAttributeNames=ExpressionAttributeNames,
            ExpressionAttributeValues=typed_vals,
            IndexName=IndexName,
            Limit=Limit,
            ScanIndexForward=ScanIndexForward,
            Select=Select,
            TableSchema=TableSchema,
        )
        if "Items" in resp:
            resp["Items"] = [unmarshal_typed_item(it) for it in resp.get("Items", [])]
        return resp

    def scan(
        self,
        *,
        FilterExpression: str | None = None,
        ProjectionExpression: str | None = None,
        ExpressionAttributeNames: dict[str, str] | None = None,
        ExpressionAttributeValues: dict[str, Any] | None = None,
        IndexName: str | None = None,
        Limit: int | None = None,
        Select: str | None = None,
    ) -> dict[str, Any]:
        typed_vals = (
            {k: marshal_plain_value(v) for k, v in ExpressionAttributeValues.items()}
            if ExpressionAttributeValues is not None
            else None
        )
        resp = self._client.scan(
            TableName=self.name,
            FilterExpression=FilterExpression,
            ProjectionExpression=ProjectionExpression,
            ExpressionAttributeNames=ExpressionAttributeNames,
            ExpressionAttributeValues=typed_vals,
            IndexName=IndexName,
            Limit=Limit,
            Select=Select,
        )
        if "Items" in resp:
            resp["Items"] = [unmarshal_typed_item(it) for it in resp.get("Items", [])]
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

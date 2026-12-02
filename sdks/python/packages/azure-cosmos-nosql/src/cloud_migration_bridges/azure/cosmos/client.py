"""Stage 2 GcpCosmosClient, DatabaseProxy, and ContainerProxy backed by Cloud Firestore."""

from __future__ import annotations

import os
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from cloud_migration_bridges.core import (
    AuditActor,
    AuditActorScope,
    BridgeClient,
    METADATA_REQUEST_REASON,
    SchemaMode,
    max_residual_scan_docs_from_env,
    parse_schema_mode,
    schema_mode_from_env,
)
from google.auth.credentials import AnonymousCredentials
from google.cloud import firestore

from .codec import (
    OVERFLOW_COLLECTION,
    apply_cosmos_patch,
    compile_cosmos_sql_query,
    cosmos_doc_id,
    document_fields_to_cosmos_item,
    encode_cosmos_document_with_overflow,
    encode_doc_key_component,
    execute_cosmos_sql_stream,
    format_cosmos_etag,
    is_doc_expired,
    parse_cosmos_etag,
    strip_system_fields,
)
from .errors import (
    CosmosBadRequestError,
    CosmosBatchError,
    CosmosBridgeError,
    CosmosPreconditionFailedError,
    CosmosResourceExistsError,
    CosmosResourceNotFoundError,
)

_CURRENT_REQUEST_REASON: ContextVar[str] = ContextVar(
    "cloud_migration_bridges_cosmos_request_reason", default=""
)


def current_request_reason() -> str:
    return _CURRENT_REQUEST_REASON.get()


class _AuditedFirestoreClient(firestore.Client):
    """firestore.Client subclass propagating Layer 2 x-goog-request-reason per RPC."""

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
        return _AuditedFirestoreClient(
            project=project_id or "cloud-migration-bridges",
            database=database,
            credentials=AnonymousCredentials(),
        )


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


def _run_firestore_tx(native: Any, fn: Callable[[Any], Any]) -> Any:
    tx_factory = getattr(native, "transaction", None)
    if callable(tx_factory):
        tx = tx_factory()
        if hasattr(tx, "_begin") and hasattr(tx, "_commit") and hasattr(tx, "_rollback"):
            @firestore.transactional
            def _runner(t: Any) -> Any:
                return fn(t)

            return _runner(tx)
    fb = _FallbackTx()
    res = fn(fb)
    fb.commit()
    return res


def _tx_get_snap(doc_ref: Any, tx: Any) -> Any:
    if isinstance(tx, _FallbackTx):
        return doc_ref.get()
    return doc_ref.get(transaction=tx)


def _snap_update_ns(snap: Any) -> int:
    ts = getattr(snap, "update_time", None)
    if ts is None:
        return time.time_ns()
    if hasattr(ts, "timestamp"):
        return int(ts.timestamp() * 1_000_000_000)
    return time.time_ns()


class GcpCosmosClient(BridgeClient[firestore.Client]):
    """Drop-in Stage 2 replacement for azure.cosmos.CosmosClient backed by Cloud Firestore."""

    def __init__(
        self,
        firestore_client: firestore.Client | None = None,
        *,
        project_id: str | None = None,
        database_id: str = "(default)",
        emulator_host: str | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
        overflow_mode: str = "AUTO_CHUNK",
        strict_limit: bool = True,
    ) -> None:
        native = firestore_client or _make_firestore_client(project_id, database_id, emulator_host)
        if schema_mode is None:
            resolved_mode = schema_mode_from_env()
        elif isinstance(schema_mode, str):
            resolved_mode = parse_schema_mode(schema_mode)
        else:
            resolved_mode = schema_mode
        super().__init__(native, schema_mode=resolved_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._database_id = database_id
        self._overflow_mode = overflow_mode
        self._strict_limit = strict_limit

    def _clone_with_actor(self, actor: AuditActor) -> GcpCosmosClient:
        return GcpCosmosClient(
            self._native,
            project_id=self._project_id,
            database_id=self._database_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
            overflow_mode=self._overflow_mode,
            strict_limit=self._strict_limit,
        )

    def get_database_client(self, database: str) -> GcpDatabaseProxy:
        return GcpDatabaseProxy(self, database)

    @contextmanager
    def _audit_rpc_scope(self, op: str, container: str) -> Iterator[None]:
        headers = self.build_audit_headers(src_op=f"cosmos.{op}", collection=container)
        token = _CURRENT_REQUEST_REASON.set(headers.request_reason)
        try:
            yield
        finally:
            _CURRENT_REQUEST_REASON.reset(token)

    def _run_tx(self, fn: Callable[[Any], Any]) -> Any:
        return _run_firestore_tx(self._native, fn)


class GcpDatabaseProxy:
    def __init__(self, client: GcpCosmosClient, database_id: str) -> None:
        self._client = client
        self.id = database_id

    @property
    def native(self) -> firestore.Client:
        return self._client.native

    def get_container_client(self, container: str) -> GcpContainerProxy:
        return GcpContainerProxy(self._client, self.id, container)


class GcpContainerProxy:
    """Drop-in Stage 2 replacement for azure.cosmos.ContainerProxy with exact collection mapping."""

    def __init__(self, client: GcpCosmosClient, database_id: str, container_id: str) -> None:
        self._client = client
        self.database_id = database_id
        self.id = container_id

    @property
    def native(self) -> firestore.Client:
        return self._client.native

    @property
    def schema_mode(self) -> SchemaMode:
        return self._client.schema_mode

    def with_audit_actor(
        self,
        actor: AuditActor | str,
        *,
        oid: str = "",
        reason: str = "",
        oidc_token: str = "",
        tenant: str = "",
    ) -> AuditActorScope:
        return self._client.with_audit_actor(
            actor, oid=oid, reason=reason, oidc_token=oidc_token, tenant=tenant
        )

    def for_audit_actor(
        self,
        actor: AuditActor | str,
        *,
        oid: str = "",
        reason: str = "",
        oidc_token: str = "",
        tenant: str = "",
    ) -> GcpContainerProxy:
        child = self._client.for_audit_actor(
            actor, oid=oid, reason=reason, oidc_token=oidc_token, tenant=tenant
        )
        return GcpContainerProxy(child, self.database_id, self.id)

    def _read_raw(self, doc_id: str, tx: Any | None = None) -> tuple[dict[str, Any] | None, int]:
        ref = self.native.collection(self.id).document(doc_id)
        snap = ref.get() if tx is None else _tx_get_snap(ref, tx)
        if not getattr(snap, "exists", False):
            return None, 0
        fields = snap.to_dict()
        if is_doc_expired(fields):
            return None, 0
        return fields, _snap_update_ns(snap)

    def _fetch_overflow_chunk(self, chunk_id: str, tx: Any | None = None) -> dict[str, Any] | None:
        ref = self.native.collection(OVERFLOW_COLLECTION).document(chunk_id)
        snap = ref.get() if tx is None else _tx_get_snap(ref, tx)
        if not getattr(snap, "exists", False):
            return None
        return snap.to_dict()

    def _save_with_overflow(
        self,
        doc_id: str,
        fields: dict[str, Any],
        overflow_docs: list[tuple[str, dict[str, Any]]],
    ) -> None:
        if not overflow_docs:
            self.native.collection(self.id).document(doc_id).set(fields)
            return

        def _txn(tx: Any) -> None:
            tx.set(self.native.collection(self.id).document(doc_id), fields)
            for chunk_id, chunk_fields in overflow_docs:
                tx.set(self.native.collection(OVERFLOW_COLLECTION).document(chunk_id), chunk_fields)

        self._client._run_tx(_txn)

    def create_item(self, body: dict[str, Any], *, partition_key: Any = None) -> dict[str, Any]:
        pk = partition_key if partition_key is not None else body.get("pk")
        item_id = body.get("id")
        if not isinstance(item_id, str) or not item_id.strip():
            raise CosmosBadRequestError("Document must contain a non-empty string 'id'")
        doc_id = cosmos_doc_id(pk, item_id)
        with self._client._audit_rpc_scope("CreateItem", self.id):
            existing, _ = self._read_raw(doc_id)
            if existing is not None:
                raise CosmosResourceExistsError(f"Entity {item_id!r} already exists")
            fields, overflow_docs = encode_cosmos_document_with_overflow(
                body,
                pk,
                self.id,
                doc_id,
                self.schema_mode,
                overflow_mode=self._client._overflow_mode,
                strict_limit=self._client._strict_limit,
            )
            self._save_with_overflow(doc_id, fields, overflow_docs)
            saved, ns = self._read_raw(doc_id)
            return document_fields_to_cosmos_item(
                saved or fields,
                database_id=self.database_id,
                container_id=self.id,
                doc_id=doc_id,
                update_time_ns=ns or time.time_ns(),
                fetch_chunk=self._fetch_overflow_chunk,
            )

    def upsert_item(self, body: dict[str, Any], *, partition_key: Any = None) -> dict[str, Any]:
        pk = partition_key if partition_key is not None else body.get("pk")
        item_id = body.get("id")
        if not isinstance(item_id, str) or not item_id.strip():
            raise CosmosBadRequestError("Document must contain a non-empty string 'id'")
        doc_id = cosmos_doc_id(pk, item_id)
        with self._client._audit_rpc_scope("UpsertItem", self.id):
            fields, overflow_docs = encode_cosmos_document_with_overflow(
                body,
                pk,
                self.id,
                doc_id,
                self.schema_mode,
                overflow_mode=self._client._overflow_mode,
                strict_limit=self._client._strict_limit,
            )
            self._save_with_overflow(doc_id, fields, overflow_docs)
            saved, ns = self._read_raw(doc_id)
            return document_fields_to_cosmos_item(
                saved or fields,
                database_id=self.database_id,
                container_id=self.id,
                doc_id=doc_id,
                update_time_ns=ns or time.time_ns(),
                fetch_chunk=self._fetch_overflow_chunk,
            )

    def read_item(self, item: str, *, partition_key: Any) -> dict[str, Any]:
        doc_id = cosmos_doc_id(partition_key, item)
        with self._client._audit_rpc_scope("ReadItem", self.id):
            fields, ns = self._read_raw(doc_id)
            if fields is None:
                raise CosmosResourceNotFoundError(f"Item {item!r} not found")
            return document_fields_to_cosmos_item(
                fields,
                database_id=self.database_id,
                container_id=self.id,
                doc_id=doc_id,
                update_time_ns=ns,
                fetch_chunk=self._fetch_overflow_chunk,
            )

    def replace_item(
        self,
        item: str,
        body: dict[str, Any],
        *,
        partition_key: Any = None,
        etag: str | None = None,
    ) -> dict[str, Any]:
        pk = partition_key if partition_key is not None else body.get("pk")
        doc_id = cosmos_doc_id(pk, item)
        with self._client._audit_rpc_scope("ReplaceItem", self.id):
            existing, cur_ns = self._read_raw(doc_id)
            if existing is None:
                raise CosmosResourceNotFoundError(f"Item {item!r} not found")
            if etag is not None and etag != "*":
                if parse_cosmos_etag(etag) != cur_ns:
                    raise CosmosPreconditionFailedError("ETag mismatch")
            fields, overflow_docs = encode_cosmos_document_with_overflow(
                body,
                pk,
                self.id,
                doc_id,
                self.schema_mode,
                overflow_mode=self._client._overflow_mode,
                strict_limit=self._client._strict_limit,
            )
            self._save_with_overflow(doc_id, fields, overflow_docs)
            saved, ns = self._read_raw(doc_id)
            return document_fields_to_cosmos_item(
                saved or fields,
                database_id=self.database_id,
                container_id=self.id,
                doc_id=doc_id,
                update_time_ns=ns or time.time_ns(),
                fetch_chunk=self._fetch_overflow_chunk,
            )

    def patch_item(
        self,
        item: str,
        partition_key: Any,
        patch_operations: list[dict[str, Any]],
        *,
        filter_predicate: str | None = None,
        etag: str | None = None,
    ) -> dict[str, Any]:
        doc_id = cosmos_doc_id(partition_key, item)
        with self._client._audit_rpc_scope("PatchItem", self.id):
            existing, cur_ns = self._read_raw(doc_id)
            if existing is None:
                raise CosmosResourceNotFoundError(f"Item {item!r} not found")
            if etag is not None and etag != "*":
                if parse_cosmos_etag(etag) != cur_ns:
                    raise CosmosPreconditionFailedError("ETag mismatch")
            decoded = document_fields_to_cosmos_item(
                existing,
                database_id=self.database_id,
                container_id=self.id,
                doc_id=doc_id,
                update_time_ns=cur_ns,
                fetch_chunk=self._fetch_overflow_chunk,
            )
            patched = apply_cosmos_patch(strip_system_fields(decoded), patch_operations, condition=filter_predicate)
            fields, overflow_docs = encode_cosmos_document_with_overflow(
                patched,
                partition_key,
                self.id,
                doc_id,
                self.schema_mode,
                overflow_mode=self._client._overflow_mode,
                strict_limit=self._client._strict_limit,
            )
            self._save_with_overflow(doc_id, fields, overflow_docs)
            saved, ns = self._read_raw(doc_id)
            return document_fields_to_cosmos_item(
                saved or fields,
                database_id=self.database_id,
                container_id=self.id,
                doc_id=doc_id,
                update_time_ns=ns or time.time_ns(),
                fetch_chunk=self._fetch_overflow_chunk,
            )

    def delete_item(self, item: str, *, partition_key: Any, etag: str | None = None) -> None:
        doc_id = cosmos_doc_id(partition_key, item)
        with self._client._audit_rpc_scope("DeleteItem", self.id):
            existing, cur_ns = self._read_raw(doc_id)
            if existing is None:
                raise CosmosResourceNotFoundError(f"Item {item!r} not found")
            if etag is not None and etag != "*":
                if parse_cosmos_etag(etag) != cur_ns:
                    raise CosmosPreconditionFailedError("ETag mismatch")
            self.native.collection(self.id).document(doc_id).delete()

    def query_items(
        self,
        query: str,
        *,
        parameters: list[dict[str, Any]] | None = None,
        partition_key: Any = None,
    ) -> list[Any]:
        pk_prefix: str | None = None
        if partition_key is not None:
            pk_prefix = f"{encode_doc_key_component(str(partition_key))}#~#"
        resolved_limit, unlimited = max_residual_scan_docs_from_env()
        effective_limit = 0 if unlimited else resolved_limit

        compiled = compile_cosmos_sql_query(
            query,
            parameters=parameters,
            container_id=self.id,
            partition_key=partition_key,
            schema_mode=self.schema_mode,
            max_scan_docs=effective_limit,
        )

        with self._client._audit_rpc_scope("QueryItems", self.id):
            col = self.native.collection(self.id)

            def _iter_docs() -> Iterator[dict[str, Any]]:
                for snap in col.stream():
                    if not getattr(snap, "exists", True):
                        continue
                    fields = snap.to_dict()
                    if is_doc_expired(fields):
                        continue
                    snap_id = str(getattr(snap, "id", "") or "")
                    if pk_prefix is not None and "#~#" in snap_id:
                        if not snap_id.startswith(pk_prefix):
                            continue
                    doc = document_fields_to_cosmos_item(
                        fields or {},
                        database_id=self.database_id,
                        container_id=self.id,
                        doc_id=snap_id,
                        update_time_ns=_snap_update_ns(snap),
                        fetch_chunk=self._fetch_overflow_chunk,
                    )
                    if pk_prefix is not None and "#~#" not in snap_id and doc.get("pk") != partition_key:
                        continue
                    yield doc

            return execute_cosmos_sql_stream(
                query,
                _iter_docs(),
                parameters,
                container_id=self.id,
                partition_key=partition_key,
                schema_mode=SchemaMode.BILINGUAL_NATIVE,
                max_scan_docs=effective_limit,
                compile_result=compiled,
            )

    def execute_transactional_batch(
        self,
        batch_operations: list[tuple[str, tuple[Any, ...]] | dict[str, Any]],
        *,
        partition_key: Any,
    ) -> list[dict[str, Any]]:
        if not batch_operations or len(batch_operations) > 100:
            raise CosmosBadRequestError("TransactionalBatch must contain 1..100 operations")

        with self._client._audit_rpc_scope("TransactionalBatch", self.id):
            def _txn(tx: Any) -> list[dict[str, Any]]:
                results: list[dict[str, Any]] = []
                staged: list[tuple[str, str, str, dict[str, Any] | None]] = []
                working: dict[str, tuple[dict[str, Any] | None, int]] = {}

                def _get(did: str) -> tuple[dict[str, Any] | None, int]:
                    if did in working:
                        return working[did]
                    return self._read_raw(did, tx=tx)

                def _fetch_chunk_tx(chunk_id: str) -> dict[str, Any] | None:
                    return self._fetch_overflow_chunk(chunk_id, tx=tx)

                for idx, raw_op in enumerate(batch_operations):
                    if isinstance(raw_op, tuple):
                        op_type = raw_op[0].lower()
                        args = raw_op[1]
                        body = args[0] if args else {}
                        op_dict: dict[str, Any] = {"operationType": op_type, "resourceBody": body}
                    else:
                        op_dict = raw_op
                    op_type = str(op_dict.get("operationType", "")).lower()
                    res_body = op_dict.get("resourceBody") or {}
                    item_id = str(op_dict.get("id") or res_body.get("id") or "")
                    did = cosmos_doc_id(partition_key, item_id)

                    try:
                        existing, cur_ns = _get(did)
                        if op_type == "create":
                            if existing is not None:
                                raise CosmosResourceExistsError("Duplicate id")
                            fields, overflow_docs = encode_cosmos_document_with_overflow(
                                res_body,
                                partition_key,
                                self.id,
                                did,
                                self.schema_mode,
                                overflow_mode=self._client._overflow_mode,
                                strict_limit=self._client._strict_limit,
                            )
                            now_ns = time.time_ns()
                            working[did] = (fields, now_ns)
                            staged.append(("set", self.id, did, fields))
                            for cid, cfields in overflow_docs:
                                staged.append(("set", OVERFLOW_COLLECTION, cid, cfields))
                            results.append({"statusCode": 201, "eTag": format_cosmos_etag(now_ns)})
                        elif op_type == "upsert":
                            fields, overflow_docs = encode_cosmos_document_with_overflow(
                                res_body,
                                partition_key,
                                self.id,
                                did,
                                self.schema_mode,
                                overflow_mode=self._client._overflow_mode,
                                strict_limit=self._client._strict_limit,
                            )
                            now_ns = time.time_ns()
                            working[did] = (fields, now_ns)
                            staged.append(("set", self.id, did, fields))
                            for cid, cfields in overflow_docs:
                                staged.append(("set", OVERFLOW_COLLECTION, cid, cfields))
                            results.append({
                                "statusCode": 200 if existing is not None else 201,
                                "eTag": format_cosmos_etag(now_ns),
                            })
                        elif op_type == "replace":
                            if existing is None:
                                raise CosmosResourceNotFoundError("Missing item")
                            if_match = op_dict.get("ifMatch")
                            if if_match and if_match != "*" and parse_cosmos_etag(str(if_match)) != cur_ns:
                                raise CosmosPreconditionFailedError("ETag mismatch")
                            fields, overflow_docs = encode_cosmos_document_with_overflow(
                                res_body,
                                partition_key,
                                self.id,
                                did,
                                self.schema_mode,
                                overflow_mode=self._client._overflow_mode,
                                strict_limit=self._client._strict_limit,
                            )
                            now_ns = time.time_ns()
                            working[did] = (fields, now_ns)
                            staged.append(("set", self.id, did, fields))
                            for cid, cfields in overflow_docs:
                                staged.append(("set", OVERFLOW_COLLECTION, cid, cfields))
                            results.append({"statusCode": 200, "eTag": format_cosmos_etag(now_ns)})
                        elif op_type == "patch":
                            if existing is None:
                                raise CosmosResourceNotFoundError("Missing item")
                            if_match = op_dict.get("ifMatch")
                            if if_match and if_match != "*" and parse_cosmos_etag(str(if_match)) != cur_ns:
                                raise CosmosPreconditionFailedError("ETag mismatch")
                            decoded = document_fields_to_cosmos_item(
                                existing,
                                database_id=self.database_id,
                                container_id=self.id,
                                doc_id=did,
                                update_time_ns=cur_ns,
                                fetch_chunk=_fetch_chunk_tx,
                            )
                            patched = apply_cosmos_patch(
                                strip_system_fields(decoded),
                                res_body.get("operations", []),
                                condition=res_body.get("condition"),
                            )
                            fields, overflow_docs = encode_cosmos_document_with_overflow(
                                patched,
                                partition_key,
                                self.id,
                                did,
                                self.schema_mode,
                                overflow_mode=self._client._overflow_mode,
                                strict_limit=self._client._strict_limit,
                            )
                            now_ns = time.time_ns()
                            working[did] = (fields, now_ns)
                            staged.append(("set", self.id, did, fields))
                            for cid, cfields in overflow_docs:
                                staged.append(("set", OVERFLOW_COLLECTION, cid, cfields))
                            results.append({"statusCode": 200, "eTag": format_cosmos_etag(now_ns)})
                        elif op_type == "delete":
                            if existing is None:
                                raise CosmosResourceNotFoundError("Missing item")
                            working[did] = (None, 0)
                            staged.append(("delete", self.id, did, None))
                            results.append({"statusCode": 204})
                        else:
                            raise CosmosBadRequestError(f"Unsupported batch op {op_type!r}")
                    except CosmosBridgeError as exc:
                        rb = [
                            {"statusCode": exc.status_code if j == idx else 424}
                            for j in range(len(batch_operations))
                        ]
                        raise CosmosBatchError(exc.message, rb, failed_status=exc.status_code) from exc

                for kind, col_name, did, fields in staged:
                    ref = self.native.collection(col_name).document(did)
                    if kind == "delete":
                        tx.delete(ref)
                    else:
                        tx.set(ref, fields)
                return results

            return self._client._run_tx(_txn)

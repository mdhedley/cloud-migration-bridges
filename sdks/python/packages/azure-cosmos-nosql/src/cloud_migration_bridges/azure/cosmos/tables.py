"""Stage 2 TableServiceClient & TableClient backed by Cloud Firestore."""

from __future__ import annotations

import copy
import datetime
import time
from collections.abc import Iterator
from typing import Any

from cloud_migration_bridges.core import (
    AuditActor,
    AuditActorScope,
    BridgeClient,
    SchemaMode,
    WasmKernelError,
    chunked_residual_scan,
    compile_query,
    max_residual_scan_docs_from_env,
    schema_mode_from_env,
)
from google.cloud import firestore

from .client import (
    _CURRENT_REQUEST_REASON,
    _make_firestore_client,
    _run_firestore_tx,
    _snap_update_ns,
    _tx_get_snap,
)
from .codec import format_azure_table_etag, table_doc_id
from .errors import TableBridgeError, map_wasm_error_to_table


class TableServiceClient(BridgeClient[firestore.Client]):
    """Drop-in Stage 2 replacement for azure.data.tables.TableServiceClient."""

    def __init__(
        self,
        firestore_client: firestore.Client | None = None,
        *,
        project_id: str | None = None,
        database_id: str = "(default)",
        emulator_host: str | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        native = firestore_client or _make_firestore_client(project_id, database_id, emulator_host)
        super().__init__(
            native,
            schema_mode=schema_mode or schema_mode_from_env(),
            bound_audit_actor=bound_audit_actor,
        )
        self._project_id = project_id
        self._database_id = database_id

    def _clone_with_actor(self, actor: AuditActor) -> TableServiceClient:
        return TableServiceClient(
            self._native,
            project_id=self._project_id,
            database_id=self._database_id,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )

    def get_table_client(self, table_name: str) -> TableClient:
        return TableClient(self, table_name)


class TableClient:
    """Drop-in Stage 2 replacement for azure.data.tables.TableClient."""

    def __init__(self, service: TableServiceClient, table_name: str) -> None:
        self._service = service
        self.table_name = table_name

    @property
    def native(self) -> firestore.Client:
        return self._service.native

    def with_audit_actor(
        self,
        actor: AuditActor | str,
        *,
        oid: str = "",
        reason: str = "",
        oidc_token: str = "",
        tenant: str = "",
    ) -> AuditActorScope:
        return self._service.with_audit_actor(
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
    ) -> TableClient:
        return TableClient(
            self._service.for_audit_actor(
                actor, oid=oid, reason=reason, oidc_token=oidc_token, tenant=tenant
            ),
            self.table_name,
        )

    def _scope(self, op: str):
        headers = self._service.build_audit_headers(src_op=f"table.{op}", table=self.table_name)
        return _CURRENT_REQUEST_REASON.set(headers.request_reason)

    def create_entity(self, entity: dict[str, Any]) -> dict[str, Any]:
        pk = str(entity["PartitionKey"])
        rk = str(entity["RowKey"])
        did = table_doc_id(pk, rk)
        tok = self._scope("InsertEntity")
        try:
            snap = self.native.collection(self.table_name).document(did).get()
            if getattr(snap, "exists", False):
                raise TableBridgeError(409, "EntityAlreadyExists", "Entity already exists")
            fields = copy.deepcopy(entity)
            fields["Timestamp"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            self.native.collection(self.table_name).document(did).set(fields)
            fields["odata.etag"] = format_azure_table_etag(time.time_ns())
            return fields
        finally:
            _CURRENT_REQUEST_REASON.reset(tok)

    def get_entity(self, partition_key: str, row_key: str) -> dict[str, Any]:
        did = table_doc_id(partition_key, row_key)
        tok = self._scope("GetEntity")
        try:
            snap = self.native.collection(self.table_name).document(did).get()
            if not getattr(snap, "exists", False):
                raise TableBridgeError(404, "ResourceNotFound", "Entity not found")
            out = copy.deepcopy(snap.to_dict())
            gen = _snap_update_ns(snap)
            out["odata.etag"] = format_azure_table_etag(gen)
            return out
        finally:
            _CURRENT_REQUEST_REASON.reset(tok)

    def update_entity(
        self,
        entity: dict[str, Any],
        *,
        mode: str = "merge",
        etag: str | None = None,
    ) -> dict[str, Any]:
        pk = str(entity["PartitionKey"])
        rk = str(entity["RowKey"])
        did = table_doc_id(pk, rk)
        tok = self._scope("UpdateEntity")
        try:
            snap = self.native.collection(self.table_name).document(did).get()
            if not getattr(snap, "exists", False):
                raise TableBridgeError(404, "ResourceNotFound", "Entity not found")
            ts = getattr(snap, "update_time", None)
            gen = int(ts.timestamp() * 1_000_000_000) if ts is not None else 1
            cur_etag = format_azure_table_etag(gen)
            if etag and etag != "*" and etag != cur_etag:
                raise TableBridgeError(412, "UpdateConditionNotSatisfied", "ETag mismatch")
            if mode == "merge":
                next_fields = copy.deepcopy(snap.to_dict())
                next_fields.update(copy.deepcopy(entity))
            else:
                next_fields = copy.deepcopy(entity)
            next_fields["Timestamp"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            self.native.collection(self.table_name).document(did).set(next_fields)
            next_fields["odata.etag"] = format_azure_table_etag(time.time_ns())
            return next_fields
        finally:
            _CURRENT_REQUEST_REASON.reset(tok)

    def submit_transaction(self, operations: list[tuple[str, dict[str, Any]]]) -> list[dict[str, Any]]:
        if not operations or len(operations) > 100:
            raise TableBridgeError(400, "InvalidInput", "Transaction must contain 1..100 operations")
        pks = {str(ent["PartitionKey"]) for _, ent in operations}
        if len(pks) > 1:
            raise TableBridgeError(
                400,
                "InvalidInput",
                "All operations in submit_transaction must share identical PartitionKey",
            )
        tok = self._scope("SubmitTransaction")
        try:
            def _txn(tx: Any) -> list[dict[str, Any]]:
                working: dict[str, dict[str, Any] | None] = {}
                staged: list[tuple[Any, dict[str, Any]]] = []
                results: list[dict[str, Any]] = []
                col = self.native.collection(self.table_name)

                for op, ent in operations:
                    pk = str(ent["PartitionKey"])
                    rk = str(ent["RowKey"])
                    did = table_doc_id(pk, rk)
                    ref = col.document(did)
                    if did in working:
                        cur_data = working[did]
                    else:
                        snap = _tx_get_snap(ref, tx)
                        cur_data = snap.to_dict() if getattr(snap, "exists", False) else None

                    op_l = op.lower()
                    if op_l == "create":
                        if cur_data is not None:
                            raise TableBridgeError(409, "EntityAlreadyExists", "Entity already exists")
                        fields = copy.deepcopy(ent)
                        fields["Timestamp"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
                        working[did] = fields
                        staged.append((ref, fields))
                        res = copy.deepcopy(fields)
                        res["odata.etag"] = format_azure_table_etag(time.time_ns())
                        results.append(res)
                    elif op_l in ("update", "merge"):
                        if cur_data is None:
                            raise TableBridgeError(404, "ResourceNotFound", "Entity not found")
                        if op_l == "merge":
                            next_fields = copy.deepcopy(cur_data)
                            next_fields.update(copy.deepcopy(ent))
                        else:
                            next_fields = copy.deepcopy(ent)
                        next_fields["Timestamp"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
                        working[did] = next_fields
                        staged.append((ref, next_fields))
                        res = copy.deepcopy(next_fields)
                        res["odata.etag"] = format_azure_table_etag(time.time_ns())
                        results.append(res)
                    else:
                        raise TableBridgeError(400, "InvalidInput", f"Unsupported op {op!r}")

                for ref, fields in staged:
                    tx.set(ref, fields)
                return results

            return _run_firestore_tx(self.native, _txn)
        finally:
            _CURRENT_REQUEST_REASON.reset(tok)

    def query_entities(
        self,
        query_filter: str = "",
        *,
        select: list[str] | str | None = None,
        results_per_page: int | None = None,
        top: int | None = None,
    ) -> list[dict[str, Any]]:
        """Query Table entities using an OData $filter expression via the Wasm kernel."""
        if select is None:
            select_fields: list[str] = []
        elif isinstance(select, str):
            select_fields = [s.strip() for s in select.split(",") if s.strip()]
        else:
            select_fields = [str(s).strip() for s in select if str(s).strip()]

        resolved_limit, unlimited = max_residual_scan_docs_from_env()
        effective_limit = 0 if unlimited else resolved_limit
        eff_top = top if top is not None else results_per_page

        try:
            compiled = compile_query(
                {
                    "dialect": "table-odata",
                    "table": self.table_name,
                    "query": query_filter,
                    "selectFields": select_fields,
                    "maxScanDocs": effective_limit,
                }
            )
        except WasmKernelError as exc:
            raise map_wasm_error_to_table(exc) from exc

        tok = self._scope("QueryEntities")
        try:
            col = self.native.collection(self.table_name)

            def _iter_entities() -> Iterator[dict[str, Any]]:
                for snap in col.stream():
                    if not getattr(snap, "exists", True):
                        continue
                    data = snap.to_dict()
                    if data is None:
                        continue
                    ent = copy.deepcopy(data)
                    ent["odata.etag"] = format_azure_table_etag(_snap_update_ns(snap))
                    yield ent

            try:
                res = chunked_residual_scan(
                    _iter_entities(),
                    compile_result=compiled,
                    build_request=lambda qb: {
                        "dialect": "table-odata",
                        "query": query_filter,
                        "selectFields": select_fields,
                        "docs": qb,
                    },
                    max_scan_docs=effective_limit,
                    allow_chunking=True,
                )
            except WasmKernelError as exc:
                raise map_wasm_error_to_table(exc) from exc
            if eff_top is not None and eff_top > 0:
                return res[:eff_top]
            return res
        finally:
            _CURRENT_REQUEST_REASON.reset(tok)

    def list_entities(
        self,
        *,
        select: list[str] | str | None = None,
    ) -> list[dict[str, Any]]:
        """List all entities in the table, optionally projecting select fields."""
        return self.query_entities("", select=select)

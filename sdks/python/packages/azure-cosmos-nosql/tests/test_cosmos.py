"""Offline unit tests for Stage 2 Python azure-cosmos-nosql SDK."""

from __future__ import annotations

import datetime
import json
import pytest
from google.cloud import firestore

from cloud_migration_bridges.azure.cosmos import (
    OVERFLOW_COLLECTION,
    CosmosBadRequestError,
    CosmosBatchError,
    CosmosPreconditionFailedError,
    CosmosRequestEntityTooLargeError,
    CosmosResourceExistsError,
    CosmosResourceNotFoundError,
    GcpCosmosClient,
    TableBridgeError,
    TableServiceClient,
    cosmos_doc_id,
    cosmos_item_to_document_fields,
    current_request_reason,
    table_doc_id,
)
from cloud_migration_bridges.azure.tables import TableClient
from cloud_migration_bridges.core import AuditActor, SchemaMode


class _FakeSnap:
    def __init__(self, doc_id: str, data: dict | None, update_time: datetime.datetime | None = None) -> None:
        self.id = doc_id
        self._data = data
        self.exists = data is not None
        self.update_time = update_time or datetime.datetime(2026, 11, 28, 12, 0, 0, tzinfo=datetime.timezone.utc)

    def to_dict(self) -> dict | None:
        return dict(self._data) if self._data is not None else None


class _FakeDocRef:
    def __init__(self, store: dict[str, tuple[dict, datetime.datetime]], col: str, doc_id: str) -> None:
        self._store = store
        self._col = col
        self._id = doc_id

    @property
    def key(self) -> str:
        return f"{self._col}/{self._id}"

    def get(self, transaction=None) -> _FakeSnap:
        if transaction is not None:
            transaction.reads.append(self.key)
        if self.key not in self._store:
            return _FakeSnap(self._id, None)
        data, ts = self._store[self.key]
        return _FakeSnap(self._id, data, ts)

    def set(self, data: dict) -> None:
        prev_ts = self._store[self.key][1] if self.key in self._store else datetime.datetime(2026, 11, 28, 12, 0, 0, tzinfo=datetime.timezone.utc)
        next_ts = prev_ts + datetime.timedelta(milliseconds=1)
        self._store[self.key] = (dict(data), next_ts)

    def delete(self) -> None:
        self._store.pop(self.key, None)


class _FakeColRef:
    def __init__(self, store: dict[str, tuple[dict, datetime.datetime]], col: str, on_op=None) -> None:
        self._store = store
        self._col = col
        self._on_op = on_op

    def document(self, doc_id: str) -> _FakeDocRef:
        if self._on_op:
            self._on_op(self._col, doc_id)
        return _FakeDocRef(self._store, self._col, doc_id)

    def stream(self):
        prefix = f"{self._col}/"
        for k, (data, ts) in list(self._store.items()):
            if k.startswith(prefix):
                yield _FakeSnap(k[len(prefix):], data, ts)


class _FakeFirestoreClient:
    def __init__(self) -> None:
        self.store: dict[str, tuple[dict, datetime.datetime]] = {}
        self.reasons: list[str] = []

    def collection(self, name: str) -> _FakeColRef:
        return _FakeColRef(self.store, name, on_op=lambda _c, _id: self.reasons.append(current_request_reason()))


class _FakeRealTransaction:
    """Implements google.cloud.firestore.Transaction contract expected by @firestore.transactional."""

    def __init__(self, client: _TransactionalFakeFirestoreClient) -> None:
        self._client = client
        self._max_attempts = 3
        self._read_only = False
        self._id: bytes | None = None
        self.reads: list[str] = []
        self._staged: list[tuple[str, _FakeDocRef, dict | None]] = []

    def _clean_up(self) -> None:
        self._staged.clear()

    def _begin(self, retry_id: bytes | None = None) -> None:
        self._id = retry_id or b"fake-tx-1"
        self._client.begun_txs += 1

    def set(self, doc_ref: _FakeDocRef, fields: dict) -> None:
        self._staged.append(("set", doc_ref, dict(fields)))

    def delete(self, doc_ref: _FakeDocRef) -> None:
        self._staged.append(("delete", doc_ref, None))

    def _commit(self) -> None:
        self._client.committed_txs += 1
        for kind, ref, fields in self._staged:
            if kind == "delete":
                ref.delete()
            else:
                ref.set(fields or {})
        self._staged.clear()

    def _rollback(self) -> None:
        self._client.rolled_back_txs += 1
        self._staged.clear()


class _TransactionalFakeFirestoreClient(_FakeFirestoreClient):
    def __init__(self) -> None:
        super().__init__()
        self.begun_txs = 0
        self.committed_txs = 0
        self.rolled_back_txs = 0

    def transaction(self) -> _FakeRealTransaction:
        return _FakeRealTransaction(self)


def test_stage1_stage2_doc_id_and_table_key_parity_vectors() -> None:
    assert cosmos_doc_id("TENANT#77", "ord-9001") == "TENANT#77#~#ord-9001"
    assert cosmos_doc_id("a/b", "c/d") == "~b64u~YS9i#~#~b64u~Yy9k"
    assert cosmos_doc_id("__proto__", "__proto__") == "~b64u~X19wcm90b19f#~#~b64u~X19wcm90b19f"
    assert cosmos_doc_id(".", "..") == "~b64u~Lg#~#~b64u~Li4"
    assert table_doc_id("p1", "a/b") == "p1#~#~x~612f62"
    assert table_doc_id("TENANT#1", "row-1") == "TENANT#1#~#row-1"


def test_native_escape_hatch_first_party_type() -> None:
    client = GcpCosmosClient(project_id="offline-test-proj")
    assert isinstance(client.native, firestore.Client)
    tbl_svc = TableServiceClient(project_id="offline-test-proj")
    assert isinstance(tbl_svc.native, firestore.Client)


def test_for_audit_actor_preserves_concrete_type_and_redacts_oidc_token() -> None:
    fake = _FakeFirestoreClient()
    client = GcpCosmosClient(fake)
    secret = "eyJ.secret.jwt.do_not_leak"
    bound = client.for_audit_actor("bob@corp.com", reason="svc-view", oidc_token=secret)
    assert isinstance(bound, GcpCosmosClient)
    assert bound.native is fake
    assert secret not in repr(bound.bound_audit_actor)
    assert secret not in str(bound.bound_audit_actor)
    assert secret not in json.dumps(bound.bound_audit_actor.to_dict())

    actor = AuditActor(actor="alice@corp.com", reason="order-read", oidc_token=secret)
    assert secret not in repr(actor)
    assert secret not in str(actor)


def test_cosmos_crud_ttl_patch_query_batch_and_exact_collection_name() -> None:
    fake = _FakeFirestoreClient()
    client = GcpCosmosClient(fake, schema_mode=SchemaMode.BILINGUAL_NATIVE)
    container = client.get_database_client("shop").get_container_client("orders")

    with container.with_audit_actor("alice@corp.com", reason="create-order", oidc_token="secret-jwt-xyz"):
        created = container.create_item(
            {"id": "ord-1", "tenantId": "TENANT#1", "ttl": -1, "creditLimit": 200, "tags": ["STD"], "count": 1},
            partition_key="TENANT#1",
        )

    # Exact collection name "orders" (E2E-T3-09), ttl=-1 preserved, no synthetic "pk" injected
    raw_key = f"orders/{cosmos_doc_id('TENANT#1', 'ord-1')}"
    assert raw_key in fake.store
    stored_fields, _ = fake.store[raw_key]
    assert stored_fields["ttl"] == -1
    assert "_bridge_expire_at" not in stored_fields
    assert "pk" not in stored_fields
    assert any("alice@corp.com" in r and "secret-jwt-xyz" not in r for r in fake.reasons)

    # Duplicate create -> 409
    with pytest.raises(CosmosResourceExistsError):
        container.create_item({"id": "ord-1", "tenantId": "TENANT#1"}, partition_key="TENANT#1")

    # Validation: empty id, ttl < -1, ttl == 0, fractional ttl
    with pytest.raises(CosmosBadRequestError):
        container.create_item({"id": "  ", "tenantId": "TENANT#1"}, partition_key="TENANT#1")
    with pytest.raises(CosmosBadRequestError):
        container.create_item({"id": "bad-ttl-neg2", "ttl": -2}, partition_key="TENANT#1")
    with pytest.raises(CosmosBadRequestError):
        container.create_item({"id": "bad-ttl-0", "ttl": 0}, partition_key="TENANT#1")
    with pytest.raises(CosmosBadRequestError):
        cosmos_item_to_document_fields({"id": "bad-ttl-float", "ttl": 1.5}, "TENANT#1")

    # Replace with stale ETag -> 412, valid ETag -> 200 advancing _etag
    with pytest.raises(CosmosPreconditionFailedError):
        container.replace_item("ord-1", {"id": "ord-1", "tenantId": "TENANT#1"}, partition_key="TENANT#1", etag='"00000000000000000001"')
    replaced = container.replace_item(
        "ord-1",
        {"id": "ord-1", "tenantId": "TENANT#1", "ttl": -1, "creditLimit": 200, "tags": ["STD"], "count": 1},
        partition_key="TENANT#1",
        etag=created["_etag"],
    )
    assert replaced["_etag"] != created["_etag"]

    # Patch ops (incr, add /-, set) + condition
    patched = container.patch_item(
        "ord-1",
        "TENANT#1",
        [
            {"op": "incr", "path": "/count", "value": 2},
            {"op": "add", "path": "/tags/-", "value": "VIP"},
            {"op": "set", "path": "/status", "value": "OK"},
        ],
        filter_predicate="from c where c.creditLimit >= 100",
    )
    assert patched["count"] == 3
    assert "VIP" in patched["tags"]
    assert patched["status"] == "OK"

    # >10 patch ops -> 400
    with pytest.raises(CosmosBadRequestError):
        container.patch_item("ord-1", "TENANT#1", [{"op": "set", "path": f"/k{i}", "value": i} for i in range(11)])

    # Query on tenantId container (no "pk" property) with partition_key + predicates
    container.create_item(
        {"id": "ord-2", "tenantId": "TENANT#2", "tags": ["VIP"], "count": 5, "note": None},
        partition_key="TENANT#2",
    )
    ids = container.query_items(
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, @tag) AND c.count >= 3 AND STARTSWITH(c.id, 'ord-') AND NOT IS_NULL(c.status)",
        parameters=[{"name": "@tag", "value": "VIP"}],
        partition_key="TENANT#1",
    )
    assert ids == ["ord-1"]

    proj_rows = container.query_items(
        "SELECT c.id, c.count AS totalCount FROM c WHERE c.count <> 999 AND CONTAINS(c.status, 'O') AND ENDSWITH(c.status, 'K') AND IS_DEFINED(c.tenantId)",
        partition_key="TENANT#1",
    )
    assert proj_rows == [{"id": "ord-1", "totalCount": 3}]

    # Malformed / unsupported SQL must fail closed with CosmosBadRequestError
    with pytest.raises(CosmosBadRequestError):
        container.query_items("SELECT * FROM c WHERE UNKNOWN_FUNC(c.id) = 1", partition_key="TENANT#1")
    with pytest.raises(CosmosBadRequestError):
        container.query_items("SELECT * FROM c WHERE (c.count = 1", partition_key="TENANT#1")
    for good_sci_sql in (
        "SELECT TOP 1e2 * FROM c",
        "SELECT * FROM c OFFSET 1e2 LIMIT 1",
        "SELECT * FROM c OFFSET 0 LIMIT 1e2",
    ):
        container.query_items(good_sci_sql, partition_key="TENANT#1")
    for bad_sql in (
        "SELECT TOP 1e-2 * FROM c",
        "SELECT TOP 1.5 * FROM c",
        "SELECT TOP 99999999999 * FROM c",
        "SELECT * FROM c OFFSET 1e-2 LIMIT 1",
        "SELECT * FROM c OFFSET 0 LIMIT 1.5",
        "SELECT * FROM c OFFSET 99999999999 LIMIT 1",
        "SELECT * FROM c OFFSET 0 LIMIT 99999999999",
        "SELECT * FROM c WHERE c.count = 1e500",
    ):
        with pytest.raises(CosmosBadRequestError):
            container.query_items(bad_sql, partition_key="TENANT#1")
    with pytest.raises(CosmosBadRequestError):
        container.query_items(
            "SELECT * FROM c WHERE c.count = @x",
            parameters=[{"name": "@x"}],
            partition_key="TENANT#1",
        )
    assert (
        container.query_items(
            "SELECT * FROM c WHERE c.count = 999999999999999999999999999",
            partition_key="TENANT#1",
        )
        == []
    )

    # >308-digit integer literals must fail closed with CosmosBadRequestError (never OverflowError)
    big_int = "9" * 400
    for huge_sql in (
        f"SELECT * FROM c WHERE c.count = {big_int}",
        f"SELECT * FROM c WHERE c.count < {big_int}",
        f"SELECT * FROM c WHERE c.count = {big_int} / 2",
        f"SELECT * FROM c WHERE c.count = {big_int} + 1.0",
        f"SELECT * FROM c WHERE c.count = {'9' * 5000}",
    ):
        with pytest.raises(CosmosBadRequestError):
            container.query_items(huge_sql, partition_key="TENANT#1")

    # Arbitrary-precision integer field values in stored docs must not raise OverflowError
    container.create_item(
        {"id": "big-num-doc", "tenantId": "TENANT#1", "bigN": int(big_int)},
        partition_key="TENANT#1",
    )
    assert container.query_items("SELECT VALUE c.id FROM c WHERE c.bigN = 1", partition_key="TENANT#1") == []
    assert container.query_items("SELECT VALUE c.id FROM c WHERE c.bigN > 1", partition_key="TENANT#1") == ["big-num-doc"]
    assert container.query_items("SELECT VALUE c.id FROM c WHERE c.bigN / 2 = 1", partition_key="TENANT#1") == []
    assert container.query_items("SELECT VALUE c.id FROM c WHERE c.bigN + 1.0 = 1", partition_key="TENANT#1") == []

    # TransactionalBatch atomic rollback (424 sibling + 412 failure)
    with pytest.raises(CosmosBatchError) as exc_info:
        container.execute_transactional_batch(
            [
                {"operationType": "Create", "resourceBody": {"id": "rb-1", "tenantId": "TENANT#1"}},
                {"operationType": "Replace", "id": "ord-1", "ifMatch": '"00000000000000000001"', "resourceBody": {"id": "ord-1", "tenantId": "TENANT#1"}},
            ],
            partition_key="TENANT#1",
        )
    assert [r["statusCode"] for r in exc_info.value.results] == [424, 412]
    with pytest.raises(CosmosResourceNotFoundError):
        container.read_item("rb-1", partition_key="TENANT#1")


def test_real_transactional_batch_and_table_atomicity_with_rollback() -> None:
    tx_fake = _TransactionalFakeFirestoreClient()
    client = GcpCosmosClient(tx_fake)
    orders = client.get_database_client("shop").get_container_client("orders")

    # Successful batch uses real @firestore.transactional begin + commit
    res = orders.execute_transactional_batch(
        [
            {"operationType": "Create", "resourceBody": {"id": "t-1", "tenantId": "PK1", "v": 10}},
            {"operationType": "Upsert", "resourceBody": {"id": "t-2", "tenantId": "PK1", "v": 20}},
        ],
        partition_key="PK1",
    )
    assert [r["statusCode"] for r in res] == [201, 201]
    assert tx_fake.begun_txs == 1
    assert tx_fake.committed_txs == 1
    assert tx_fake.rolled_back_txs == 0
    assert orders.read_item("t-1", partition_key="PK1")["v"] == 10

    # Mid-batch failure triggers rollback, leaving t-3 uncommitted
    with pytest.raises(CosmosBatchError):
        orders.execute_transactional_batch(
            [
                {"operationType": "Create", "resourceBody": {"id": "t-3", "tenantId": "PK1"}},
                {"operationType": "Patch", "id": "missing-id", "resourceBody": {"operations": [{"op": "set", "path": "/a", "value": 1}]}},
            ],
            partition_key="PK1",
        )
    assert tx_fake.rolled_back_txs == 1
    assert tx_fake.committed_txs == 1
    with pytest.raises(CosmosResourceNotFoundError):
        orders.read_item("t-3", partition_key="PK1")

    # TableServiceClient submit_transaction uses real transaction and rolls back on duplicate
    tbl = TableServiceClient(tx_fake).get_table_client("vectable")
    tbl.submit_transaction([
        ("create", {"PartitionKey": "tpk", "RowKey": "r1", "v": 1}),
        ("create", {"PartitionKey": "tpk", "RowKey": "r2", "v": 2}),
    ])
    assert tx_fake.committed_txs == 2
    with pytest.raises(TableBridgeError) as tex:
        tbl.submit_transaction([
            ("create", {"PartitionKey": "tpk", "RowKey": "r3", "v": 3}),
            ("create", {"PartitionKey": "tpk", "RowKey": "r1", "v": 99}),
        ])
    assert tex.value.status_code == 409
    assert tx_fake.rolled_back_txs == 2
    with pytest.raises(TableBridgeError) as nf:
        tbl.get_entity("tpk", "r3")
    assert nf.value.status_code == 404


def test_overflow_auto_chunk_and_reject_413_and_strict_envelope() -> None:
    fields = cosmos_item_to_document_fields({"id": "s1", "tenantId": "P1", "x": 1}, "P1", SchemaMode.STRICT_ENVELOPE)
    assert "_cosmos_raw" in fields and fields["_cosmos_pk"] == "P1" and fields["id"] == "s1"

    fake = _TransactionalFakeFirestoreClient()
    client = GcpCosmosClient(fake, overflow_mode="AUTO_CHUNK", strict_limit=True)
    orders = client.get_database_client("shop").get_container_client("orders")
    big_blob = "a" * (1_200_000)
    created = orders.create_item({"id": "big-1", "tenantId": "TENANT#77", "blob": big_blob}, partition_key="TENANT#77")
    assert created["blob"] == big_blob
    doc_key = f"orders/{cosmos_doc_id('TENANT#77', 'big-1')}"
    assert fake.store[doc_key][0]["_cosmos_overflow_chunks"] == 2
    assert any(k.startswith(f"{OVERFLOW_COLLECTION}/orders__") for k in fake.store)
    read_back = orders.read_item("big-1", partition_key="TENANT#77")
    assert read_back["blob"] == big_blob

    # > 2 MiB rejected under strict_limit=True
    with pytest.raises(CosmosRequestEntityTooLargeError):
        orders.create_item({"id": "huge-1", "blob": "b" * (2 * 1024 * 1024 + 1)}, partition_key="TENANT#77")

    # 1.2 MiB rejected under REJECT_413
    client_413 = GcpCosmosClient(fake, overflow_mode="REJECT_413", strict_limit=True)
    with pytest.raises(CosmosRequestEntityTooLargeError):
        client_413.get_database_client("shop").get_container_client("orders").create_item(
            {"id": "big-2", "blob": big_blob}, partition_key="TENANT#77"
        )

    svc = TableServiceClient(fake)
    tbl: TableClient = svc.get_table_client("vectable")
    ent = tbl.create_entity({"PartitionKey": "pk1", "RowKey": "rk1", "qty": 10})
    assert ent["odata.etag"].startswith('"0x')
    got = tbl.get_entity("pk1", "rk1")
    assert got["qty"] == 10

    with pytest.raises(TableBridgeError) as tex:
        tbl.submit_transaction([
            ("create", {"PartitionKey": "pka", "RowKey": "r1"}),
            ("create", {"PartitionKey": "pkb", "RowKey": "r1"}),
        ])
    assert tex.value.status_code == 400

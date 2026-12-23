"""Offline unit tests for Stage 2 cloud_migration_bridges.aws.dynamodb."""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, cast

import pytest
from cloud_migration_bridges.core import AuditActor, SchemaMode
from google.cloud import firestore

from cloud_migration_bridges.aws.dynamodb import (
    ConditionalCheckFailedException,
    DynamoDBBridgeClient,
    DynamoDBBridgeResource,
    DynamoDBBridgeTable,
    IdempotentParameterMismatchException,
    MAX_DYNAMODB_ITEM_BYTES,
    TransactionCanceledException,
    ValidationException,
    document_fields_to_item,
    encode_doc_key_component,
    encode_elen,
    encode_ordered_string_key,
    item_to_document_fields,
)
from cloud_migration_bridges.aws.dynamodb.client import current_request_reason


@dataclass
class _FakeSnapshot:
    id: str
    data: dict[str, Any] | None

    @property
    def exists(self) -> bool:
        return self.data is not None

    def to_dict(self) -> dict[str, Any] | None:
        return dict(self.data) if self.data is not None else None


class _FakeDocRef:
    def __init__(self, fs: _FakeFirestore, col_name: str, doc_id: str) -> None:
        self._fs = fs
        self._col_name = col_name
        self.id = doc_id

    def get(self, transaction: Any = None) -> _FakeSnapshot:
        del transaction
        self._fs.recorded_reasons.append(current_request_reason())
        col = self._fs.collections.get(self._col_name, {})
        return _FakeSnapshot(self.id, col.get(self.id))

    def set(self, fields: dict[str, Any]) -> None:
        self._fs.recorded_reasons.append(current_request_reason())
        self._fs.collections.setdefault(self._col_name, {})[self.id] = dict(fields)

    def delete(self) -> None:
        self._fs.recorded_reasons.append(current_request_reason())
        self._fs.collections.get(self._col_name, {}).pop(self.id, None)


class _FakeTransaction:
    def __init__(self, fs: _FakeFirestore) -> None:
        self._fs = fs
        self._ops: list[tuple[str, _FakeDocRef, dict[str, Any] | None]] = []
        self._id = b"fake-tx"
        self._read_only = False
        self._max_attempts = 1

    def _clean_up(self) -> None:
        self._ops.clear()

    def _begin(self, retry_id: Any = None) -> None:
        del retry_id

    def set(self, doc_ref: _FakeDocRef, fields: dict[str, Any]) -> None:
        self._ops.append(("set", doc_ref, dict(fields)))

    def delete(self, doc_ref: _FakeDocRef) -> None:
        self._ops.append(("delete", doc_ref, None))

    def _commit(self) -> None:
        for kind, ref, fields in self._ops:
            if kind == "set" and fields is not None:
                ref.set(fields)
            elif kind == "delete":
                ref.delete()

    def _rollback(self) -> None:
        self._ops.clear()


class _FakeCollection:
    def __init__(self, fs: _FakeFirestore, name: str) -> None:
        self._fs = fs
        self._name = name

    def document(self, doc_id: str) -> _FakeDocRef:
        return _FakeDocRef(self._fs, self._name, doc_id)

    def stream(self) -> list[_FakeSnapshot]:
        self._fs.recorded_reasons.append(current_request_reason())
        return [_FakeSnapshot(k, v) for k, v in self._fs.collections.get(self._name, {}).items()]


@dataclass
class _FakeFirestore:
    collections: dict[str, dict[str, dict[str, Any]]] = field(default_factory=dict)
    recorded_reasons: list[str] = field(default_factory=list)

    def collection(self, name: str) -> _FakeCollection:
        return _FakeCollection(self, name)

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction(self)


def test_real_firestore_client_escape_hatch_and_rpc_metadata_offline() -> None:
    client = DynamoDBBridgeClient(project_id="test-proj")
    assert isinstance(client.native, firestore.Client)
    assert client.native.project == "test-proj"
    assert client.schema_mode == SchemaMode.BILINGUAL_NATIVE

    secret = "oidc-jwt-super-secret"
    with client.with_audit_actor(
        actor="alice@corp.com",
        oidc_token=secret,
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
    ):
        with client._audit_rpc_scope("GetItem", "Orders"):
            md = dict(client.native._rpc_metadata)  # type: ignore[attr-defined]
            assert "x-goog-request-reason" in md
            assert "actor=alice@corp.com" in md["x-goog-request-reason"]
            assert "src=dynamodb.GetItem" in md["x-goog-request-reason"]
            assert secret not in md["x-goog-request-reason"]


def test_stage1_stage2_bilingual_parity_and_doc_keys() -> None:
    # Exact Stage 1 EncodeDocKeyComponent / EncodeOrderedStringKey parity
    assert encode_doc_key_component("CUST#1") == "CUST#1"
    assert encode_doc_key_component("user:a@b-1_2.3") == "user:a@b-1_2.3"
    assert encode_doc_key_component(".") == "~b64u~Lg"
    assert encode_doc_key_component("..") == "~b64u~Li4"
    assert encode_doc_key_component("__proto__") == "~b64u~X19wcm90b19f"
    assert encode_doc_key_component("a/b") == "~b64u~YS9i"
    assert encode_doc_key_component("x~y") == "~b64u~eH55"
    assert encode_doc_key_component("x" * 257).startswith("~b64u~")

    assert encode_ordered_string_key("ORD#1") == "ORD#1"
    assert encode_ordered_string_key("a/b") == "~x~612f62"
    assert encode_ordered_string_key("..") == "~x~2e2e"

    # Binary key encoding as lowercase hex
    fake_fs = _FakeFirestore()
    c = DynamoDBBridgeClient(project_id="p", firestore_client=fake_fs)  # type: ignore[arg-type]
    c.put_item(
        TableName="BinKeys",
        Item={"PK": {"B": base64.b64encode(b"\xde\xad\xbe\xef").decode("ascii")}, "v": {"S": "ok"}},
    )
    assert "deadbeef" in fake_fs.collections["BinKeys"]

    # Exact Stage 1 _ddb_meta schema ("sets", "big_nums", "ns_exact") & short-decimal float64
    item = {
        "PK": {"S": "ORD#1"},
        "SK": {"S": "META"},
        "n": {"N": "-42.5"},
        "big": {"N": "10000000000000000000000000000000000001"},
        "trail": {"N": "1.230"},
        "b": {"B": base64.b64encode(b"\xde\xad\xbe\xef").decode("ascii")},
        "flag": {"BOOL": True},
        "nil": {"NULL": True},
        "lst": {"L": [{"S": "a"}, {"N": "1.230"}, {"SS": ["y", "x"]}]},
        "mp": {"M": {"k": {"BOOL": False}, "sub": {"N": "9999999999999999999999"}}},
        "ss": {"SS": ["b", "a"]},
        "ns": {"NS": ["10", "2.5", "10000000000000000000000000000000000001"]},
        "bs": {"BS": [base64.b64encode(b"z").decode("ascii"), base64.b64encode(b"a").decode("ascii")]},
    }

    native_fields = item_to_document_fields(item, SchemaMode.BILINGUAL_NATIVE)
    assert native_fields["PK"] == "ORD#1"
    assert native_fields["n"] == -42.5 and isinstance(native_fields["n"], float)
    assert native_fields["big"] == "10000000000000000000000000000000000001"
    assert "_ddb_raw" not in native_fields
    meta = native_fields["_ddb_meta"]
    assert set(meta.keys()) == {"sets", "big_nums", "ns_exact"}
    assert meta["sets"] == {"ss": "SS", "ns": "NS", "bs": "BS", "lst[2]": "SS"}
    assert meta["big_nums"] == {
        "big": "10000000000000000000000000000000000001",
        "trail": "1.230",
        "lst[1]": "1.230",
        "mp.sub": "9999999999999999999999",
    }
    assert meta["ns_exact"]["ns"] == ["10", "2.5", "10000000000000000000000000000000000001"]

    reconstructed = document_fields_to_item(native_fields, SchemaMode.BILINGUAL_NATIVE)
    assert reconstructed["n"] == {"N": "-42.5"}
    assert reconstructed["big"] == {"N": "10000000000000000000000000000000000001"}
    assert reconstructed["trail"] == {"N": "1.230"}
    assert reconstructed["ss"] == {"SS": ["a", "b"]}
    assert reconstructed["lst"]["L"][2] == {"SS": ["x", "y"]}

    strict_fields = item_to_document_fields(item, SchemaMode.STRICT_ENVELOPE)
    assert "_ddb_raw" in strict_fields
    strict_back = document_fields_to_item(strict_fields, SchemaMode.STRICT_ENVELOPE)
    assert strict_back["b"] == item["b"]
    assert strict_back["nil"] == {"NULL": True}


def test_validation_and_elen_38_digit_precision() -> None:
    # Regression test: 38-digit 10^37 vs 10^37+1 must NOT collide under default Decimal prec=28
    e0 = encode_elen("10000000000000000000000000000000000000")
    e1 = encode_elen("10000000000000000000000000000000000001")
    assert e0 != e1
    assert e0 < e1

    # 39 significant digits must be rejected
    with pytest.raises(ValidationException):
        encode_elen("100000000000000000000000000000000000001")

    ordered_nums = [
        "-100",
        "-2.5",
        "0",
        "0.5",
        "9",
        "100",
        "10000000000000000000000000000000000000",
        "10000000000000000000000000000000000001",
    ]
    encoded = [encode_elen(n) for n in ordered_nums]
    assert encoded == sorted(encoded)

    for bad_av in (
        {"SS": []},
        {"NS": []},
        {"BS": []},
        {"NULL": False},
        {"L": "not-a-list"},
        {"M": "not-a-dict"},
        {"B": "not-base64!"},
        {"SS": "not-a-list"},
        {"NS": "not-a-list"},
        {"BS": "not-a-list"},
        {"BS": ["not-base64!"]},
        {"SS": [123]},
        {"NS": ["not-a-number"]},
        {"S": 123},
        {"N": "not-a-number"},
        {"BOOL": "true"},
    ):
        with pytest.raises(ValidationException):
            item_to_document_fields({"PK": {"S": "1"}, "bad": bad_av})  # type: ignore[dict-item]

    fake_fs = _FakeFirestore()
    ddb_cli = DynamoDBBridgeClient(project_id="p", firestore_client=fake_fs)  # type: ignore[arg-type]
    with pytest.raises(ValidationException):
        ddb_cli.put_item(TableName="T", Item={"PK": {"B": "not-base64!"}})

    with pytest.raises(ValidationException):
        item_to_document_fields({"PK": {"S": "1"}, "big": {"S": "x" * (MAX_DYNAMODB_ITEM_BYTES + 1)}})


def test_table_methods_audit_redaction_and_atomic_transactions() -> None:
    fake_fs = _FakeFirestore()
    res = DynamoDBBridgeResource(project_id="test-proj", firestore_client=fake_fs)  # type: ignore[arg-type]
    assert res.native is fake_fs

    # Empty Item validation must raise ValidationException (not StopIteration)
    with pytest.raises(ValidationException):
        res.client.put_item(TableName="Orders", Item={})

    table = res.Table("Orders")
    with pytest.raises(ValidationException):
        table.put_item(Item={})

    secret = "secret-oidc-token-999"
    actor = AuditActor(actor="alice@corp.com", reason="order-write", oidc_token=secret)
    assert secret not in repr(actor)
    assert secret not in str(actor)
    assert secret not in json.dumps(actor.to_dict())

    with table.with_audit_actor(actor) as scoped:
        assert isinstance(scoped, DynamoDBBridgeTable)
        eff = scoped.effective_audit_actor()
        assert eff is not None and eff.actor == "alice@corp.com"
        scoped.put_item(Item={"PK": "CUST#1", "SK": "ORD#1", "amount": Decimal("42.5"), "tags": {"vip", "eu"}})

    # Confirm DocID matches Stage 1 ("CUST#1#~#ORD#1") and x-goog-request-reason was propagated without oidc_token
    assert "CUST#1#~#ORD#1" in fake_fs.collections["Orders"]
    assert any("actor=alice@corp.com" in r for r in fake_fs.recorded_reasons)
    assert all(secret not in r for r in fake_fs.recorded_reasons)

    bound_tbl = table.for_audit_actor(actor="bob@corp.com", oidc_token=secret)
    assert isinstance(bound_tbl, DynamoDBBridgeTable)
    upd = bound_tbl.update_item(
        Key={"PK": "CUST#1", "SK": "ORD#1"},
        UpdateExpression="SET #s = :s",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":s": "PAID"},
        ReturnValues="ALL_NEW",
    )
    assert upd["Attributes"]["status"] == "PAID"

    q = bound_tbl.query(ExpressionAttributeValues={":pk": "CUST#1"})
    assert q["Count"] == 1 and q["Items"][0]["status"] == "PAID"
    sc = bound_tbl.scan()
    assert sc["Count"] == 1

    got = table.get_item(Key={"PK": "CUST#1", "SK": "ORD#1"})
    assert got["Item"]["amount"] == Decimal("42.5")
    assert got["Item"]["tags"] == {"vip", "eu"}

    with pytest.raises(ConditionalCheckFailedException):
        res.client.put_item(
            TableName="Orders",
            Item={"PK": {"S": "CUST#1"}, "SK": {"S": "ORD#1"}},
            ConditionExpression="attribute_not_exists(PK)",
        )

    # Atomic multi-item transaction rollback: item 0 must NOT commit when item 1 fails condition
    tx_atomic_fail = [
        {"Put": {"TableName": "Orders", "Item": {"PK": {"S": "TX#ROLLBACK"}, "SK": {"S": "1"}}}},
        {"Put": {"TableName": "Orders", "Item": {"PK": {"S": "CUST#1"}, "SK": {"S": "ORD#1"}}, "ConditionExpression": "attribute_not_exists(PK)"}},
    ]
    with pytest.raises(TransactionCanceledException) as exc_info:
        res.client.transact_write_items(TransactItems=tx_atomic_fail)
    assert exc_info.value.cancellation_reasons[1].code == "ConditionalCheckFailed"
    assert "TX#ROLLBACK#~#1" not in fake_fs.collections["Orders"]

    tx_items = [{"Put": {"TableName": "Orders", "Item": {"PK": {"S": "TX#1"}, "SK": {"S": "A"}}, "ConditionExpression": "attribute_not_exists(PK)"}}]
    res.client.transact_write_items(TransactItems=tx_items, ClientRequestToken="tok-1")
    res.client.transact_write_items(TransactItems=tx_items, ClientRequestToken="tok-1")
    with pytest.raises(IdempotentParameterMismatchException):
        res.client.transact_write_items(
            TransactItems=[{"Delete": {"TableName": "Orders", "Key": {"PK": {"S": "TX#1"}, "SK": {"S": "A"}}}}],
            ClientRequestToken="tok-1",
        )
    with pytest.raises(TransactionCanceledException) as exc_info2:
        res.client.transact_write_items(TransactItems=tx_items)
    assert exc_info2.value.cancellation_reasons[0].code == "ConditionalCheckFailed"


def test_put_get_item_bidirectional_meta_path_escaping() -> None:
    """Issue #151: bidirectional PutItem/GetItem _ddb_meta escaping on '.', '[', ']', '~' keys."""
    fake_fs = _FakeFirestore()
    client = DynamoDBBridgeClient(project_id="p", firestore_client=cast(firestore.Client, fake_fs))

    # Direction 1: Stage 1 (Go) writes canonical ~0/~1/~2/~3 escaped _ddb_meta -> Stage 2 Python get_item reads it.
    fake_fs.collections.setdefault("Items", {})["S1#151#~#META"] = {
        "PK": "S1#151",
        "SK": "META",
        "attrs": {
            "plain": ["a", "b"],
            "a.b": ["x", "y"],
            "a~1b": ["x", "y"],
            "arr[0]": ["1.50", 2],
            "tilde~key": "10000000000000000000000000000000000000",
        },
        "_ddb_meta": {
            "sets": {
                "attrs.plain": "SS",
                "attrs.a~1b": "SS",
                "attrs.arr~20~3": "NS",
            },
            "big_nums": {
                "attrs.tilde~0key": "10000000000000000000000000000000000000",
            },
            "ns_exact": {
                "attrs.arr~20~3": ["1.50", "2"],
            },
        },
    }
    got = client.get_item(TableName="Items", Key={"PK": {"S": "S1#151"}, "SK": {"S": "META"}})
    assert got["Item"]["attrs"] == {
        "M": {
            "plain": {"SS": ["a", "b"]},
            "a.b": {"SS": ["x", "y"]},
            "a~1b": {"L": [{"S": "x"}, {"S": "y"}]},
            "arr[0]": {"NS": ["1.50", "2"]},
            "tilde~key": {"N": "10000000000000000000000000000000000000"},
        }
    }

    # Direction 2: Stage 2 Python put_item writes escaped _ddb_meta matching Stage 1 (Go).
    s2_item = {
        "PK": {"S": "S2#151"},
        "SK": {"S": "META"},
        "attrs": got["Item"]["attrs"],
    }
    client.put_item(TableName="Items", Item=s2_item)
    stored = fake_fs.collections["Items"]["S2#151#~#META"]
    assert stored["_ddb_meta"] == {
        "sets": {
            "attrs.plain": "SS",
            "attrs.a~1b": "SS",
            "attrs.arr~20~3": "NS",
        },
        "big_nums": {
            "attrs.tilde~0key": "10000000000000000000000000000000000000",
        },
        "ns_exact": {
            "attrs.arr~20~3": ["1.50", "2"],
        },
    }
    assert client.get_item(TableName="Items", Key={"PK": {"S": "S2#151"}, "SK": {"S": "META"}})["Item"] == s2_item


class _PushdownFakeQuery:
    def __init__(
        self,
        fs: _PushdownFakeFirestore,
        col_name: str,
        filters: list[tuple[str, str, str]] | None = None,
        descending: bool = False,
        limit_val: int | None = None,
    ) -> None:
        self._fs = fs
        self._col_name = col_name
        self._filters = list(filters or [])
        self._descending = descending
        self._limit_val = limit_val

    def where(self, *, filter: Any) -> _PushdownFakeQuery:
        bound_ref = filter.value
        bound_id = bound_ref.id if hasattr(bound_ref, "id") else str(bound_ref)
        return _PushdownFakeQuery(
            self._fs,
            self._col_name,
            [*self._filters, (filter.field_path, filter.op_string, bound_id)],
            self._descending,
            self._limit_val,
        )

    def order_by(self, field_path: str, *, direction: str = "ASCENDING") -> _PushdownFakeQuery:
        assert field_path == "__name__"
        return _PushdownFakeQuery(
            self._fs,
            self._col_name,
            self._filters,
            direction == firestore.Query.DESCENDING,
            self._limit_val,
        )

    def limit(self, count: int) -> _PushdownFakeQuery:
        return _PushdownFakeQuery(
            self._fs,
            self._col_name,
            self._filters,
            self._descending,
            count,
        )

    def stream(self) -> list[_FakeSnapshot]:
        self._fs.query_stream_calls += 1
        col = self._fs.collections.get(self._col_name, {})
        docs: list[_FakeSnapshot] = []
        for doc_id, data in col.items():
            ok = True
            for fp, op, bound in self._filters:
                assert fp == "__name__"
                if op == ">=" and not (doc_id >= bound):
                    ok = False
                elif op == ">" and not (doc_id > bound):
                    ok = False
                elif op == "<=" and not (doc_id <= bound):
                    ok = False
                elif op == "<" and not (doc_id < bound):
                    ok = False
            if ok:
                docs.append(_FakeSnapshot(doc_id, data))
        docs.sort(key=lambda s: s.id, reverse=self._descending)
        if self._limit_val is not None:
            docs = docs[: self._limit_val]
        self._fs.docs_read += len(docs)
        return docs


class _PushdownFakeCollection:
    def __init__(self, fs: _PushdownFakeFirestore, name: str) -> None:
        self._fs = fs
        self._name = name

    def document(self, doc_id: str) -> _FakeDocRef:
        return _FakeDocRef(self._fs, self._name, doc_id)  # type: ignore[arg-type]

    def where(self, *, filter: Any) -> _PushdownFakeQuery:
        return _PushdownFakeQuery(self._fs, self._name).where(filter=filter)

    def order_by(self, field_path: str, *, direction: str = "ASCENDING") -> _PushdownFakeQuery:
        return _PushdownFakeQuery(self._fs, self._name).order_by(field_path, direction=direction)

    def limit(self, count: int) -> _PushdownFakeQuery:
        return _PushdownFakeQuery(self._fs, self._name).limit(count)

    def stream(self) -> list[_FakeSnapshot]:
        raise AssertionError("Unbounded collection.stream() must not be called when pushdown methods exist")


class _PushdownFakeFirestore:
    def __init__(self) -> None:
        self.collections: dict[str, dict[str, dict[str, Any]]] = {}
        self.recorded_reasons: list[str] = []
        self.query_stream_calls: int = 0
        self.docs_read: int = 0

    def collection(self, name: str) -> _PushdownFakeCollection:
        return _PushdownFakeCollection(self, name)


def test_query_and_scan_pagination_prefilter_limit_and_pushdown(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_fs = _PushdownFakeFirestore()
    client = DynamoDBBridgeClient(project_id="p", firestore_client=fake_fs)  # type: ignore[arg-type]

    # Seed 50 items under PK=U1 and 2 items under PK=U2.
    # For U1, SK=000..001 have status=skip so page 1 with Limit=2 & FilterExpression returns empty Items
    # while STILL returning ScannedCount=2 and LastEvaluatedKey!
    for i in range(50):
        status = "keep" if i in (2, 3, 5, 49) else "skip"
        client.put_item(
            TableName="Events",
            Item={
                "PK": {"S": "U1"},
                "SK": {"S": f"{i:03d}"},
                "status": {"S": status},
            },
        )
    for i in range(2):
        client.put_item(
            TableName="Events",
            Item={
                "PK": {"S": "U2"},
                "SK": {"S": f"{i:03d}"},
                "status": {"S": "keep"},
            },
        )

    # Query Limit=2 on 50 items reads at most 3 docs (Limit + 1).
    fake_fs.docs_read = 0
    page1 = client.query(
        TableName="Events",
        KeyConditionExpression="PK = :pk",
        FilterExpression="#s = :keep",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":pk": {"S": "U1"}, ":keep": {"S": "keep"}},
        Limit=2,
    )
    assert page1["Items"] == []
    assert page1["Count"] == 0
    assert page1["ScannedCount"] == 2
    assert page1["LastEvaluatedKey"] == {"PK": {"S": "U1"}, "SK": {"S": "001"}}
    assert fake_fs.docs_read == 3

    # Walk the rest of the forward pagination loop.
    seen_sks: list[str] = []
    esk: dict[str, dict[str, Any]] | None = page1["LastEvaluatedKey"]
    while esk is not None:
        resp = client.query(
            TableName="Events",
            KeyConditionExpression="PK = :pk",
            FilterExpression="#s = :keep",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":pk": {"S": "U1"}, ":keep": {"S": "keep"}},
            ExclusiveStartKey=esk,
            Limit=2,
        )
        seen_sks.extend(it["SK"]["S"] for it in resp["Items"])
        esk = resp.get("LastEvaluatedKey")
    assert seen_sks == ["002", "003", "005", "049"]

    # Reverse pagination (ScanIndexForward=False) collects exact descending order.
    rev_sks: list[str] = []
    esk = None
    while True:
        resp = client.query(
            TableName="Events",
            KeyConditionExpression="PK = :pk",
            FilterExpression="#s = :keep",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":pk": {"S": "U1"}, ":keep": {"S": "keep"}},
            ExclusiveStartKey=esk,
            Limit=5,
            ScanIndexForward=False,
        )
        rev_sks.extend(it["SK"]["S"] for it in resp["Items"])
        esk = resp.get("LastEvaluatedKey")
        if esk is None:
            break
    assert rev_sks == ["049", "005", "003", "002"]

    # Scan pagination with pre-filter Limit & empty first page still advancing cursor.
    fake_fs.docs_read = 0
    sp1 = client.scan(
        TableName="Events",
        FilterExpression="#s = :keep",
        ExpressionAttributeNames={"#s": "status"},
        ExpressionAttributeValues={":keep": {"S": "keep"}},
        Limit=2,
    )
    assert sp1["Items"] == []
    assert sp1["ScannedCount"] == 2
    assert sp1["LastEvaluatedKey"] == {"PK": {"S": "U1"}, "SK": {"S": "001"}}
    assert fake_fs.docs_read == 3

    all_scan_keys: list[tuple[str, str]] = []
    esk = sp1["LastEvaluatedKey"]
    while esk is not None:
        sr = client.scan(
            TableName="Events",
            FilterExpression="#s = :keep",
            ExpressionAttributeNames={"#s": "status"},
            ExpressionAttributeValues={":keep": {"S": "keep"}},
            ExclusiveStartKey=esk,
            Limit=10,
        )
        all_scan_keys.extend((it["PK"]["S"], it["SK"]["S"]) for it in sr["Items"])
        esk = sr.get("LastEvaluatedKey")
    assert all_scan_keys == [
        ("U1", "002"),
        ("U1", "003"),
        ("U1", "005"),
        ("U1", "049"),
        ("U2", "000"),
        ("U2", "001"),
    ]

    # Pre-read scan cap enforces BRIDGE_MAX_RESIDUAL_SCAN_DOCS without reading entire collection.
    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "5")
    fake_fs.docs_read = 0
    with pytest.raises(ValidationException, match="BRIDGE_MAX_RESIDUAL_SCAN_DOCS"):
        client.scan(TableName="Events")
    assert fake_fs.docs_read == 6

    # Invalid Limit <= 0 raises ValidationException.
    with pytest.raises(ValidationException, match="Limit"):
        client.query(TableName="Events", KeyConditionExpression="PK = :pk", ExpressionAttributeValues={":pk": {"S": "U1"}}, Limit=0)
    with pytest.raises(ValidationException, match="Limit"):
        client.scan(TableName="Events", Limit=0)

    # High-level DynamoDBBridgeTable marshals plain ExclusiveStartKey & unmarshals LastEvaluatedKey.
    monkeypatch.delenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", raising=False)
    tbl = DynamoDBBridgeTable(client, "Events")
    tp1 = tbl.query(
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": "U1"},
        Limit=2,
    )
    assert tp1["LastEvaluatedKey"] == {"PK": "U1", "SK": "001"}
    tp2 = tbl.query(
        KeyConditionExpression="PK = :pk",
        ExpressionAttributeValues={":pk": "U1"},
        ExclusiveStartKey=tp1["LastEvaluatedKey"],
        Limit=2,
    )
    assert [it["SK"] for it in tp2["Items"]] == ["002", "003"]

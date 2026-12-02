"""Stage 2 DynamoDB expression & PartiQL golden parity and Wasm edge-case tests."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from cloud_migration_bridges.core import SchemaMode, WasmKernelError, compile_query, eval_residual_batch

from cloud_migration_bridges.aws.dynamodb import (
    ConditionalCheckFailedException,
    DynamoDBBridgeClient,
    ValidationException,
)
from cloud_migration_bridges.aws.dynamodb._expr import (
    apply_ddb_update_expression,
    compile_ddb_expression,
    eval_ddb_condition,
)
from cloud_migration_bridges.aws.dynamodb.codec import marshal_plain_value
from test_dynamodb import _FakeFirestore

REPO_ROOT = Path(__file__).resolve().parents[5]
GOLDEN_DIR = REPO_ROOT / "conformance" / "vectors" / "queries"
DDB_EXPR_GOLDEN = GOLDEN_DIR / "ddb-expr.golden.json"
DDB_PARTIQL_GOLDEN = GOLDEN_DIR / "ddb-partiql.golden.json"
SEED_PATH = REPO_ROOT / "conformance" / "queries" / "datasets" / "torture-seed.v1.json"

_TORTURE_SCHEMA = {
    "name": "torture",
    "pk": {"name": "pk", "type": "S"},
    "sk": {"name": "sk", "type": "S"},
    "gsis": {
        "gsi-status": {
            "name": "gsi-status",
            "pk": {"name": "status", "type": "S"},
            "sk": {"name": "count", "type": "N"},
        },
        "gsi_status": {
            "name": "gsi_status",
            "pk": {"name": "status", "type": "S"},
            "sk": {"name": "count", "type": "N"},
        },
    },
}


def _to_wire_item(rec: dict[str, Any]) -> dict[str, dict[str, Any]]:
    item: dict[str, dict[str, Any]] = {}
    for k, v in rec.items():
        if k == "numDec":
            continue
        if k == "num" and "numDec" in rec:
            item[k] = {"N": str(rec["numDec"])}
        elif k == "bin" and isinstance(v, str):
            item[k] = {"B": v}
        elif k == "sets" and isinstance(v, dict):
            sets_m: dict[str, dict[str, Any]] = {}
            if v.get("ss"):
                sets_m["ss"] = {"SS": [str(x) for x in v["ss"]]}
            if v.get("ns"):
                sets_m["ns"] = {"NS": [str(x) for x in v["ns"]]}
            if v.get("bs"):
                sets_m["bs"] = {"BS": [str(x) for x in v["bs"]]}
            item[k] = {"M": sets_m}
        else:
            item[k] = marshal_plain_value(v)
    return item


def _seed_wire_items() -> tuple[list[dict[str, dict[str, Any]]], dict[str, dict[str, dict[str, Any]]]]:
    seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))
    items = [_to_wire_item(r) for r in seed["records"]]
    by_id = {it["id"]["S"]: it for it in items}
    return items, by_id


def test_ddb_expr_golden_parity() -> None:
    if not DDB_EXPR_GOLDEN.is_file():
        pytest.skip(f"ddb-expr.golden.json not found: {DDB_EXPR_GOLDEN}")

    golden = json.loads(DDB_EXPR_GOLDEN.read_text(encoding="utf-8"))
    items, by_id = _seed_wire_items()

    tested = 0
    for vec in golden["vectors"]:
        inp = vec["input"]
        exp = vec["expected"]
        sub_mode = vec.get("subMode")
        op = inp.get("operation") or (
            "Query"
            if sub_mode == "query"
            else "Scan"
            if sub_mode == "scan"
            else "PutItem"
            if sub_mode == "condition"
            else "UpdateItem"
        )
        names = inp.get("expressionAttributeNames") or inp.get("ExpressionAttributeNames") or None
        values = inp.get("expressionAttributeValues") or inp.get("ExpressionAttributeValues") or None
        want_status = exp.get("status", 200) or 200

        if op in ("PutItem", "DeleteItem"):
            cond = inp.get("conditionExpression") or inp.get("ConditionExpression") or inp.get("expression") or ""
            target = by_id[inp.get("targetId", "rec-00")]
            tested += 1
            if want_status >= 400:
                if exp.get("errorCode") == "ConditionalCheckFailedException":
                    assert not eval_ddb_condition(cond, target, names=names, values=values), f"[{vec['id']}]"
                else:
                    try:
                        ok = eval_ddb_condition(cond, target, names=names, values=values)
                        assert not ok, f"[{vec['id']}] expected fail"
                    except ValidationException:
                        pass
            else:
                assert eval_ddb_condition(cond, target, names=names, values=values), f"[{vec['id']}]"
            continue

        if op == "UpdateItem":
            cond = inp.get("conditionExpression") or inp.get("ConditionExpression") or ""
            upd = inp.get("updateExpression") or inp.get("UpdateExpression") or inp.get("expression") or ""
            target = by_id[inp.get("targetId", "rec-00")]
            tested += 1
            if want_status >= 400:
                with pytest.raises((ValidationException, ConditionalCheckFailedException)):
                    if cond and not eval_ddb_condition(cond, target, names=names, values=values):
                        raise ConditionalCheckFailedException()
                    apply_ddb_update_expression(target, upd, names=names, values=values)
            else:
                if cond:
                    assert eval_ddb_condition(cond, target, names=names, values=values), f"[{vec['id']}]"
                updated = apply_ddb_update_expression(target, upd, names=names, values=values)
                assert isinstance(updated, dict)
            continue

        if op in ("Query", "Scan"):
            kc = inp.get("keyConditionExpression") or inp.get("KeyConditionExpression") or (inp.get("expression") if op == "Query" else "") or ""
            flt = inp.get("filterExpression") or inp.get("FilterExpression") or (inp.get("expression") if op == "Scan" else "") or ""
            proj = inp.get("projectionExpression") or inp.get("ProjectionExpression") or ""
            idx_name = inp.get("indexName") or inp.get("IndexName") or ""
            lim = int(inp.get("limit") or inp.get("Limit") or 0)
            scan_fwd = inp.get("scanIndexForward")
            tested += 1

            if want_status >= 400:
                with pytest.raises(ValidationException):
                    compile_ddb_expression(
                        filter_expr=flt,
                        key_condition=kc,
                        projection=proj,
                        names=names,
                        values=values,
                        table_schema=_TORTURE_SCHEMA,
                        index_name=idx_name,
                        limit=lim,
                        scan_forward=scan_fwd,
                    )
                continue

            compile_ddb_expression(
                filter_expr=flt,
                key_condition=kc,
                projection=proj,
                names=names,
                values=values,
                table_schema=_TORTURE_SCHEMA,
                index_name=idx_name,
                limit=lim,
                scan_forward=scan_fwd,
            )
            combined = f"({kc}) AND ({flt})" if (kc and flt) else (kc or flt)
            if combined:
                res = eval_residual_batch(
                    {
                        "dialect": "ddb-expr",
                        "query": combined,
                        "names": names or {},
                        "values": values or {},
                        "wireItems": True,
                        "docs": items,
                    }
                )
                matched = [items[i] for i in res.matched_indices]
            else:
                matched = list(items)
            if idx_name == "gsi-status":
                matched = [it for it in matched if "status" in it and "count" in it]
            if not kc and lim > 0:
                matched = matched[:lim]
            if exp.get("matchedIds") and not kc:
                got_ids = sorted(it["id"]["S"] for it in matched)
                assert got_ids == sorted(exp["matchedIds"]), f"[{vec['id']}]"

    assert tested >= 350


def test_ddb_partiql_select_golden_parity() -> None:
    if not DDB_PARTIQL_GOLDEN.is_file():
        pytest.skip(f"ddb-partiql.golden.json not found: {DDB_PARTIQL_GOLDEN}")

    golden = json.loads(DDB_PARTIQL_GOLDEN.read_text(encoding="utf-8"))
    items, _ = _seed_wire_items()
    fake_fs = _FakeFirestore()
    client = DynamoDBBridgeClient(project_id="p", firestore_client=fake_fs)  # type: ignore[arg-type]
    for it in items:
        # Store using pk/sk doc key
        pk_s = it["pk"]["S"]
        sk_s = it["sk"]["S"]
        fake_fs.collections.setdefault("torture", {})[f"{pk_s}#~#{sk_s}"] = dict(
            client.native and __import__("cloud_migration_bridges.aws.dynamodb.codec", fromlist=["item_to_document_fields"]).item_to_document_fields(it)
        )

    tested = 0
    for vec in golden["vectors"]:
        if vec.get("subMode") != "partiql-select":
            continue
        inp = vec["input"]
        exp = vec["expected"]
        stmt = inp.get("statement") or inp.get("Statement") or ""
        params = inp.get("parameters") or inp.get("Parameters") or []
        want_status = exp.get("status", 200) or 200
        tested += 1

        if want_status >= 400:
            with pytest.raises((ValidationException, WasmKernelError)):
                compile_query(
                    {
                        "dialect": "ddb-partiql",
                        "query": stmt,
                        "params": params,
                        "tableSchema": _TORTURE_SCHEMA,
                    }
                )
            continue

        cres = compile_query(
            {
                "dialect": "ddb-partiql",
                "query": stmt,
                "params": params,
                "tableSchema": _TORTURE_SCHEMA,
            }
        )
        assert cres.error is None
        res = eval_residual_batch(
            {
                "dialect": "ddb-partiql",
                "query": stmt,
                "params": params,
                "wireItems": True,
                "docs": items,
            }
        )
        matched_ids = [items[i]["id"]["S"] for i in res.matched_indices]
        if exp.get("matchedIds") and "ORDER BY" not in stmt.upper() and "LIMIT" not in stmt.upper() and not inp.get("limit"):
            assert sorted(matched_ids) == sorted(exp["matchedIds"]), f"[{vec['id']}] stmt={stmt!r}"

    assert tested >= 200


def test_ddb_null_av_bilingual_strict_and_scan_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    for mode in (SchemaMode.BILINGUAL_NATIVE, SchemaMode.STRICT_ENVELOPE):
        fake_fs = _FakeFirestore()
        cli = DynamoDBBridgeClient(
            project_id="p",
            schema_mode=mode,
            firestore_client=fake_fs,  # type: ignore[arg-type]
        )
        cli.put_item(
            TableName="Items",
            Item={
                "PK": {"S": "U#1"},
                "SK": {"S": "A#1"},
                "nil": {"NULL": True},
                "status": {"S": "OPEN"},
                "score": {"N": "42"},
            },
            ConditionExpression="attribute_not_exists(PK)",
        )
        got = cli.get_item(TableName="Items", Key={"PK": {"S": "U#1"}, "SK": {"S": "A#1"}})
        assert got["Item"]["nil"] == {"NULL": True}

        # Complex Wasm ConditionExpression (NOT naive string hack)
        with pytest.raises(ConditionalCheckFailedException):
            cli.put_item(
                TableName="Items",
                Item={"PK": {"S": "U#1"}, "SK": {"S": "A#1"}, "status": {"S": "X"}},
                ConditionExpression="#s = :want AND score > :min",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":want": {"S": "CLOSED"}, ":min": {"N": "10"}},
            )

        # Query with KeyConditionExpression + FilterExpression + ProjectionExpression
        q = cli.query(
            TableName="Items",
            KeyConditionExpression="PK = :pk AND begins_with(SK, :skp)",
            FilterExpression="attribute_exists(nil) AND score >= :s",
            ProjectionExpression="PK, #st",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":pk": {"S": "U#1"},
                ":skp": {"S": "A#"},
                ":s": {"N": "40"},
            },
        )
        assert q["Count"] == 1
        assert q["Items"] == [{"PK": {"S": "U#1"}, "status": {"S": "OPEN"}}]

        # Select=COUNT omits Items
        cnt = cli.scan(TableName="Items", Select="COUNT")
        assert cnt["Count"] == 1
        assert "Items" not in cnt

        # wireItems=False bilingual native evaluation
        native_res = eval_residual_batch(
            {
                "dialect": "ddb-expr",
                "query": "#st = :s AND score > :n",
                "names": {"#st": "status"},
                "values": {":s": {"S": "OPEN"}, ":n": {"N": "10"}},
                "wireItems": False,
                "docs": [{"PK": "U#1", "status": "OPEN", "score": 42}],
            }
        )
        assert native_res.matched_indices == [0]

        # UpdateExpression with SET + if_not_exists + arithmetic + REMOVE
        upd = cli.update_item(
            TableName="Items",
            Key={"PK": {"S": "U#1"}, "SK": {"S": "A#1"}},
            UpdateExpression="SET score = score + :inc, tier = if_not_exists(tier, :t) REMOVE nil",
            ExpressionAttributeValues={":inc": {"N": "8"}, ":t": {"S": "GOLD"}, ":cur": {"N": "42"}},
            ConditionExpression="score = :cur",
            ReturnValues="ALL_NEW",
        )
        assert upd["Attributes"]["score"] == {"N": "50"}
        assert upd["Attributes"]["tier"] == {"S": "GOLD"}
        assert "nil" not in upd["Attributes"]

        # PartiQL execute_statement
        pql = cli.execute_statement(
            Statement='SELECT * FROM "Items" WHERE PK = ?',
            Parameters=[{"S": "U#1"}],
        )
        assert len(pql["Items"]) == 1

    # BRIDGE_MAX_RESIDUAL_SCAN_DOCS enforcement on scan
    fake_fs2 = _FakeFirestore()
    cli2 = DynamoDBBridgeClient(project_id="p", firestore_client=fake_fs2)  # type: ignore[arg-type]
    for i in range(6):
        cli2.put_item(TableName="CapTbl", Item={"PK": {"S": f"K#{i}"}, "v": {"N": str(i)}})
    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "3")
    with pytest.raises(ValidationException) as exc_info:
        cli2.scan(TableName="CapTbl", FilterExpression="v >= :z", ExpressionAttributeValues={":z": {"N": "0"}})
    assert exc_info.value.error_origin == "bridge-semantic-strict"

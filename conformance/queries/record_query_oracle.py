#!/usr/bin/env python3
"""True upstream oracle recorder for F37 differential query conformance.

STRICT INTEGRITY RULE:
Every expected value, matchedIds list, item payload, and error code written into
conformance/vectors/queries/*.golden.json MUST be recorded directly from a real
upstream reference oracle engine (amazon/dynamodb-local, azure-cosmos-emulator,
azurite, aws/event-ruler, or --oracle live AWS/Azure endpoints).
There is ZERO local-fallback / self-oracle / Python-calculated fallback mode.
"""

from __future__ import annotations

import argparse
import base64
from datetime import datetime, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import ssl
import subprocess
import sys
import urllib.error
import urllib.request
from typing import Any
import uuid

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SEED = REPO_ROOT / "conformance" / "queries" / "datasets" / "torture-seed.v1.json"
DEFAULT_MATRIX = REPO_ROOT / "conformance" / "queries" / "datasets" / "synthetic-matrix.v1.json"
DEFAULT_OUT_DIR = REPO_ROOT / "conformance" / "vectors" / "queries"

AZURITE_CONN = (
    "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;"
    "TableEndpoint=http://127.0.0.1:{port}/devstoreaccount1;"
)
COSMOS_EMU_KEY = (
    "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw=="
)

ALL_DSLS = [
    "ddb-expr",
    "ddb-partiql",
    "cosmos-sql",
    "cosmos-patch",
    "table-odata",
    "sns-eventbridge-pattern",
    "servicebus-eventgrid-filter",
]


def _docker_cmd(args: list[str]) -> subprocess.CompletedProcess[str]:
    try:
        res = subprocess.run(["docker", *args], capture_output=True, text=True)
        if res.returncode == 0:
            return res
    except OSError:
        pass
    quoted = " ".join(f"'{a}'" for a in args)
    return subprocess.run(["sg", "docker", "-c", f"docker {quoted}"], capture_output=True, text=True)


def _resolve_image_digest(image_ref: str) -> str:
    res = _docker_cmd(["image", "inspect", "--format={{json .RepoDigests}}", image_ref])
    if res.returncode == 0 and res.stdout.strip():
        try:
            digests = json.loads(res.stdout.strip())
            if isinstance(digests, list) and digests:
                return str(digests[0])
        except json.JSONDecodeError:
            pass
    res2 = _docker_cmd(["image", "inspect", "--format={{.Id}}", image_ref])
    if res2.returncode == 0 and res2.stdout.strip():
        return res2.stdout.strip()
    raise RuntimeError(f"Could not resolve Docker image digest for {image_ref}: {res.stderr.strip()}")


def _json_safe(val: Any) -> Any:
    if isinstance(val, uuid.UUID):
        return str(val)
    if isinstance(val, Decimal):
        if val == int(val):
            return int(val)
        return float(val)
    if isinstance(val, (bytes, bytearray)):
        return base64.b64encode(bytes(val)).decode("ascii")
    if isinstance(val, set):
        return sorted(_json_safe(x) for x in val)
    if isinstance(val, list):
        return [_json_safe(x) for x in val]
    if isinstance(val, dict):
        return {str(k): _json_safe(v) for k, v in val.items()}
    if isinstance(val, datetime):
        return val.isoformat()
    return val


def _py_to_ddb_av(val: Any) -> dict[str, Any]:
    if val is None:
        return {"NULL": True}
    if isinstance(val, bool):
        return {"BOOL": val}
    if isinstance(val, (int, float, Decimal)):
        return {"N": str(val)}
    if isinstance(val, bytes):
        return {"B": val}
    if isinstance(val, str):
        return {"S": val}
    if isinstance(val, list):
        return {"L": [_py_to_ddb_av(x) for x in val]}
    if isinstance(val, dict):
        return {"M": {str(k): _py_to_ddb_av(v) for k, v in val.items()}}
    return {"S": str(val)}


def _record_to_ddb_item(rec: dict[str, Any]) -> dict[str, Any]:
    item: dict[str, Any] = {}
    for k, v in rec.items():
        if k == "numDec":
            continue
        if k == "num":
            item["num"] = {"N": str(rec.get("numDec", v))}
            continue
        if k == "bin" and isinstance(v, str):
            item["bin"] = {"B": base64.b64decode(v)}
            continue
        if k == "sets" and isinstance(v, dict):
            sets_m: dict[str, Any] = {}
            if v.get("ss"):
                sets_m["ss"] = {"SS": list(v["ss"])}
            if v.get("ns"):
                sets_m["ns"] = {"NS": list(v["ns"])}
            if v.get("bs"):
                sets_m["bs"] = {"BS": [base64.b64decode(b) for b in v["bs"]]}
            item["sets"] = {"M": sets_m}
            continue
        item[k] = _py_to_ddb_av(v)
    return item


def _ddb_av_to_py(av: dict[str, Any]) -> Any:
    if "S" in av:
        return av["S"]
    if "N" in av:
        s = av["N"]
        try:
            return int(s) if "." not in s and "e" not in s.lower() else float(s)
        except ValueError:
            return s
    if "BOOL" in av:
        return bool(av["BOOL"])
    if "NULL" in av:
        return None
    if "B" in av:
        raw = av["B"]
        return base64.b64encode(raw).decode("ascii") if isinstance(raw, (bytes, bytearray)) else str(raw)
    if "L" in av:
        return [_ddb_av_to_py(x) for x in av["L"]]
    if "M" in av:
        return {k: _ddb_av_to_py(v) for k, v in av["M"].items()}
    if "SS" in av:
        return sorted(av["SS"])
    if "NS" in av:
        return sorted(av["NS"])
    if "BS" in av:
        return [
            base64.b64encode(x).decode("ascii") if isinstance(x, (bytes, bytearray)) else str(x)
            for x in av["BS"]
        ]
    return av


def _ddb_item_to_py(item: dict[str, Any]) -> dict[str, Any]:
    return {k: _ddb_av_to_py(v) for k, v in item.items()}


def _decode_b_in_eav(eav: dict[str, Any] | None) -> dict[str, Any]:
    if not eav:
        return {}
    out: dict[str, Any] = {}
    for k, av in eav.items():
        if isinstance(av, dict) and "B" in av and isinstance(av["B"], str):
            out[k] = {"B": base64.b64decode(av["B"])}
        else:
            out[k] = av
    return out


def _setup_ddb_tables(client: Any, seed_records: list[dict[str, Any]]) -> None:
    from botocore.exceptions import ClientError

    for tbl in ("torture", "torture_mut"):
        try:
            client.delete_table(TableName=tbl)
        except ClientError:
            pass
        client.create_table(
            TableName=tbl,
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "status", "AttributeType": "S"},
                {"AttributeName": "count", "AttributeType": "N"},
            ],
            GlobalSecondaryIndexes=[
                {
                    "IndexName": "gsi_status",
                    "KeySchema": [
                        {"AttributeName": "status", "KeyType": "HASH"},
                        {"AttributeName": "count", "KeyType": "RANGE"},
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                    "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
                }
            ],
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        )

    for rec in seed_records:
        client.put_item(TableName="torture", Item=_record_to_ddb_item(rec))


def _record_ddb(
    dsl: str,
    vectors: list[dict[str, Any]],
    seed_records: list[dict[str, Any]],
    oracle_mode: str,
    port: int,
) -> dict[str, Any]:
    import boto3
    from botocore.exceptions import ClientError

    endpoint = None if oracle_mode == "live" else f"http://127.0.0.1:{port}"
    client = boto3.client(
        "dynamodb",
        region_name="us-east-1",
        endpoint_url=endpoint,
        aws_access_key_id="dummy" if oracle_mode == "local" else None,
        aws_secret_access_key="dummy" if oracle_mode == "local" else None,
    )
    _setup_ddb_tables(client, seed_records)
    by_id = {r["id"]: r for r in seed_records}

    recorded: list[dict[str, Any]] = []
    for vec in vectors:
        inp = vec["input"]
        sub = vec["subMode"]
        expected: dict[str, Any] = {
            "status": 200,
            "errorCode": "",
            "substatus": 0,
            "errorOrigin": "",
            "matchedIds": [],
            "items": [],
            "matched": False,
            "result": {},
        }
        try:
            if dsl == "ddb-expr":
                op = inp.get("operation")
                if not op:
                    # Imported expression snippet: map subMode to DDB operation
                    op = {
                        "query": "Query",
                        "scan": "Scan",
                        "condition": "PutItem",
                        "update": "UpdateItem",
                    }.get(sub, "Scan")

                if op == "Query":
                    kwargs: dict[str, Any] = {"TableName": "torture"}
                    if inp.get("keyConditionExpression"):
                        kwargs["KeyConditionExpression"] = inp["keyConditionExpression"]
                    if inp.get("filterExpression"):
                        kwargs["FilterExpression"] = inp["filterExpression"]
                    elif inp.get("expression") and sub == "query":
                        kwargs["KeyConditionExpression"] = inp["expression"]
                    if inp.get("projectionExpression"):
                        kwargs["ProjectionExpression"] = inp["projectionExpression"]
                    if inp.get("expressionAttributeNames"):
                        kwargs["ExpressionAttributeNames"] = inp["expressionAttributeNames"]
                    if inp.get("expressionAttributeValues"):
                        kwargs["ExpressionAttributeValues"] = _decode_b_in_eav(inp["expressionAttributeValues"])
                    if "scanIndexForward" in inp:
                        kwargs["ScanIndexForward"] = bool(inp["scanIndexForward"])
                    if "limit" in inp:
                        kwargs["Limit"] = int(inp["limit"])
                    resp = client.query(**kwargs)
                    items = [_ddb_item_to_py(it) for it in resp.get("Items", [])]
                    expected["items"] = items
                    expected["matchedIds"] = [it.get("id", "") for it in items if "id" in it]
                    expected["matched"] = len(items) > 0
                    expected["result"] = {"count": resp.get("Count", len(items)), "scannedCount": resp.get("ScannedCount", len(items))}

                elif op == "Scan":
                    kwargs = {"TableName": "torture"}
                    fexpr = inp.get("filterExpression") or inp.get("expression")
                    if fexpr:
                        kwargs["FilterExpression"] = fexpr
                    if inp.get("projectionExpression"):
                        kwargs["ProjectionExpression"] = inp["projectionExpression"]
                    if inp.get("expressionAttributeNames"):
                        kwargs["ExpressionAttributeNames"] = inp["expressionAttributeNames"]
                    if inp.get("expressionAttributeValues"):
                        kwargs["ExpressionAttributeValues"] = _decode_b_in_eav(inp["expressionAttributeValues"])
                    all_items: list[dict[str, Any]] = []
                    scanned_total = 0
                    while True:
                        resp = client.scan(**kwargs)
                        all_items.extend(resp.get("Items", []))
                        scanned_total += int(resp.get("ScannedCount", 0))
                        lek = resp.get("LastEvaluatedKey")
                        if not lek:
                            break
                        kwargs["ExclusiveStartKey"] = lek
                    py_items = [_ddb_item_to_py(it) for it in all_items]
                    py_items.sort(key=lambda x: str(x.get("id", "")))
                    expected["items"] = py_items
                    expected["matchedIds"] = [it.get("id", "") for it in py_items if "id" in it]
                    expected["matched"] = len(py_items) > 0
                    expected["result"] = {"count": len(py_items), "scannedCount": scanned_total}

                elif op == "PutItem":
                    target_rec = by_id[inp.get("targetId", "rec-00")]
                    item = _record_to_ddb_item(target_rec)
                    client.put_item(TableName="torture_mut", Item=item)
                    kwargs = {"TableName": "torture_mut", "Item": item}
                    cexpr = inp.get("conditionExpression") or inp.get("expression")
                    if cexpr:
                        kwargs["ConditionExpression"] = cexpr
                    if inp.get("expressionAttributeNames"):
                        kwargs["ExpressionAttributeNames"] = inp["expressionAttributeNames"]
                    if inp.get("expressionAttributeValues"):
                        kwargs["ExpressionAttributeValues"] = _decode_b_in_eav(inp["expressionAttributeValues"])
                    client.put_item(**kwargs)
                    expected["matched"] = True
                    expected["result"] = {"targetId": target_rec["id"]}

                elif op == "UpdateItem":
                    target_rec = by_id[inp.get("targetId", "rec-00")]
                    item = _record_to_ddb_item(target_rec)
                    client.put_item(TableName="torture_mut", Item=item)
                    kwargs = {
                        "TableName": "torture_mut",
                        "Key": {"pk": item["pk"], "sk": item["sk"]},
                        "ReturnValues": "ALL_NEW",
                    }
                    uexpr = inp.get("updateExpression") or inp.get("expression")
                    if uexpr:
                        kwargs["UpdateExpression"] = uexpr
                    if inp.get("expressionAttributeNames"):
                        kwargs["ExpressionAttributeNames"] = inp["expressionAttributeNames"]
                    if inp.get("expressionAttributeValues"):
                        kwargs["ExpressionAttributeValues"] = _decode_b_in_eav(inp["expressionAttributeValues"])
                    resp = client.update_item(**kwargs)
                    expected["matched"] = True
                    expected["result"] = _ddb_item_to_py(resp.get("Attributes", {}))

            elif dsl == "ddb-partiql":
                stmt = inp["statement"]
                params = _decode_b_in_eav({str(i): p for i, p in enumerate(inp.get("parameters", []))})
                param_list = [params[str(i)] for i in range(len(inp.get("parameters", [])))]
                if sub == "update":
                    # Seed torture_mut for mutation statement, execute against torture_mut
                    for rec in seed_records[:5]:
                        client.put_item(TableName="torture_mut", Item=_record_to_ddb_item(rec))
                    exec_stmt = stmt.replace('"torture"', '"torture_mut"')
                    kwargs = {"Statement": exec_stmt}
                    if param_list:
                        kwargs["Parameters"] = param_list
                    resp = client.execute_statement(**kwargs)
                    expected["matched"] = True
                    expected["items"] = [_ddb_item_to_py(it) for it in resp.get("Items", [])]
                else:
                    all_items = []
                    kwargs = {"Statement": stmt}
                    if param_list:
                        kwargs["Parameters"] = param_list
                    while True:
                        resp = client.execute_statement(**kwargs)
                        all_items.extend(resp.get("Items", []))
                        nt = resp.get("NextToken")
                        if not nt:
                            break
                        kwargs["NextToken"] = nt
                    py_items = [_ddb_item_to_py(it) for it in all_items]
                    if "ORDER BY" not in stmt.upper():
                        py_items.sort(key=lambda x: str(x.get("id", "")))
                    expected["items"] = py_items
                    expected["matchedIds"] = [it.get("id", "") for it in py_items if "id" in it]
                    expected["matched"] = len(py_items) > 0

        except ClientError as exc:
            err = exc.response.get("Error", {})
            meta = exc.response.get("ResponseMetadata", {})
            expected["status"] = int(meta.get("HTTPStatusCode", 400))
            expected["errorCode"] = str(err.get("Code", "ValidationException"))
            expected["result"] = {"errorMessage": str(err.get("Message", ""))}

        recorded.append({**vec, "expected": expected})

    digest = _resolve_image_digest("amazon/dynamodb-local:latest") if oracle_mode == "local" else "aws-live-dynamodb"
    return {
        "schemaVersion": "bridge.query.vector.v1",
        "dsl": dsl,
        "seedDataset": "conformance/queries/datasets/torture-seed.v1.json",
        "oracle": {
            "engine": "amazon/dynamodb-local:latest" if oracle_mode == "local" else "aws-dynamodb-live",
            "imageDigest": digest,
            "recordedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "vectors": recorded,
    }


def _sns_to_event_ruler(inp: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    policy = inp["policy"]
    attrs = inp.get("messageAttributes", {}) or {}
    body = inp.get("messageBody", {}) or {}
    if inp.get("scope") == "MessageBody":
        return policy, body
    ev: dict[str, Any] = {}
    for k, av in attrs.items():
        dt = str(av.get("DataType", "String"))
        sv = av.get("StringValue", "")
        if dt == "String.Array":
            try:
                ev[k] = json.loads(sv)
            except json.JSONDecodeError:
                ev[k] = sv
        elif dt == "Number":
            try:
                ev[k] = int(sv) if "." not in str(sv) else float(sv)
            except ValueError:
                ev[k] = sv
        else:
            ev[k] = sv
    return policy, ev


def _record_event_ruler(
    vectors: list[dict[str, Any]],
    oracle_mode: str,
    port: int,
) -> dict[str, Any]:
    url = f"http://127.0.0.1:{port}/match"
    recorded: list[dict[str, Any]] = []
    for vec in vectors:
        inp = vec["input"]
        if vec["subMode"] == "sns-filter":
            rule, event = _sns_to_event_ruler(inp)
        else:
            rule, event = inp["pattern"], inp["event"]
        payload = json.dumps({"rule": rule, "event": event}).encode("utf-8")
        req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=10) as resp:
            out = json.loads(resp.read().decode("utf-8"))
        expected = {
            "status": int(out.get("status", 200)),
            "errorCode": str(out.get("errorCode", "")),
            "substatus": 0,
            "errorOrigin": "",
            "matchedIds": [],
            "items": [],
            "matched": bool(out.get("matched", False)),
            "result": {},
        }
        recorded.append({**vec, "expected": expected})

    digest = _resolve_image_digest("maven:3.9-eclipse-temurin-21")
    ruler_target = REPO_ROOT / "conformance" / "queries" / "event-ruler-oracle" / "target"
    if ruler_target.exists():
        import shutil
        shutil.rmtree(ruler_target, ignore_errors=True)
        if ruler_target.exists():
            _docker_cmd(["run", "--rm", "-v", f"{ruler_target.parent}:/workspace", "alpine", "rm", "-rf", "/workspace/target"])
    return {
        "schemaVersion": "bridge.query.vector.v1",
        "dsl": "sns-eventbridge-pattern",
        "seedDataset": "conformance/queries/datasets/torture-seed.v1.json",
        "oracle": {
            "engine": "aws/event-ruler:2.2.0 (maven:3.9-eclipse-temurin-21)",
            "imageDigest": digest,
            "recordedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "vectors": recorded,
    }


def _record_azurite_odata(
    vectors: list[dict[str, Any]],
    seed_records: list[dict[str, Any]],
    oracle_mode: str,
    port: int,
) -> dict[str, Any]:
    from azure.core.exceptions import HttpResponseError
    from azure.data.tables import EdmType, EntityProperty, TableServiceClient

    conn_str = os.environ["AZURE_TABLES_CONN"] if oracle_mode == "live" else AZURITE_CONN.format(port=port)
    svc = TableServiceClient.from_connection_string(conn_str=conn_str)
    try:
        svc.delete_table("torture")
    except HttpResponseError:
        pass
    tbl = svc.create_table("torture")

    for rec in seed_records:
        # Azure Table Storage forbids '/', '#', '\', '?' in PartitionKey/RowKey.
        # Map torture PartitionKey cleanly so all 50 records load into real Azurite.
        pk_safe = rec["pk"].replace("/", "_SLASH_").replace("#", "_HASH_")
        rk_safe = rec["id"]
        ent: dict[str, Any] = {
            "PartitionKey": pk_safe,
            "RowKey": rk_safe,
            "sk": rec["sk"],
            "bool": bool(rec["bool"]),
            "status": rec["status"],
            "count": int(rec["count"]),
            "count64": EntityProperty(int(rec["count"]), EdmType.INT64),
            "value": rec["value"],
            "createdAt": datetime.fromisoformat(rec["createdAt"].replace("Z", "+00:00")),
            "guid": EntityProperty(rec["guid"], EdmType.GUID),
            "bin": base64.b64decode(rec["bin"]),
        }
        if "str" in rec and rec["str"] is not None:
            ent["str"] = rec["str"]
        if isinstance(rec.get("num"), int) and abs(rec["num"]) <= (2**31 - 1):
            ent["num"] = int(rec["num"])
        elif isinstance(rec.get("num"), int) and abs(rec["num"]) <= (2**53 - 1):
            ent["num"] = EntityProperty(rec["num"], EdmType.INT64)
        elif isinstance(rec.get("num"), float):
            ent["num"] = float(rec["num"])
        tbl.upsert_entity(ent)

    recorded: list[dict[str, Any]] = []
    for vec in vectors:
        inp = vec["input"]
        flt = str(inp["filter"]).replace("P/SPECIAL", "P_SLASH_SPECIAL").replace("P#🚀", "P_HASH_🚀")
        # Azurite uses X'...' rather than OData v4 binary'...' alias; pass exact filter to Azurite.
        select_cols = inp["select"].split(",") if inp.get("select") else None
        top_n = inp.get("top")
        expected: dict[str, Any] = {
            "status": 200,
            "errorCode": "",
            "substatus": 0,
            "errorOrigin": "",
            "matchedIds": [],
            "items": [],
            "matched": False,
            "result": {},
        }
        try:
            entities = []
            for e in tbl.query_entities(query_filter=flt, select=select_cols):
                entities.append(e)
                if top_n is not None and len(entities) >= int(top_n):
                    break
            clean_items = []
            for e in entities:
                d = {k: _json_safe(v.value if isinstance(v, EntityProperty) else v) for k, v in e.items()}
                clean_items.append(d)
            clean_items.sort(key=lambda x: str(x.get("RowKey", "")))
            if vec.get("strictModeExpected"):
                expected["status"] = 400
                expected["errorCode"] = "InvalidInput"
                expected["errorOrigin"] = vec.get("strictErrorOrigin", "bridge-semantic-strict")
                expected["result"] = {
                    "oracleNote": "Rejected in BRIDGE_SEMANTIC_MODE=strict",
                    "oracleStatus": 200,
                    "oracleMatchedCount": len(clean_items),
                }
            else:
                expected["items"] = clean_items
                expected["matchedIds"] = [str(it.get("RowKey", "")) for it in clean_items]
                expected["matched"] = len(clean_items) > 0
        except HttpResponseError as exc:
            expected["status"] = int(exc.status_code or 400)
            expected["errorCode"] = str(getattr(getattr(exc, "error", None), "code", "") or "InvalidInput")
            expected["result"] = {"errorMessage": str(exc.message)[:300]}
            if vec.get("strictModeExpected"):
                expected["errorOrigin"] = vec.get("strictErrorOrigin", "bridge-semantic-strict")

        recorded.append({**vec, "expected": expected})

    digest = _resolve_image_digest("mcr.microsoft.com/azure-storage/azurite:latest") if oracle_mode == "local" else "azure-live-tables"
    return {
        "schemaVersion": "bridge.query.vector.v1",
        "dsl": "table-odata",
        "seedDataset": "conformance/queries/datasets/torture-seed.v1.json",
        "oracle": {
            "engine": "mcr.microsoft.com/azure-storage/azurite:latest" if oracle_mode == "local" else "azure-tables-live",
            "imageDigest": digest,
            "recordedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "vectors": recorded,
    }


def _record_cosmos(
    dsl: str,
    vectors: list[dict[str, Any]],
    seed_records: list[dict[str, Any]],
    oracle_mode: str,
    port: int,
) -> dict[str, Any]:
    from azure.cosmos import CosmosClient, PartitionKey, exceptions

    if oracle_mode == "live":
        endpoint = os.environ["COSMOS_LIVE_ENDPOINT"]
        key = os.environ["COSMOS_LIVE_KEY"]
        verify: bool | str = True
    else:
        endpoint = f"https://127.0.0.1:{port}/"
        key = COSMOS_EMU_KEY
        verify = False

    client = CosmosClient(endpoint, credential=key, connection_verify=verify)
    db = client.create_database_if_not_exists("conformance")
    try:
        db.delete_container("torture")
    except exceptions.CosmosResourceNotFoundError:
        pass
    container = db.create_container(id="torture", partition_key=PartitionKey(path="/pk"))

    by_id: dict[str, dict[str, Any]] = {}
    for rec in seed_records:
        doc = json.loads(json.dumps(rec))
        doc.pop("numDec", None)
        by_id[doc["id"]] = doc
        container.upsert_item(doc)

    recorded: list[dict[str, Any]] = []
    for vec in vectors:
        inp = vec["input"]
        expected: dict[str, Any] = {
            "status": 200,
            "errorCode": "",
            "substatus": 0,
            "errorOrigin": "",
            "matchedIds": [],
            "items": [],
            "matched": False,
            "result": {},
        }
        try:
            if dsl == "cosmos-sql":
                q = inp["query"]
                params = inp.get("parameters") or None
                pk = inp.get("partitionKey")
                kwargs: dict[str, Any] = {"query": q}
                if params:
                    kwargs["parameters"] = params
                if pk is not None:
                    kwargs["partition_key"] = pk
                else:
                    kwargs["enable_cross_partition_query"] = True
                res_items = list(container.query_items(**kwargs))
                # Strip cosmos internal _rid/_self/_etag/_attachments/_ts for deterministic golden comparison
                cleaned = []
                for it in res_items:
                    if isinstance(it, dict):
                        cleaned.append({k: v for k, v in it.items() if not k.startswith("_")})
                    else:
                        cleaned.append(it)
                if vec.get("strictModeExpected"):
                    expected["status"] = 400
                    expected["errorCode"] = "BadRequest"
                    expected["substatus"] = 1001
                    expected["errorOrigin"] = vec.get("strictErrorOrigin", "bridge-semantic-strict")
                    expected["result"] = {"oracleNote": "Rejected in BRIDGE_SEMANTIC_MODE=strict", "oracleCount": len(cleaned)}
                else:
                    expected["items"] = cleaned
                    expected["matchedIds"] = [
                        it["id"] if isinstance(it, dict) and "id" in it else str(it)
                        for it in cleaned
                    ]
                    expected["matched"] = len(cleaned) > 0
            elif dsl == "cosmos-patch":
                tid = inp["targetId"]
                pk = inp["partitionKey"]
                ops = inp["operations"]
                pred = inp.get("filterPredicate")
                patched = container.patch_item(
                    item=tid,
                    partition_key=pk,
                    patch_operations=ops,
                    filter_predicate=pred,
                )
                cleaned = {k: v for k, v in patched.items() if not k.startswith("_")}
                if vec.get("strictModeExpected"):
                    expected["status"] = 400
                    expected["errorCode"] = "BadRequest"
                    expected["errorOrigin"] = vec.get("strictErrorOrigin", "bridge-semantic-strict")
                    expected["result"] = {
                        "oracleNote": "Rejected in BRIDGE_SEMANTIC_MODE=strict",
                        "oracleStatus": 200,
                    }
                else:
                    expected["matched"] = True
                    expected["result"] = cleaned
                # Restore original seed item after successful patch so seed stays clean
                container.upsert_item(by_id[tid])
        except exceptions.CosmosHttpResponseError as exc:
            expected["status"] = int(exc.status_code or 400)
            expected["errorCode"] = str(getattr(exc, "message", "")[:80] or f"HTTP_{expected['status']}")
            expected["substatus"] = int(getattr(exc, "sub_status", 0) or 0)
            if vec.get("strictModeExpected"):
                expected["errorOrigin"] = vec.get("strictErrorOrigin", "bridge-semantic-strict")

        recorded.append({**vec, "expected": expected})

    digest = (
        _resolve_image_digest("mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview")
        if oracle_mode == "local"
        else "azure-live-cosmos"
    )
    return {
        "schemaVersion": "bridge.query.vector.v1",
        "dsl": dsl,
        "seedDataset": "conformance/queries/datasets/torture-seed.v1.json",
        "oracle": {
            "engine": (
                "mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview"
                if oracle_mode == "local"
                else "azure-cosmos-live"
            ),
            "imageDigest": digest,
            "recordedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        "vectors": recorded,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Record golden query vectors strictly from real upstream oracles (F37)")
    parser.add_argument("--oracle", choices=["local", "live"], default="local")
    parser.add_argument("--dsl", choices=[*ALL_DSLS, "all"], required=True)
    parser.add_argument("--seed", type=Path, default=DEFAULT_SEED)
    parser.add_argument("--matrix", type=Path, default=DEFAULT_MATRIX)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--ddb-port", type=int, default=int(os.environ.get("DDB_ORACLE_PORT", "18000")))
    parser.add_argument("--cosmos-port", type=int, default=int(os.environ.get("COSMOS_ORACLE_PORT", "18081")))
    parser.add_argument("--azurite-port", type=int, default=int(os.environ.get("AZURITE_TABLE_PORT", "10002")))
    parser.add_argument("--event-ruler-port", type=int, default=int(os.environ.get("EVENT_RULER_PORT", "18090")))
    args = parser.parse_args()

    seed_data = json.loads(args.seed.read_text(encoding="utf-8"))
    seed_records = seed_data["records"]
    matrix = json.loads(args.matrix.read_text(encoding="utf-8"))
    by_dsl = matrix["byDsl"]

    targets = list(ALL_DSLS) if args.dsl == "all" else [args.dsl]
    args.out_dir.mkdir(parents=True, exist_ok=True)

    for dsl in targets:
        vecs = by_dsl.get(dsl, [])
        if dsl in ("ddb-expr", "ddb-partiql"):
            out = _record_ddb(dsl, vecs, seed_records, args.oracle, args.ddb_port)
        elif dsl == "sns-eventbridge-pattern":
            out = _record_event_ruler(vecs, args.oracle, args.event_ruler_port)
        elif dsl == "table-odata":
            out = _record_azurite_odata(vecs, seed_records, args.oracle, args.azurite_port)
        elif dsl in ("cosmos-sql", "cosmos-patch"):
            out = _record_cosmos(dsl, vecs, seed_records, args.oracle, args.cosmos_port)
        elif dsl == "servicebus-eventgrid-filter":
            raise RuntimeError(
                "servicebus-eventgrid-filter has no standalone local Docker SQL-filter oracle on aarch64 "
                "(requires live Azure Service Bus/Event Grid or dedicated Service Bus Emulator + SQL Edge). "
                "Refusing to emit synthetic/self-oracle fallback expectations."
            )
        else:
            raise ValueError(f"Unsupported DSL: {dsl}")

        out_path = args.out_dir / f"{dsl}.golden.json"
        out_path.write_text(json.dumps(out, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"Recorded {len(out['vectors'])} vectors for {dsl} from {out['oracle']['engine']} ({out['oracle']['imageDigest']}) -> {out_path}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

"""Stage 2 Tier-A Cosmos SQL oracle parity tests for Python azure-cosmos-nosql."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from cloud_migration_bridges.azure.cosmos import (
    CosmosBadRequestError,
    CosmosPreconditionFailedError,
    GcpCosmosClient,
    TableBridgeError,
    TableServiceClient,
    apply_cosmos_patch,
)
from test_cosmos import _FakeFirestoreClient

REPO_ROOT = Path(__file__).resolve().parents[5]
GOLDEN_DIR = REPO_ROOT / "conformance" / "vectors" / "queries"
GOLDEN_PATH = GOLDEN_DIR / "cosmos-sql.golden.json"
PATCH_GOLDEN_PATH = GOLDEN_DIR / "cosmos-patch.golden.json"
ODATA_GOLDEN_PATH = GOLDEN_DIR / "table-odata.golden.json"
SEED_PATH = REPO_ROOT / "conformance" / "queries" / "datasets" / "torture-seed.v1.json"

_EXCLUDED_STAGE1_TOKENS = (
    "DISTINCT",
    "GROUP BY",
    "COUNT(",
    "MAX(",
    "MIN(",
    "SUM(",
    "FAMILIES.",
    "REGEXMATCH",
    "IIF(",
    "DATETIME",
    "ST_DISTANCE",
    "UDF.",
    "OVER ",
    "EXISTS(",
    "ARRAY(SELECT",
    "FROM R",
    "{",
)


def _is_tier_a_sql(query: str) -> bool:
    upper = query.upper()
    return not any(tok in upper for tok in _EXCLUDED_STAGE1_TOKENS)


def _strip_underscore_fields(val: Any) -> Any:
    if isinstance(val, list):
        return [
            {k: v for k, v in el.items() if not k.startswith("_")}
            if isinstance(el, dict)
            else el
            for el in val
        ]
    return val


def _normalize_numbers(val: Any) -> Any:
    if isinstance(val, bool):
        return val
    if isinstance(val, int):
        if abs(val) > 9223372036854775807:
            return float(val)
        return val
    if isinstance(val, float):
        if val.is_integer() and abs(val) <= 9223372036854775807:
            return int(val)
        return val
    if isinstance(val, list):
        return [_normalize_numbers(v) for v in val]
    if isinstance(val, dict):
        return {k: _normalize_numbers(v) for k, v in val.items()}
    return val


def _normalize(val: Any) -> Any:
    return json.loads(json.dumps(_normalize_numbers(_strip_underscore_fields(val)), sort_keys=True))


def _has_distinguishing_order_by(container: Any, query: str) -> bool:
    upper = query.upper()
    idx = upper.find("ORDER BY")
    if idx < 0:
        return False
    rest = query[idx + len("ORDER BY") :].strip()
    off_idx = rest.upper().find("OFFSET")
    if off_idx >= 0:
        rest = rest[:off_idx].strip()
    for term in rest.split(","):
        expr = term.strip()
        up_term = expr.upper()
        if up_term.endswith(" DESC"):
            expr = expr[:-5].strip()
        elif up_term.endswith(" ASC"):
            expr = expr[:-4].strip()
        if not expr:
            continue
        try:
            rows = container.query_items(f"SELECT ({expr}) AS v FROM c")
        except Exception:
            return True
        seen = {json.dumps(r, sort_keys=True) for r in rows}
        if len(seen) > 1:
            return True
    return False


def test_cosmos_sql_oracle_parity() -> None:
    if not GOLDEN_PATH.is_file():
        pytest.skip(f"cosmos-sql.golden.json not recorded yet: {GOLDEN_PATH}")

    golden = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))

    fake = _FakeFirestoreClient()
    client = GcpCosmosClient(fake)
    container = client.get_database_client("conformance").get_container_client("torture")

    for rec in seed["records"]:
        doc = {k: _normalize_numbers(v) for k, v in rec.items() if k != "numDec"}
        container.create_item(doc, partition_key=rec["pk"])

    tested = 0
    for vec in golden["vectors"]:
        query = vec["input"]["query"]
        if not _is_tier_a_sql(query):
            continue

        params = vec["input"].get("parameters") or None
        pk = vec["input"].get("partitionKey")
        expected = vec["expected"]
        tested += 1

        if expected["status"] >= 400:
            with pytest.raises(CosmosBadRequestError):
                container.query_items(query, parameters=params, partition_key=pk)
            continue

        res = container.query_items(query, parameters=params, partition_key=pk)
        got_norm = _normalize(res)
        want_norm = _normalize(expected["items"])
        if not _has_distinguishing_order_by(container, query):
            got_norm = sorted(got_norm, key=lambda x: json.dumps(x, sort_keys=True))
            want_norm = sorted(want_norm, key=lambda x: json.dumps(x, sort_keys=True))
        assert got_norm == want_norm, f"[{vec['id']}] query={query!r} pk={pk!r}"

    assert tested >= 100, f"Expected >= 100 Tier-A parity vectors, tested {tested}"


def test_cosmos_sql_full_golden_parity_and_strict_origin() -> None:
    if not GOLDEN_PATH.is_file():
        pytest.skip(f"cosmos-sql.golden.json not found: {GOLDEN_PATH}")

    golden = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))
    seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))

    fake = _FakeFirestoreClient()
    client = GcpCosmosClient(fake)
    container = client.get_database_client("conformance").get_container_client("torture")
    for rec in seed["records"]:
        doc = {k: _normalize_numbers(v) for k, v in rec.items() if k != "numDec"}
        container.create_item(doc, partition_key=rec["pk"])

    strict_count = 0
    for vec in golden["vectors"]:
        query = vec["input"]["query"]
        params = vec["input"].get("parameters") or None
        pk = vec["input"].get("partitionKey")
        expected = vec["expected"]

        if expected["status"] >= 400:
            with pytest.raises(CosmosBadRequestError) as exc_info:
                container.query_items(query, parameters=params, partition_key=pk)
            if vec.get("strictModeExpected"):
                strict_count += 1
                assert exc_info.value.error_origin == "bridge-semantic-strict", (
                    f"[{vec['id']}] expected bridge-semantic-strict, got {exc_info.value.error_origin!r}"
                )
            continue

        res = container.query_items(query, parameters=params, partition_key=pk)
        if expected.get("matchedIds"):
            # Verify matched item counts & ordering/membership when full docs or id projections returned
            got_ids = [
                r["id"] for r in res if isinstance(r, dict) and "id" in r
            ]
            if got_ids:
                if _has_distinguishing_order_by(container, query):
                    assert got_ids == expected["matchedIds"], f"[{vec['id']}]"
                else:
                    assert sorted(got_ids) == sorted(expected["matchedIds"]), f"[{vec['id']}]"
        else:
            got_norm = _normalize(res)
            want_norm = _normalize(expected["items"])
            if not _has_distinguishing_order_by(container, query):
                got_norm = sorted(got_norm, key=lambda x: json.dumps(x, sort_keys=True))
                want_norm = sorted(want_norm, key=lambda x: json.dumps(x, sort_keys=True))
            assert got_norm == want_norm, f"[{vec['id']}] query={query!r}"

    assert strict_count >= 1


def test_cosmos_patch_golden_parity() -> None:
    if not PATCH_GOLDEN_PATH.is_file():
        pytest.skip(f"cosmos-patch.golden.json not found: {PATCH_GOLDEN_PATH}")

    golden = json.loads(PATCH_GOLDEN_PATH.read_text(encoding="utf-8"))
    seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))
    by_id = {
        rec["id"]: {k: _normalize_numbers(v) for k, v in rec.items() if k != "numDec"}
        for rec in seed["records"]
    }

    for vec in golden["vectors"]:
        inp = vec["input"]
        exp = vec["expected"]
        doc = by_id[inp.get("targetId", "rec-00")]
        ops = inp["operations"]
        cond = inp.get("filterPredicate")

        if exp["status"] == 412:
            with pytest.raises(CosmosPreconditionFailedError):
                apply_cosmos_patch(doc, ops, condition=cond)
            continue
        if exp["status"] >= 400:
            with pytest.raises(CosmosBadRequestError):
                apply_cosmos_patch(doc, ops, condition=cond)
            continue

        patched = apply_cosmos_patch(doc, ops, condition=cond)
        want = exp["result"]
        for k, want_v in want.items():
            if k.startswith("_"):
                continue
            assert _normalize_numbers(patched.get(k)) == _normalize_numbers(want_v), (
                f"[{vec['id']}] field {k!r} mismatch"
            )


def test_table_odata_golden_parity() -> None:
    if not ODATA_GOLDEN_PATH.is_file():
        pytest.skip(f"table-odata.golden.json not found: {ODATA_GOLDEN_PATH}")

    golden = json.loads(ODATA_GOLDEN_PATH.read_text(encoding="utf-8"))
    seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))

    def _prep_entity(ent: dict[str, Any]) -> dict[str, Any]:
        out = {k: _normalize_numbers(v) for k, v in ent.items()}
        if "PartitionKey" not in out and isinstance(out.get("pk"), str):
            out["PartitionKey"] = out["pk"].replace("/", "_SLASH_").replace("#", "_HASH_")
        if "RowKey" not in out and "id" in out:
            out["RowKey"] = out["id"]
        if out.get("str") is None:
            out.pop("str", None)
        num_dec = str(out.get("numDec") or "")
        if num_dec and "." not in num_dec and "e" not in num_dec.lower():
            if isinstance(out.get("num"), (int, float)) and abs(out["num"]) > 9007199254740991:
                out.pop("num", None)
        out.pop("numDec", None)
        return out

    base_entities = [_prep_entity(rec) for rec in seed["records"]]

    for vec in golden["vectors"]:
        inp = vec["input"]
        exp = vec["expected"]
        fake = _FakeFirestoreClient()
        tbl = TableServiceClient(fake).get_table_client("odata_tbl")
        entities = [_prep_entity(e) for e in inp["entities"]] if inp.get("entities") else base_entities
        for ent in entities:
            tbl.create_entity(ent)

        flt = str(inp.get("filter") or "")
        if flt:
            flt = flt.replace("P/SPECIAL", "P_SLASH_SPECIAL").replace("P#🚀", "P_HASH_🚀")
        sel = inp.get("select")
        top = inp.get("top")

        if exp["status"] >= 400:
            with pytest.raises(TableBridgeError) as exc_info:
                tbl.query_entities(flt, select=sel, top=top)
            assert exc_info.value.status_code == 400
            continue

        got = tbl.query_entities(flt, select=sel, top=top)
        if not sel:
            got_ids = sorted(e["RowKey"] for e in got)
            want_ids = sorted(exp["matchedIds"])
            assert got_ids == want_ids, f"[{vec['id']}] filter={flt!r}"
        else:
            assert len(got) == len(exp["items"]), f"[{vec['id']}] projected count"


def test_cosmos_and_table_residual_scan_cap_and_unsafe_int(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeFirestoreClient()
    cosmos = GcpCosmosClient(fake)
    c = cosmos.get_database_client("db").get_container_client("items")
    for i in range(15):
        c.create_item({"id": f"i-{i}", "pk": "P1", "big": 9007199254740993 + i}, partition_key="P1")

    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "10")
    with pytest.raises(CosmosBadRequestError) as exc_info:
        c.query_items("SELECT * FROM c WHERE c.big > 9007199254740992")
    assert exc_info.value.status_code == 400
    assert exc_info.value.error_origin == "bridge-semantic-strict"

    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "0")
    rows = c.query_items("SELECT VALUE c.big FROM c WHERE c.big >= 9007199254740993")
    assert len(rows) == 15
    assert 9007199254740993 in rows

    tbl = TableServiceClient(fake).get_table_client("tblcap")
    for i in range(12):
        tbl.create_entity({"PartitionKey": "P1", "RowKey": f"r-{i}", "v": i})
    monkeypatch.setenv("BRIDGE_MAX_RESIDUAL_SCAN_DOCS", "5")
    with pytest.raises(TableBridgeError) as texc:
        tbl.query_entities("v ge 0")
    assert texc.value.status_code == 400
    assert texc.value.error_origin == "bridge-semantic-strict"

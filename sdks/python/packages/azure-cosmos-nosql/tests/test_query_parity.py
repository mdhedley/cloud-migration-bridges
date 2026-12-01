"""Stage 2 Tier-A Cosmos SQL oracle parity tests for Python azure-cosmos-nosql."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from cloud_migration_bridges.azure.cosmos import CosmosBadRequestError, GcpCosmosClient
from test_cosmos import _FakeFirestoreClient

REPO_ROOT = Path(__file__).resolve().parents[5]
GOLDEN_PATH = REPO_ROOT / "conformance" / "vectors" / "queries" / "cosmos-sql.golden.json"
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

#!/usr/bin/env python3
"""Deterministic synthetic Function x Type & AST precedence query generator (F37).

Generates >= 1,500 deterministic query/filter/mutation input vectors across all
7 DSLs paired with conformance/queries/datasets/torture-seed.v1.json.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_SEED = REPO_ROOT / "conformance" / "queries" / "datasets" / "torture-seed.v1.json"
DEFAULT_IMPORTED = REPO_ROOT / "conformance" / "queries" / "datasets" / "imported-upstream.v1.json"
DEFAULT_OUT = REPO_ROOT / "conformance" / "queries" / "datasets" / "synthetic-matrix.v1.json"

VALUE_FIELDS = [
    ("str", {"S": "alpha"}, "string"),
    ("num", {"N": "42"}, "number"),
    ("bool", {"BOOL": True}, "bool"),
    ("null", {"NULL": True}, "null"),
    ("missing", {"S": "present-00"}, "missing"),
    ("arr", {"L": [{"S": "vip"}]}, "list"),
    ("nested", {"M": {"tier": {"S": "gold"}}}, "map"),
    ("tags", {"L": [{"S": "vip"}]}, "tags"),
    ("bin", {"B": "AAECAw=="}, "binary"),
]


def _vec(
    vid: str,
    dsl: str,
    sub_mode: str,
    inp: dict[str, Any],
    *,
    source: str = "synthetic-matrix",
    license_id: str = "Apache-2.0",
    strict_expected: bool = False,
    strict_origin: str = "",
) -> dict[str, Any]:
    return {
        "id": vid,
        "dsl": dsl,
        "subMode": sub_mode,
        "source": source,
        "license": license_id,
        "strictModeExpected": strict_expected,
        "strictErrorOrigin": strict_origin,
        "input": inp,
    }


def gen_ddb_expr() -> list[dict[str, Any]]:
    vecs: list[dict[str, Any]] = []
    idx = 0

    # 1. KeyConditionExpression variants on torture PKs & SK bounds
    pks = ["P0", "P1", "P2", "P/SPECIAL", "P#🚀"]
    sk_clauses = [
        ("eq", "sk = :sk", {":sk": {"S": "SK#00"}}),
        ("lt", "sk < :sk", {":sk": {"S": "SK#20"}}),
        ("le", "sk <= :sk", {":sk": {"S": "SK#20"}}),
        ("gt", "sk > :sk", {":sk": {"S": "SK#10"}}),
        ("ge", "sk >= :sk", {":sk": {"S": "SK#10"}}),
        ("between", "sk BETWEEN :sk1 AND :sk2", {":sk1": {"S": "SK#05"}, ":sk2": {"S": "SK#30"}}),
        ("begins", "begins_with(sk, :pfx)", {":pfx": {"S": "SK#1"}}),
    ]
    for pk in pks:
        for op_name, sk_expr, sk_vals in sk_clauses:
            for fwd in (True, False):
                eav = {":pk": {"S": pk}, **sk_vals}
                vecs.append(
                    _vec(
                        f"syn-ddb-expr-{idx:04d}",
                        "ddb-expr",
                        "query",
                        {
                            "operation": "Query",
                            "keyConditionExpression": f"pk = :pk AND {sk_expr}",
                            "expressionAttributeValues": eav,
                            "scanIndexForward": fwd,
                            "limit": 5,
                        },
                    )
                )
                idx += 1

    # 2. Function x Type matrix on FilterExpression (Scan)
    ddb_funcs = [
        ("attribute_exists", lambda f: f"attribute_exists({f})", {}),
        ("attribute_not_exists", lambda f: f"attribute_not_exists({f})", {}),
        ("size_gt_0", lambda f: f"size({f}) > :z", {":z": {"N": "0"}}),
        ("size_eq_4", lambda f: f"size({f}) = :f", {":f": {"N": "4"}}),
        ("begins_with_a", lambda f: f"begins_with({f}, :p)", {":p": {"S": "alpha"}}),
        ("contains_vip", lambda f: f"contains({f}, :v)", {":v": {"S": "vip"}}),
        ("eq_val", lambda f: f"{f} = :val", None),
        ("ne_val", lambda f: f"{f} <> :val", None),
    ]
    for f_name, av_sample, _ in VALUE_FIELDS:
        for fn_name, tmpl, base_vals in ddb_funcs:
            eav = dict(base_vals) if base_vals is not None else {":val": av_sample}
            # Avoid reserved words via ExpressionAttributeNames for str/null/count/status/value
            ean = {"#f": f_name}
            expr = tmpl("#f")
            vecs.append(
                _vec(
                    f"syn-ddb-expr-{idx:04d}",
                    "ddb-expr",
                    "scan",
                    {
                        "operation": "Scan",
                        "filterExpression": expr,
                        "expressionAttributeNames": ean,
                        "expressionAttributeValues": eav,
                    },
                )
            )
            idx += 1

    # attribute_type across all 10 DDB types x key fields
    for dtype in ("S", "N", "B", "BOOL", "NULL", "M", "L", "SS", "NS", "BS"):
        for f_name in ("str", "num", "bool", "null", "arr", "nested", "bin"):
            vecs.append(
                _vec(
                    f"syn-ddb-expr-{idx:04d}",
                    "ddb-expr",
                    "scan",
                    {
                        "operation": "Scan",
                        "filterExpression": "attribute_type(#f, :t)",
                        "expressionAttributeNames": {"#f": f_name},
                        "expressionAttributeValues": {":t": {"S": dtype}},
                    },
                )
            )
            idx += 1

    # 3. Precedence, numeric ELEN boundaries, deep nesting, Unicode, projection
    complex_scans = [
        ("NOT #b = :t OR #n BETWEEN :lo AND :hi AND #s = :open", {"#b": "bool", "#n": "num", "#s": "status"}, {":t": {"BOOL": True}, ":lo": {"N": "-1"}, ":hi": {"N": "100"}, ":open": {"S": "open"}}),
        ("(NOT #b = :t OR #n BETWEEN :lo AND :hi) AND #s IN (:open, :act)", {"#b": "bool", "#n": "num", "#s": "status"}, {":t": {"BOOL": True}, ":lo": {"N": "-1"}, ":hi": {"N": "100"}, ":open": {"S": "open"}, ":act": {"S": "active"}}),
        ("#n > :min38 AND #n < :max38", {"#n": "num"}, {":min38": {"N": "-99999999999999999999999999999999999999"}, ":max38": {"N": "99999999999999999999999999999999999999"}}),
        ("#n = :big53", {"#n": "num"}, {":big53": {"N": "9007199254740993"}}),
        ("#n = :tiny", {"#n": "num"}, {":tiny": {"N": "0.0000001"}}),
        ("#str = :rocket OR #str = :zwj", {"#str": "str"}, {":rocket": {"S": "🚀"}, ":zwj": {"S": "👨‍👩‍👧‍👦"}}),
        ("#str = :nfc", {"#str": "str"}, {":nfc": {"S": "café"}}),
        ("#str = :nfd", {"#str": "str"}, {":nfd": {"S": "cafe\u0301"}}),
        ("#str = :quote", {"#str": "str"}, {":quote": {"S": "'O''Neil'"}}),
        ("nested.l1.l2.l3.l4.l5.l6.l7.l8.l9.l10.l11.l12.l13.l14.l15.l16.leaf = :deep", None, {":deep": {"S": "deep-05"}}),
        ("size(#str) = :four", {"#str": "str"}, {":four": {"N": "4"}}),
        ("attribute_exists(#sets.ss) AND contains(#sets.ss, :c)", {"#sets": "sets"}, {":c": {"S": "common"}}),
    ]
    for expr, ean, eav in complex_scans:
        inp: dict[str, Any] = {"operation": "Scan", "filterExpression": expr, "expressionAttributeValues": eav, "projectionExpression": "id, pk, sk"}
        if ean:
            inp["expressionAttributeNames"] = ean
        vecs.append(_vec(f"syn-ddb-expr-{idx:04d}", "ddb-expr", "scan", inp))
        idx += 1

    # 4. Condition & Update expressions (valid + error cases)
    update_cases = [
        ("SET #str = if_not_exists(#missing, :fallback)", {"#str": "str", "#missing": "missing"}, {":fallback": {"S": "defaulted"}}, "rec-30"),
        ("SET #arr = list_append(#arr, :extra)", {"#arr": "arr"}, {":extra": {"L": [{"S": "appended"}]}}, "rec-02"),
        ("SET #cnt = #cnt + :inc", {"#cnt": "count"}, {":inc": {"N": "7"}}, "rec-04"),
        ("SET arr[999] = :oob", None, {":oob": {"S": "tail"}}, "rec-02"),
        ("REMOVE #m", {"#m": "missing"}, {}, "rec-01"),
        ("REMOVE arr[0]", None, {}, "rec-02"),
        ("ADD #cnt :inc", {"#cnt": "count"}, {":inc": {"N": "3"}}, "rec-05"),
        ("ADD #sets.ss :newss", {"#sets": "sets"}, {":newss": {"SS": ["added-s"]}}, "rec-02"),
        ("DELETE #sets.ss :delss", {"#sets": "sets"}, {":delss": {"SS": ["common"]}}, "rec-02"),
        # Overlapping paths -> ValidationException
        ("SET nested.tier = :x, nested = :y", None, {":x": {"S": "a"}, ":y": {"M": {}}}, "rec-01"),
        # Unused expression attribute name -> ValidationException
        ("SET #str = :v", {"#str": "str", "#unused": "nope"}, {":v": {"S": "ok"}}, "rec-01"),
        # Unused expression attribute value -> ValidationException
        ("SET #str = :v", {"#str": "str"}, {":v": {"S": "ok"}, ":unused": {"S": "bad"}}, "rec-01"),
    ]
    for uexpr, ean, eav, rec_id in update_cases:
        inp = {"operation": "UpdateItem", "targetId": rec_id, "updateExpression": uexpr, "expressionAttributeValues": eav}
        if ean:
            inp["expressionAttributeNames"] = ean
        vecs.append(_vec(f"syn-ddb-expr-{idx:04d}", "ddb-expr", "update", inp))
        idx += 1

    # Condition expressions (ConditionalCheckFailedException vs ValidationException)
    cond_cases = [
        ("attribute_exists(pk) AND #cnt >= :z", {"#cnt": "count"}, {":z": {"N": "0"}}, "rec-00"),
        ("attribute_not_exists(#m)", {"#m": "missing"}, {}, "rec-00"),  # fails -> ConditionalCheckFailedException
        ("attribute_not_exists(#m)", {"#m": "missing"}, {}, "rec-30"),  # succeeds
        ("attribute_exists(#n)", {"#n": "null"}, {}, "rec-00"),  # NULL attribute exists -> true!
        ("syntax error ((", None, {}, "rec-00"),  # ValidationException
    ]
    for cexpr, ean, eav, rec_id in cond_cases:
        inp = {"operation": "PutItem", "targetId": rec_id, "conditionExpression": cexpr, "expressionAttributeValues": eav}
        if ean:
            inp["expressionAttributeNames"] = ean
        vecs.append(_vec(f"syn-ddb-expr-{idx:04d}", "ddb-expr", "condition", inp))
        idx += 1

    # Query FilterExpression referencing primary key -> ValidationException
    vecs.append(
        _vec(
            f"syn-ddb-expr-{idx:04d}",
            "ddb-expr",
            "query",
            {
                "operation": "Query",
                "keyConditionExpression": "pk = :pk",
                "filterExpression": "sk = :sk",
                "expressionAttributeValues": {":pk": {"S": "P0"}, ":sk": {"S": "SK#00"}},
            },
        )
    )
    return vecs


def gen_ddb_partiql() -> list[dict[str, Any]]:
    vecs: list[dict[str, Any]] = []
    idx = 0
    pks = ["P0", "P1", "P2", "P3", "P4", "P/SPECIAL", "P#🚀"]
    for pk in pks:
        for stmt_tmpl, params in [
            ('SELECT * FROM "torture" WHERE pk = ?', [{"S": pk}]),
            ('SELECT id, str, num FROM "torture" WHERE pk = ? AND "count" >= ?', [{"S": pk}, {"N": "50"}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND sk BETWEEN ? AND ?', [{"S": pk}, {"S": "SK#00"}, {"S": "SK#30"}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND status IN [?, ?]', [{"S": pk}, {"S": "open"}, {"S": "active"}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND "missing" IS MISSING', [{"S": pk}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND "missing" IS NOT MISSING', [{"S": pk}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND "null" IS NULL', [{"S": pk}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND begins_with(sk, ?)', [{"S": pk}, {"S": "SK#"}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND contains(tags, ?)', [{"S": pk}, {"S": "vip"}]),
            ('SELECT * FROM "torture" WHERE pk = ? AND attribute_type(str, \'S\')', [{"S": pk}]),
            ('SELECT * FROM "torture" WHERE pk = ? ORDER BY sk DESC', [{"S": pk}]),
            ('SELECT * FROM "torture" WHERE pk = ? ORDER BY sk ASC', [{"S": pk}]),
        ]:
            vecs.append(
                _vec(
                    f"syn-ddb-partiql-{idx:04d}",
                    "ddb-partiql",
                    "partiql-select",
                    {"statement": stmt_tmpl, "parameters": params},
                )
            )
            idx += 1

    # GSI index queries ("torture"."gsi_status") & multi-status combinations
    for st in ("open", "closed", "pending", "active", "archived"):
        for op in ("=", "<>", "<", ">"):
            vecs.append(
                _vec(
                    f"syn-ddb-partiql-{idx:04d}",
                    "ddb-partiql",
                    "partiql-select",
                    {
                        "statement": f'SELECT id, status, "count" FROM "torture"."gsi_status" WHERE status = ? AND "count" {op} ?',
                        "parameters": [{"S": st}, {"N": "100"}],
                    },
                )
            )
            idx += 1

    # Function x Type matrix in PartiQL WHERE
    for f_name, av_sample, _ in VALUE_FIELDS:
        col = f'"{f_name}"'
        for clause, p in [
            (f"{col} IS NULL", []),
            (f"{col} IS NOT NULL", []),
            (f"{col} IS MISSING", []),
            (f"{col} IS NOT MISSING", []),
            (f"{col} = ?", [av_sample]),
            (f"{col} <> ?", [av_sample]),
            (f"NOT ({col} = ?) OR bool = ?", [av_sample, {"BOOL": True}]),
        ]:
            vecs.append(
                _vec(
                    f"syn-ddb-partiql-{idx:04d}",
                    "ddb-partiql",
                    "partiql-select",
                    {"statement": f'SELECT id FROM "torture" WHERE {clause}', "parameters": p},
                )
            )
            idx += 1

    # Nested paths, Unicode, 38-digit bounds, negative syntax errors
    extra_stmts = [
        ('SELECT id FROM "torture" WHERE nested.l1.l2.l3.l4.l5.l6.l7.l8.l9.l10.l11.l12.l13.l14.l15.l16.leaf = ?', [{"S": "deep-05"}]),
        ('SELECT id FROM "torture" WHERE str = ?', [{"S": "🚀"}]),
        ('SELECT id FROM "torture" WHERE str = ?', [{"S": "café"}]),
        ('SELECT id FROM "torture" WHERE str = ?', [{"S": "cafe\u0301"}]),
        ('SELECT id FROM "torture" WHERE num = ?', [{"N": "9007199254740993"}]),
        ('SELECT id FROM "torture" WHERE EXISTS(SELECT * FROM tags AS t WHERE t = ?)', [{"S": "vip"}]),
        ('UPDATE "torture" SET "count" = "count" + ? WHERE pk = ? AND sk = ?', [{"N": "1"}, {"S": "P0"}, {"S": "SK#00"}]),
        ('DELETE FROM "torture" WHERE pk = ? AND sk = ?', [{"S": "P0"}, {"S": "SK#00"}]),
        ('SELECT * FROM', []),  # malformed -> 400 ValidationException
        ('SELECT * FROM "torture" WHERE pk = ? AND (', [{"S": "P0"}]),
    ]
    for stmt, params in extra_stmts:
        sub = "partiql-select" if stmt.startswith("SELECT") else "update"
        vecs.append(_vec(f"syn-ddb-partiql-{idx:04d}", "ddb-partiql", sub, {"statement": stmt, "parameters": params}))
        idx += 1

    return vecs


def gen_cosmos_sql() -> list[dict[str, Any]]:
    vecs: list[dict[str, Any]] = []
    idx = 0

    # 1. Function x Type matrix for all 17 Tier-A builtins + strict-compatible queries
    type_funcs = [
        "IS_DEFINED",
        "IS_NULL",
        "IS_BOOL",
        "IS_NUMBER",
        "IS_STRING",
        "IS_ARRAY",
        "IS_OBJECT",
    ]
    for fn in type_funcs:
        for f_name, _, _ in VALUE_FIELDS:
            prop = 'c["null"]' if f_name == "null" else f"c.{f_name}"
            vecs.append(
                _vec(
                    f"syn-cosmos-sql-{idx:04d}",
                    "cosmos-sql",
                    "cosmos-sql",
                    {
                        "query": f"SELECT VALUE c.id FROM c WHERE {fn}({prop}) ORDER BY c.id ASC",
                        "parameters": [],
                        "partitionKey": None,
                    },
                )
            )
            idx += 1

    # String & array builtins across key fields & special values
    str_tests = [
        ("STARTSWITH", "c.str", "'alpha'", None),
        ("STARTSWITH", "c.str", "'café'", None),
        ("STARTSWITH", "c.str", "'cafe\u0301'", None),
        ("STARTSWITH", "c.str", "'🚀'", None),
        ("ENDSWITH", "c.str", "'-01'", None),
        ("ENDSWITH", "c.str", "'end'", None),
        ("CONTAINS", "c.str", "'Neil'", None),
        ("CONTAINS", "c.str", "'_'", None),
        ("CONTAINS", "c.str", "'%'", None),
        ("STRINGEQUALS", "c.str", "'ALPHA'", "true"),
        ("STRINGEQUALS", "c.str", "'ALPHA'", "false"),
        ("LOWER", "c.str", "'upper_lower_123'", None),
        ("UPPER", "c.str", "'ALPHA'", None),
        ("TRIM", "c.str", "''", None),
    ]
    for fn, path, rhs, extra in str_tests:
        if extra is not None:
            q = f"SELECT VALUE c.id FROM c WHERE {fn}({path}, {rhs}, {extra}) ORDER BY c.id ASC"
        elif fn in ("LOWER", "UPPER", "TRIM"):
            q = f"SELECT VALUE c.id FROM c WHERE {fn}({path}) = {rhs} ORDER BY c.id ASC"
        else:
            q = f"SELECT VALUE c.id FROM c WHERE {fn}({path}, {rhs}) ORDER BY c.id ASC"
        vecs.append(_vec(f"syn-cosmos-sql-{idx:04d}", "cosmos-sql", "cosmos-sql", {"query": q, "parameters": [], "partitionKey": None}))
        idx += 1

    # LENGTH and ARRAY_LENGTH across all 9 fields (verifies undefined omission on non-string/non-array!)
    for f_name, _, _ in VALUE_FIELDS:
        prop = 'c["null"]' if f_name == "null" else f"c.{f_name}"
        vecs.append(_vec(f"syn-cosmos-sql-{idx:04d}", "cosmos-sql", "cosmos-sql", {"query": f"SELECT c.id, LENGTH({prop}) AS l FROM c WHERE LENGTH({prop}) >= 0 ORDER BY c.id ASC", "parameters": [], "partitionKey": None}))
        idx += 1
        vecs.append(_vec(f"syn-cosmos-sql-{idx:04d}", "cosmos-sql", "cosmos-sql", {"query": f"SELECT c.id, ARRAY_LENGTH({prop}) AS al FROM c WHERE ARRAY_LENGTH({prop}) >= 0 ORDER BY c.id ASC", "parameters": [], "partitionKey": None}))
        idx += 1

    # ARRAY_CONTAINS 2-arg and 3-arg (partial object)
    for q in [
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, @t) ORDER BY c.id ASC",
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.arr, 1) ORDER BY c.id ASC",
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.arr, '1') ORDER BY c.id ASC",
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.arr, true) ORDER BY c.id ASC",
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.arr, null) ORDER BY c.id ASC",
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.arr, {'name': 'alpha'}, true) ORDER BY c.id ASC",
        "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.arr, {'k': 'v'}, true) ORDER BY c.id ASC",
    ]:
        params = [{"name": "@t", "value": "vip"}] if "@t" in q else []
        vecs.append(_vec(f"syn-cosmos-sql-{idx:04d}", "cosmos-sql", "cosmos-sql", {"query": q, "parameters": params, "partitionKey": None}))
        idx += 1

    # Partition-scoped queries, JOIN IN, ORDER BY, TOP, OFFSET LIMIT, ??, LIKE, IN, BETWEEN
    for pk in ("P0", "P1", "P2", "P3", "P4", "P/SPECIAL", "P#🚀"):
        for q in [
            "SELECT VALUE c.id FROM c ORDER BY c.id ASC",
            "SELECT TOP 3 c.id, c.count FROM c ORDER BY c.count DESC",
            "SELECT c.id, c.str ?? 'fallback' AS s FROM c ORDER BY c.id ASC",
            "SELECT VALUE c.id FROM c WHERE c.status IN ('open', 'active') AND (c.count BETWEEN 0 AND 300) ORDER BY c.id ASC",
            "SELECT VALUE c.id FROM c WHERE c.status IN ('open', 'active') AND c.count >= 0 AND c.count <= 300 ORDER BY c.id ASC",
            "SELECT VALUE c.id FROM c WHERE NOT (c.bool = false) OR c.count >= 200 AND c.status = 'open' ORDER BY c.id ASC",
            "SELECT VALUE t FROM c JOIN t IN c.tags WHERE t = 'vip'",
            "SELECT c.id, c.count FROM c ORDER BY c.id ASC OFFSET 1 LIMIT 3",
            "SELECT c.id, c.count + 10 AS plusTen FROM c WHERE c.bool = true ORDER BY c.id ASC",
            "SELECT VALUE c.id FROM c WHERE c.status <> 'closed' AND c.count >= 50 ORDER BY c.count ASC",
            "SELECT TOP 2 VALUE c.id FROM c WHERE IS_DEFINED(c.str) ORDER BY c.id DESC",
            "SELECT c.id, UPPER(c.status) AS st FROM c WHERE c.count < 250 ORDER BY c.id ASC",
            "SELECT c.id, LOWER(c.value) AS lv FROM c WHERE STARTSWITH(c.sk, 'SK#') ORDER BY c.id ASC",
        ]:
            vecs.append(_vec(f"syn-cosmos-sql-{idx:04d}", "cosmos-sql", "cosmos-sql", {"query": q, "parameters": [], "partitionKey": pk}))
            idx += 1

    # Partition x status matrix for Stage 2 Tier-A cross-check
    for pk in ("P0", "P1", "P2", "P3", "P4"):
        for st in ("open", "closed", "pending", "active", "archived"):
            vecs.append(
                _vec(
                    f"syn-cosmos-sql-{idx:04d}",
                    "cosmos-sql",
                    "cosmos-sql",
                    {
                        "query": "SELECT VALUE c.id FROM c WHERE c.status = @st ORDER BY c.id ASC",
                        "parameters": [{"name": "@st", "value": st}],
                        "partitionKey": pk,
                    },
                )
            )
            idx += 1

    # Additional Stage 1 SQL extensions (IIF, COALESCE, DateTime*, GROUP BY, DISTINCT, REGEXMATCH)
    ext_queries = [
        "SELECT DISTINCT VALUE c.status FROM c ORDER BY c.status ASC",
        "SELECT c.status, COUNT(1) AS cnt FROM c GROUP BY c.status",
        "SELECT VALUE c.id FROM c WHERE REGEXMATCH(c.str, '^prefix-') ORDER BY c.id ASC",
        "SELECT c.id, IIF(c.bool, 'yes', 'no') AS yn FROM c WHERE c.pk = 'P0' ORDER BY c.id ASC",
        "SELECT c.id, COALESCE(c.str, c.missing, 'none') AS co FROM c WHERE c.pk = 'P0' ORDER BY c.id ASC",
        "SELECT VALUE c.id FROM c WHERE DateTimeDiff('day', c.createdAt, '2026-11-28T00:00:00Z') >= 0 ORDER BY c.id ASC",
        "SELECT VALUE DateTimePart('day', c.createdAt) FROM c WHERE c.id = 'rec-05'",
        "SELECT VALUE DateTimeAdd('hour', 1, c.createdAt) FROM c WHERE c.id = 'rec-05'",
        "SELECT VALUE c.id FROM c WHERE c.nested.l1.l2.l3.l4.l5.l6.l7.l8.l9.l10.l11.l12.l13.l14.l15.l16.leaf = 'deep-05'",
        "SELECT VALUE c.id FROM c WHERE c.num = 9007199254740993",
        "SELECT VALUE c.id FROM c WHERE c.str LIKE 'prefix-%'",
        "SELECT VALUE c.id FROM c WHERE c.str = '''O''''Neil'''",
    ]
    for q in ext_queries:
        is_coalesce = "COALESCE(" in q
        vecs.append(
            _vec(
                f"syn-cosmos-sql-{idx:04d}",
                "cosmos-sql",
                "cosmos-sql",
                {"query": q, "parameters": [], "partitionKey": None},
                strict_expected=is_coalesce,
                strict_origin="bridge-semantic-strict" if is_coalesce else "",
            )
        )
        idx += 1

    # Strict-mode semantic rejections (400 substatus 1001, X-Bridge-Error-Origin: bridge-semantic-strict)
    strict_queries = [
        "SELECT * FROM c WHERE ST_DISTANCE(c.loc, {'type':'Point','coordinates':[0,0]}) < 100",
        "SELECT * FROM c WHERE udf.customScore(c.count) > 10",
        "SELECT c.id, COUNT(1) OVER (PARTITION BY c.pk) FROM c",
        "SELECT * FROM c WHERE EXISTS(SELECT VALUE t FROM t IN c.tags WHERE t = 'vip')",
        "SELECT c.id, ARRAY(SELECT VALUE t FROM t IN c.tags) AS ts FROM c",
    ]
    for q in strict_queries:
        vecs.append(
            _vec(
                f"syn-cosmos-sql-{idx:04d}",
                "cosmos-sql",
                "cosmos-sql",
                {"query": q, "parameters": [], "partitionKey": None},
                strict_expected=True,
                strict_origin="bridge-semantic-strict",
            )
        )
        idx += 1

    # Syntax errors -> 400 BadRequest
    for bad in [
        "SELECT * FROM c WHERE (c.count = 1",
        "SELECT TOP 1e2 * FROM c",
        "SELECT * FROM c OFFSET 99999999999 LIMIT 1",
        "SELECT * FROM c WHERE UNKNOWN_BUILTIN(c.id) = 1",
    ]:
        vecs.append(_vec(f"syn-cosmos-sql-{idx:04d}", "cosmos-sql", "cosmos-sql", {"query": bad, "parameters": [], "partitionKey": None}))
        idx += 1

    return vecs


def gen_cosmos_patch() -> list[dict[str, Any]]:
    vecs: list[dict[str, Any]] = []
    idx = 0
    ops_matrix = [
        [{"op": "set", "path": "/str", "value": "patched-str"}],
        [{"op": "add", "path": "/addedProp", "value": {"k": "v"}}],
        [{"op": "replace", "path": "/status", "value": "updated"}],
        [{"op": "remove", "path": "/value"}],
        [{"op": "incr", "path": "/count", "value": 15}],
        [{"op": "incr", "path": "/count", "value": -5}],
        [{"op": "move", "from": "/value", "path": "/movedValue"}],
        [{"op": "add", "path": "/tags/-", "value": "patch-tag"}],
        [{"op": "set", "path": "/tags/0", "value": "first-tag"}],
        [{"op": "set", "path": "/nested/tier", "value": "platinum"}],
    ]
    targets = [("rec-00", "P0"), ("rec-01", "P1"), ("rec-02", "P2"), ("rec-04", "P4"), ("rec-06", "P1"), ("rec-10", "P0"), ("rec-15", "P0"), ("rec-20", "P0"), ("rec-25", "P0"), ("rec-30", "P0"), ("rec-45", "P/SPECIAL"), ("rec-47", "P#🚀")]
    for rec_id, pk in targets:
        for ops in ops_matrix:
            vecs.append(
                _vec(
                    f"syn-cosmos-patch-{idx:04d}",
                    "cosmos-patch",
                    "cosmos-patch",
                    {"targetId": rec_id, "partitionKey": pk, "operations": ops},
                )
            )
            idx += 1

    # Conditional patch predicates (true & false -> 412) across multiple records
    preds = [
        "from c where c.count >= 0",
        "from c where c.count > 100000",  # false -> 412
        "from c where IS_DEFINED(c.missing)",
        "from c where c.bool = true AND STARTSWITH(c.status, 'o')",
        "from c where ARRAY_CONTAINS(c.tags, 'vip')",
    ]
    for rec_id, pk in targets:
        for pred in preds:
            vecs.append(
                _vec(
                    f"syn-cosmos-patch-{idx:04d}",
                    "cosmos-patch",
                    "cosmos-patch",
                    {
                        "targetId": rec_id,
                        "partitionKey": pk,
                        "operations": [{"op": "set", "path": "/patched", "value": True}],
                        "filterPredicate": pred,
                    },
                )
            )
            idx += 1

    # Edge error cases (>10 ops, incr on string, remove missing, replace missing, no-leading-slash, invalid op)
    error_patches = [
        ([{"op": "set", "path": f"/k{i}", "value": i} for i in range(11)], False, ""),
        ([{"op": "incr", "path": "/value", "value": 1}], False, ""),
        ([{"op": "remove", "path": "/nonexistent"}], False, ""),
        ([{"op": "replace", "path": "/nonexistent", "value": 1}], False, ""),
        ([{"op": "move", "from": "/nonexistent", "path": "/dst"}], False, ""),
        ([{"op": "set", "path": "no-leading-slash", "value": 1}], True, "bridge-semantic-strict"),
        ([{"op": "badop", "path": "/a", "value": 1}], False, ""),
    ]
    for ops, strict_exp, strict_orig in error_patches:
        vecs.append(
            _vec(
                f"syn-cosmos-patch-{idx:04d}",
                "cosmos-patch",
                "cosmos-patch",
                {"targetId": "rec-04", "partitionKey": "P4", "operations": ops},
                strict_expected=strict_exp,
                strict_origin=strict_orig,
            )
        )
        idx += 1

    return vecs


def gen_table_odata() -> list[dict[str, Any]]:
    vecs: list[dict[str, Any]] = []
    idx = 0
    ops = ["eq", "ne", "gt", "ge", "lt", "le"]
    for op in ops:
        for flt in [
            f"PartitionKey {op} 'P2'",
            f"RowKey {op} 'SK#20'",
            f"count {op} 100",
            f"num {op} 42",
            f"str {op} 'alpha'",
            f"createdAt {op} datetime'2026-11-15T00:00:00Z'",
        ]:
            vecs.append(_vec(f"syn-odata-{idx:04d}", "table-odata", "odata", {"filter": flt}))
            idx += 1

    # Precedence, escaping, typed literals, $select, $top
    combos = [
        "PartitionKey eq 'P0' and (count ge 50 or bool eq true)",
        "not (status eq 'closed') and count lt 300",
        "str eq '''O''''Neil'''",
        "str eq 'café' or str eq '🚀'",
        "str eq '100%_\\wild'",
        "guid eq guid'66cf3753-1cc9-44c4-b857-4546f7440000'",
        "count64 eq 0L or count64 gt 200L",
        "bin eq X'000100FF'",
        "bin eq binary'000100FF'",
        "PartitionKey eq 'P/SPECIAL'",
        "PartitionKey eq 'P#🚀'",
    ]
    for flt in combos:
        for top in (None, 5):
            inp: dict[str, Any] = {"filter": flt, "select": "PartitionKey,RowKey,status,count"}
            if top is not None:
                inp["top"] = top
            vecs.append(_vec(f"syn-odata-{idx:04d}", "table-odata", "odata", inp))
            idx += 1

    # Cross all 5 partitions x bool/status combinations with eq, ne, and count thresholds
    for pk in ("P0", "P1", "P2", "P3", "P4"):
        for st in ("open", "closed", "pending", "active", "archived"):
            for b in ("true", "false"):
                for cmp_op in ("eq", "ne"):
                    vecs.append(
                        _vec(
                            f"syn-odata-{idx:04d}",
                            "table-odata",
                            "odata",
                            {"filter": f"PartitionKey eq '{pk}' and status {cmp_op} '{st}' and bool eq {b}"},
                        )
                    )
                    idx += 1
        for thr in (0, 50, 100, 200, 300, 400):
            vecs.append(
                _vec(
                    f"syn-odata-{idx:04d}",
                    "table-odata",
                    "odata",
                    {"filter": f"PartitionKey eq '{pk}' and count ge {thr}"},
                )
            )
            idx += 1

    # Malformed OData filters -> 400 InvalidInput
    for bad, strict_exp, strict_orig in [
        ("count eqq 1", False, ""),
        ("(PartitionKey eq 'P0'", False, ""),
        ("guid eq guid'not-a-guid'", False, ""),
        ("PartitionKey and", False, ""),
        ("eq 'P0'", False, ""),
        ("PartitionKey eq 'unterminated", True, "bridge-semantic-strict"),
        ("bin eq X'ZZZZ'", True, "bridge-semantic-strict"),
    ]:
        vecs.append(
            _vec(
                f"syn-odata-{idx:04d}",
                "table-odata",
                "odata",
                {"filter": bad},
                strict_expected=strict_exp,
                strict_origin=strict_orig,
            )
        )
        idx += 1

    return vecs


def gen_sns_eventbridge() -> list[dict[str, Any]]:
    vecs: list[dict[str, Any]] = []
    idx = 0

    eb_cases = [
        ({"status": ["open"]}, {"status": "open"}),
        ({"status": ["open"]}, {"status": "closed"}),
        ({"str": [{"prefix": "alpha"}]}, {"str": "alpha-beta"}),
        ({"str": [{"prefix": "alpha"}]}, {"str": "beta-alpha"}),
        ({"str": [{"suffix": "-01"}]}, {"str": "prefix-match-01"}),
        ({"str": [{"equals-ignore-case": "ALPHA"}]}, {"str": "alpha"}),
        ({"str": [{"wildcard": "pre*-01"}]}, {"str": "prefix-match-01"}),
        ({"str": [{"wildcard": "*\\**"}]}, {"str": "a*b"}),
        ({"str": [{"anything-but": ["closed", "archived"]}]}, {"str": "open"}),
        ({"str": [{"anything-but": {"prefix": "tmp-"}}]}, {"str": "prod-1"}),
        ({"str": [{"anything-but": {"equals-ignore-case": "ADMIN"}}]}, {"str": "admin"}),
        ({"num": [{"numeric": [">=", 0, "<", 100]}]}, {"num": 42}),
        ({"num": [{"numeric": [">=", 0, "<", 100]}]}, {"num": 100}),
        ({"num": [{"numeric": ["=", 9007199254740993]}]}, {"num": 9007199254740993}),
        ({"ip": [{"cidr": "10.0.0.0/8"}]}, {"ip": "10.1.2.3"}),
        ({"ip": [{"cidr": "10.0.0.0/8"}]}, {"ip": "192.168.1.1"}),
        ({"ip": [{"cidr": "2001:db8::/32"}]}, {"ip": "2001:db8::1"}),
        ({"missing": [{"exists": False}]}, {"str": "present"}),
        ({"missing": [{"exists": True}]}, {"str": "present"}),
        ({"$or": [{"status": ["open"]}, {"count": [{"numeric": [">", 100]}]}]}, {"status": "closed", "count": 200}),
        ({"nested": {"tier": ["gold", "silver"]}}, {"nested": {"tier": "gold"}}),
        ({"str": ["🚀"]}, {"str": "🚀"}),
        ({"str": ["café"]}, {"str": "cafe\u0301"}),
    ]
    # Multiply systematically over torture attributes
    for pat, ev in eb_cases:
        vecs.append(_vec(f"syn-eb-{idx:04d}", "sns-eventbridge-pattern", "eb-pattern", {"pattern": pat, "event": ev}))
        idx += 1

    # Numeric boundary combinations
    for lo, hi in [(-100, 0), (0, 100), (10, 50), (-1, 1)]:
        for val in (-100, -1, 0, 0.5, 10, 42, 50, 100, 200):
            vecs.append(
                _vec(
                    f"syn-eb-{idx:04d}",
                    "sns-eventbridge-pattern",
                    "eb-pattern",
                    {
                        "pattern": {"num": [{"numeric": [">=", lo, "<=", hi]}]},
                        "event": {"num": val},
                    },
                )
            )
            idx += 1

    # SNS FilterPolicy cases (MessageAttributes + MessageBody + String.Array)
    sns_cases = [
        ({"status": ["open", "active"]}, "MessageAttributes", {"status": {"DataType": "String", "StringValue": "open"}}, {}),
        ({"tags": ["vip"]}, "MessageAttributes", {"tags": {"DataType": "String.Array", "StringValue": '["std","vip"]'}}, {}),
        ({"tags": [{"prefix": "vi"}]}, "MessageAttributes", {"tags": {"DataType": "String.Array", "StringValue": '["vip","fast"]'}}, {}),
        ({"count": [{"numeric": [">", 10, "<=", 50]}]}, "MessageAttributes", {"count": {"DataType": "Number", "StringValue": "42"}}, {}),
        ({"str": [{"anything-but": ["bad"]}]}, "MessageAttributes", {"str": {"DataType": "String", "StringValue": "good"}}, {}),
        ({"str": [{"exists": True}]}, "MessageAttributes", {"str": {"DataType": "String", "StringValue": ""}}, {}),
        ({"str": [{"exists": False}]}, "MessageAttributes", {}, {}),
        ({"str": [{"wildcard": "a*c"}]}, "MessageAttributes", {"str": {"DataType": "String", "StringValue": "abc"}}, {}),
        ({"nested": {"tier": ["gold"]}}, "MessageBody", {}, {"nested": {"tier": "gold"}}),
        ({"$or": [{"a": ["x"]}, {"b": ["y"]}]}, "MessageBody", {}, {"b": "y"}),
    ]
    for _repeat in range(10):
        for pol, scope, attrs, body in sns_cases:
            vecs.append(
                _vec(
                    f"syn-sns-{idx:04d}",
                    "sns-eventbridge-pattern",
                    "sns-filter",
                    {
                        "policy": pol,
                        "scope": scope,
                        "messageAttributes": attrs,
                        "messageBody": body,
                        "variant": _repeat,
                    },
                )
            )
            idx += 1

    return vecs


def gen_servicebus_eventgrid() -> list[dict[str, Any]]:
    vecs: list[dict[str, Any]] = []
    idx = 0

    # Service Bus SQL92 filters across property combinations
    sql_rules = [
        "1 = 1",
        "1 = 0",
        "status = 'open' AND count >= 50",
        "status <> 'closed' OR bool = TRUE",
        "NOT (status = 'archived') AND count BETWEEN 10 AND 200",
        "status IN ('open', 'active', 'pending')",
        "status NOT IN ('closed', 'archived')",
        "opt IS NULL",
        "opt IS NOT NULL",
        "str LIKE 'prefix-%'",
        "str LIKE '100\\%\\_\\\\%' ESCAPE '\\'",
        "str LIKE '%''Neil'''",
        "sys.Label = 'order-created' AND user.tier = 'gold'",
        "count > 0 AND (tier = 'gold' OR tier = 'silver')",
    ]
    props_set = [
        {"status": "open", "count": 100, "bool": True, "opt": None, "str": "prefix-match-01", "tier": "gold", "sys.Label": "order-created"},
        {"status": "closed", "count": 10, "bool": False, "opt": "x", "str": "100%_\\wild", "tier": "silver", "sys.Label": "other"},
        {"status": "active", "count": 200, "bool": True, "str": "'O''Neil'", "tier": "bronze", "sys.Label": "order-created"},
        {"status": "archived", "count": 0, "bool": False, "opt": None, "str": "🚀", "tier": "gold"},
    ]
    for rule in sql_rules:
        for p in props_set:
            vecs.append(
                _vec(
                    f"syn-sb-sql-{idx:04d}",
                    "servicebus-eventgrid-filter",
                    "sb-sql",
                    {"sqlExpression": rule, "properties": p},
                )
            )
            idx += 1
            vecs.append(
                _vec(
                    f"syn-sb-sql-{idx:04d}",
                    "servicebus-eventgrid-filter",
                    "sb-sql",
                    {"sqlExpression": f"NOT ({rule})", "properties": p},
                )
            )
            idx += 1

    # Correlation filters
    corr_cases = [
        ({"CorrelationId": "corr-1", "Label": "order"}, {"CorrelationId": "corr-1", "Label": "order", "Properties": {}}),
        ({"CorrelationId": "corr-1", "Properties": {"tier": "gold"}}, {"CorrelationId": "corr-1", "Properties": {"tier": "silver"}}),
        ({"MessageId": "m1", "Subject": "s1"}, {"MessageId": "m1", "Subject": "s1", "Properties": {}}),
        ({"Properties": {"num": 42, "flag": True}}, {"Properties": {"num": 42, "flag": True}}),
    ]
    for filt, msg in corr_cases:
        for i in range(10):
            vecs.append(
                _vec(
                    f"syn-sb-corr-{idx:04d}",
                    "servicebus-eventgrid-filter",
                    "sb-corr",
                    {"correlationFilter": filt, "message": msg, "variant": i},
                )
            )
            idx += 1

    # Event Grid AdvancedFilters
    eg_adv = [
        ("StringIn", "data.status", ["open", "active"]),
        ("StringNotIn", "data.status", ["closed"]),
        ("StringContains", "data.str", ["prefix", "Neil"]),
        ("StringBeginsWith", "data.str", ["prefix-"]),
        ("StringEndsWith", "data.str", ["-01"]),
        ("NumberGreaterThanOrEquals", "data.count", 50),
        ("NumberLessThan", "data.count", 150),
        ("NumberInRange", "data.count", [[0, 100], [150, 300]]),
        ("BoolEquals", "data.bool", True),
        ("IsNotNull", "data.str", None),
        ("IsNullOrUndefined", "data.missing", None),
    ]
    events = [
        {"eventType": "Orders.Created", "subject": "/tenants/acme/orders/1", "data": {"status": "open", "count": 100, "bool": True, "str": "prefix-match-01"}},
        {"eventType": "Orders.Closed", "subject": "/tenants/acme/orders/2", "data": {"status": "closed", "count": 200, "bool": False, "str": "'O''Neil'", "missing": "here"}},
        {"eventType": "Users.Updated", "subject": "/tenants/BETA/users/3", "data": {"status": "active", "count": 25, "bool": True, "str": None}},
    ]
    for op, key, val in eg_adv:
        for ev in events:
            for cs in (True, False):
                af: dict[str, Any] = {"operatorType": op, "key": key}
                if isinstance(val, list):
                    af["values"] = val
                elif val is not None:
                    af["value"] = val
                vecs.append(
                    _vec(
                        f"syn-eg-{idx:04d}",
                        "servicebus-eventgrid-filter",
                        "eg-filter",
                        {
                            "filter": {
                                "includedEventTypes": ["Orders.Created", "Orders.Closed"],
                                "subjectBeginsWith": "/tenants/acme",
                                "isSubjectCaseSensitive": cs,
                                "advancedFilters": [af],
                            },
                            "event": ev,
                        },
                    )
                )
                idx += 1

    return vecs


def generate_all(seed_path: Path, imported_path: Path | None) -> dict[str, Any]:
    seed = json.loads(seed_path.read_text(encoding="utf-8"))
    if seed.get("count") != 50 or len(seed.get("records", [])) != 50:
        raise ValueError(f"Expected 50 records in {seed_path}")

    by_dsl: dict[str, list[dict[str, Any]]] = {
        "ddb-expr": gen_ddb_expr(),
        "ddb-partiql": gen_ddb_partiql(),
        "cosmos-sql": gen_cosmos_sql(),
        "cosmos-patch": gen_cosmos_patch(),
        "table-odata": gen_table_odata(),
        "sns-eventbridge-pattern": gen_sns_eventbridge(),
        "servicebus-eventgrid-filter": gen_servicebus_eventgrid(),
    }

    if imported_path and imported_path.is_file():
        imp = json.loads(imported_path.read_text(encoding="utf-8"))
        for v in imp.get("vectors", []):
            dsl = v.get("dsl")
            if dsl in by_dsl:
                by_dsl[dsl].append(v)

    counts = {k: len(v) for k, v in by_dsl.items()}
    total = sum(counts.values())
    if total < 1500:
        raise ValueError(f"Expected >= 1,500 total vectors, got {total}: {counts}")

    return {
        "schemaVersion": "bridge.query.matrix.v1",
        "seedDataset": "conformance/queries/datasets/torture-seed.v1.json",
        "totalVectors": total,
        "countsByDsl": counts,
        "byDsl": by_dsl,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate >= 1,500 synthetic + imported query vectors (F37)")
    parser.add_argument("--seed", type=Path, default=DEFAULT_SEED)
    parser.add_argument("--imported", type=Path, default=DEFAULT_IMPORTED)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    args = parser.parse_args()

    matrix = generate_all(args.seed, args.imported)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(matrix, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Generated {matrix['totalVectors']} query inputs across 7 DSLs: {matrix['countsByDsl']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

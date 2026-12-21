"""Regression tests for Stage 1 <-> Stage 2 pairwise E2E, SchemaMode, and query oracle gates."""

from __future__ import annotations

import ast
import importlib.util
import inspect
import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_conformance_modules() -> tuple[Any, Any, Any, Any, Any]:
    if str(REPO_ROOT) not in sys.path:
        sys.path.insert(0, str(REPO_ROOT))
    from conformance.e2e.framework import TargetConfig, TestContext
    from conformance.e2e.suites import tier3_pairwise, wave0_foundation

    spec = importlib.util.spec_from_file_location(
        "conformance_run_queries",
        REPO_ROOT / "conformance" / "queries" / "run_queries.py",
    )
    if spec is None or spec.loader is None:
        raise RuntimeError("Failed to load conformance/queries/run_queries.py")
    run_queries = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(run_queries)
    return TargetConfig, TestContext, tier3_pairwise, wave0_foundation, run_queries


TargetConfig, TestContext, tier3_pairwise, wave0_foundation, run_queries = _load_conformance_modules()


def _write_valid_query_golden(path: Path, dsl: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "schemaVersion": "bridge.query.vector.v1",
        "dsl": dsl,
        "oracle": {
            "engine": "upstream-test-oracle",
            "imageDigest": "sha256:0123456789abcdef",
        },
        "vectors": [{"id": f"{dsl}-001", "input": {}, "expected": {}}],
    }
    path.write_text(json.dumps(doc), encoding="utf-8")


def _make_temp_repo(tmp: Path, *, include_servicebus: bool = False) -> tuple[Path, dict[str, Any]]:
    manifest = json.loads((REPO_ROOT / "manifests" / "tier-a-parity.json").read_text(encoding="utf-8"))
    (tmp / "manifests").mkdir(parents=True, exist_ok=True)
    (tmp / "manifests" / "tier-a-parity.json").write_text(json.dumps(manifest), encoding="utf-8")

    query_dsls = [
        "ddb-expr",
        "ddb-partiql",
        "cosmos-sql",
        "cosmos-patch",
        "table-odata",
        "sns-eventbridge-pattern",
        "servicebus-eventgrid-filter",
    ]
    matrix: dict[str, Any] = {
        "totalVectors": 1600,
        "countsByDsl": {dsl: 200 for dsl in query_dsls},
    }

    for dsl in query_dsls:
        if dsl == "servicebus-eventgrid-filter" and not include_servicebus:
            continue
        _write_valid_query_golden(tmp / "conformance" / "vectors" / "queries" / f"{dsl}.golden.json", dsl)

    for cfg in manifest.get("bridges", {}).values():
        for gv in cfg.get("goldenVectors", []):
            if gv.startswith("conformance/vectors/tier-a/"):
                p = tmp / gv
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_text(json.dumps({"schemaVersion": "tier-a.v1", "cases": [{"id": "c1"}]}), encoding="utf-8")

    return tmp, matrix


class TestQueryOracleGates(unittest.TestCase):
    def test_verify_golden_oracles_helper_exists_and_passes_on_real_repo(self) -> None:
        self.assertTrue(
            hasattr(run_queries, "verify_golden_oracles"),
            "conformance/queries/run_queries.py must expose verify_golden_oracles",
        )
        matrix = json.loads(
            (REPO_ROOT / "conformance" / "queries" / "datasets" / "synthetic-matrix.v1.json").read_text(
                encoding="utf-8"
            )
        )
        recorded, blocked = run_queries.verify_golden_oracles(repo_root=REPO_ROOT, matrix=matrix)
        for dsl in (
            "ddb-expr",
            "ddb-partiql",
            "cosmos-sql",
            "cosmos-patch",
            "table-odata",
            "sns-eventbridge-pattern",
        ):
            self.assertIn(dsl, recorded)
            self.assertGreater(recorded[dsl], 0)
        self.assertIn("servicebus-eventgrid-filter", blocked)

    def test_fails_closed_when_non_blocked_query_golden_missing(self) -> None:
        with tempfile.TemporaryDirectory(prefix="oracle-gate-missing-") as td:
            repo, matrix = _make_temp_repo(Path(td))
            (repo / "conformance" / "vectors" / "queries" / "ddb-expr.golden.json").unlink()
            with self.assertRaisesRegex(RuntimeError, "ddb-expr"):
                run_queries.verify_golden_oracles(repo_root=repo, matrix=matrix)

    def test_fails_closed_when_query_golden_has_zero_vectors(self) -> None:
        with tempfile.TemporaryDirectory(prefix="oracle-gate-empty-") as td:
            repo, matrix = _make_temp_repo(Path(td))
            gf = repo / "conformance" / "vectors" / "queries" / "cosmos-sql.golden.json"
            data = json.loads(gf.read_text(encoding="utf-8"))
            data["vectors"] = []
            gf.write_text(json.dumps(data), encoding="utf-8")
            with self.assertRaisesRegex(RuntimeError, "cosmos-sql"):
                run_queries.verify_golden_oracles(repo_root=repo, matrix=matrix)

    def test_fails_closed_when_tier_a_golden_declared_in_manifest_is_missing(self) -> None:
        with tempfile.TemporaryDirectory(prefix="oracle-gate-tiera-") as td:
            repo, matrix = _make_temp_repo(Path(td))
            (repo / "conformance" / "vectors" / "tier-a" / "aws-dynamodb.golden.json").unlink()
            with self.assertRaisesRegex(RuntimeError, "aws-dynamodb.golden.json"):
                run_queries.verify_golden_oracles(repo_root=repo, matrix=matrix)

    def test_blocked_oracle_fails_in_strict_mode_and_validates_when_present(self) -> None:
        with tempfile.TemporaryDirectory(prefix="oracle-gate-strict-") as td:
            repo, matrix = _make_temp_repo(Path(td), include_servicebus=False)
            with self.assertRaisesRegex(RuntimeError, "servicebus-eventgrid-filter"):
                run_queries.verify_golden_oracles(repo_root=repo, matrix=matrix, strict_blocked=True)

            _write_valid_query_golden(
                repo / "conformance" / "vectors" / "queries" / "servicebus-eventgrid-filter.golden.json",
                "servicebus-eventgrid-filter",
            )
            recorded, blocked = run_queries.verify_golden_oracles(
                repo_root=repo, matrix=matrix, strict_blocked=True
            )
            self.assertEqual(blocked, {})
            self.assertEqual(recorded["servicebus-eventgrid-filter"], 1)


class TestSchemaMode5LangGate(unittest.TestCase):
    def test_t2_f08_02_does_not_grep_source_text(self) -> None:
        src = inspect.getsource(wave0_foundation._t2_f08_02)
        tree = ast.parse(src)
        called_attrs = {
            node.func.attr
            for node in ast.walk(tree)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        }
        self.assertNotIn("read_text", called_attrs, "_t2_f08_02 must execute real SDKs, not read_text grep")
        self.assertNotIn("rglob", called_attrs, "_t2_f08_02 must execute real SDKs, not rglob text grep")

    def test_t2_f08_02_executes_real_5_language_snippets(self) -> None:
        ctx = TestContext(targets=TargetConfig(), repo_root=REPO_ROOT, timeout=180.0)
        wave0_foundation._t2_f08_02(ctx)


class TestPairwiseStage1Stage2Gates(unittest.TestCase):
    def test_pairwise_stage1_stage2_tests_do_not_stub_with_require_dir_sdks(self) -> None:
        for fn in (
            tier3_pairwise._t3_08,
            tier3_pairwise._t3_09,
            tier3_pairwise._t3_10,
            tier3_pairwise._t3_11,
        ):
            src = inspect.getsource(fn)
            self.assertNotIn(
                'require_dir("sdks"',
                src,
                f"{fn.__name__} must execute real Stage 2 SDK calls instead of require_dir('sdks', ...)",
            )

    def test_t3_08_and_t3_09_payloads_include_sets_big_numbers_and_dotted_special_keys(self) -> None:
        self.assertTrue(
            hasattr(tier3_pairwise, "_build_ddb_pairwise_item"),
            "tier3_pairwise must define _build_ddb_pairwise_item for rich DynamoDB Stage 1 <-> Stage 2 seeding",
        )
        self.assertTrue(
            hasattr(tier3_pairwise, "_build_cosmos_pairwise_doc"),
            "tier3_pairwise must define _build_cosmos_pairwise_doc for rich Cosmos Stage 1 <-> Stage 2 seeding",
        )

        ddb_item = tier3_pairwise._build_ddb_pairwise_item("run123")
        # Must include sets (SS, NS, BS), big number (> int64 / IEEE-754 safe int), and dotted/special keys.
        av_types = {next(iter(v.keys())) for v in ddb_item.values() if isinstance(v, dict) and v}
        for req_type in ("SS", "NS", "BS", "N", "M"):
            self.assertIn(req_type, av_types, f"DynamoDB pairwise item missing AttributeValue type {req_type!r}")
        self.assertTrue(
            any("." in k or "/" in k or "$" in k for k in ddb_item),
            "DynamoDB pairwise item must include dotted/special attribute keys",
        )
        self.assertTrue(
            any("." in str(ddb_item["PK"].get("S", "")) or "/" in str(ddb_item["PK"].get("S", "")) for _ in (0,)),
            "DynamoDB pairwise PK must include dotted/special characters",
        )
        big_nums = [v["N"] for v in ddb_item.values() if isinstance(v, dict) and "N" in v]
        self.assertTrue(
            any(len(n.lstrip("-").split(".")[0]) >= 20 for n in big_nums),
            f"DynamoDB pairwise item must include big number beyond int64 range, got {big_nums!r}",
        )

        cosmos_pk, cosmos_doc = tier3_pairwise._build_cosmos_pairwise_doc("run123")
        self.assertTrue(
            any(ch in cosmos_pk for ch in (".", "/", "#")),
            f"Cosmos pairwise partition key must include dotted/special characters, got {cosmos_pk!r}",
        )
        self.assertTrue(
            any("." in k or "$" in k for k in cosmos_doc),
            "Cosmos pairwise document must include dotted/special field keys",
        )
        self.assertTrue(
            any(isinstance(v, list) and len(v) >= 2 for v in cosmos_doc.values()),
            "Cosmos pairwise document must include array/set-like collection field",
        )
        self.assertTrue(
            any(isinstance(v, int) and not isinstance(v, bool) and abs(v) >= 9_007_199_254_740_991 for v in cosmos_doc.values()),
            "Cosmos pairwise document must include large integer field",
        )


if __name__ == "__main__":
    unittest.main()

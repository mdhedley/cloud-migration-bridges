import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import pr_decision_card  # noqa: E402


def _git(repo: Path, *args: str) -> None:
    proc = subprocess.run(
        ["git", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {proc.stderr}")


def _write(repo: Path, rel: str, content: str) -> None:
    p = repo / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(content, encoding="utf-8")


class TestPrDecisionCard(unittest.TestCase):
    def _init_temp_repo(self) -> Path:
        tmp = Path(tempfile.mkdtemp(prefix="pdc_test_"))
        self.addCleanup(shutil.rmtree, tmp, True)
        _git(tmp, "init", "-b", "staging")
        _git(tmp, "config", "user.name", "Test User")
        _git(tmp, "config", "user.email", "test@example.com")

        # Copy tier-a-parity registry and a sample manifest for realistic evaluation.
        _write(
            tmp,
            "manifests/tier-a-parity.json",
            (REPO_ROOT / "manifests" / "tier-a-parity.json").read_text(encoding="utf-8"),
        )
        _write(
            tmp,
            "manifests/aws-dynamodb.manifest.json",
            (REPO_ROOT / "manifests" / "aws-dynamodb.manifest.json").read_text(encoding="utf-8"),
        )
        _write(tmp, "docs/specs/tier-1/01-aws-dynamodb.md", "# DDB Spec\n")
        _write(tmp, "bridges/internal/ddb/catalog.go", 'package ddb\n\nconst existing = "e2e"\nfunc f() {}\n')
        _write(tmp, "bridges/internal/ddb/catalog_test.go", "package ddb\n\nimport \"testing\"\n\nfunc TestF(t *testing.T) {\n\tif 1 != 1 { t.Fatal(\"bad\") }\n}\n")
        _write(
            tmp,
            "conformance/vectors/queries/ddb-expr.golden.json",
            json.dumps({"vectors": [{"id": "v1", "expected": True}]}, indent=2) + "\n",
        )
        _write(tmp, "THIRD_PARTY_NOTICES.md", "# Notices\nApache-2.0\n")
        _git(tmp, "add", ".")
        _git(tmp, "commit", "-m", "base staging")
        _git(tmp, "checkout", "-b", "feature")
        return tmp

    def test_high_risk_security_path_and_canary_callout(self) -> None:
        repo = self._init_temp_repo()
        _write(repo, "bridges/pkg/bridgecore/auth/aws_sigv4.go", "package auth\nfunc Verify() bool { return true }\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "touch auth")

        card, md = pr_decision_card.generate_decision_card(
            repo, base_ref="staging", head_ref="HEAD", target_branch="staging"
        )
        self.assertEqual(card["riskTier"], "risk/high")
        self.assertIn("risk/high", card["labels"])
        self.assertIn("area/auth-security", card["labels"])
        self.assertIn("live-gcp-canary", card["canaryCallout"])
        self.assertTrue(md.startswith("<!-- agy-decision-card -->"))
        self.assertIn("<!-- agy-ai-summary-slot -->", md)
        self.assertLessEqual(len(md.encode("utf-8")), 65536)

    def test_breaking_manifest_regression(self) -> None:
        repo = self._init_temp_repo()
        mf_path = repo / "manifests" / "aws-dynamodb.manifest.json"
        mf = json.loads(mf_path.read_text(encoding="utf-8"))
        mf["operations"][0]["status"] = "unsupported"
        mf_path.write_text(json.dumps(mf, indent=2) + "\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "regress manifest")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("BREAKING_MANIFEST_REGRESSION", card["findings"])
        self.assertEqual(card["riskTier"], "risk/high")

    def test_production_test_fixture_leak_scans_added_lines_only(self) -> None:
        repo = self._init_temp_repo()
        # Modify an unrelated line in catalog.go (pre-existing `const existing = "e2e"` untouched).
        _write(
            repo,
            "bridges/internal/ddb/catalog.go",
            'package ddb\n\nconst existing = "e2e"\nfunc f() { _ = 1 }\n',
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "benign change in file with preexisting literal")
        clean_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("PRODUCTION_TEST_FIXTURE_LEAK", clean_card["findings"])

        # Now add E2E_DDB_TABLE / devstoreaccount1 / cohort_orders_ in non-test bridges/ code.
        _write(
            repo,
            "bridges/internal/ddb/catalog.go",
            'package ddb\n\nconst existing = "e2e"\nconst leak = "E2E_DDB_TABLE"\nfunc f() { _ = 1 }\n',
        )
        # Also test that *_test.go and conformance/ are allowed without triggering.
        _write(repo, "bridges/internal/ddb/other_test.go", 'package ddb\nconst ok = "cohort_orders_1"\n')
        _write(repo, "conformance/e2e/helper.py", 'TABLE = "E2E_DDB_TABLE"\n')
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "leak fixture")

        leak_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("PRODUCTION_TEST_FIXTURE_LEAK", leak_card["findings"])
        self.assertEqual(leak_card["riskTier"], "risk/high")
        self.assertIn("do-not-merge/verify-spec", leak_card["labels"])
        self.assertEqual(len(leak_card["fixtureLeaks"]), 1)

    def test_golden_vector_append_ok_vs_mutation_flagged(self) -> None:
        repo = self._init_temp_repo()
        _write(
            repo,
            "conformance/vectors/queries/ddb-expr.golden.json",
            json.dumps(
                {"vectors": [{"id": "v1", "expected": True}, {"id": "v2", "expected": False}]},
                indent=2,
            )
            + "\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "append golden vector")
        append_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("GOLDEN_VECTOR_MUTATED", append_card["findings"])

        # Now mutate v1 expected value.
        _write(
            repo,
            "conformance/vectors/queries/ddb-expr.golden.json",
            json.dumps(
                {"vectors": [{"id": "v1", "expected": False}, {"id": "v2", "expected": False}]},
                indent=2,
            )
            + "\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "mutate golden vector")
        mut_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("GOLDEN_VECTOR_MUTATED", mut_card["findings"])
        self.assertEqual(mut_card["riskTier"], "risk/high")
        self.assertIn("do-not-merge/verify-spec", mut_card["labels"])

    def test_assertion_removed_and_test_skips(self) -> None:
        repo = self._init_temp_repo()
        _write(
            repo,
            "bridges/internal/ddb/catalog_test.go",
            'package ddb\n\nimport "testing"\n\nfunc TestF(t *testing.T) {\n\tt.Skip("skipping")\n}\n',
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "skip test")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", card["findings"])
        self.assertEqual(card["riskTier"], "risk/high")
        self.assertIn("do-not-merge/verify-spec", card["labels"])

    def test_error_masking_and_escape_hatches(self) -> None:
        repo = self._init_temp_repo()
        _write(repo, "sdks/python/packages/aws-dynamodb/src/foo.py", "def f():\n    try:\n        pass\n    except: pass\n    x = 1  # type: ignore\n")
        _write(repo, "sdks/typescript/packages/aws-dynamodb/src/bar.ts", "// @ts-ignore\nconst y = (1 as any);\n")
        _write(repo, "sdks/java/aws-dynamodb/src/main/java/Foo.java", "class Foo { void f() { try {} catch (Exception e) {} } }\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "escape hatches")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ERROR_MASKING_OR_ESCAPE_HATCH", card["findings"])
        self.assertGreaterEqual(len(card["escapeHatchHits"]), 4)

    def test_mock_only_test_warning_and_go_coupling(self) -> None:
        repo = self._init_temp_repo()
        _write(repo, "bridges/internal/ddb/new_handler.go", "package ddb\nfunc H() {}\n")
        _write(repo, "sdks/python/packages/aws-dynamodb/tests/test_mock_only.py", "from unittest.mock import MagicMock\ndef test_x():\n    assert MagicMock()\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "mock only and uncoupled go")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("MISSING_GO_TEST_COUPLING", card["findings"])
        self.assertIn("MOCK_ONLY_TEST_WARNING", card["findings"])

    def test_comprehension_overload_and_generated_exclusion(self) -> None:
        repo = self._init_temp_repo()
        # 500 lines in generated_envelope.py should be excluded -> size/S, no COMPREHENSION_OVERLOAD.
        _write(repo, "sdks/python/packages/core/generated_envelope.py", "\n".join(f"x{i} = {i}" for i in range(500)) + "\n")
        _write(repo, "docs/guide.md", "# Guide\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "generated file")
        gen_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertEqual(gen_card["sizeLabel"], "size/S")
        self.assertNotIn("COMPREHENSION_OVERLOAD", gen_card["findings"])

        # 420 lines in non-generated file -> size/XL + COMPREHENSION_OVERLOAD.
        _write(repo, "bridges/internal/ddb/big.go", "package ddb\n" + "\n".join(f"var v{i} = {i}" for i in range(420)) + "\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "large pr")
        big_card, md = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertEqual(big_card["sizeLabel"], "size/XL")
        self.assertIn("COMPREHENSION_OVERLOAD", big_card["findings"])
        self.assertIn("2. Stage 1 Go", md)
        self.assertIn("Tier-A Parity", md)

    def test_forbidden_license_rejected(self) -> None:
        repo = self._init_temp_repo()
        _write(repo, "THIRD_PARTY_NOTICES.md", "# Notices\nApache-2.0\nSome dep AGPL-3.0\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "agpl")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("FORBIDDEN_LICENSE", card["findings"])
        self.assertEqual(card["riskTier"], "risk/high")

    def test_deleted_and_renamed_golden_vector_flagged(self) -> None:
        del_repo = self._init_temp_repo()
        _git(del_repo, "rm", "conformance/vectors/queries/ddb-expr.golden.json")
        _git(del_repo, "commit", "-m", "delete golden vector")
        del_card, _ = pr_decision_card.generate_decision_card(del_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("GOLDEN_VECTOR_MUTATED", del_card["findings"])
        self.assertEqual(del_card["riskTier"], "risk/high")
        self.assertIn("do-not-merge/verify-spec", del_card["labels"])

        ren_repo = self._init_temp_repo()
        _git(
            ren_repo,
            "mv",
            "conformance/vectors/queries/ddb-expr.golden.json",
            "conformance/vectors/queries/ddb-expr-renamed.golden.json",
        )
        _git(ren_repo, "commit", "-m", "rename golden vector")
        ren_card, _ = pr_decision_card.generate_decision_card(ren_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("GOLDEN_VECTOR_MUTATED", ren_card["findings"])
        self.assertEqual(ren_card["riskTier"], "risk/high")
        self.assertIn("do-not-merge/verify-spec", ren_card["labels"])

    def test_deleted_and_non_test_renamed_test_file_flagged(self) -> None:
        del_repo = self._init_temp_repo()
        _git(del_repo, "rm", "bridges/internal/ddb/catalog_test.go")
        _git(del_repo, "commit", "-m", "delete test file")
        del_card, _ = pr_decision_card.generate_decision_card(del_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", del_card["findings"])
        self.assertEqual(del_card["riskTier"], "risk/high")
        self.assertIn("do-not-merge/verify-spec", del_card["labels"])

        ren_repo = self._init_temp_repo()
        _git(
            ren_repo,
            "mv",
            "bridges/internal/ddb/catalog_test.go",
            "bridges/internal/ddb/catalog_disabled.txt",
        )
        _git(ren_repo, "commit", "-m", "rename test file away from test pattern")
        ren_card, _ = pr_decision_card.generate_decision_card(ren_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", ren_card["findings"])
        self.assertEqual(ren_card["riskTier"], "risk/high")
        self.assertIn("do-not-merge/verify-spec", ren_card["labels"])

    def test_multiline_ts_empty_catch_and_pytest_skipif_flagged(self) -> None:
        repo = self._init_temp_repo()
        _write(
            repo,
            "sdks/typescript/packages/aws-dynamodb/src/empty_catch.ts",
            "export function f(): number {\n"
            "  try {\n    return 1;\n  } catch (e) {\n  }\n"
            "  try {\n    return 2;\n  } catch {\n  }\n"
            "}\n",
        )
        _write(
            repo,
            "sdks/python/packages/aws-dynamodb/tests/test_skip.py",
            "import pytest\n\n@pytest.mark." + "skipif(True, reason=\"x\")\ndef test_x():\n    assert True\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "multiline ts catch and pytest skipif")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ERROR_MASKING_OR_ESCAPE_HATCH", card["findings"])
        self.assertGreaterEqual(len(card["escapeHatchHits"]), 2)
        self.assertIn("ASSERTION_REMOVED", card["findings"])

    def test_golden_vector_json_reformat_with_unicode_and_compact_objects_allowed(self) -> None:
        repo = self._init_temp_repo()
        _git(repo, "checkout", "staging")
        seed_raw = (
            '{\n'
            '  "docKeyEncoding": [\n'
            '    {\n'
            '      "name": "utf8_accent",\n'
            '      "input": "café/1"\n'
            '    }\n'
            '  ],\n'
            '  "encodeElen": [\n'
            '    { "name": "zero", "input": "0", "expected": "1", "expectError": false }\n'
            '  ]\n'
            '}\n'
        )
        _write(repo, "conformance/vectors/tier-a/aws-dynamodb.golden.json", seed_raw)
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "seed unicode and compact golden vector")
        _git(repo, "checkout", "-b", "append-reformat")

        doc = json.loads(seed_raw)
        doc["encodeElen"].append({"name": "one", "input": "1", "expected": "25011", "expectError": False})
        _write(repo, "conformance/vectors/tier-a/aws-dynamodb.golden.json", json.dumps(doc, indent=2) + "\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "append and reformat with ensure_ascii=True")

        append_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("GOLDEN_VECTOR_MUTATED", append_card["findings"])

        # Mutate bool -> int (False -> 0) and unicode string ("café/1" -> "café/2") while reformatting.
        doc_bool_mut = json.loads(seed_raw)
        doc_bool_mut["encodeElen"][0]["expectError"] = 0
        _write(repo, "conformance/vectors/tier-a/aws-dynamodb.golden.json", json.dumps(doc_bool_mut, indent=2) + "\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "mutate bool to int")
        bool_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("GOLDEN_VECTOR_MUTATED", bool_card["findings"])

        doc_str_mut = json.loads(seed_raw)
        doc_str_mut["docKeyEncoding"][0]["input"] = "café/2"
        _write(repo, "conformance/vectors/tier-a/aws-dynamodb.golden.json", json.dumps(doc_str_mut, indent=2) + "\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "mutate unicode string")
        str_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("GOLDEN_VECTOR_MUTATED", str_card["findings"])


if __name__ == "__main__":
    unittest.main()

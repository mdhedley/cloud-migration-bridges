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

    def test_generated_portal_wasm_and_embedded_manifests_excluded_from_overload(self) -> None:
        repo = self._init_temp_repo()
        big_body = "\n".join(f"// line {i}" for i in range(120)) + "\n"
        for name in (
            "app.js",
            "bridge-kernel.wasm.gz",
            "data.json",
            "index.html",
            "styles.css",
            "wasm_translator.js",
        ):
            _write(repo, f"docs/portal/{name}", big_body)
        _write(repo, "sdks/wasm/bridge-kernel.wasm", "wasm-binary-placeholder\n")
        _write(repo, "sdks/wasm/bridge-kernel.sha256", "deadbeef  bridge-kernel.wasm\n")
        _write(repo, "tools/bridge-compass/internal/manifests/embedded/embed.go", "package embedded\n")
        for i in range(11):
            _write(
                repo,
                f"tools/bridge-compass/internal/manifests/embedded/m{i:02d}.manifest.json",
                '{"ok": true}\n',
            )
        _write(repo, "docs/guide.md", "# Guide\nLine 2\nLine 3\nLine 4\nLine 5\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "generated portal wasm and embedded manifests")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertEqual(card["nonGeneratedFiles"], 1)
        self.assertEqual(card["reviewableLoc"], 5)
        self.assertEqual(card["totalChangedFiles"], 21)
        self.assertEqual(card["sizeLabel"], "size/S")
        self.assertFalse(card["comprehensionOverload"])
        self.assertNotIn("COMPREHENSION_OVERLOAD", card["findings"])

    def test_devstoreaccount1_and_comments_do_not_trigger_fixture_leak(self) -> None:
        repo = self._init_temp_repo()
        _write(
            repo,
            "bridges/internal/servicebus/config.go",
            'package servicebus\n\nconst DefaultStorageAccountName = "devstoreaccount1"\n',
        )
        _write(
            repo,
            "bridges/internal/ddb/catalog.go",
            'package ddb\n\n'
            '// BRIDGE_E2E_TEST_JWT_SECRET and "e2e" in GoDoc comment.\n'
            '/*\n * E2E_DDB_TABLE in block comment.\n */\n'
            'const existing = "e2e"\n'
            'func f() {}\n',
        )
        _write(repo, "bridges/README.md", 'Use `E2E_DDB_TABLE` and "e2e" in docs.\n')
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "devstoreaccount1 and comments")

        clean_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("PRODUCTION_TEST_FIXTURE_LEAK", clean_card["findings"])
        self.assertEqual(clean_card["fixtureLeaks"], [])

        _write(
            repo,
            "bridges/internal/ddb/catalog.go",
            'package ddb\n\n'
            'const existing = "e2e"\n'
            'const leakA = "cohort_orders_2"\n'
            "const leakB = 'e2e'\n"
            'func f() {}\n',
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "real fixture literals in go code")

        leak_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("PRODUCTION_TEST_FIXTURE_LEAK", leak_card["findings"])
        self.assertEqual(len(leak_card["fixtureLeaks"]), 2)

    def test_split_test_file_net_assertions_across_files_allowed(self) -> None:
        repo = self._init_temp_repo()
        _git(repo, "checkout", "staging")
        _write(
            repo,
            "bridges/internal/ddb/split_base_test.go",
            'package ddb\n\nimport "testing"\n\n'
            "func TestSplitA(t *testing.T) {\n\tt.Fatal(\"a\")\n}\n"
            "func TestSplitB(t *testing.T) {\n\tt.Errorf(\"b\")\n}\n"
            "func TestSplitC(t *testing.T) {\n\tt.FailNow()\n}\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "seed split base test")
        _git(repo, "checkout", "-b", "split-tests")

        _write(
            repo,
            "bridges/internal/ddb/split_base_test.go",
            'package ddb\n\nimport "testing"\n\nfunc TestSplitKeep(t *testing.T) {\n\tt.Log("ok")\n}\n',
        )
        _write(
            repo,
            "bridges/internal/ddb/split_part_test.go",
            'package ddb\n\nimport "testing"\n\n'
            "func TestSplitA(t *testing.T) {\n\tt.Fail()\n}\n"
            "func TestSplitB(t *testing.T) {\n\tt.Error(\"b\")\n}\n"
            "func TestSplitC(t *testing.T) {\n\tt.Fatalf(\"c\")\n}\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "split assertions across test files")

        split_ok_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("ASSERTION_REMOVED", split_ok_card["findings"])
        self.assertEqual(split_ok_card["assertionIssues"], [])

        _write(
            repo,
            "bridges/internal/ddb/split_part_test.go",
            'package ddb\n\nimport "testing"\n\nfunc TestSplitA(t *testing.T) {\n\tt.Fail()\n}\n',
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "net assertion deletion across split files")

        split_bad_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", split_bad_card["findings"])

    def test_comment_lines_ignored_for_assertions_and_skips(self) -> None:
        repo = self._init_temp_repo()
        _git(repo, "checkout", "staging")
        _write(
            repo,
            "bridges/internal/ddb/comments_test.go",
            'package ddb\n\nimport "testing"\n\n'
            "// assert old comment\n"
            "/* expect(old) */\n"
            " * t.Fatal(\"doc\")\n"
            "-- assert sql comment\n"
            "func TestReal(t *testing.T) {\n\tif 1 != 1 {\n\t\tt.Fail()\n\t}\n}\n",
        )
        _write(
            repo,
            "sdks/python/packages/aws-dynamodb/tests/test_comments.py",
            "# assert old py comment\ndef test_py() -> None:\n    assert True\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "seed comment test lines")
        _git(repo, "checkout", "-b", "edit-comments")

        _write(
            repo,
            "bridges/internal/ddb/comments_test.go",
            'package ddb\n\nimport "testing"\n\n'
            "// do not call t." + "Skip(\"x\") in tests\n"
            " * @" + "Disabled only in comment\n"
            "func TestReal(t *testing.T) {\n\tif 1 != 1 {\n\t\tt.Fail()\n\t}\n}\n",
        )
        _write(
            repo,
            "sdks/python/packages/aws-dynamodb/tests/test_comments.py",
            "# avoid pytest.mark." + "skip in tests\ndef test_py() -> None:\n    assert True\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "remove assertion comments and add skip comments")

        ok_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("ASSERTION_REMOVED", ok_card["findings"])
        self.assertEqual(ok_card["assertionIssues"], [])

        _write(
            repo,
            "bridges/internal/ddb/comments_test.go",
            'package ddb\n\nimport "testing"\n\n'
            "// assert fake cannot mask real deletion\n"
            "func TestReal(t *testing.T) {}\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "delete real assertion and add comment")

        masked_card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", masked_card["findings"])

    def test_tftest_hcl_recognized_as_test_file(self) -> None:
        repo = self._init_temp_repo()
        _git(repo, "checkout", "staging")
        _write(
            repo,
            "terraform/modules/aws-dynamodb/tests/module.tftest.hcl",
            'run "smoke" {\n  assert {\n    condition     = true\n    error_message = "ok"\n  }\n}\n',
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "seed tftest")
        _git(repo, "checkout", "-b", "remove-tftest-assert")

        _write(
            repo,
            "terraform/modules/aws-dynamodb/tests/module.tftest.hcl",
            'run "smoke" {\n  command = plan\n}\n',
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "remove tftest assertion")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", card["findings"])
        self.assertEqual(card["riskTier"], "risk/high")

    def test_multiline_block_comment_without_star_and_inline_comment_masking(self) -> None:
        # 1. Multiline /* ... */ without leading * cannot mask assertion deletion.
        block_repo = self._init_temp_repo()
        _write(
            block_repo,
            "bridges/internal/ddb/catalog_test.go",
            'package ddb\n\nimport "testing"\n\nfunc TestF(t *testing.T) {\n/*\nt.Fatalf("fake")\n*/\n}\n',
        )
        _git(block_repo, "add", ".")
        _git(block_repo, "commit", "-m", "mask assertion inside plain block comment")
        block_card, _ = pr_decision_card.generate_decision_card(block_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", block_card["findings"])

        # 2. Trailing // inline comment cannot mask assertion deletion.
        inline_repo = self._init_temp_repo()
        _write(
            inline_repo,
            "bridges/internal/ddb/catalog_test.go",
            'package ddb\n\nimport "testing"\n\nfunc TestF(t *testing.T) {\n\t_ = 1 // t.Fatalf("fake")\n}\n',
        )
        _git(inline_repo, "add", ".")
        _git(inline_repo, "commit", "-m", "mask assertion behind trailing inline comment")
        inline_card, _ = pr_decision_card.generate_decision_card(inline_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", inline_card["findings"])

        # 3. Multiline /* ... */ without leading * in prod Go file does not trigger fixture leak,
        # while code before trailing // still triggers PRODUCTION_TEST_FIXTURE_LEAK.
        prod_repo = self._init_temp_repo()
        _write(
            prod_repo,
            "bridges/internal/ddb/doc.go",
            "package ddb\n\n/*\nExample env: E2E_TABLE_NAME\n*/\n",
        )
        _git(prod_repo, "add", ".")
        _git(prod_repo, "commit", "-m", "block comment with E2E_ example")
        clean_prod_card, _ = pr_decision_card.generate_decision_card(prod_repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("PRODUCTION_TEST_FIXTURE_LEAK", clean_prod_card["findings"])

        _write(
            prod_repo,
            "bridges/internal/ddb/doc.go",
            'package ddb\n\nconst RealLeak = "E2E_SECRET" // inline comment\n',
        )
        _git(prod_repo, "add", ".")
        _git(prod_repo, "commit", "-m", "real leak with trailing inline comment")
        leak_prod_card, _ = pr_decision_card.generate_decision_card(prod_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("PRODUCTION_TEST_FIXTURE_LEAK", leak_prod_card["findings"])

        # 4. Quoted URLs ("https://example.com"), Go i--, and Python // or "#status" are not stripped.
        quote_repo = self._init_temp_repo()
        _write(
            quote_repo,
            "bridges/internal/ddb/catalog_test.go",
            'package ddb\n\nimport "testing"\n\nfunc TestF(t *testing.T) {\n'
            '\turl := "https://example.com"\n'
            '\tfor i := 1; i > 0; i-- { require.Equal(t, "https://example.com", url) }\n'
            '}\n',
        )
        _write(
            quote_repo,
            "sdks/python/packages/aws-dynamodb/tests/test_quotes.py",
            'def test_q() -> None:\n'
            '    assert "#status" in "#status:ok" # trailing py comment\n'
            '    assert 5 // 2 == 2\n',
        )
        _git(quote_repo, "add", ".")
        _git(quote_repo, "commit", "-m", "replace assertion with quoted url and decrement")
        quote_card, _ = pr_decision_card.generate_decision_card(quote_repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("ASSERTION_REMOVED", quote_card["findings"])

    def test_git_numstat_rename_notation_counts_reviewable_loc(self) -> None:
        self.assertEqual(
            pr_decision_card._normalize_numstat_path("bridges/internal/ddb/{old.go => new.go}"),
            "bridges/internal/ddb/new.go",
        )
        self.assertEqual(
            pr_decision_card._normalize_numstat_path("dir/{ => sub}/file.go"),
            "dir/sub/file.go",
        )
        self.assertEqual(
            pr_decision_card._normalize_numstat_path("dir/{sub => }/file.go"),
            "dir/file.go",
        )
        self.assertEqual(
            pr_decision_card._normalize_numstat_path("old.go => new.go"),
            "new.go",
        )

        repo = self._init_temp_repo()
        _git(repo, "checkout", "staging")
        _write(repo, "bridges/internal/ddb/old.go", "package ddb\nfunc Old() {}\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "seed rename target")
        _git(repo, "checkout", "-b", "rename-big")

        _git(repo, "mv", "bridges/internal/ddb/old.go", "bridges/internal/ddb/new.go")
        _write(
            repo,
            "bridges/internal/ddb/new.go",
            "package ddb\nfunc Old() {}\n" + "\n".join(f"var renamedVar{i} = {i}" for i in range(450)) + "\n",
        )
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "rename and add 450 LOC")

        card, _ = pr_decision_card.generate_decision_card(repo, base_ref="staging", head_ref="HEAD")
        self.assertGreaterEqual(card["reviewableLoc"], 450)
        self.assertTrue(card["comprehensionOverload"])
        self.assertIn("COMPREHENSION_OVERLOAD", card["findings"])

    def test_hunk_lines_starting_with_plus_plus_or_minus_minus_do_not_corrupt_diff_parsing(self) -> None:
        # 1. Added `++ header` above `const leak = "E2E_SECRET"` in same hunk still triggers PRODUCTION_TEST_FIXTURE_LEAK.
        leak_repo = self._init_temp_repo()
        _write(
            leak_repo,
            "bridges/internal/ddb/catalog.go",
            'package ddb\n\nconst existing = "e2e"\n'
            'const doc = `\n++ header\n`\n'
            'const leak = "E2E_SECRET"\n'
            'func f() {}\n',
        )
        _git(leak_repo, "add", ".")
        _git(leak_repo, "commit", "-m", "add ++ header above fixture leak")
        leak_card, _ = pr_decision_card.generate_decision_card(leak_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("PRODUCTION_TEST_FIXTURE_LEAK", leak_card["findings"])
        self.assertTrue(any("bridges/internal/ddb/catalog.go" in hit for hit in leak_card["fixtureLeaks"]))

        # 2. Added `++ note` above removed assertion in same hunk still triggers ASSERTION_REMOVED.
        assert_repo = self._init_temp_repo()
        _write(
            assert_repo,
            "bridges/internal/ddb/catalog_test.go",
            'package ddb\n\nimport "testing"\n\nfunc TestF(t *testing.T) {\n'
            '\t_ = `\n++ note about counter\n`\n'
            '}\n',
        )
        _git(assert_repo, "add", ".")
        _git(assert_repo, "commit", "-m", "add ++ line and remove assertion in same hunk")
        assert_card, _ = pr_decision_card.generate_decision_card(assert_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ASSERTION_REMOVED", assert_card["findings"])

        # 3. Removed `-- removed` line in a golden vector hunk still triggers GOLDEN_VECTOR_MUTATED.
        gv_repo = self._init_temp_repo()
        _git(gv_repo, "checkout", "staging")
        _write(
            gv_repo,
            "conformance/vectors/queries/ddb-expr.golden.sql",
            "SELECT 1;\n-- removed vector line\nSELECT 2;\n",
        )
        _git(gv_repo, "add", ".")
        _git(gv_repo, "commit", "-m", "seed sql golden vector")
        _git(gv_repo, "checkout", "-b", "mutate-sql-vector")
        _write(
            gv_repo,
            "conformance/vectors/queries/ddb-expr.golden.sql",
            "SELECT 1;\n++ header\nSELECT 2;\n",
        )
        _git(gv_repo, "add", ".")
        _git(gv_repo, "commit", "-m", "remove -- line and add ++ line in golden vector")
        gv_card, _ = pr_decision_card.generate_decision_card(gv_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("GOLDEN_VECTOR_MUTATED", gv_card["findings"])
        self.assertTrue(any("ddb-expr.golden.sql" in m for m in gv_card["goldenVectorMutations"]))

        # 4. Direct _parse_diff_per_file check with +++ / --- inside a hunk.
        synthetic_diff = (
            "diff --git a/conformance/vectors/queries/ddb-expr.golden.json b/conformance/vectors/queries/ddb-expr.golden.json\n"
            "index 1111111..2222222 100644\n"
            "--- a/conformance/vectors/queries/ddb-expr.golden.json\n"
            "+++ b/conformance/vectors/queries/ddb-expr.golden.json\n"
            "@@ -1,2 +1,2 @@\n"
            "--- removed\n"
            "+++ header\n"
        )
        parsed = pr_decision_card._parse_diff_per_file(synthetic_diff)
        self.assertEqual(
            parsed,
            {"conformance/vectors/queries/ddb-expr.golden.json": [("-", "-- removed"), ("+", "++ header")]},
        )
        muts = pr_decision_card._check_golden_vector_mutations([], parsed, repo_root=None)
        self.assertEqual(len(muts), 1)
        self.assertIn("-- removed", muts[0])

    def test_anti_swallow_and_escape_hatch_ignores_comments_but_flags_directives_and_code(self) -> None:
        # 1. Comments mentioning `: any`, `as any`, `catch () {}`, `except Exception: pass` MUST NOT trigger.
        clean_repo = self._init_temp_repo()
        _write(
            clean_repo,
            "sdks/typescript/packages/core/src/comments.ts",
            "// Do not use : any or as any in public types.\n"
            "/* Never write try {} catch () {} or catch (e) {} */\n"
            "// catch (e) {\n"
            "// }\n"
            "export const ok: number = 1;\n",
        )
        _write(
            clean_repo,
            "sdks/python/packages/core/src/comments.py",
            "# Never write except Exception: pass in handlers.\n"
            "# except:\n"
            "#     pass\n"
            "def ok() -> int:\n    return 1\n",
        )
        _write(
            clean_repo,
            "sdks/java/core/src/Comments.java",
            "// Avoid catch (Exception e) {} empty handlers\n"
            "class Comments {\n  /* catch (Exception e) {} */\n  int ok() { return 1; }\n}\n",
        )
        _write(
            clean_repo,
            "bridges/internal/ddb/nolint_ok.go",
            "package ddb\n\nfunc ok() {\n\t_ = 1 //nolint:errcheck // intentional best-effort cleanup\n}\n",
        )
        _write(clean_repo, "bridges/internal/ddb/nolint_ok_test.go", "package ddb\n")
        _git(clean_repo, "add", ".")
        _git(clean_repo, "commit", "-m", "comments mentioning escape hatches and justified nolint")

        clean_card, _ = pr_decision_card.generate_decision_card(clean_repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("ERROR_MASKING_OR_ESCAPE_HATCH", clean_card["findings"])
        self.assertEqual(clean_card["escapeHatchHits"], [])

        # 2. Real escape hatches and comment directives MUST still trigger.
        dirty_repo = self._init_temp_repo()
        _write(
            dirty_repo,
            "sdks/typescript/packages/core/src/dirty.ts",
            "// @" + "ts-ignore\n"
            "export const a: any = 1;\n"
            "export const b = (1 as any);\n"
            "export function c(): void { try {} catch (e) {} }\n",
        )
        _write(
            dirty_repo,
            "sdks/python/packages/core/src/dirty.py",
            "x = 1  # type: ignore\n"
            "def f() -> None:\n    try:\n        pass\n    except Exception: pass\n",
        )
        _write(
            dirty_repo,
            "bridges/internal/ddb/nolint_bad.go",
            "package ddb\n\nfunc bad() {\n\t_ = 1 //nolint\n\t_ = 2 // nolint:errcheck\n}\n",
        )
        _write(dirty_repo, "bridges/internal/ddb/nolint_bad_test.go", "package ddb\n")
        _git(dirty_repo, "add", ".")
        _git(dirty_repo, "commit", "-m", "real escape hatches and directives")

        dirty_card, _ = pr_decision_card.generate_decision_card(dirty_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ERROR_MASKING_OR_ESCAPE_HATCH", dirty_card["findings"])
        self.assertEqual(len(dirty_card["escapeHatchHits"]), 8)

    def test_multiline_comment_or_blank_inside_except_catch_and_hyphenated_nolint(self) -> None:
        # 1. Commented/blank multi-line silent except/pass and empty catch blocks MUST trigger.
        swallow_repo = self._init_temp_repo()
        _write(
            swallow_repo,
            "sdks/python/packages/core/src/swallow_multiline.py",
            "def f() -> None:\n"
            "    try:\n"
            "        work()\n"
            "    except Exception:\n"
            "        # silently ignore\n"
            "        pass\n"
            "\n"
            "    try:\n"
            "        work()\n"
            "    except:\n"
            "\n"
            "        pass\n",
        )
        _write(
            swallow_repo,
            "sdks/typescript/packages/core/src/swallow_multiline.ts",
            "export function f(): void {\n"
            "  try {\n"
            "    work();\n"
            "  } catch (e) {\n"
            "    // silently ignore\n"
            "  }\n"
            "}\n",
        )
        _write(
            swallow_repo,
            "sdks/typescript/packages/core/src/swallow_multiline.tsx",
            "export function g(): void {\n"
            "  try {\n"
            "    work();\n"
            "  } catch {\n"
            "    /* multi-line\n"
            "       comment */\n"
            "  }\n"
            "}\n",
        )
        _write(
            swallow_repo,
            "sdks/java/core/src/SwallowMultiline.java",
            "class SwallowMultiline {\n"
            "  void f() {\n"
            "    try {\n"
            "      work();\n"
            "    } catch (Exception e) {\n"
            "      /* ignore */\n"
            "    }\n"
            "  }\n"
            "}\n",
        )
        _write(
            swallow_repo,
            "sdks/dotnet/src/CloudMigrationBridges.Core/SwallowMultiline.cs",
            "class SwallowMultiline {\n"
            "  void F() {\n"
            "    try {\n"
            "      Work();\n"
            "    } catch (Exception e) {\n"
            "      // ignore\n"
            "    }\n"
            "  }\n"
            "}\n",
        )
        _write(
            swallow_repo,
            "bridges/internal/ddb/nolint_edge.go",
            "package ddb\n\nfunc edge() {\n"
            "\t_ = 1 //nolint:wrap-check-all\n"
            "\t_ = 2 //nolint:errcheck //\n"
            "\t_ = 3 //nolint:errcheck // short\n"
            "}\n",
        )
        _write(swallow_repo, "bridges/internal/ddb/nolint_edge_test.go", "package ddb\n")
        _git(swallow_repo, "add", ".")
        _git(swallow_repo, "commit", "-m", "multiline swallow with comments and bad nolint edges")

        swallow_card, _ = pr_decision_card.generate_decision_card(swallow_repo, base_ref="staging", head_ref="HEAD")
        self.assertIn("ERROR_MASKING_OR_ESCAPE_HATCH", swallow_card["findings"])
        hits = swallow_card["escapeHatchHits"]
        self.assertEqual(len(hits), 9, f"Unexpected escapeHatchHits: {hits}")

        # 2. Non-empty handlers after comments and justified hyphenated //nolint MUST NOT trigger.
        clean_repo = self._init_temp_repo()
        _write(
            clean_repo,
            "sdks/python/packages/core/src/handled.py",
            "def f() -> None:\n"
            "    try:\n"
            "        work()\n"
            "    except Exception as exc:\n"
            "        # log before rethrowing or handling\n"
            "        handle(exc)\n",
        )
        _write(
            clean_repo,
            "sdks/typescript/packages/core/src/handled.ts",
            "export function f(): void {\n"
            "  try {\n"
            "    work();\n"
            "  } catch (e) {\n"
            "    // record error\n"
            "    report(e);\n"
            "  }\n"
            "}\n",
        )
        _write(
            clean_repo,
            "sdks/java/core/src/Handled.java",
            "class Handled {\n"
            "  void f() {\n"
            "    try {\n"
            "      work();\n"
            "    } catch (Exception e) {\n"
            "      /* propagate */\n"
            "      throw new RuntimeException(e);\n"
            "    }\n"
            "  }\n"
            "}\n",
        )
        _write(
            clean_repo,
            "bridges/internal/ddb/nolint_hyphen_ok.go",
            "package ddb\n\nfunc ok() {\n"
            "\t_ = 1 //nolint:wrap-check-all // intentional wrapper skip here\n"
            "}\n",
        )
        _write(clean_repo, "bridges/internal/ddb/nolint_hyphen_ok_test.go", "package ddb\n")
        _git(clean_repo, "add", ".")
        _git(clean_repo, "commit", "-m", "commented real handlers and justified hyphenated nolint")

        clean_card, _ = pr_decision_card.generate_decision_card(clean_repo, base_ref="staging", head_ref="HEAD")
        self.assertNotIn("ERROR_MASKING_OR_ESCAPE_HATCH", clean_card["findings"])
        self.assertEqual(clean_card["escapeHatchHits"], [])


if __name__ == "__main__":
    unittest.main()

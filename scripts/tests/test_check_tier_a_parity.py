import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import check_tier_a_parity  # noqa: E402


class TestCheckTierAParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.registry = json.loads((REPO_ROOT / "manifests" / "tier-a-parity.json").read_text(encoding="utf-8"))

    def test_registry_schema_and_renamed_packages(self) -> None:
        self.assertEqual(self.registry["schemaVersion"], "tier-a-parity.v2")
        bridges = self.registry["bridges"]
        self.assertEqual(len(bridges), 7)
        wasm_bridges = [k for k, v in bridges.items() if v["mode"] == "wasm_kernel_backed"]
        native_bridges = [k for k, v in bridges.items() if v["mode"] == "native_6way_sync"]
        self.assertEqual(
            set(wasm_bridges),
            {"aws-dynamodb", "azure-cosmos-nosql", "aws-sqs-sns", "azure-servicebus-queues"},
        )
        self.assertEqual(
            set(native_bridges),
            {"azure-blob-storage", "aws-s3-advanced", "secrets-config-kms"},
        )
        for slug, cfg in bridges.items():
            cmds = cfg["testCommands"]
            self.assertIn("GOTOOLCHAIN=local", cmds["stage1"], slug)
            self.assertIn("GOWORK=off", cmds["stage1"], slug)
            self.assertIn("GOTOOLCHAIN=local", cmds["go"], slug)
            self.assertIn("@cloud-migration-bridges/", cmds["typescript"], slug)

    def test_recursive_glob_matching_for_flat_ts_and_py_core(self) -> None:
        self.assertTrue(
            check_tier_a_parity.match_any(
                "sdks/typescript/packages/core/src/wasmKernel.ts",
                ["sdks/typescript/packages/core/src/**/*.ts"],
            )
        )
        self.assertTrue(
            check_tier_a_parity.match_any(
                "sdks/python/packages/core/src/cloud_migration_bridges/core/wasm_host.py",
                ["sdks/python/packages/core/src/**/*.py"],
            )
        )

    def test_single_lang_host_adapter_on_wasm_backed_passes(self) -> None:
        res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["sdks/python/packages/aws-dynamodb/src/cloud_migration_bridges/aws/dynamodb/client.py"],
        )
        self.assertTrue(res["passed"])
        self.assertIn("host I/O adapter", res["bridges"]["aws-dynamodb"]["status"])

    def test_querycore_edit_requires_wasm_and_golden_vector(self) -> None:
        fail_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/pkg/querycore/ddbcore/compile.go"],
        )
        self.assertFalse(fail_res["passed"])
        self.assertEqual(fail_res["bridges"]["aws-dynamodb"]["status"], "FAIL")
        self.assertIn("sdks/wasm/bridge-kernel.wasm", fail_res["bridges"]["aws-dynamodb"]["missingArtifacts"])

        pass_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            [
                "bridges/pkg/querycore/ddbcore/compile.go",
                "sdks/wasm/bridge-kernel.wasm",
                "sdks/wasm/bridge-kernel.sha256",
                "conformance/vectors/queries/ddb-expr.golden.json",
            ],
        )
        self.assertTrue(pass_res["passed"])
        self.assertEqual(pass_res["bridges"]["aws-dynamodb"]["status"], "PASS (wasm freshness + golden vector)")

    def test_stage1_only_edit_checks_raw_test_paths(self) -> None:
        fail_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/internal/ddb/handler.go"],
        )
        self.assertFalse(fail_res["passed"])

        pass_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/internal/ddb/handler.go", "bridges/internal/ddb/handler_test.go"],
        )
        self.assertTrue(pass_res["passed"])

        exempt_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/internal/sqssns/router.go"],
        )
        self.assertTrue(exempt_res["passed"])
        self.assertEqual(exempt_res["bridges"]["aws-sqs-sns"]["status"], "N/A")

    def test_abi_contract_requires_all_4_hosts_and_wasm(self) -> None:
        fail_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/pkg/querycore/abi/dispatch.go", "sdks/wasm/bridge-kernel.wasm", "sdks/wasm/bridge-kernel.sha256"],
        )
        self.assertFalse(fail_res["passed"])
        self.assertEqual(fail_res["abiGuard"]["status"], "FAIL")
        self.assertEqual(len(fail_res["abiGuard"]["missingHostTargets"]), 4)

        pass_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            [
                "bridges/pkg/querycore/abi/dispatch.go",
                "sdks/wasm/bridge-kernel.wasm",
                "sdks/wasm/bridge-kernel.sha256",
                "sdks/python/packages/core/src/cloud_migration_bridges/core/wasm_host.py",
                "sdks/typescript/packages/core/src/wasmKernel.ts",
                "sdks/java/core/src/main/java/io/github/mdhedley/cloudmigrationbridges/core/wasm/WasmKernelClient.java",
                "sdks/dotnet/src/CloudMigrationBridges.Core/WasmKernelHost.cs",
            ],
        )
        self.assertTrue(pass_res["passed"])
        self.assertEqual(pass_res["abiGuard"]["status"], "PASS")

    def test_native_6way_sync_enforcement_and_exemptions(self) -> None:
        partial = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/internal/azblob/handler.go", "sdks/go/azblob/client.go"],
        )
        self.assertFalse(partial["passed"])
        self.assertEqual(
            partial["bridges"]["azure-blob-storage"]["missingTargets"],
            ["python", "typescript", "java", "dotnet"],
        )

        full_6way = check_tier_a_parity.evaluate_parity(
            self.registry,
            [
                "bridges/internal/azblob/handler.go",
                "sdks/go/azblob/client.go",
                "sdks/python/packages/azure-blob-storage/src/cloud_migration_bridges/azure/blob/checksums.py",
                "sdks/typescript/packages/azure-blob-storage/src/checksums.ts",
                "sdks/java/azure-blob-storage/src/main/java/io/github/mdhedley/cloudmigrationbridges/azure/blob/BlobBridgeChecksums.java",
                "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage/BlobBridgeChecksums.cs",
                "conformance/vectors/tier-a/azure-blob-storage.golden.json",
            ],
        )
        self.assertTrue(full_6way["passed"])
        self.assertEqual(full_6way["bridges"]["azure-blob-storage"]["status"], "PASS (Strict 6/6 + Golden Vector)")

        short_reason = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["sdks/python/packages/azure-blob-storage/src/cloud_migration_bridges/azure/blob/checksums.py", "conformance/vectors/tier-a/azure-blob-storage.golden.json"],
            pr_body="Tier-A-Sync-Exempt: azure-blob-storage | single-lang-bugfix | too short",
        )
        self.assertFalse(short_reason["passed"])
        self.assertTrue(short_reason["exemptionErrors"])

        valid_bugfix = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["sdks/python/packages/azure-blob-storage/src/cloud_migration_bridges/azure/blob/checksums.py", "conformance/vectors/tier-a/azure-blob-storage.golden.json"],
            pr_body="Tier-A-Sync-Exempt: azure-blob-storage | single-lang-bugfix | Fix Python base64 padding alignment against shared vector.",
        )
        self.assertTrue(valid_bugfix["passed"])

        unapproved_wire = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/internal/azblob/handler.go"],
            pr_body="Tier-A-Sync-Exempt: azure-blob-storage | stage1-wire-only | Stage 1 HTTP header normalization only.",
            pr_labels=[],
        )
        self.assertFalse(unapproved_wire["passed"])

        approved_wire = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/internal/azblob/handler.go"],
            pr_body="Tier-A-Sync-Exempt: azure-blob-storage | stage1-wire-only | Stage 1 HTTP header normalization only.",
            pr_labels=["tier-a-exempt-approved"],
        )
        self.assertTrue(approved_wire["passed"])

    def test_cli_tolerates_missing_servicebus_query_vector_on_disk(self) -> None:
        env = dict(os.environ)
        env["PR_BODY"] = ""
        env["PR_LABELS_JSON"] = "[]"
        proc = subprocess.run(
            [
                sys.executable,
                str(SCRIPTS_DIR / "check_tier_a_parity.py"),
                "--files",
                "README.md",
                "--format",
                "json",
            ],
            cwd=REPO_ROOT,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertTrue(data["passed"])
        self.assertEqual(data["summaryStatus"], "N/A")

    def test_wasm_kernel_core_requires_wasm_and_golden_vector_without_abi_hosts(self) -> None:
        fail_coretypes = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/pkg/querycore/coretypes/elen.go"],
        )
        self.assertFalse(fail_coretypes["passed"])
        self.assertEqual(fail_coretypes["wasmCoreGuard"]["status"], "FAIL")

        fail_cmd = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/pkg/querycore/cmd/wasmkernel/main.go"],
        )
        self.assertFalse(fail_cmd["passed"])
        self.assertEqual(fail_cmd["wasmCoreGuard"]["status"], "FAIL")

        fail_no_vec = check_tier_a_parity.evaluate_parity(
            self.registry,
            [
                "bridges/pkg/querycore/coretypes/elen.go",
                "sdks/wasm/bridge-kernel.wasm",
                "sdks/wasm/bridge-kernel.sha256",
            ],
        )
        self.assertFalse(fail_no_vec["passed"])
        self.assertEqual(fail_no_vec["wasmCoreGuard"]["status"], "FAIL")

        pass_coretypes = check_tier_a_parity.evaluate_parity(
            self.registry,
            [
                "bridges/pkg/querycore/coretypes/elen.go",
                "sdks/wasm/bridge-kernel.wasm",
                "sdks/wasm/bridge-kernel.sha256",
                "conformance/vectors/queries/ddb-expr.golden.json",
            ],
        )
        self.assertTrue(pass_coretypes["passed"])
        self.assertEqual(pass_coretypes["wasmCoreGuard"]["status"], "PASS")
        self.assertEqual(pass_coretypes["abiGuard"]["status"], "N/A")

    def test_servicebus_amqp_subdir_enforces_stage1_parity(self) -> None:
        fail_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["bridges/internal/servicebus/amqp/conn.go"],
        )
        self.assertFalse(fail_res["passed"])
        self.assertEqual(fail_res["bridges"]["azure-servicebus-queues"]["status"], "FAIL")

        pass_res = check_tier_a_parity.evaluate_parity(
            self.registry,
            [
                "bridges/internal/servicebus/amqp/conn.go",
                "bridges/internal/servicebus/amqp/amqp_test.go",
            ],
        )
        self.assertTrue(pass_res["passed"])

    def test_pr_template_html_comments_produce_no_exemption_warnings(self) -> None:
        template_body = (REPO_ROOT / ".github" / "PULL_REQUEST_TEMPLATE.md").read_text(encoding="utf-8")
        exemptions, errors = check_tier_a_parity.parse_exemptions(template_body)
        self.assertEqual(exemptions, {})
        self.assertEqual(errors, [])

        res = check_tier_a_parity.evaluate_parity(
            self.registry,
            ["README.md"],
            pr_body=template_body,
        )
        self.assertTrue(res["passed"])
        self.assertEqual(res["exemptionErrors"], [])

    def test_html_comment_stripping_multiline_multiple_and_inline(self) -> None:
        pr_body = (
            "<!--\n"
            "Tier-A-Sync-Exempt: <slug> | single-lang-bugfix|stage1-wire-only | <reason>\n"
            "-->\n"
            "Summary of changes.\n"
            "Tier-A-Sync-Exempt: aws-dynamodb | docs-or-refactor-no-behavior-change | "
            "Refactor helper without changing runtime behavior <!-- trailing inline note -->\n"
            "<!-- Tier-A-Sync-Exempt: aws-s3-advanced | invalid-class | short -->\n"
        )
        exemptions, errors = check_tier_a_parity.parse_exemptions(pr_body)
        self.assertEqual(errors, [])
        self.assertEqual(set(exemptions.keys()), {"aws-dynamodb"})
        self.assertEqual(
            exemptions["aws-dynamodb"]["reason"],
            "Refactor helper without changing runtime behavior",
        )

    def test_invalid_exemption_outside_html_comments_still_flagged(self) -> None:
        pr_body = (
            "<!-- If using an exemption:\n"
            "Tier-A-Sync-Exempt: <slug> | invalid-placeholder | <concise reason>\n"
            "-->\n"
            "Tier-A-Sync-Exempt: azure-blob-storage | single-lang-bugfix | too short\n"
        )
        res = check_tier_a_parity.evaluate_parity(
            self.registry,
            [
                "sdks/python/packages/azure-blob-storage/src/cloud_migration_bridges/azure/blob/checksums.py",
                "conformance/vectors/tier-a/azure-blob-storage.golden.json",
            ],
            pr_body=pr_body,
        )
        self.assertFalse(res["passed"])
        self.assertEqual(len(res["exemptionErrors"]), 1)
        self.assertIn("azure-blob-storage", res["exemptionErrors"][0])

    def test_unclosed_html_comment_hides_trailing_exemptions(self) -> None:
        unclosed_only = (
            "Summary\n"
            "<!-- unclosed comment\n"
            "Tier-A-Sync-Exempt: aws-dynamodb | single-lang-bugfix | inside unclosed comment should not apply\n"
        )
        exemptions, errors = check_tier_a_parity.parse_exemptions(unclosed_only)
        self.assertEqual(exemptions, {})
        self.assertEqual(errors, [])

        reclosed_later = (
            "<!-- unclosed\n"
            "Tier-A-Sync-Exempt: azure-blob-storage | invalid-class | short\n"
            "<!-- closed -->\n"
            "Tier-A-Sync-Exempt: aws-s3-advanced | single-lang-bugfix | Valid active exemption outside comments.\n"
        )
        exemptions2, errors2 = check_tier_a_parity.parse_exemptions(reclosed_later)
        self.assertEqual(errors2, [])
        self.assertEqual(set(exemptions2.keys()), {"aws-s3-advanced"})

    def test_unclosed_html_comment_in_code_fence_or_inline_code_does_not_hide_trailers(self) -> None:
        pr_body = (
            "Example HTML snippet:\n"
            "```html\n"
            "<!-- unclosed comment inside fenced code block\n"
            "```\n"
            "Also mention `<!--` in inline code and `` `<!--` `` double-backtick code.\n"
            "Tier-A-Sync-Exempt: aws-dynamodb | docs-or-refactor-no-behavior-change | "
            "Valid exemption after fenced and inline code spans.\n"
        )
        exemptions, errors = check_tier_a_parity.parse_exemptions(pr_body)
        self.assertEqual(errors, [])
        self.assertEqual(set(exemptions.keys()), {"aws-dynamodb"})

        tilde_fence = (
            "~~~markdown\n"
            "<!-- unclosed inside tilde fence\n"
            "~~~\n"
            "Tier-A-Sync-Exempt: secrets-config-kms | stage1-wire-only | "
            "Valid exemption after tilde fenced code block.\n"
        )
        exemptions2, errors2 = check_tier_a_parity.parse_exemptions(tilde_fence)
        self.assertEqual(errors2, [])
        self.assertEqual(set(exemptions2.keys()), {"secrets-config-kms"})


if __name__ == "__main__":
    unittest.main()

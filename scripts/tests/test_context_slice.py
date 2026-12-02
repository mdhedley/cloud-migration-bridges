import json
import subprocess
import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import context_slice  # noqa: E402


class TestContextSlice(unittest.TestCase):
    def test_all_15_canonical_slugs_resolve_to_existing_files(self) -> None:
        self.assertEqual(len(context_slice.SLUG_TO_GO_PKG), 15)
        for slug in context_slice.SLUG_TO_GO_PKG:
            res = context_slice.build_context_slice(repo_root=REPO_ROOT, bridges=[slug])
            self.assertEqual(res["schemaVersion"], "context.slice.v1")
            self.assertEqual(res["scope"], "single-bridge")
            self.assertEqual(res["matchedSlugs"], [slug])
            self.assertTrue(res["manifests"], f"Missing manifest for {slug}")
            self.assertTrue(res["specs"], f"Missing spec for {slug}")
            self.assertTrue(res["terraformModules"], f"Missing terraform module for {slug}")
            for mf in res["manifests"]:
                self.assertTrue((REPO_ROOT / mf).is_file(), f"Missing manifest file: {mf}")
            for sp in res["specs"]:
                self.assertTrue((REPO_ROOT / sp).is_file(), f"Missing spec file: {sp}")
            for tf in res["terraformModules"]:
                self.assertTrue((REPO_ROOT / tf).is_dir(), f"Missing terraform dir: {tf}")
            for cp in res["codePaths"]:
                self.assertTrue((REPO_ROOT / cp).exists(), f"Missing codePath: {cp}")

    def test_combined_manifests_resolve_individual_slugs(self) -> None:
        combined_slugs = [
            ("aws-eventbridge", "manifests/aws-eventbridge-kinesis.manifest.json"),
            ("aws-kinesis", "manifests/aws-eventbridge-kinesis.manifest.json"),
            ("azure-eventgrid", "manifests/azure-eventgrid-eventhubs.manifest.json"),
            ("azure-eventhubs", "manifests/azure-eventgrid-eventhubs.manifest.json"),
            ("secrets-config-kms", "manifests/secrets-kms-serverless.manifest.json"),
            ("serverless-runtime-shims", "manifests/secrets-kms-serverless.manifest.json"),
            ("azure-blob-storage", "manifests/storage-s3-azureblob.manifest.json"),
            ("aws-s3-advanced", "manifests/storage-s3-azureblob.manifest.json"),
        ]
        for slug, expected_manifest in combined_slugs:
            res = context_slice.build_context_slice(repo_root=REPO_ROOT, bridges=[slug])
            self.assertIn(expected_manifest, res["manifests"])
            self.assertEqual(res["terraformModules"], [f"terraform/modules/{slug}"])

    def test_nosql_shared_store_and_gcs_shared_store_injection(self) -> None:
        for slug in ("aws-dynamodb", "azure-cosmos-nosql"):
            res = context_slice.build_context_slice(repo_root=REPO_ROOT, bridges=[slug])
            self.assertIn("bridges/internal/nosqlstore/store.go", res["codePaths"])
            self.assertIn("bridges/internal/nosqlstore/store.go", res["contextFiles"])

        for slug in ("azure-blob-storage", "aws-s3-advanced"):
            res = context_slice.build_context_slice(repo_root=REPO_ROOT, bridges=[slug])
            self.assertIn("bridges/internal/gcsstore/types.go", res["codePaths"])

    def test_bridgecore_sets_shared_scope(self) -> None:
        res = context_slice.build_context_slice(
            repo_root=REPO_ROOT,
            files=["bridges/pkg/bridgecore/auth/aws_sigv4.go"],
        )
        self.assertEqual(res["scope"], "shared-bridgecore")
        self.assertIn("GEMINI.md", res["contextFiles"])
        self.assertIn("bridges/pkg/bridgecore/pipeline.go", res["codePaths"])

    def test_wasm_kernel_backed_avoids_5way_injection_unless_abi_touched(self) -> None:
        res = context_slice.build_context_slice(
            repo_root=REPO_ROOT,
            files=["bridges/pkg/querycore/ddbcore/compile.go"],
        )
        self.assertEqual(res["matchedSlugs"], ["aws-dynamodb"])
        self.assertIn("sdks/wasm/bridge-kernel.wasm", res["contextFiles"])
        self.assertIn("scripts/build_wasm_kernel.sh", res["contextFiles"])
        self.assertNotIn("sdks/python/packages/core", res["codePaths"])
        self.assertNotIn("sdks/python/packages/aws-dynamodb", res["codePaths"])

        abi_res = context_slice.build_context_slice(
            repo_root=REPO_ROOT,
            files=["bridges/pkg/querycore/abi/dispatch.go"],
        )
        self.assertEqual(abi_res["scope"], "multi-bridge")
        self.assertIn("sdks/python/packages/core", abi_res["codePaths"])
        self.assertIn("sdks/typescript/packages/core", abi_res["codePaths"])
        self.assertIn("sdks/java/core", abi_res["codePaths"])
        self.assertIn("sdks/dotnet/src/CloudMigrationBridges.Core", abi_res["codePaths"])

    def test_native_6way_sync_expands_all_6_roots(self) -> None:
        res = context_slice.build_context_slice(
            repo_root=REPO_ROOT,
            bridges=["azure-blob-storage"],
            max_files=5,
        )
        self.assertFalse(res["truncated"])
        for root in context_slice.NATIVE_6WAY_ROOTS["azure-blob-storage"]:
            self.assertIn(root, res["contextFiles"])

    def test_unknown_slug_exits_2_and_formats_work(self) -> None:
        bad = subprocess.run(
            [sys.executable, str(SCRIPTS_DIR / "context_slice.py"), "--bridge", "nonexistent-bridge"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(bad.returncode, 2)

        ok_json = subprocess.run(
            [sys.executable, str(SCRIPTS_DIR / "context_slice.py"), "--bridge", "aws-dynamodb", "--format", "json"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(ok_json.returncode, 0)
        parsed = json.loads(ok_json.stdout)
        self.assertEqual(parsed["schemaVersion"], "context.slice.v1")

        ok_paths = subprocess.run(
            [sys.executable, str(SCRIPTS_DIR / "context_slice.py"), "--bridge", "aws-dynamodb", "--format", "paths"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(ok_paths.returncode, 0)
        self.assertIn("GEMINI.md", ok_paths.stdout.splitlines())

        ok_md = subprocess.run(
            [sys.executable, str(SCRIPTS_DIR / "context_slice.py"), "--bridge", "aws-dynamodb", "--format", "markdown"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(ok_md.returncode, 0)
        self.assertIn("Context Slice", ok_md.stdout)

    def test_coretypes_and_cmd_wasmkernel_slice_to_wasm_bridges_without_core_hosts(self) -> None:
        expected_slugs = {"aws-dynamodb", "azure-cosmos-nosql", "aws-sqs-sns", "azure-servicebus-queues"}

        res_core = context_slice.build_context_slice(
            repo_root=REPO_ROOT,
            files=["bridges/pkg/querycore/coretypes/elen.go"],
        )
        self.assertEqual(res_core["scope"], "multi-bridge")
        self.assertEqual(set(res_core["matchedSlugs"]), expected_slugs)
        self.assertIn("bridges/pkg/querycore/coretypes", res_core["codePaths"])
        self.assertIn("sdks/wasm/bridge-kernel.wasm", res_core["contextFiles"])
        self.assertNotIn("sdks/python/packages/core", res_core["codePaths"])

        res_cmd = context_slice.build_context_slice(
            repo_root=REPO_ROOT,
            files=["bridges/pkg/querycore/cmd/wasmkernel/main.go"],
        )
        self.assertEqual(res_cmd["scope"], "multi-bridge")
        self.assertEqual(set(res_cmd["matchedSlugs"]), expected_slugs)
        self.assertIn("bridges/pkg/querycore/cmd/wasmkernel", res_cmd["codePaths"])
        self.assertNotIn("sdks/python/packages/core", res_cmd["codePaths"])


if __name__ == "__main__":
    unittest.main()

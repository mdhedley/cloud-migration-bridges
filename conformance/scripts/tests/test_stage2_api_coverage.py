#!/usr/bin/env python3
"""Regression tests verifying Stage 2 SDK per-language coverage claims, manifests, and preview markers.

Pure Python 3.12 stdlib + unittest only (zero external dependencies).
Guards against docs/manifests over-claiming full Tier-A Stage 2 API parity when
language-specific wrappers implement only a subset of operations (PUB-26 / B-18).
"""

from __future__ import annotations

import json
import pathlib
import re
import unittest
import xml.etree.ElementTree as ET

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
MANIFESTS_DIR = REPO_ROOT / "manifests"
EMBEDDED_DIR = REPO_ROOT / "tools" / "bridge-compass" / "internal" / "manifests" / "embedded"
PORTAL_DATA_PATH = REPO_ROOT / "docs" / "portal" / "data.json"

LANGUAGES: tuple[str, ...] = ("python", "typescript", "java", "csharp", "go")

TIER_A_MANIFESTS: tuple[str, ...] = (
    "aws-dynamodb.manifest.json",
    "azure-cosmos-nosql.manifest.json",
    "aws-sqs-sns.manifest.json",
    "azure-servicebus-queues.manifest.json",
    "storage-s3-azureblob.manifest.json",
    "secrets-kms-serverless.manifest.json",
)

CORE_ONLY_MANIFESTS: tuple[str, ...] = (
    "aws-eventbridge-kinesis.manifest.json",
    "azure-eventgrid-eventhubs.manifest.json",
    "genai-bedrock-aoai.manifest.json",
    "identity-cognito-entra.manifest.json",
    "workflows-stepfunctions.manifest.json",
)


def _extract_cs_public_methods(cs_path: pathlib.Path, class_name: str) -> set[str]:
    text = cs_path.read_text(encoding="utf-8")
    class_re = re.compile(
        rf"public\s+(?:sealed\s+|static\s+|partial\s+)*class\s+{re.escape(class_name)}\b"
    )
    match = class_re.search(text)
    if not match:
        raise AssertionError(f"Class {class_name} not found in {cs_path}")
    body = text[match.start() :]
    method_re = re.compile(
        r"public\s+(?:static\s+|new\s+|override\s+|async\s+|virtual\s+)*"
        r"[\w<>\[\]?,\s()]+\s+([A-Z]\w*)\s*(?:<[^>]+>)?\s*\("
    )
    return {m.group(1) for m in method_re.finditer(body) if m.group(1) != class_name}


def _extract_go_receiver_methods(go_path: pathlib.Path, receiver_type: str) -> set[str]:
    text = go_path.read_text(encoding="utf-8")
    method_re = re.compile(
        rf"^func\s+\(\s*\w+\s+\*?{re.escape(receiver_type)}\s*\)\s+([A-Z]\w*)\s*\(",
        re.MULTILINE,
    )
    return {m.group(1) for m in method_re.finditer(text)}


class TestStage2ApiCoverageParity(unittest.TestCase):
    def test_schema_declares_stage2_per_language_coverage_fields(self) -> None:
        schema = json.loads((MANIFESTS_DIR / "schema.json").read_text(encoding="utf-8"))
        lang_props = schema["$defs"]["languageSdkIdentifier"]["properties"]
        for field in (
            "stage2Maturity",
            "stage2ImplementedOperations",
            "stage2MissingOperations",
            "stage2CoverageNotes",
        ):
            self.assertIn(field, lang_props, f"manifests/schema.json missing {field} on languageSdkIdentifier")
        self.assertEqual(
            lang_props["stage2Maturity"]["enum"],
            ["ga", "preview", "core_only"],
        )

    def test_all_manifests_declare_per_language_maturity_and_stay_embedded_synced(self) -> None:
        for fname in TIER_A_MANIFESTS:
            mp = MANIFESTS_DIR / fname
            data = json.loads(mp.read_text(encoding="utf-8"))
            for lang in LANGUAGES:
                entry = data["sdkIdentifiers"][lang]
                self.assertIn(
                    entry.get("stage2Maturity"),
                    ("ga", "preview"),
                    f"{fname}:{lang} must set stage2Maturity to 'ga' or 'preview'",
                )
                impl_ops = entry.get("stage2ImplementedOperations")
                self.assertIsInstance(impl_ops, list, f"{fname}:{lang} missing stage2ImplementedOperations")
                self.assertGreater(len(impl_ops), 0, f"{fname}:{lang} stage2ImplementedOperations must be non-empty")
                notes = entry.get("stage2CoverageNotes", "")
                self.assertIsInstance(notes, str)
                self.assertGreaterEqual(len(notes), 15, f"{fname}:{lang} missing descriptive stage2CoverageNotes")
                if entry["stage2Maturity"] == "preview":
                    self.assertIn(
                        "(preview)",
                        entry["stage2WrapperPackage"],
                        f"{fname}:{lang} preview wrapper must include '(preview)' in stage2WrapperPackage",
                    )

        for fname in CORE_ONLY_MANIFESTS:
            mp = MANIFESTS_DIR / fname
            data = json.loads(mp.read_text(encoding="utf-8"))
            for lang in LANGUAGES:
                entry = data["sdkIdentifiers"][lang]
                self.assertEqual(
                    entry.get("stage2Maturity"),
                    "core_only",
                    f"{fname}:{lang} must set stage2Maturity to 'core_only'",
                )

        for mp in sorted(MANIFESTS_DIR.glob("*.manifest.json")):
            emb = EMBEDDED_DIR / mp.name
            self.assertTrue(emb.is_file(), f"Missing embedded manifest {emb}")
            self.assertEqual(
                mp.read_bytes(),
                emb.read_bytes(),
                f"Embedded manifest {emb.name} drifted from {mp}",
            )

    def test_partial_dotnet_and_go_manifests_match_actual_source_methods(self) -> None:
        # 1. .NET S3BridgeClient exposes only ValidateMultipartParts (no object I/O methods)
        s3_cs_methods = _extract_cs_public_methods(
            REPO_ROOT / "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced/S3BridgeClient.cs",
            "S3BridgeClient",
        )
        self.assertIn("ValidateMultipartParts", s3_cs_methods)
        for missing_op in ("PutObject", "GetObject", "DeleteObject", "ListObjectsV2"):
            self.assertNotIn(missing_op, s3_cs_methods)

        storage_manifest = json.loads((MANIFESTS_DIR / "storage-s3-azureblob.manifest.json").read_text(encoding="utf-8"))
        cs_storage = storage_manifest["sdkIdentifiers"]["csharp"]
        self.assertEqual(cs_storage.get("stage2Maturity"), "preview")
        self.assertIn("S3.ValidateMultipartParts", cs_storage.get("stage2ImplementedOperations", []))
        for false_claim in ("S3.PutObject", "S3.GetObject", "S3.DeleteObject", "S3.ListObjectsV2"):
            self.assertNotIn(false_claim, cs_storage.get("stage2ImplementedOperations", []))
            self.assertIn(false_claim, cs_storage.get("stage2MissingOperations", []))

        # 2. .NET SecretsKmsBridgeClient exposes only GetSecretValue
        sk_cs_methods = _extract_cs_public_methods(
            REPO_ROOT / "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms/SecretsKmsBridgeClient.cs",
            "SecretsKmsBridgeClient",
        )
        self.assertIn("GetSecretValue", sk_cs_methods)
        for missing_op in ("PutSecretValue", "KmsEncrypt", "KmsDecrypt"):
            self.assertNotIn(missing_op, sk_cs_methods)

        sk_manifest = json.loads((MANIFESTS_DIR / "secrets-kms-serverless.manifest.json").read_text(encoding="utf-8"))
        cs_sk = sk_manifest["sdkIdentifiers"]["csharp"]
        self.assertEqual(cs_sk.get("stage2Maturity"), "preview")
        self.assertIn("SecretsManager.GetSecretValue", cs_sk.get("stage2ImplementedOperations", []))
        for false_claim in ("SecretsManager.PutSecretValue", "KMS.Encrypt", "KMS.Decrypt"):
            self.assertNotIn(false_claim, cs_sk.get("stage2ImplementedOperations", []))
            self.assertIn(false_claim, cs_sk.get("stage2MissingOperations", []))

        # 3. Go awsdynamodb Client implements PutItem/GetItem/DeleteItem/TransactWritePuts only
        go_ddb_methods = _extract_go_receiver_methods(
            REPO_ROOT / "sdks/go/awsdynamodb/client.go",
            "Client",
        )
        for present_op in ("PutItem", "GetItem", "DeleteItem", "TransactWritePuts"):
            self.assertIn(present_op, go_ddb_methods)
        for missing_op in ("Query", "Scan", "UpdateItem", "ExecuteStatement"):
            self.assertNotIn(missing_op, go_ddb_methods)

        ddb_manifest = json.loads((MANIFESTS_DIR / "aws-dynamodb.manifest.json").read_text(encoding="utf-8"))
        go_ddb = ddb_manifest["sdkIdentifiers"]["go"]
        self.assertEqual(go_ddb.get("stage2Maturity"), "preview")
        for present_op in ("PutItem", "GetItem", "DeleteItem", "TransactWritePuts"):
            self.assertIn(present_op, go_ddb.get("stage2ImplementedOperations", []))
        for missing_op in ("Query", "Scan", "UpdateItem", "ExecuteStatement"):
            self.assertNotIn(missing_op, go_ddb.get("stage2ImplementedOperations", []))
            self.assertIn(missing_op, go_ddb.get("stage2MissingOperations", []))

        # 4. Go s3adv Client implements PutObject + ValidateMultipartParts only
        go_s3_methods = _extract_go_receiver_methods(
            REPO_ROOT / "sdks/go/s3adv/client.go",
            "Client",
        )
        self.assertIn("PutObject", go_s3_methods)
        self.assertIn("ValidateMultipartParts", go_s3_methods)
        for missing_op in ("GetObject", "DeleteObject", "ListObjectsV2"):
            self.assertNotIn(missing_op, go_s3_methods)

        go_storage = storage_manifest["sdkIdentifiers"]["go"]
        self.assertEqual(go_storage.get("stage2Maturity"), "preview")
        self.assertIn("S3.PutObject", go_storage.get("stage2ImplementedOperations", []))
        self.assertIn("S3.ValidateMultipartParts", go_storage.get("stage2ImplementedOperations", []))
        for missing_op in ("S3.GetObject", "S3.DeleteObject", "S3.ListObjectsV2"):
            self.assertNotIn(missing_op, go_storage.get("stage2ImplementedOperations", []))
            self.assertIn(missing_op, go_storage.get("stage2MissingOperations", []))

        # 5. Go secretskms Client is preview (GetSecretValue, KMSEncrypt, KMSDecrypt only)
        go_sk = sk_manifest["sdkIdentifiers"]["go"]
        self.assertEqual(go_sk.get("stage2Maturity"), "preview")
        self.assertIn("SecretsManager.GetSecretValue", go_sk.get("stage2ImplementedOperations", []))
        self.assertIn("KMS.Encrypt", go_sk.get("stage2ImplementedOperations", []))
        self.assertIn("KMS.Decrypt", go_sk.get("stage2ImplementedOperations", []))
        self.assertIn("SecretsManager.PutSecretValue", go_sk.get("stage2MissingOperations", []))

        # 6. .NET DynamoDb is also marked preview (lacks Query and UpdateItem)
        cs_ddb = ddb_manifest["sdkIdentifiers"]["csharp"]
        self.assertEqual(cs_ddb.get("stage2Maturity"), "preview")
        self.assertIn("Query", cs_ddb.get("stage2MissingOperations", []))
        self.assertIn("UpdateItem", cs_ddb.get("stage2MissingOperations", []))

    def test_partial_dotnet_csproj_packages_marked_as_preview(self) -> None:
        preview_projects = (
            "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced/CloudMigrationBridges.Aws.S3Advanced.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms/CloudMigrationBridges.SecretsConfigKms.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage/CloudMigrationBridges.Azure.BlobStorage.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb/CloudMigrationBridges.Aws.DynamoDb.csproj",
        )
        for rel in preview_projects:
            root = ET.fromstring((REPO_ROOT / rel).read_text(encoding="utf-8"))
            pg = root.find("PropertyGroup")
            self.assertIsNotNone(pg, f"{rel} missing PropertyGroup")
            assert pg is not None
            ver = (pg.findtext("Version") or "").strip()
            desc = (pg.findtext("Description") or "").strip()
            tags = (pg.findtext("PackageTags") or "").strip().lower()
            self.assertIn("-preview.", ver, f"{rel} must set a prerelease -preview. Version (got {ver!r})")
            self.assertIn("[Preview]", desc, f"{rel} Description must include '[Preview]' (got {desc!r})")
            self.assertIn("preview", tags, f"{rel} PackageTags must include 'preview' (got {tags!r})")

        # Directory.Build.props must retain exact base <Version>0.6.0</Version> for publish-sdks.yml
        props_text = (REPO_ROOT / "sdks/dotnet/Directory.Build.props").read_text(encoding="utf-8")
        self.assertIn("<Version>0.6.0</Version>", props_text)

    def test_docs_and_portal_accurately_reflect_preview_and_per_language_coverage(self) -> None:
        sdks_readme = (REPO_ROOT / "sdks/README.md").read_text(encoding="utf-8")
        self.assertIn("Per-Language Stage 2 Maturity", sdks_readme)
        self.assertIn("Preview", sdks_readme)
        self.assertIn("ValidateMultipartParts", sdks_readme)
        self.assertIn("GetSecretValue", sdks_readme)

        dotnet_readme = (REPO_ROOT / "sdks/dotnet/README.md").read_text(encoding="utf-8")
        self.assertIn("Preview", dotnet_readme)
        self.assertIn("ValidateMultipartParts", dotnet_readme)

        go_readme = (REPO_ROOT / "sdks/go/README.md").read_text(encoding="utf-8")
        self.assertIn("Preview", go_readme)
        self.assertIn("ExecuteStatement", go_readme)

        for rel in (
            "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced/README.md",
            "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms/README.md",
            "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage/README.md",
            "sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb/README.md",
            "sdks/go/awsdynamodb/README.md",
            "sdks/go/s3adv/README.md",
            "sdks/go/secretskms/README.md",
            "sdks/go/azblob/README.md",
        ):
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn("Preview", txt, f"{rel} must clearly state Preview status")

        pub_doc = (REPO_ROOT / "docs/playbooks/registry-publishing.md").read_text(encoding="utf-8")
        self.assertIn("preview", pub_doc.lower())

        portal = json.loads(PORTAL_DATA_PATH.read_text(encoding="utf-8"))
        by_id = {b["bridgeId"]: b for b in portal["bridges"]}
        self.assertEqual(by_id["aws-dynamodb"]["sdkIdentifiers"]["go"].get("stage2Maturity"), "preview")
        self.assertEqual(by_id["storage-s3-azureblob"]["sdkIdentifiers"]["csharp"].get("stage2Maturity"), "preview")
        self.assertEqual(by_id["secrets-kms-serverless"]["sdkIdentifiers"]["csharp"].get("stage2Maturity"), "preview")


if __name__ == "__main__":
    unittest.main()

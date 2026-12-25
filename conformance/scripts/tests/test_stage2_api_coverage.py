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


def _extract_java_public_methods(java_path: pathlib.Path, class_name: str) -> set[str]:
    text = java_path.read_text(encoding="utf-8")
    class_re = re.compile(
        rf"public\s+(?:final\s+|static\s+|abstract\s+)*class\s+{re.escape(class_name)}\b"
    )
    match = class_re.search(text)
    if not match:
        raise AssertionError(f"Class {class_name} not found in {java_path}")
    body = text[match.start() :]
    method_re = re.compile(
        r"^\s*public\s+(?:static\s+|final\s+|synchronized\s+)*"
        r"(?:<[^>]+>\s+)?[\w<>\[\]?.,\s]+\s+([a-z]\w*)\s*\(",
        re.MULTILINE,
    )
    return {m.group(1) for m in method_re.finditer(body)}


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
        # 1. Storage GA (.NET S3BridgeClient + BlobServiceBridgeClient, TS, Java)
        s3_cs_methods = _extract_cs_public_methods(
            REPO_ROOT / "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced/S3BridgeClient.cs",
            "S3BridgeClient",
        )
        for present_op in (
            "PutObject",
            "PutObjectAsync",
            "GetObject",
            "GetObjectAsync",
            "DeleteObject",
            "DeleteObjectAsync",
            "DeleteObjects",
            "DeleteObjectsAsync",
            "ListObjectsV2",
            "ListObjectsV2Async",
            "GetBucketTagging",
            "GetBucketTaggingAsync",
            "CreateMultipartUpload",
            "CreateMultipartUploadAsync",
            "UploadPart",
            "UploadPartAsync",
            "CompleteMultipartUpload",
            "CompleteMultipartUploadAsync",
            "ValidateMultipartParts",
        ):
            self.assertIn(present_op, s3_cs_methods)

        blob_cs_methods = _extract_cs_public_methods(
            REPO_ROOT / "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage/BlobServiceBridgeClient.cs",
            "BlobServiceBridgeClient",
        )
        for present_op in (
            "ListContainers",
            "ListContainersAsync",
            "ListBlobs",
            "ListBlobsAsync",
            "UploadBlockBlob",
            "UploadBlockBlobAsync",
            "DownloadBlob",
            "DownloadBlobAsync",
            "DeleteBlob",
            "DeleteBlobAsync",
            "StageBlock",
            "StageBlockAsync",
            "StageBlockKey",
            "CommitBlockList",
            "CommitBlockListAsync",
            "ValidatePageRange",
            "UploadPages",
            "UploadPagesAsync",
            "SetStandardBlobTier",
            "SetStandardBlobTierAsync",
            "AcquireLease",
            "AcquireLeaseAsync",
        ):
            self.assertIn(present_op, blob_cs_methods)

        storage_manifest = json.loads((MANIFESTS_DIR / "storage-s3-azureblob.manifest.json").read_text(encoding="utf-8"))
        cs_storage = storage_manifest["sdkIdentifiers"]["csharp"]
        self.assertEqual(cs_storage.get("stage2Maturity"), "ga")
        self.assertNotIn("(preview)", cs_storage.get("stage2WrapperPackage", ""))
        self.assertEqual(cs_storage.get("stage2MissingOperations", []), [])
        for op in (
            "S3.PutObject",
            "S3.GetObject",
            "S3.DeleteObject",
            "S3.DeleteObjects",
            "S3.ListObjectsV2",
            "S3.GetBucketTagging",
            "S3.CreateMultipartUpload",
            "S3.UploadPart",
            "S3.CompleteMultipartUpload",
            "S3.ValidateMultipartParts",
            "Blob.ListContainers",
            "Blob.ListBlobs",
            "Blob.UploadBlockBlob",
            "Blob.DownloadBlob",
            "Blob.DeleteBlob",
            "Blob.StageBlock",
            "Blob.CommitBlockList",
            "Blob.UploadPages",
            "Blob.SetStandardBlobTier",
            "Blob.AcquireLease",
        ):
            self.assertIn(op, cs_storage.get("stage2ImplementedOperations", []))

        for lang in ("typescript", "java"):
            lang_storage = storage_manifest["sdkIdentifiers"][lang]
            self.assertEqual(lang_storage.get("stage2Maturity"), "ga")
            self.assertNotIn("(preview)", lang_storage.get("stage2WrapperPackage", ""))
            self.assertEqual(lang_storage.get("stage2MissingOperations", []), [])
            for s3_op in (
                "S3.PutObject",
                "S3.GetObject",
                "S3.DeleteObject",
                "S3.DeleteObjects",
                "S3.ListObjectsV2",
                "S3.GetBucketTagging",
                "S3.CreateMultipartUpload",
                "S3.UploadPart",
                "S3.CompleteMultipartUpload",
            ):
                self.assertIn(s3_op, lang_storage.get("stage2ImplementedOperations", []))
            self.assertIn("Blob.DeleteBlob", lang_storage.get("stage2ImplementedOperations", []))

        # 2. .NET SecretsKmsBridgeClient exposes all 20 GA operations (sync + async) + RestoreSecret
        sk_cs_methods = _extract_cs_public_methods(
            REPO_ROOT / "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms/SecretsKmsBridgeClient.cs",
            "SecretsKmsBridgeClient",
        )
        expected_cs_sk_methods = (
            "CreateSecret",
            "CreateSecretAsync",
            "PutSecretValue",
            "PutSecretValueAsync",
            "GetSecretValue",
            "GetSecretValueAsync",
            "DeleteSecret",
            "DeleteSecretAsync",
            "RestoreSecret",
            "RestoreSecretAsync",
            "PutParameter",
            "PutParameterAsync",
            "GetParameter",
            "GetParameterAsync",
            "DeleteParameter",
            "DeleteParameterAsync",
            "KmsEncrypt",
            "KmsEncryptAsync",
            "KmsDecrypt",
            "KmsDecryptAsync",
            "KmsGenerateDataKey",
            "KmsGenerateDataKeyAsync",
            "KmsSign",
            "KmsSignAsync",
            "KvSetSecret",
            "KvSetSecretAsync",
            "KvGetSecret",
            "KvGetSecretAsync",
            "KvGetKey",
            "KvGetKeyAsync",
            "KvSign",
            "KvSignAsync",
            "KvGetCertificate",
            "KvGetCertificateAsync",
            "SetConfigurationSetting",
            "SetConfigurationSettingAsync",
            "GetConfigurationSetting",
            "GetConfigurationSettingAsync",
            "SetReadOnly",
            "SetReadOnlyAsync",
            "DeleteConfigurationSetting",
            "DeleteConfigurationSettingAsync",
        )
        for op in expected_cs_sk_methods:
            self.assertIn(op, sk_cs_methods, f"SecretsKmsBridgeClient missing GA method {op}")

        sk_manifest = json.loads((MANIFESTS_DIR / "secrets-kms-serverless.manifest.json").read_text(encoding="utf-8"))
        canonical_sk_ops = tuple(sk_manifest["sdkIdentifiers"]["python"]["stage2ImplementedOperations"])
        self.assertEqual(len(canonical_sk_ops), 20)
        for lang in ("typescript", "java", "csharp", "go"):
            entry = sk_manifest["sdkIdentifiers"][lang]
            self.assertEqual(entry.get("stage2Maturity"), "ga", f"secrets-kms-serverless:{lang} must be ga")
            self.assertNotIn("(preview)", entry.get("stage2WrapperPackage", ""))
            self.assertFalse(entry.get("stage2MissingOperations"), f"secrets-kms-serverless:{lang} must have no missing ops")
            for op in canonical_sk_ops:
                self.assertIn(op, entry.get("stage2ImplementedOperations", []), f"secrets-kms-serverless:{lang} missing {op}")

        ts_clients = (REPO_ROOT / "sdks/typescript/packages/secrets-config-kms/src/clients.ts").read_text(encoding="utf-8")
        for ts_symbol in (
            "createSecret(",
            "putSecretValue(",
            "getSecretValue(",
            "deleteSecret(",
            "putParameter(",
            "getParameter(",
            "deleteParameter(",
            "generateDataKey(",
            "sign(",
            "class SecretClient",
            "class KeyClient",
            "class CertificateClient",
            "class ConfigurationClient",
        ):
            self.assertIn(ts_symbol, ts_clients)

        java_client = (
            REPO_ROOT
            / "sdks/java/secrets-config-kms/src/main/java/io/github/mdhedley/cloudmigrationbridges/secretskms/SecretsKmsBridgeClient.java"
        ).read_text(encoding="utf-8")
        for java_method in (
            "createSecret(",
            "putSecretValue(",
            "getSecretValue(",
            "deleteSecret(",
            "restoreSecret(",
            "putParameter(",
            "getParameter(",
            "deleteParameter(",
            "kmsEncrypt(",
            "kmsDecrypt(",
            "kmsGenerateDataKey(",
            "kmsSign(",
            "kvSetSecret(",
            "kvGetSecret(",
            "kvGetKey(",
            "kvSign(",
            "kvGetCertificate(",
            "setConfigurationSetting(",
            "getConfigurationSetting(",
            "setReadOnly(",
            "deleteConfigurationSetting(",
        ):
            self.assertIn(java_method, java_client)

        # 3. Go awsdynamodb Client is GA with full core data-plane operations
        go_ddb_methods = _extract_go_receiver_methods(
            REPO_ROOT / "sdks/go/awsdynamodb/client.go",
            "Client",
        )
        for present_op in (
            "PutItem",
            "GetItem",
            "DeleteItem",
            "UpdateItem",
            "Query",
            "QueryPage",
            "Scan",
            "ScanPage",
            "ExecuteStatement",
            "TransactWritePuts",
        ):
            self.assertIn(present_op, go_ddb_methods)

        ddb_manifest = json.loads((MANIFESTS_DIR / "aws-dynamodb.manifest.json").read_text(encoding="utf-8"))
        go_ddb = ddb_manifest["sdkIdentifiers"]["go"]
        self.assertEqual(go_ddb.get("stage2Maturity"), "ga")
        self.assertNotIn("(preview)", go_ddb.get("stage2WrapperPackage", ""))
        for present_op in (
            "PutItem",
            "GetItem",
            "DeleteItem",
            "UpdateItem",
            "Query",
            "Scan",
            "ExecuteStatement",
            "TransactWritePuts",
        ):
            self.assertIn(present_op, go_ddb.get("stage2ImplementedOperations", []))
        self.assertEqual(
            set(go_ddb.get("stage2MissingOperations", [])),
            {"BatchGetItem", "BatchWriteItem", "TransactGetItems"},
        )

        # 4. Go s3adv & azblob Clients are GA
        go_s3_methods = _extract_go_receiver_methods(
            REPO_ROOT / "sdks/go/s3adv/client.go",
            "Client",
        )
        for present_op in (
            "PutObject",
            "GetObject",
            "GetObjectRange",
            "DeleteObject",
            "DeleteObjects",
            "ListObjectsV2",
            "GetBucketTagging",
            "CreateMultipartUpload",
            "UploadPart",
            "CompleteMultipartUpload",
            "ValidateMultipartParts",
        ):
            self.assertIn(present_op, go_s3_methods)

        go_blob_methods = _extract_go_receiver_methods(
            REPO_ROOT / "sdks/go/azblob/client.go",
            "Client",
        )
        for present_op in (
            "ListContainers",
            "ListBlobs",
            "UploadBlockBlob",
            "DownloadBlob",
            "DownloadBlobRange",
            "DeleteBlob",
            "StageBlock",
            "CommitBlockList",
            "ValidatePageRange",
            "UploadPages",
            "SetStandardBlobTier",
            "ComposeTree",
            "AcquireLease",
        ):
            self.assertIn(present_op, go_blob_methods)

        go_storage = storage_manifest["sdkIdentifiers"]["go"]
        self.assertEqual(go_storage.get("stage2Maturity"), "ga")
        self.assertNotIn("(preview)", go_storage.get("stage2WrapperPackage", ""))
        self.assertEqual(go_storage.get("stage2MissingOperations", []), [])
        for op in (
            "S3.PutObject",
            "S3.GetObject",
            "S3.GetObjectRange",
            "S3.DeleteObject",
            "S3.DeleteObjects",
            "S3.ListObjectsV2",
            "S3.GetBucketTagging",
            "S3.CreateMultipartUpload",
            "S3.UploadPart",
            "S3.CompleteMultipartUpload",
            "S3.ValidateMultipartParts",
            "Blob.ListContainers",
            "Blob.ListBlobs",
            "Blob.UploadBlockBlob",
            "Blob.DownloadBlob",
            "Blob.DownloadBlobRange",
            "Blob.DeleteBlob",
            "Blob.StageBlock",
            "Blob.CommitBlockList",
            "Blob.UploadPages",
            "Blob.SetStandardBlobTier",
            "Blob.ComposeTree",
            "Blob.AcquireLease",
        ):
            self.assertIn(op, go_storage.get("stage2ImplementedOperations", []))

        # 5. Go secretskms Client is GA across all 20 operations + RestoreSecret
        go_sk_methods = _extract_go_receiver_methods(
            REPO_ROOT / "sdks/go/secretskms/client.go",
            "Client",
        )
        for present_op in (
            "CreateSecret",
            "PutSecretValue",
            "GetSecretValue",
            "GetSecretValueWithOptions",
            "DeleteSecret",
            "RestoreSecret",
            "PutParameter",
            "GetParameter",
            "DeleteParameter",
            "KMSEncrypt",
            "KMSDecrypt",
            "KMSGenerateDataKey",
            "KMSSign",
            "KVSetSecret",
            "KVGetSecret",
            "KVGetKey",
            "KVSign",
            "KVGetCertificate",
            "SetConfigurationSetting",
            "GetConfigurationSetting",
            "SetReadOnly",
            "DeleteConfigurationSetting",
        ):
            self.assertIn(present_op, go_sk_methods, f"Go secretskms Client missing GA method {present_op}")

        go_sk = sk_manifest["sdkIdentifiers"]["go"]
        self.assertEqual(go_sk.get("stage2Maturity"), "ga")
        self.assertFalse(go_sk.get("stage2MissingOperations"))
        for op in canonical_sk_ops:
            self.assertIn(op, go_sk.get("stage2ImplementedOperations", []))

    def test_dynamodb_csharp_ga_manifest_matches_actual_source_methods(self) -> None:
        cs_ddb_methods = _extract_cs_public_methods(
            REPO_ROOT / "sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb/DynamoDbBridgeClient.cs",
            "DynamoDbBridgeClient",
        )
        for op in (
            "PutItemAsync",
            "GetItemAsync",
            "DeleteItemAsync",
            "UpdateItemAsync",
            "QueryAsync",
            "ScanPageAsync",
            "ScanAsync",
            "ExecutePartiQLAsync",
            "TransactWritePutsAsync",
        ):
            self.assertIn(op, cs_ddb_methods)

        ddb_manifest = json.loads((MANIFESTS_DIR / "aws-dynamodb.manifest.json").read_text(encoding="utf-8"))
        cs_ddb = ddb_manifest["sdkIdentifiers"]["csharp"]
        self.assertEqual(cs_ddb.get("stage2Maturity"), "ga")
        self.assertNotIn("(preview)", cs_ddb.get("stage2WrapperPackage", ""))
        self.assertEqual(
            set(cs_ddb.get("stage2ImplementedOperations", [])),
            {
                "PutItem",
                "GetItem",
                "DeleteItem",
                "UpdateItem",
                "Query",
                "Scan",
                "ExecuteStatement",
                "TransactWritePuts",
            },
        )
        self.assertEqual(
            set(cs_ddb.get("stage2MissingOperations", [])),
            {"BatchGetItem", "BatchWriteItem", "TransactGetItems"},
        )

    def test_dynamodb_java_ga_manifest_matches_actual_source_methods(self) -> None:
        java_ddb_methods = _extract_java_public_methods(
            REPO_ROOT
            / "sdks/java/aws-dynamodb/src/main/java/io/github/mdhedley/cloudmigrationbridges/aws/dynamodb/DynamoDbBridgeClient.java",
            "DynamoDbBridgeClient",
        )
        for present_op in (
            "putItem",
            "getItem",
            "deleteItem",
            "updateItem",
            "queryItems",
            "queryPage",
            "scan",
            "scanPage",
            "executePartiQL",
            "transactWritePuts",
        ):
            self.assertIn(present_op, java_ddb_methods)

        ddb_manifest = json.loads((MANIFESTS_DIR / "aws-dynamodb.manifest.json").read_text(encoding="utf-8"))
        java_ddb = ddb_manifest["sdkIdentifiers"]["java"]
        self.assertEqual(java_ddb.get("stage2Maturity"), "ga")
        self.assertNotIn("(preview)", java_ddb.get("stage2WrapperPackage", ""))
        self.assertEqual(
            java_ddb.get("stage2ImplementedOperations"),
            [
                "PutItem",
                "GetItem",
                "DeleteItem",
                "UpdateItem",
                "Query",
                "Scan",
                "ExecuteStatement",
                "TransactWritePuts",
            ],
        )
        self.assertEqual(
            set(java_ddb.get("stage2MissingOperations", [])),
            {"BatchGetItem", "BatchWriteItem", "TransactGetItems"},
        )

    def test_partial_dotnet_csproj_packages_marked_as_preview(self) -> None:
        ga_projects = (
            "sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb/CloudMigrationBridges.Aws.DynamoDb.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced/CloudMigrationBridges.Aws.S3Advanced.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage/CloudMigrationBridges.Azure.BlobStorage.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms/CloudMigrationBridges.SecretsConfigKms.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.Azure.Cosmos/CloudMigrationBridges.Azure.Cosmos.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.Aws.SqsSns/CloudMigrationBridges.Aws.SqsSns.csproj",
            "sdks/dotnet/src/CloudMigrationBridges.Azure.ServiceBus/CloudMigrationBridges.Azure.ServiceBus.csproj",
        )
        for rel in ga_projects:
            root = ET.fromstring((REPO_ROOT / rel).read_text(encoding="utf-8"))
            pg = root.find("PropertyGroup")
            self.assertIsNotNone(pg, f"{rel} missing PropertyGroup")
            assert pg is not None
            ver = (pg.findtext("Version") or "").strip()
            desc = (pg.findtext("Description") or "").strip()
            tags = (pg.findtext("PackageTags") or "").strip().lower()
            self.assertNotIn("-preview.", ver, f"{rel} GA package must not set -preview. Version (got {ver!r})")
            self.assertNotIn("[Preview]", desc, f"{rel} GA Description must not include '[Preview]' (got {desc!r})")
            self.assertNotIn("preview", tags.split(";"), f"{rel} GA PackageTags must not include 'preview' (got {tags!r})")

        # Directory.Build.props must retain exact base <Version>0.5.2</Version> for publish-sdks.yml
        props_text = (REPO_ROOT / "sdks/dotnet/Directory.Build.props").read_text(encoding="utf-8")
        self.assertIn("<Version>0.5.2</Version>", props_text)

    def test_docs_and_portal_accurately_reflect_preview_and_per_language_coverage(self) -> None:
        sdks_readme = (REPO_ROOT / "sdks/README.md").read_text(encoding="utf-8")
        self.assertIn("Per-Language Stage 2 Maturity", sdks_readme)
        self.assertIn("ValidateMultipartParts", sdks_readme)
        self.assertIn("GetSecretValue", sdks_readme)

        dotnet_readme = (REPO_ROOT / "sdks/dotnet/README.md").read_text(encoding="utf-8")
        self.assertIn("All 8 .NET packages are **GA**", dotnet_readme)
        self.assertIn("ValidateMultipartParts", dotnet_readme)

        go_readme = (REPO_ROOT / "sdks/go/README.md").read_text(encoding="utf-8")
        self.assertIn("ExecuteStatement", go_readme)
        self.assertIn("All 8 Go modules are **GA**", go_readme)

        for rel in (
            "sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced/README.md",
            "sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage/README.md",
            "sdks/go/s3adv/README.md",
            "sdks/go/azblob/README.md",
            "sdks/dotnet/src/CloudMigrationBridges.SecretsConfigKms/README.md",
            "sdks/go/secretskms/README.md",
            "sdks/typescript/packages/secrets-config-kms/README.md",
            "sdks/java/secrets-config-kms/README.md",
        ):
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn("GA", txt, f"{rel} must clearly state GA status")
            self.assertIsNone(re.search(r"\bpreview\b", txt, re.IGNORECASE), f"{rel} must not contain Preview")

        for rel in (
            "sdks/go/awsdynamodb/README.md",
            "sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb/README.md",
        ):
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn("Maturity: GA", txt, f"{rel} must state Maturity: GA")
            self.assertNotIn("Maturity: Preview", txt)
            self.assertNotIn("**Preview**", txt)

        pub_doc = (REPO_ROOT / "docs/playbooks/registry-publishing.md").read_text(encoding="utf-8")
        self.assertIn("All 40 Stage 2 SDK packages", pub_doc)
        self.assertNotIn("CloudMigrationBridges.SecretsConfigKms", pub_doc)

        portal = json.loads(PORTAL_DATA_PATH.read_text(encoding="utf-8"))
        by_id = {b["bridgeId"]: b for b in portal["bridges"]}
        for bridge in portal["bridges"]:
            sdk_ids = bridge.get("sdkIdentifiers") or {}
            for lang in LANGUAGES:
                entry = sdk_ids.get(lang)
                if isinstance(entry, dict) and entry.get("stage2Maturity"):
                    self.assertIn(
                        entry.get("stage2Maturity"),
                        {"ga", "core_only"},
                        f"{bridge['bridgeId']} {lang} must not remain preview (got {entry.get('stage2Maturity')!r})",
                    )
        for bid in ("aws-dynamodb", "storage-s3-azureblob", "secrets-kms-serverless"):
            for lang in LANGUAGES:
                self.assertEqual(by_id[bid]["sdkIdentifiers"][lang].get("stage2Maturity"), "ga")


if __name__ == "__main__":
    unittest.main()

#!/usr/bin/env python3
"""Deterministic Manifest-Driven Compatibility & Live Wasm Query Portal Generator.

Reads all manifests/*.manifest.json sorted by bridgeId and the compiled Go 1.24
Wasm kernel (sdks/wasm/bridge-kernel.wasm), validates invariants against
manifests/schema.json expectations and F27 conformance contracts, and emits
deterministic, timestamp-free static portal assets under docs/portal/:
  - data.json
  - index.html
  - styles.css
  - app.js
  - wasm_translator.js
  - bridge-kernel.wasm.gz (deterministic mtime=0 gzip-9 of bridge-kernel.wasm)

Usage:
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check
"""

from __future__ import annotations

import argparse
import glob
import gzip
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
from portal_docs_data import build_docs_portal_data  # noqa: E402
from portal_docs_js import render_docs_portal_js  # noqa: E402
from portal_wasm_js import render_wasm_translator_js  # noqa: E402

CANONICAL_ALL_15_BRIDGES: tuple[str, ...] = (
    "aws-dynamodb",
    "azure-cosmos-nosql",
    "aws-sqs-sns",
    "azure-servicebus-queues",
    "aws-eventbridge",
    "azure-eventgrid",
    "aws-kinesis",
    "azure-eventhubs",
    "azure-blob-storage",
    "aws-s3-advanced",
    "secrets-config-kms",
    "serverless-runtime-shims",
    "genai-bedrock-aoai",
    "workflows-stepfunctions",
    "identity-cognito-entra",
)

REQUIRED_MANIFEST_FIELDS: tuple[str, ...] = (
    "manifestVersion",
    "bridgeId",
    "displayName",
    "specPaths",
    "terraformModules",
    "tier",
    "sourceCloud",
    "sourceService",
    "authModes",
    "wireProtocols",
    "envOverrides",
    "gcpTargets",
    "sdkIdentifiers",
    "operations",
    "knownLimitations",
    "scalingAlerts",
)

REQUIRED_PORTAL_TOKENS: tuple[str, ...] = (
    "supported",
    "discovery_only",
    "ddl_guarded",
    "dev_only",
    "unsupported",
    "tier-1",
    "tier-2",
    "FEDERATED_PRINCIPAL",
)

FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("AWS_ENDPOINT_URL_EVENTS", re.compile(r"\bAWS_ENDPOINT_URL_EVENTS\b")),
    ("AWS_ENDPOINT_URL_DYNAMODBSTREAMS", re.compile(r"\bAWS_ENDPOINT_URL_DYNAMODBSTREAMS\b")),
    (
        "//terraform/modules/aws-eventbridge-kinesis",
        re.compile(r"//terraform/modules/aws-eventbridge-kinesis\b"),
    ),
    (
        "//terraform/modules/azure-eventgrid-eventhubs",
        re.compile(r"//terraform/modules/azure-eventgrid-eventhubs\b"),
    ),
    (
        "//terraform/modules/storage-s3-azureblob",
        re.compile(r"//terraform/modules/storage-s3-azureblob\b"),
    ),
    (
        "//terraform/modules/serverless-shim",
        re.compile(r"//terraform/modules/serverless-shim\b"),
    ),
    ("@gcp-bridges/", re.compile(r"@gcp-bridges/")),
)

STUB_PATTERN = re.compile(r"\b(?:TODO|TBD|FIXME)\b|lorem ipsum|coming soon", re.IGNORECASE)
UNDEFINED_JSON_PATTERN = re.compile(
    r'(?::\s*"?undefined"?(?=[,\}\]\s])|(?<![A-Za-z0-9_])undefined(?![A-Za-z0-9_]))'
)
TEMPLATE_PLACEHOLDER_PATTERN = re.compile(r"\{\{[^}]+\}\}")
TERRAFORM_MODULE_PATTERN = re.compile(r"^//terraform/modules/([a-z0-9-]+)$")

DUAL_SLUG_METADATA: dict[str, dict[str, Any]] = {
    "aws-eventbridge": {
        "sourceCloud": "aws",
        "ports": [8085],
        "specSuffix": "05-aws-eventbridge.md",
    },
    "aws-kinesis": {
        "sourceCloud": "aws",
        "ports": [8087],
        "specSuffix": "07-aws-kinesis.md",
    },
    "azure-eventgrid": {
        "sourceCloud": "azure",
        "ports": [8086],
        "specSuffix": "06-azure-eventgrid.md",
    },
    "azure-eventhubs": {
        "sourceCloud": "azure",
        "ports": [8088, 5673],
        "specSuffix": "08-azure-eventhubs.md",
    },
    "azure-blob-storage": {
        "sourceCloud": "azure",
        "ports": [8089],
        "specSuffix": "09-azure-blob-storage.md",
    },
    "aws-s3-advanced": {
        "sourceCloud": "aws",
        "ports": [8090],
        "specSuffix": "10-aws-s3-advanced.md",
    },
    "secrets-config-kms": {
        "sourceCloud": "multi-cloud",
        "ports": [8091],
        "specSuffix": "11-secrets-config-kms.md",
    },
    "serverless-runtime-shims": {
        "sourceCloud": "multi-cloud",
        "ports": [8080, 9001],
        "specSuffix": "12-serverless-runtime-shims.md",
    },
}

EXTRA_AMQP_PORTS: dict[str, int] = {
    "azure-servicebus-queues": 5672,
    "azure-eventhubs": 5673,
}

# Maps each AWS / Azure concrete service component to its owning manifest,
# subServices, corresponding GCP service headline, and live Wasm query dialects.
CLOUD_COMPONENT_SPECS: tuple[dict[str, Any], ...] = (
    # ---- AWS Components ----
    {
        "componentId": "aws-dynamodb",
        "sourceCloud": "aws",
        "category": "NoSQL & Databases",
        "sourceName": "Amazon DynamoDB & Streams",
        "gcpComponent": "Cloud Firestore Enterprise (default) / Cloud Spanner / Cloud Bigtable",
        "bridgeId": "aws-dynamodb",
        "subServices": ["DynamoDB", "DynamoDBStreams"],
        "wasmDialects": ["ddb-expr", "ddb-partiql"],
        "defaultPresetId": "ddb-pk-sk-pushdown",
        "stage2Tier": "Tier-A (Wasm Kernel)",
    },
    {
        "componentId": "aws-sqs-sns",
        "sourceCloud": "aws",
        "category": "Messaging & Queues",
        "sourceName": "Amazon SQS & Amazon SNS",
        "gcpComponent": "Cloud Pub/Sub (Topics, Pull Subscriptions, Ordering Keys) + Cloud Tasks",
        "bridgeId": "aws-sqs-sns",
        "subServices": ["SQS", "SNS"],
        "wasmDialects": ["sns-filter"],
        "defaultPresetId": "sns-filter-pubsub",
        "stage2Tier": "Tier-A (Wasm Kernel)",
    },
    {
        "componentId": "aws-s3-advanced",
        "sourceCloud": "aws",
        "category": "Object Storage",
        "sourceName": "Amazon S3 (Workload Identity & Advanced)",
        "gcpComponent": "Google Cloud Storage (GCS XML/JSON/gRPC + Eventarc)",
        "bridgeId": "storage-s3-azureblob",
        "subServices": ["S3"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-A (Native 6-Way)",
    },
    {
        "componentId": "aws-eventbridge",
        "sourceCloud": "aws",
        "category": "Event Buses & Streaming",
        "sourceName": "Amazon EventBridge",
        "gcpComponent": "Eventarc Advanced + Cloud Pub/Sub",
        "bridgeId": "aws-eventbridge-kinesis",
        "subServices": ["EventBridge"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "aws-kinesis",
        "sourceCloud": "aws",
        "category": "Event Buses & Streaming",
        "sourceName": "Amazon Kinesis Data Streams",
        "gcpComponent": "Cloud Pub/Sub Ordered Topics (Alt: Managed Service for Apache Kafka)",
        "bridgeId": "aws-eventbridge-kinesis",
        "subServices": ["Kinesis"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "aws-secrets-ssm-kms",
        "sourceCloud": "aws",
        "category": "Security, Secrets & KMS",
        "sourceName": "AWS Secrets Manager, SSM Parameter Store & KMS",
        "gcpComponent": "Secret Manager + Parameter Manager + Cloud KMS",
        "bridgeId": "secrets-kms-serverless",
        "subServices": ["SecretsManager", "SSMParameterStore", "KMS", "SecretsAndKMS"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-A (Native 6-Way)",
    },
    {
        "componentId": "aws-lambda-shim",
        "sourceCloud": "aws",
        "category": "Serverless Runtimes",
        "sourceName": "AWS Lambda Runtime & Event Triggers",
        "gcpComponent": "Cloud Run + Cloud Run Functions + Eventarc",
        "bridgeId": "secrets-kms-serverless",
        "subServices": ["AWSLambdaShim"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "aws-bedrock",
        "sourceCloud": "aws",
        "category": "Generative AI",
        "sourceName": "AWS Bedrock Runtime & Guardrails",
        "gcpComponent": "Vertex AI Model Garden (Anthropic Claude 4.x/5.x, OpenAI MaaS, Gemini 4) + Model Armor",
        "bridgeId": "genai-bedrock-aoai",
        "subServices": ["BedrockRuntime", "BedrockControlPlane"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "aws-stepfunctions",
        "sourceCloud": "aws",
        "category": "Workflows & Orchestration",
        "sourceName": "AWS Step Functions (ASL)",
        "gcpComponent": "Google Cloud Workflows + bridge-asl-transpiler + Cloud Tasks",
        "bridgeId": "workflows-stepfunctions",
        "subServices": ["StepFunctions"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "aws-cognito",
        "sourceCloud": "aws",
        "category": "Identity & CIAM",
        "sourceName": "Amazon Cognito User Pools",
        "gcpComponent": "Google Cloud Identity Platform + Cloud Run Blocking Functions + Firestore",
        "bridgeId": "identity-cognito-entra",
        "subServices": ["CognitoUserPools", "CognitoAndEntraOIDC"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    # ---- Azure Components ----
    {
        "componentId": "azure-cosmos-nosql",
        "sourceCloud": "azure",
        "category": "NoSQL & Databases",
        "sourceName": "Azure Cosmos DB (NoSQL SQL, Table & Change Feed)",
        "gcpComponent": "Cloud Firestore Enterprise (default) / Cloud Spanner / Cloud Bigtable",
        "bridgeId": "azure-cosmos-nosql",
        "subServices": ["CosmosNoSQL", "AzureTableAPI"],
        "wasmDialects": ["cosmos-sql", "table-odata", "cosmos-patch"],
        "defaultPresetId": "cosmos-sql-pushdown",
        "stage2Tier": "Tier-A (Wasm Kernel)",
    },
    {
        "componentId": "azure-servicebus-queues",
        "sourceCloud": "azure",
        "category": "Messaging & Queues",
        "sourceName": "Azure Service Bus (AMQP 1.0 & REST) & Queue Storage",
        "gcpComponent": "Cloud Pub/Sub (Ordered Topics, Filters) + Firestore Sessions + Cloud Tasks",
        "bridgeId": "azure-servicebus-queues",
        "subServices": ["ServiceBus", "QueueStorage"],
        "wasmDialects": ["sb-sql"],
        "defaultPresetId": "sb-sql-filter-pubsub",
        "stage2Tier": "Tier-A (Wasm Kernel)",
    },
    {
        "componentId": "azure-blob-storage",
        "sourceCloud": "azure",
        "category": "Object Storage",
        "sourceName": "Azure Blob Storage (Block, Append & Page Blobs)",
        "gcpComponent": "Google Cloud Storage (GCS Zero-Copy + 32-ary Compose Trees)",
        "bridgeId": "storage-s3-azureblob",
        "subServices": ["AzureBlob"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-A (Native 6-Way)",
    },
    {
        "componentId": "azure-eventgrid",
        "sourceCloud": "azure",
        "category": "Event Buses & Streaming",
        "sourceName": "Azure Event Grid (Topics, Domains & Namespaces)",
        "gcpComponent": "Eventarc + Cloud Pub/Sub Pull/Push",
        "bridgeId": "azure-eventgrid-eventhubs",
        "subServices": ["EventGrid", "EventGridNamespaces"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "azure-eventhubs",
        "sourceCloud": "azure",
        "category": "Event Buses & Streaming",
        "sourceName": "Azure Event Hubs (AMQP 1.0 & REST)",
        "gcpComponent": "Cloud Pub/Sub Ordered Topics (Alt: Managed Service for Apache Kafka)",
        "bridgeId": "azure-eventgrid-eventhubs",
        "subServices": ["EventHubs"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "azure-keyvault-appconfig",
        "sourceCloud": "azure",
        "category": "Security, Secrets & KMS",
        "sourceName": "Azure Key Vault & Azure App Configuration",
        "gcpComponent": "Secret Manager + Parameter Manager + Cloud KMS",
        "bridgeId": "secrets-kms-serverless",
        "subServices": ["AzureKeyVault", "AzureAppConfig", "SecretsAndKMS"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-A (Native 6-Way)",
    },
    {
        "componentId": "azure-functions-shim",
        "sourceCloud": "azure",
        "category": "Serverless Runtimes",
        "sourceName": "Azure Functions Isolated Worker Triggers",
        "gcpComponent": "Cloud Run + Cloud Run Functions + Eventarc",
        "bridgeId": "secrets-kms-serverless",
        "subServices": ["AzureFunctionsShim"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "azure-openai",
        "sourceCloud": "azure",
        "category": "Generative AI",
        "sourceName": "Azure OpenAI Service & Content Safety",
        "gcpComponent": "Vertex AI Model Garden (OpenAI GPT-6 /v1/responses, Gemini 4) + Model Armor",
        "bridgeId": "genai-bedrock-aoai",
        "subServices": ["AzureOpenAI"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
    {
        "componentId": "azure-entra-external-id",
        "sourceCloud": "azure",
        "category": "Identity & CIAM",
        "sourceName": "Microsoft Entra External ID / Azure AD B2C",
        "gcpComponent": "Google Cloud Identity Platform + Cloud Run Blocking Functions + Firestore",
        "bridgeId": "identity-cognito-entra",
        "subServices": ["CognitoAndEntraOIDC"],
        "wasmDialects": [],
        "defaultPresetId": "",
        "stage2Tier": "Tier-B (Stage 1 -> Stage 3 + core)",
    },
)

# Maps specific operation names to live Wasm preset IDs for one-click launch.
OP_WASM_PRESET_MAP: dict[tuple[str, str], str] = {
    ("aws-dynamodb", "Query"): "ddb-pk-sk-pushdown",
    ("aws-dynamodb", "Scan"): "ddb-unindexed-scan",
    ("aws-dynamodb", "ExecuteStatement"): "ddb-partiql-pk",
    ("aws-dynamodb", "BatchExecuteStatement"): "ddb-partiql-pk",
    ("azure-cosmos-nosql", "QueryItems"): "cosmos-sql-pushdown",
    ("azure-cosmos-nosql", "PatchItem"): "cosmos-json-patch",
    ("azure-cosmos-nosql", "QueryEntities"): "cosmos-table-odata",
    ("aws-sqs-sns", "Subscribe"): "sns-filter-pubsub",
    ("aws-sqs-sns", "SetSubscriptionAttributes"): "sns-filter-pubsub",
    ("aws-sqs-sns", "Publish"): "sns-filter-pubsub",
    ("azure-servicebus-queues", "CreateRule"): "sb-sql-filter-pubsub",
    ("azure-servicebus-queues", "SqlFilter"): "sb-sql-filter-pubsub",
    ("azure-servicebus-queues", "TopicSubscribe"): "sb-sql-filter-pubsub",
}


def load_and_validate_manifests(manifests_dir: Path, repo_root: Path) -> list[dict[str, Any]]:
    manifest_paths = sorted(Path(p) for p in glob.glob(str(manifests_dir / "*.manifest.json")))
    if not manifest_paths:
        raise ValueError(f"No *.manifest.json files found in {manifests_dir}")

    manifests: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    discovered_slugs: set[str] = set()

    for mp in manifest_paths:
        raw = mp.read_text(encoding="utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError(f"{mp} root must be a JSON object")

        for field in REQUIRED_MANIFEST_FIELDS:
            if field not in data:
                raise ValueError(f"{mp} missing required field {field!r}")

        bid = data["bridgeId"]
        if not isinstance(bid, str) or not bid:
            raise ValueError(f"{mp} has invalid bridgeId {bid!r}")
        if bid in seen_ids:
            raise ValueError(f"Duplicate bridgeId {bid!r} in {mp}")
        seen_ids.add(bid)

        spec_paths = data["specPaths"]
        if not isinstance(spec_paths, list) or not spec_paths:
            raise ValueError(f"{mp} specPaths must be a non-empty list")
        for sp in spec_paths:
            if not (repo_root / sp).is_file():
                raise ValueError(f"{mp} references missing specPath {sp!r}")

        tf_mods = data["terraformModules"]
        if not isinstance(tf_mods, list) or not tf_mods:
            raise ValueError(f"{mp} terraformModules must be a non-empty list")
        for mod in tf_mods:
            m = TERRAFORM_MODULE_PATTERN.match(mod)
            if not m:
                raise ValueError(f"{mp} invalid terraformModule path {mod!r}")
            discovered_slugs.add(m.group(1))

        ops = data["operations"]
        if not isinstance(ops, list) or not ops:
            raise ValueError(f"{mp} operations must be a non-empty list")

        manifests.append(data)

    missing_slugs = set(CANONICAL_ALL_15_BRIDGES) - discovered_slugs
    if missing_slugs:
        raise ValueError(f"Manifests missing canonical slugs: {sorted(missing_slugs)}")

    manifests.sort(key=lambda item: item["bridgeId"])
    return manifests


def _slug_from_tf_module(mod: str) -> str:
    m = TERRAFORM_MODULE_PATTERN.match(mod)
    if not m:
        raise ValueError(f"Invalid terraform module path: {mod!r}")
    return m.group(1)


def _ports_for_manifest(manifest: dict[str, Any]) -> list[int]:
    ports: set[int] = set()
    for wp in manifest["wireProtocols"]:
        ports.add(int(wp["defaultSidecarPort"]))
    bid = manifest["bridgeId"]
    if bid in EXTRA_AMQP_PORTS:
        ports.add(EXTRA_AMQP_PORTS[bid])
    for mod in manifest["terraformModules"]:
        slug = _slug_from_tf_module(mod)
        if slug in EXTRA_AMQP_PORTS:
            ports.add(EXTRA_AMQP_PORTS[slug])
    return sorted(ports)


def _resolve_spec_for_slug(manifest: dict[str, Any], slug: str) -> str:
    specs: list[str] = list(manifest["specPaths"])
    if len(specs) == 1:
        return specs[0]
    meta = DUAL_SLUG_METADATA.get(slug)
    if meta:
        suffix = meta["specSuffix"]
        for sp in specs:
            if sp.endswith(suffix):
                return sp
    for sp in specs:
        if slug in sp:
            return sp
    return specs[0]


def _build_cloud_components(bridges_by_id: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    components: list[dict[str, Any]] = []
    for spec in CLOUD_COMPONENT_SPECS:
        bid = spec["bridgeId"]
        bridge = bridges_by_id.get(bid)
        if not bridge:
            continue
        allowed_subs = set(spec["subServices"])
        matched_ops = [op for op in bridge["operations"] if op.get("subService") in allowed_subs]
        if not matched_ops:
            matched_ops = list(bridge["operations"])
        status_counts: dict[str, int] = {
            "supported": 0,
            "discovery_only": 0,
            "ddl_guarded": 0,
            "dev_only": 0,
            "unsupported": 0,
        }
        for op in matched_ops:
            st = op["status"]
            status_counts[st] = status_counts.get(st, 0) + 1

        cloud = spec["sourceCloud"]
        env_vars = [
            ev["variable"]
            for ev in bridge["envOverrides"]
            if ev.get("sourceCloud") in (cloud, "multi-cloud", None)
        ]
        protocols = [
            wp
            for wp in bridge["wireProtocols"]
            if wp.get("sourceCloud") in (cloud, "multi-cloud", None)
        ]
        if not protocols:
            protocols = list(bridge["wireProtocols"])

        components.append(
            {
                "componentId": spec["componentId"],
                "sourceCloud": cloud,
                "category": spec["category"],
                "sourceName": spec["sourceName"],
                "gcpComponent": spec["gcpComponent"],
                "bridgeId": bid,
                "tier": bridge["tier"],
                "subServices": spec["subServices"],
                "operationCount": len(matched_ops),
                "statusCounts": status_counts,
                "wasmDialects": spec["wasmDialects"],
                "defaultPresetId": spec["defaultPresetId"],
                "stage2Tier": spec["stage2Tier"],
                "envVars": env_vars,
                "ports": sorted({int(wp["defaultSidecarPort"]) for wp in protocols}),
            }
        )
    return components


def build_portal_data(
    manifests: list[dict[str, Any]],
    wasm_meta: dict[str, Any] | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    tier_counts: dict[str, int] = {"tier-1": 0, "tier-2": 0}
    cloud_counts: dict[str, int] = {"aws": 0, "azure": 0, "multi-cloud": 0}
    status_counts: dict[str, int] = {
        "supported": 0,
        "discovery_only": 0,
        "ddl_guarded": 0,
        "dev_only": 0,
        "unsupported": 0,
    }
    plane_counts: dict[str, int] = {
        "data": 0,
        "control_read": 0,
        "control_write": 0,
    }

    slug_entries_by_slug: dict[str, dict[str, Any]] = {}
    bridges_out: list[dict[str, Any]] = []
    bridges_by_id: dict[str, dict[str, Any]] = {}
    total_ops = 0

    for m in manifests:
        bid = m["bridgeId"]
        tier = m["tier"]
        cloud = m["sourceCloud"]
        tier_counts[tier] = tier_counts.get(tier, 0) + 1
        cloud_counts[cloud] = cloud_counts.get(cloud, 0) + 1

        bridge_status_counts: dict[str, int] = {
            "supported": 0,
            "discovery_only": 0,
            "ddl_guarded": 0,
            "dev_only": 0,
            "unsupported": 0,
        }
        bridge_plane_counts: dict[str, int] = {
            "data": 0,
            "control_read": 0,
            "control_write": 0,
        }

        ops = m["operations"]
        enriched_ops: list[dict[str, Any]] = []
        total_ops += len(ops)
        for op in ops:
            st = op["status"]
            pl = op["plane"]
            status_counts[st] = status_counts.get(st, 0) + 1
            bridge_status_counts[st] = bridge_status_counts.get(st, 0) + 1
            plane_counts[pl] = plane_counts.get(pl, 0) + 1
            bridge_plane_counts[pl] = bridge_plane_counts.get(pl, 0) + 1
            op_copy = dict(op)
            preset = OP_WASM_PRESET_MAP.get((bid, op["operation"]))
            if preset:
                op_copy["wasmPresetId"] = preset
            enriched_ops.append(op_copy)

        bridge_slugs = [_slug_from_tf_module(mod) for mod in m["terraformModules"]]
        bridge_ports = _ports_for_manifest(m)

        for mod in m["terraformModules"]:
            slug = _slug_from_tf_module(mod)
            if len(m["terraformModules"]) == 1:
                slug_ports = bridge_ports
                slug_cloud = cloud
            else:
                meta = DUAL_SLUG_METADATA.get(slug, {})
                slug_ports = sorted(meta.get("ports", bridge_ports))
                slug_cloud = meta.get("sourceCloud", cloud)

            slug_entries_by_slug[slug] = {
                "slug": slug,
                "bridgeId": bid,
                "tier": tier,
                "sourceCloud": slug_cloud,
                "ports": slug_ports,
                "terraformModule": mod,
                "specPath": _resolve_spec_for_slug(m, slug),
            }

        bridge_entry: dict[str, Any] = {
            "bridgeId": bid,
            "displayName": m["displayName"],
            "manifestVersion": m["manifestVersion"],
            "lifecycleStatus": m.get("lifecycleStatus", "active"),
            "tier": tier,
            "sourceCloud": cloud,
            "sourceService": m["sourceService"],
            "canonicalSlugs": bridge_slugs,
            "ports": bridge_ports,
            "specPaths": m["specPaths"],
            "terraformModules": m["terraformModules"],
            "operationCount": len(enriched_ops),
            "statusCounts": bridge_status_counts,
            "planeCounts": bridge_plane_counts,
            "authModes": m["authModes"],
            "wireProtocols": m["wireProtocols"],
            "envOverrides": m["envOverrides"],
            "gcpTargets": m["gcpTargets"],
            "sdkIdentifiers": m["sdkIdentifiers"],
            "operations": enriched_ops,
            "knownLimitations": m["knownLimitations"],
            "scalingAlerts": m["scalingAlerts"],
        }
        if "category0Target" in m:
            bridge_entry["category0Target"] = m["category0Target"]
        bridges_out.append(bridge_entry)
        bridges_by_id[bid] = bridge_entry

    canonical_slugs = [slug_entries_by_slug[s] for s in CANONICAL_ALL_15_BRIDGES]
    cloud_components = _build_cloud_components(bridges_by_id)

    payload: dict[str, Any] = {
        "schemaVersion": "1.1.0",
        "summary": {
            "manifestCount": len(bridges_out),
            "canonicalSlugCount": len(canonical_slugs),
            "cloudComponentCount": len(cloud_components),
            "totalOperations": total_ops,
            "tierCounts": tier_counts,
            "cloudCounts": cloud_counts,
            "statusCounts": status_counts,
            "planeCounts": plane_counts,
        },
        "cloudComponents": cloud_components,
        "canonicalSlugs": canonical_slugs,
        "bridges": bridges_out,
    }
    if wasm_meta:
        payload["wasmKernel"] = wasm_meta
    if repo_root is not None:
        payload["docsPortal"] = build_docs_portal_data(
            repo_root, bridges_out, canonical_slugs, cloud_components
        )
    return payload


PORTAL_TEMPLATES_DIR = Path(__file__).resolve().parent / "portal_templates"
_DOCS_PORTAL_JS_MARKER = "  /* __DOCS_PORTAL_JS__ */\n"


def _read_portal_template(filename: str) -> str:
    return (PORTAL_TEMPLATES_DIR / filename).read_text(encoding="utf-8")


def render_index_html() -> str:
    return _read_portal_template("index.html")


def render_styles_css() -> str:
    return _read_portal_template("styles.css")


def render_app_js() -> str:
    template = _read_portal_template("app.js")
    if _DOCS_PORTAL_JS_MARKER not in template:
        raise ValueError(
            f"portal_templates/app.js missing required marker {_DOCS_PORTAL_JS_MARKER.strip()!r}"
        )
    return template.replace(_DOCS_PORTAL_JS_MARKER, render_docs_portal_js(), 1)


def validate_rendered_outputs(
    outputs: dict[str, str], manifests: list[dict[str, Any]]
) -> None:
    data_raw = outputs["data.json"]
    parsed = json.loads(data_raw)

    if ": NaN" in data_raw:
        raise ValueError("data.json contains forbidden ': NaN' literal")
    m_undef = UNDEFINED_JSON_PATTERN.search(data_raw)
    if m_undef:
        raise ValueError(f"data.json contains forbidden standalone 'undefined': {m_undef.group(0)!r}")

    portal_bridges = {b["bridgeId"]: b for b in parsed["bridges"]}
    manifest_ids = {m["bridgeId"] for m in manifests}
    if set(portal_bridges.keys()) != manifest_ids:
        raise ValueError(
            f"Portal bridgeIds {sorted(portal_bridges)} != manifests {sorted(manifest_ids)}"
        )
    for m in manifests:
        bid = m["bridgeId"]
        pb = portal_bridges[bid]
        if len(pb["operations"]) != len(m["operations"]) or pb["operationCount"] != len(m["operations"]):
            raise ValueError(f"Operation count mismatch for {bid}")

    index_html = outputs["index.html"]
    low_html = index_html.lower()
    for tag in ("<html", "<head", "<body"):
        if tag not in low_html:
            raise ValueError(f"index.html missing required tag {tag}")
    if TEMPLATE_PLACEHOLDER_PATTERN.search(index_html):
        raise ValueError("index.html contains unrendered {{...}} template placeholder")

    for fname, content in outputs.items():
        for label, pat in FORBIDDEN_PATTERNS:
            if pat.search(content):
                raise ValueError(f"Forbidden deprecated identifier {label!r} found in {fname}")
        m_stub = STUB_PATTERN.search(content)
        if m_stub:
            raise ValueError(f"Placeholder stub {m_stub.group(0)!r} found in {fname}")

    combined = "\n".join(outputs.values())
    for tok in REQUIRED_PORTAL_TOKENS:
        if tok not in combined:
            raise ValueError(f"Generated portal outputs missing required token {tok!r}")
    for slug in CANONICAL_ALL_15_BRIDGES:
        if slug not in combined:
            raise ValueError(f"Generated portal outputs missing canonical bridge slug {slug!r}")


def build_deterministic_wasm_gz(wasm_path: Path) -> tuple[bytes, dict[str, Any]]:
    raw = wasm_path.read_bytes()
    gz_buf = bytearray(gzip.compress(raw, compresslevel=9, mtime=0))
    # Pin RFC 1952 OS header byte (offset 9) to Unix (0x03) for cross-platform/Python determinism
    if len(gz_buf) >= 10:
        gz_buf[9] = 0x03
    gz = bytes(gz_buf)
    meta = {
        "asset": "bridge-kernel.wasm.gz",
        "sourcePath": "sdks/wasm/bridge-kernel.wasm",
        "rawBytes": len(raw),
        "gzipBytes": len(gz),
        "rawSha256": hashlib.sha256(raw).hexdigest(),
        "gzipSha256": hashlib.sha256(gz).hexdigest(),
    }
    return gz, meta


def generate_outputs(
    manifests_dir: Path,
    repo_root: Path,
    wasm_path: Path | None = None,
) -> tuple[dict[str, str], dict[str, bytes]]:
    manifests = load_and_validate_manifests(manifests_dir, repo_root)

    binary_outputs: dict[str, bytes] = {}
    wasm_meta: dict[str, Any] | None = None
    if wasm_path is not None:
        if not wasm_path.is_file():
            raise ValueError(f"Required Wasm kernel binary missing: {wasm_path}")
        gz_bytes, wasm_meta = build_deterministic_wasm_gz(wasm_path)
        binary_outputs["bridge-kernel.wasm.gz"] = gz_bytes

    portal_data = build_portal_data(manifests, wasm_meta=wasm_meta, repo_root=repo_root)
    text_outputs: dict[str, str] = {
        "data.json": json.dumps(portal_data, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        "index.html": render_index_html(),
        "styles.css": render_styles_css(),
        "app.js": render_app_js(),
        "wasm_translator.js": render_wasm_translator_js(),
    }
    validate_rendered_outputs(text_outputs, manifests)
    return text_outputs, binary_outputs


def write_or_check(
    out_dir: Path,
    text_outputs: dict[str, str],
    binary_outputs: dict[str, bytes],
    check_only: bool,
) -> int:
    expected_names = set(text_outputs.keys()) | set(binary_outputs.keys())
    if check_only:
        if not out_dir.is_dir():
            print(f"ERROR: portal output directory missing: {out_dir}", file=sys.stderr)
            return 1
        diffs: list[str] = []
        for fname, expected in text_outputs.items():
            fpath = out_dir / fname
            if not fpath.is_file():
                diffs.append(f"missing {fpath}")
                continue
            actual = fpath.read_text(encoding="utf-8")
            if actual != expected:
                diffs.append(f"out-of-sync {fpath}")
        for fname, expected_bytes in binary_outputs.items():
            fpath = out_dir / fname
            if not fpath.is_file():
                diffs.append(f"missing {fpath}")
                continue
            actual_bytes = fpath.read_bytes()
            if actual_bytes != expected_bytes:
                diffs.append(f"out-of-sync {fpath}")
        actual_names = {p.name for p in out_dir.iterdir()}
        unexpected = sorted(actual_names - expected_names)
        for u in unexpected:
            diffs.append(f"unexpected entry {out_dir / u}")
        if diffs:
            print("ERROR: docs/portal/ is out of sync with manifests/*.manifest.json:", file=sys.stderr)
            for d in diffs:
                print(f"  - {d}", file=sys.stderr)
            return 1
        print(
            f"OK: {out_dir} matches manifests/*.manifest.json and bridge-kernel.wasm byte-for-byte ({len(expected_names)} files)."
        )
        return 0

    out_dir.mkdir(parents=True, exist_ok=True)
    for fname, content in text_outputs.items():
        (out_dir / fname).write_text(content, encoding="utf-8")
    for fname, raw_bytes in binary_outputs.items():
        (out_dir / fname).write_bytes(raw_bytes)
    print(f"Generated {len(expected_names)} portal files in {out_dir}.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Deterministically generate docs/portal/ from manifests/*.manifest.json and sdks/wasm/bridge-kernel.wasm."
    )
    parser.add_argument(
        "--manifests-dir",
        default="manifests",
        help="Path to directory containing *.manifest.json files (default: manifests)",
    )
    parser.add_argument(
        "--out-dir",
        default="docs/portal",
        help="Output directory for generated portal assets (default: docs/portal)",
    )
    parser.add_argument(
        "--wasm-path",
        default="sdks/wasm/bridge-kernel.wasm",
        help="Path to compiled bridge-kernel.wasm (default: sdks/wasm/bridge-kernel.wasm)",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify generated output matches files on disk byte-for-byte without writing",
    )
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parent.parent
    manifests_dir = Path(args.manifests_dir)
    if not manifests_dir.is_absolute():
        manifests_dir = (Path.cwd() / manifests_dir).resolve()
    out_dir = Path(args.out_dir)
    if not out_dir.is_absolute():
        out_dir = (Path.cwd() / out_dir).resolve()
    wasm_path = Path(args.wasm_path)
    if not wasm_path.is_absolute():
        wasm_path = (repo_root / wasm_path).resolve()

    text_outputs, binary_outputs = generate_outputs(manifests_dir, repo_root, wasm_path=wasm_path)
    return write_or_check(out_dir, text_outputs, binary_outputs, args.check)


if __name__ == "__main__":
    raise SystemExit(main())

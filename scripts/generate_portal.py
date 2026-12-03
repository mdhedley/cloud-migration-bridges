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


def render_index_html() -> str:
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Cloud Migration Bridges — Documentation, Architecture, Terraform &amp; Wasm Portal</title>
  <link rel="stylesheet" href="./styles.css">
</head>
<body>
  <header class="docs-topnav" role="banner">
    <div class="container docs-topnav-inner">
      <div class="docs-brand">
        <button type="button" class="docs-brand-btn" data-nav-view="overview">
          <span class="docs-brand-mark" aria-hidden="true">CMB</span>
          <span class="docs-brand-name">cloud-migration-bridges</span>
        </button>
        <span class="docs-version-pill">v0.5.0</span>
      </div>
      <nav class="docs-nav-tabs" aria-label="Primary documentation sections">
        <button type="button" class="docs-nav-btn active" data-nav-view="overview" aria-current="page">Overview</button>
        <button type="button" class="docs-nav-btn" data-nav-view="quickstart">Quickstart</button>
        <button type="button" class="docs-nav-btn" data-nav-view="auth">Auth &amp; Security</button>
        <button type="button" class="docs-nav-btn" data-nav-view="components">Components</button>
        <button type="button" class="docs-nav-btn" data-nav-view="terraform">Terraform</button>
        <button type="button" class="docs-nav-btn docs-nav-btn-accent" data-nav-view="compatibility">API &amp; Wasm Lab</button>
        <button type="button" class="docs-nav-btn" data-nav-view="operations">Operations</button>
      </nav>
      <div class="docs-nav-right">
        <a class="docs-gh-link" href="https://github.com/mdhedley/cloud-migration-bridges" target="_blank" rel="noopener noreferrer">GitHub &rarr;</a>
      </div>
    </div>
  </header>

  <div class="container docs-layout">
    <aside class="docs-sidebar" aria-label="On this page">
      <div class="docs-sidebar-card">
        <p class="docs-sidebar-eyebrow">On this page</p>
        <h2 class="docs-sidebar-heading" id="docs-sidebar-title">Overview</h2>
        <ul id="docs-sidebar-nav" class="docs-sidebar-list"></ul>
      </div>
    </aside>

    <main class="docs-main portal-main">
      <div id="load-alert" class="alert-banner hidden" role="status"></div>

      <!-- Landing Page: Overview -->
      <div id="view-overview" class="portal-view active" aria-label="Product overview">
        <section class="docs-hero" id="ov-hero">
          <p class="docs-eyebrow">cloud-migration-bridges v0.5.0 &middot; AWS &amp; Azure &rarr; Google Cloud Migration Platform</p>
          <h1 class="docs-hero-title">Migrate AWS &amp; Azure Workloads to Google Cloud Without Rewriting on Day 1</h1>
          <p class="docs-hero-lead">Loading full documentation catalog, Terraform modules, 3 auth paths, and live Wasm compatibility data...</p>
        </section>
      </div>

      <!-- Section: Quickstart (GCP Setup + Official Hero Demos) -->
      <div id="view-quickstart" class="portal-view hidden" aria-label="Quickstart and hero demo guide"></div>

      <!-- Section: Auth & Security (3 Auth Paths Step-by-Step) -->
      <div id="view-auth" class="portal-view hidden" aria-label="Authentication and security guide"></div>

      <!-- Section: Components & Specs (15 Bridges, 4 Backends, 5-Lang SDKs, CLI) -->
      <div id="view-components" class="portal-view hidden" aria-label="Component specifications and capabilities"></div>

      <!-- Section: Terraform Modules & Optional Entry Points -->
      <div id="view-terraform" class="portal-view hidden" aria-label="Terraform modules and deployment topologies"></div>

      <!-- Section: Interactive API Support Matrix & Live Wasm Query Lab -->
      <div id="view-compatibility" class="portal-view hidden" aria-label="API compatibility matrix and Wasm query translator">
        <section class="panel compat-hero-panel">
          <div class="header-inner">
            <div class="brand-block">
              <p class="docs-eyebrow">API SUPPORT MATRIX &amp; LIVE WASM LAB &middot; MANIFEST-SYNCHRONIZED</p>
              <h1 class="docs-page-title">AWS &amp; Azure &rarr; Google Cloud API Comparator &amp; Wasm Query Translator</h1>
              <p class="muted-note">
                Select any AWS or Azure component to see its corresponding Google Cloud architecture, inspect every API function
                (<span class="badge badge-supported">supported</span> vs <span class="badge badge-unsupported">unsupported</span>) across
                <span class="badge badge-tier-1">tier-1</span> &amp; <span class="badge badge-tier-2">tier-2</span> manifests,
                and translate DynamoDB, Cosmos DB, SNS, &amp; Service Bus queries live in our Go 1.24 Wasm kernel with pushdown highlighting.
              </p>
            </div>
            <div class="header-badges" id="header-kpis" aria-label="Portal summary KPIs">
              <div class="kpi-card"><span class="kpi-value" id="kpi-components">19</span><span class="kpi-label">AWS/Azure Services</span></div>
              <div class="kpi-card"><span class="kpi-value" id="kpi-slugs">15</span><span class="kpi-label">Canonical Bridges</span></div>
              <div class="kpi-card"><span class="kpi-value" id="kpi-ops">169</span><span class="kpi-label">API Operations</span></div>
              <div class="kpi-card"><span class="kpi-value" id="kpi-manifests">11</span><span class="kpi-label">Manifests</span></div>
            </div>
          </div>
        </section>

    <!-- Step 1: Interactive AWS / Azure Component -> GCP Component Picker -->
    <section class="panel" aria-labelledby="component-picker-heading">
      <div class="panel-header">
        <div>
          <h2 id="component-picker-heading">1. Select an AWS or Azure Component &rarr; Corresponding GCP Component</h2>
          <p class="muted-note">Pick a source cloud service below to see its corresponding Google Cloud target, API translation coverage, and live Wasm query translator.</p>
        </div>
        <div class="cloud-tabs" role="tablist" aria-label="Filter components by source cloud">
          <button type="button" class="tab-btn active" data-cloud-tab="all" role="tab" aria-selected="true">All Clouds</button>
          <button type="button" class="tab-btn" data-cloud-tab="aws" role="tab" aria-selected="false">AWS &rarr; GCP</button>
          <button type="button" class="tab-btn" data-cloud-tab="azure" role="tab" aria-selected="false">Azure &rarr; GCP</button>
          <button type="button" class="tab-btn tab-btn-wasm" id="jump-wasm-btn">Live Wasm Query Translator</button>
        </div>
      </div>
      <div id="component-cards-grid" class="component-grid"></div>
    </section>

    <!-- Step 2: Interactive Selected Component Mapping + Function-to-Function Comparator -->
    <section class="panel" id="api-translator-section" aria-labelledby="api-translator-heading">
      <div class="panel-header">
        <div>
          <h2 id="api-translator-heading">2. Component &amp; API Function Mapping</h2>
          <p class="muted-note" id="component-mapping-subtitle">Select any API function on the left to inspect its corresponding Google Cloud implementation, pushdown behavior, or migration remediation.</p>
        </div>
        <div class="status-pills" id="component-status-pills" aria-label="Filter operations by compatibility status"></div>
      </div>
      <div id="component-hero-card" class="component-hero"></div>
      <div class="api-comparator-grid">
        <div class="api-list-pane">
          <div class="api-list-toolbar">
            <input id="op-search-input" type="search" placeholder="Filter API functions (e.g. Query, PutItem, CreateTable)..." autocomplete="off">
            <select id="op-status-select" aria-label="Operation status filter">
              <option value="all">All Statuses</option>
              <option value="supported">supported</option>
              <option value="discovery_only">discovery_only</option>
              <option value="ddl_guarded">ddl_guarded</option>
              <option value="dev_only">dev_only</option>
              <option value="unsupported">unsupported</option>
            </select>
          </div>
          <ul id="api-function-list" class="api-function-list" aria-label="Source API operations"></ul>
        </div>
        <div id="api-function-inspector" class="api-inspector-pane" aria-live="polite">
          <p class="muted-note">Click any AWS or Azure API function to see its corresponding Google Cloud API call and migration guidance.</p>
        </div>
      </div>
    </section>

    <!-- Step 3: Live In-Browser Wasm Query & Pushdown Translator -->
    <section class="panel wasm-panel" id="wasm-translator-section" aria-labelledby="wasm-heading">
      <div class="panel-header">
        <div>
          <h2 id="wasm-heading">3. Live Wasm Query, Pushdown &amp; Filter Translator (In-Browser Go 1.24 Kernel)</h2>
          <p class="muted-note">
            Paste any <strong>Cosmos DB SQL</strong>, <strong>DynamoDB PartiQL</strong>, <strong>DynamoDB Query/Scan JSON or expression</strong>, <strong>Azure Table OData</strong>, <strong>SNS FilterPolicy</strong>, or <strong>Service Bus SQL</strong> query below. Runs the real compiled <code>sdks/wasm/bridge-kernel.wasm</code> directly in your browser with zero server round-trips.
          </p>
        </div>
        <div class="wasm-status-pill" id="wasm-kernel-status">Wasm kernel: ready to load on demand</div>
      </div>

      <div class="wasm-dialect-bar" id="wasm-dialect-bar" role="tablist" aria-label="Query dialect selector"></div>

      <div class="wasm-workspace-grid">
        <div class="wasm-input-pane">
          <div class="wasm-input-header">
            <div class="wasm-input-title-wrap">
              <strong id="wasm-input-title">Paste Your Query or Filter</strong>
              <span class="detected-pill" id="wasm-detected-badge">Detected: Cosmos SQL</span>
            </div>
            <div class="wasm-input-actions">
              <button type="button" id="wasm-clear-btn" class="btn-secondary btn-sm">Clear</button>
              <button type="button" id="wasm-run-btn" class="btn-primary">Translate in Wasm</button>
            </div>
          </div>

          <textarea
            id="wasm-query-input"
            class="wasm-primary-textarea"
            rows="7"
            spellcheck="false"
            aria-label="Paste source query or filter"
            placeholder="Paste any Cosmos DB SQL, DynamoDB PartiQL, DynamoDB Query/Scan JSON, DynamoDB expression, OData $filter, SNS FilterPolicy, or Service Bus SQL filter..."
          ></textarea>
          <div class="wasm-paste-hint">
            <span>Tip: press <kbd>Ctrl</kbd>/<kbd>Cmd</kbd> + <kbd>Enter</kbd> to translate. Unbound <code>@param</code> / <code>:val</code> / <code>#attr</code> tokens and basic table schemas are auto-inferred unless customized below.</span>
          </div>

          <div class="wasm-examples-box">
            <div class="wasm-examples-header">
              <span class="wasm-examples-label">Try an example:</span>
              <select id="wasm-preset-select" class="wasm-preset-select-compact" aria-label="All curated query examples"></select>
            </div>
            <div class="wasm-preset-chips" id="wasm-preset-chips"></div>
            <p class="muted-note wasm-preset-note" id="wasm-preset-description"></p>
          </div>

          <details id="wasm-advanced-details" class="wasm-advanced-drawer">
            <summary class="wasm-advanced-summary">
              <span>Advanced Options (Parameters, Schema / GSI / Partition Key, Sample Data)</span>
              <span id="wasm-advanced-badge" class="muted-note">Optional</span>
            </summary>
            <div id="wasm-form-fields" class="wasm-form-fields"></div>
          </details>
        </div>

        <div class="wasm-output-pane" aria-live="polite">
          <div id="wasm-pushdown-banner" class="pushdown-banner">Paste a query or pick an example, then click "Translate in Wasm".</div>
          <div id="wasm-assumptions-bar" class="assumptions-bar hidden"></div>
          <div id="wasm-pushdown-split" class="pushdown-split-grid"></div>
          <div class="gcp-preview-box">
            <div class="preview-tabs" role="tablist" aria-label="Target GCP backend translation preview">
              <button type="button" class="preview-tab active" data-preview-tab="firestore">Firestore Enterprise</button>
              <button type="button" class="preview-tab" data-preview-tab="spanner">Cloud Spanner SQL</button>
              <button type="button" class="preview-tab" data-preview-tab="bigtable">Cloud Bigtable</button>
              <button type="button" class="preview-tab" data-preview-tab="raw">Raw Wasm Plan JSON</button>
            </div>
            <pre id="wasm-gcp-code" class="code-preview">Waiting for Wasm kernel execution...</pre>
          </div>
          <div class="wasm-eval-box">
            <div class="wasm-eval-header">
              <strong>Live Wasm Evaluation (Optional Sample Data)</strong>
              <span id="wasm-eval-meta" class="muted-note"></span>
            </div>
            <pre id="wasm-eval-output" class="code-preview code-preview-sm">Run a query to inspect matched/projected items.</pre>
          </div>
          <div class="wasm-report-bar" id="wasm-report-bar">
            <div class="wasm-report-text">
              <strong id="wasm-report-heading">Found a query that failed or translated unexpectedly?</strong>
              <span class="muted-note">Opens a pre-filled GitHub Bug Report (reminder: never include credentials or PII).</span>
            </div>
            <div class="wasm-report-actions">
              <button type="button" id="wasm-copy-repro-btn" class="btn-secondary btn-sm">Copy Repro JSON</button>
              <a
                id="wasm-report-issue-link"
                class="btn-report"
                href="https://github.com/mdhedley/cloud-migration-bridges/issues/new?template=bug_report.yml"
                target="_blank"
                rel="noopener noreferrer"
              >Report Query on GitHub &rarr;</a>
            </div>
          </div>
        </div>
      </div>
    </section>

    <!-- Full Manifest Filter, 15-Slug Index & Reference Explorer -->
    <section class="panel" aria-labelledby="filters-heading">
      <div class="panel-header">
        <h2 id="filters-heading">Full Matrix Search &amp; Filters</h2>
        <button id="reset-filters" type="button" class="btn-secondary">Reset Filters</button>
      </div>
      <div class="filters-grid">
        <label class="filter-field filter-search">
          <span>Search bridge, slug, operation, env var, or GCP target</span>
          <input id="search-input" type="search" placeholder="e.g. PutItem, FEDERATED_PRINCIPAL, Spanner, 8081, dynamodb" autocomplete="off">
        </label>
        <label class="filter-field">
          <span>Tier</span>
          <select id="filter-tier">
            <option value="all">All Tiers (tier-1 + tier-2)</option>
            <option value="tier-1">tier-1</option>
            <option value="tier-2">tier-2</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Source Cloud</span>
          <select id="filter-cloud">
            <option value="all">All Clouds</option>
            <option value="aws">aws</option>
            <option value="azure">azure</option>
            <option value="multi-cloud">multi-cloud</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Compatibility Status</span>
          <select id="filter-status">
            <option value="all">All Statuses</option>
            <option value="supported">supported</option>
            <option value="discovery_only">discovery_only</option>
            <option value="ddl_guarded">ddl_guarded</option>
            <option value="dev_only">dev_only</option>
            <option value="unsupported">unsupported</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Operation Plane</span>
          <select id="filter-plane">
            <option value="all">All Planes</option>
            <option value="data">data</option>
            <option value="control_read">control_read</option>
            <option value="control_write">control_write</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Auth Mode</span>
          <select id="filter-auth">
            <option value="all">All Auth Modes</option>
            <option value="FEDERATED_PRINCIPAL">FEDERATED_PRINCIPAL</option>
            <option value="VERIFIED_HMAC_MAPPING">VERIFIED_HMAC_MAPPING</option>
            <option value="WORKLOAD_PASSTHROUGH">WORKLOAD_PASSTHROUGH</option>
          </select>
        </label>
      </div>
      <div class="status-legend" aria-label="Compatibility status summary">
        <span class="badge badge-supported">supported</span>
        <span class="badge badge-discovery_only">discovery_only</span>
        <span class="badge badge-ddl_guarded">ddl_guarded</span>
        <span class="badge badge-dev_only">dev_only</span>
        <span class="badge badge-unsupported">unsupported</span>
        <span id="filter-result-summary" class="result-summary">Loading manifest matrix...</span>
      </div>
    </section>

    <section class="panel" aria-labelledby="slug-index-heading">
      <div class="panel-header">
        <h2 id="slug-index-heading">Canonical 15-Bridge Service &amp; Port Index</h2>
        <span class="muted-note">Click any bridge slug to inspect its full manifest, wire protocols, 5-language SDKs, and limitations</span>
      </div>
      <div id="canonical-slugs-grid" class="slugs-grid"></div>
    </section>

    <section class="portal-workspace" aria-label="Manifest Explorer">
      <aside class="manifest-sidebar panel">
        <h2>Manifests (11)</h2>
        <ul id="manifest-list" class="manifest-list"></ul>
      </aside>

      <section id="bridge-detail" class="bridge-detail panel" aria-live="polite">
        <p class="muted-note">Select a bridge manifest from the list or canonical slug grid to view full compatibility details.</p>
      </section>
    </section>
      </div><!-- /#view-compatibility -->

      <!-- Section: Operations, Diagnostics & Playbooks -->
      <div id="view-operations" class="portal-view hidden" aria-label="Operations and troubleshooting guide"></div>
    </main>
  </div><!-- /.docs-layout -->

  <footer class="portal-footer">
    <div class="container footer-inner">
      <span>Generated deterministically from <code>manifests/*.manifest.json</code>, <code>terraform/modules/*</code> &amp; <code>sdks/wasm/bridge-kernel.wasm</code> by <code>scripts/generate_portal.py</code>.</span>
      <span>Default security posture: <code>AUTH_MODE=FEDERATED_PRINCIPAL</code> &middot; <code>SCHEMA_MODE=BILINGUAL_NATIVE</code> &middot; <code>AUTO_PROVISION_DEV=false</code></span>
    </div>
  </footer>

  <script defer src="./wasm_translator.js"></script>
  <script defer src="./app.js"></script>
</body>
</html>
"""


def render_styles_css() -> str:
    return """/* Deterministic Stylesheet for Cloud Migration Bridges Interactive Portal */
:root {
  --bg: #f8fafc;
  --surface: #ffffff;
  --surface-alt: #f1f5f9;
  --border: #cbd5e1;
  --text: #0f172a;
  --text-muted: #475569;
  --accent: #1d4ed8;
  --accent-soft: #dbeafe;
  --aws-bg: #fff7ed;
  --aws-fg: #9a3412;
  --aws-border: #fdba74;
  --azure-bg: #eff6ff;
  --azure-fg: #1e40af;
  --azure-border: #93c5fd;
  --gcp-bg: #ecfdf5;
  --gcp-fg: #065f46;
  --gcp-border: #6ee7b7;
  --supported-bg: #dcfce7;
  --supported-fg: #166534;
  --discovery-bg: #dbeafe;
  --discovery-fg: #1e40af;
  --dev-bg: #fef3c7;
  --dev-fg: #92400e;
  --unsupported-bg: #fee2e2;
  --unsupported-fg: #991b1b;
  --tier1-bg: #e0e7ff;
  --tier1-fg: #3730a3;
  --tier2-bg: #f3e8ff;
  --tier2-fg: #6b21a8;
  --radius: 10px;
  --shadow: 0 1px 3px rgba(15, 23, 42, 0.08);
  --font-sans: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  --font-mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
}

* { box-sizing: border-box; }

body {
  margin: 0;
  font-family: var(--font-sans);
  background: var(--bg);
  color: var(--text);
  line-height: 1.5;
}

code, pre {
  font-family: var(--font-mono);
  font-size: 0.85em;
}

code {
  background: var(--surface-alt);
  padding: 0.1rem 0.35rem;
  border-radius: 4px;
}

.container {
  max-width: 1420px;
  margin: 0 auto;
  padding: 0 1.25rem;
}

.portal-header {
  background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 100%);
  color: #f8fafc;
  padding: 1.75rem 0;
  border-bottom: 3px solid #3b82f6;
}

.portal-header code {
  background: rgba(255, 255, 255, 0.14);
  color: #f8fafc;
}

.header-inner {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 1.25rem;
}

.eyebrow {
  margin: 0 0 0.25rem;
  text-transform: uppercase;
  letter-spacing: 0.08em;
  font-size: 0.75rem;
  color: #93c5fd;
  font-weight: 700;
}

.portal-header h1 {
  margin: 0 0 0.45rem;
  font-size: 1.8rem;
}

.subtitle {
  margin: 0;
  max-width: 790px;
  color: #e2e8f0;
  font-size: 0.94rem;
}

.header-badges {
  display: flex;
  gap: 0.65rem;
  flex-wrap: wrap;
}

.kpi-card {
  background: rgba(255, 255, 255, 0.1);
  border: 1px solid rgba(255, 255, 255, 0.2);
  border-radius: var(--radius);
  padding: 0.6rem 0.9rem;
  min-width: 108px;
  text-align: center;
}

.kpi-value {
  display: block;
  font-size: 1.4rem;
  font-weight: 700;
}

.kpi-label {
  display: block;
  font-size: 0.72rem;
  color: #cbd5e1;
}

.portal-main {
  padding: 1.25rem 1.25rem 2.5rem;
  display: flex;
  flex-direction: column;
  gap: 1.15rem;
}

.panel {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 1.05rem 1.2rem;
  box-shadow: var(--shadow);
}

.panel-header {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 0.75rem;
  margin-bottom: 0.85rem;
}

.panel-header h2, .manifest-sidebar h2 {
  margin: 0;
  font-size: 1.12rem;
}

.muted-note {
  color: var(--text-muted);
  font-size: 0.86rem;
  margin: 0.15rem 0 0;
}

.alert-banner {
  background: #fffbeb;
  border: 1px solid #f59e0b;
  color: #78350f;
  padding: 0.9rem 1rem;
  border-radius: var(--radius);
  font-size: 0.92rem;
}

.hidden { display: none; }

/* ---- Buttons & Tabs ---- */
.btn-primary {
  border: 1px solid #1d4ed8;
  background: #1d4ed8;
  color: #ffffff;
  padding: 0.48rem 0.95rem;
  border-radius: 7px;
  font-size: 0.85rem;
  font-weight: 700;
  cursor: pointer;
}
.btn-primary:hover { background: #1e40af; }

.btn-secondary {
  border: 1px solid var(--border);
  background: var(--surface-alt);
  color: var(--text);
  padding: 0.42rem 0.75rem;
  border-radius: 6px;
  font-size: 0.84rem;
  font-weight: 600;
  cursor: pointer;
}
.btn-secondary:hover { background: #e2e8f0; }

.cloud-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
}

.tab-btn {
  border: 1px solid var(--border);
  background: var(--surface-alt);
  color: var(--text);
  padding: 0.42rem 0.8rem;
  border-radius: 999px;
  font-size: 0.82rem;
  font-weight: 700;
  cursor: pointer;
}
.tab-btn.active {
  background: var(--accent);
  border-color: var(--accent);
  color: #ffffff;
}
.tab-btn-wasm {
  background: #f0fdf4;
  border-color: #16a34a;
  color: #166534;
}
.tab-btn-wasm:hover {
  background: #dcfce7;
}

/* ---- Badges ---- */
.badge {
  display: inline-block;
  padding: 0.14rem 0.5rem;
  border-radius: 999px;
  font-size: 0.73rem;
  font-weight: 700;
  font-family: var(--font-mono);
}

.badge-supported { background: var(--supported-bg); color: var(--supported-fg); }
.badge-discovery_only { background: var(--discovery-bg); color: var(--discovery-fg); }
.badge-ddl_guarded,
.badge-dev_only { background: var(--dev-bg); color: var(--dev-fg); }
.badge-unsupported { background: var(--unsupported-bg); color: var(--unsupported-fg); }
.badge-tier-1 { background: var(--tier1-bg); color: var(--tier1-fg); }
.badge-tier-2 { background: var(--tier2-bg); color: var(--tier2-fg); }
.badge-aws { background: var(--aws-bg); color: var(--aws-fg); border: 1px solid var(--aws-border); }
.badge-azure { background: var(--azure-bg); color: var(--azure-fg); border: 1px solid var(--azure-border); }
.badge-gcp { background: var(--gcp-bg); color: var(--gcp-fg); border: 1px solid var(--gcp-border); }
.badge-wasm { background: #ecfeff; color: #155e75; border: 1px solid #67e8f9; }
.badge-neutral { background: var(--surface-alt); color: var(--text); border: 1px solid var(--border); }

/* ---- Step 1: Component Mapping Grid ---- */
.component-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(280px, 1fr));
  gap: 0.7rem;
}

.component-card {
  text-align: left;
  border: 1px solid var(--border);
  background: var(--surface);
  border-radius: 9px;
  padding: 0.75rem 0.85rem;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 0.4rem;
  transition: border-color 0.15s ease, box-shadow 0.15s ease, background 0.15s ease;
}

.component-card:hover {
  border-color: var(--accent);
  background: #f8fbff;
}

.component-card.active {
  border-color: var(--accent);
  box-shadow: 0 0 0 2px rgba(29, 78, 216, 0.22);
  background: #eff6ff;
}

.component-card-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 0.35rem;
  flex-wrap: wrap;
}

.component-source-name {
  font-weight: 700;
  font-size: 0.92rem;
  color: var(--text);
}

.component-gcp-target {
  font-size: 0.8rem;
  color: var(--gcp-fg);
  background: var(--gcp-bg);
  border: 1px solid var(--gcp-border);
  border-radius: 6px;
  padding: 0.28rem 0.45rem;
  font-weight: 600;
}

.support-bar {
  display: flex;
  height: 7px;
  border-radius: 999px;
  overflow: hidden;
  background: #e2e8f0;
  width: 100%;
}
.support-bar-seg-supported { background: #16a34a; }
.support-bar-seg-discovery { background: #2563eb; }
.support-bar-seg-guarded { background: #d97706; }
.support-bar-seg-unsupported { background: #dc2626; }

.component-card-foot {
  display: flex;
  justify-content: space-between;
  align-items: center;
  font-size: 0.74rem;
  color: var(--text-muted);
}

/* ---- Step 2: Component Hero & API Comparator ---- */
.component-hero {
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto minmax(0, 1fr);
  gap: 0.9rem;
  align-items: stretch;
  margin-bottom: 1rem;
  padding: 0.9rem;
  background: var(--surface-alt);
  border: 1px solid var(--border);
  border-radius: 9px;
}

.hero-side {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.75rem 0.9rem;
  display: flex;
  flex-direction: column;
  gap: 0.35rem;
}

.hero-side-gcp {
  border-color: var(--gcp-border);
  background: #f6fef9;
}

.hero-arrow {
  display: flex;
  flex-direction: column;
  justify-content: center;
  align-items: center;
  gap: 0.3rem;
  padding: 0 0.25rem;
  font-weight: 800;
  color: var(--accent);
  font-size: 1.25rem;
}

.hero-side h3 {
  margin: 0.1rem 0 0;
  font-size: 1.02rem;
}

.hero-meta-line {
  font-size: 0.82rem;
  color: var(--text-muted);
}

.status-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 0.4rem;
}

.status-pill-btn {
  border: 1px solid var(--border);
  background: var(--surface);
  border-radius: 999px;
  padding: 0.25rem 0.65rem;
  font-size: 0.76rem;
  font-weight: 700;
  cursor: pointer;
  color: var(--text);
}
.status-pill-btn.active {
  border-color: var(--accent);
  box-shadow: 0 0 0 2px rgba(29, 78, 216, 0.18);
}

.api-comparator-grid {
  display: grid;
  grid-template-columns: 380px minmax(0, 1fr);
  gap: 1rem;
  align-items: start;
}

.api-list-pane {
  border: 1px solid var(--border);
  border-radius: 8px;
  background: var(--surface-alt);
  padding: 0.6rem;
}

.api-list-toolbar {
  display: flex;
  gap: 0.45rem;
  margin-bottom: 0.55rem;
}

.api-list-toolbar input,
.api-list-toolbar select {
  padding: 0.42rem 0.55rem;
  border: 1px solid var(--border);
  border-radius: 6px;
  font-size: 0.82rem;
  background: var(--surface);
}
.api-list-toolbar input { flex: 1; min-width: 0; }

.api-function-list {
  list-style: none;
  margin: 0;
  padding: 0;
  max-height: 440px;
  overflow-y: auto;
  display: flex;
  flex-direction: column;
  gap: 0.35rem;
}

.api-fn-btn {
  width: 100%;
  text-align: left;
  border: 1px solid var(--border);
  border-left-width: 4px;
  background: var(--surface);
  border-radius: 7px;
  padding: 0.5rem 0.65rem;
  cursor: pointer;
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 0.5rem;
}
.api-fn-btn.status-supported { border-left-color: #16a34a; }
.api-fn-btn.status-discovery_only { border-left-color: #2563eb; }
.api-fn-btn.status-ddl_guarded,
.api-fn-btn.status-dev_only { border-left-color: #d97706; }
.api-fn-btn.status-unsupported { border-left-color: #dc2626; background: #fff5f5; }
.api-fn-btn.active {
  border-color: var(--accent);
  box-shadow: 0 0 0 2px rgba(29, 78, 216, 0.2);
  background: #eff6ff;
}

.api-fn-name {
  font-family: var(--font-mono);
  font-size: 0.84rem;
  font-weight: 700;
  color: var(--text);
}

.api-fn-sub {
  font-size: 0.72rem;
  color: var(--text-muted);
}

.api-inspector-pane {
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.95rem 1.05rem;
  background: var(--surface);
  min-height: 300px;
}

.fn-compare-cards {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
  gap: 0.85rem;
  margin: 0.8rem 0;
}

.fn-box {
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.75rem 0.85rem;
  background: var(--surface-alt);
}

.fn-box-gcp {
  border-color: var(--gcp-border);
  background: var(--gcp-bg);
}

.fn-box-unsupported {
  border-color: #fca5a5;
  background: #fef2f2;
}

.fn-box-label {
  font-size: 0.72rem;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  font-weight: 700;
  color: var(--text-muted);
  margin-bottom: 0.25rem;
}

.fn-box-value {
  font-family: var(--font-mono);
  font-size: 0.92rem;
  font-weight: 700;
  color: var(--text);
  word-break: break-word;
}

.remediation-box {
  border-left: 4px solid #dc2626;
  background: #fef2f2;
  color: #7f1d1d;
  padding: 0.7rem 0.85rem;
  border-radius: 0 7px 7px 0;
  margin-top: 0.75rem;
  font-size: 0.86rem;
}

.remediation-box.warn {
  border-left-color: #d97706;
  background: #fffbeb;
  color: #78350f;
}

.wasm-launch-callout {
  margin-top: 0.85rem;
  padding: 0.7rem 0.85rem;
  border: 1px solid #67e8f9;
  background: #ecfeff;
  border-radius: 8px;
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 0.6rem;
}

/* ---- Step 3: Live Wasm Query Translator ---- */
.wasm-panel {
  border-top: 4px solid #0284c7;
}

.wasm-status-pill {
  font-family: var(--font-mono);
  font-size: 0.76rem;
  padding: 0.3rem 0.65rem;
  border-radius: 999px;
  background: var(--surface-alt);
  border: 1px solid var(--border);
  color: var(--text-muted);
  font-weight: 700;
}
.wasm-status-pill.ready {
  background: var(--supported-bg);
  border-color: #86efac;
  color: var(--supported-fg);
}
.wasm-status-pill.error {
  background: var(--unsupported-bg);
  border-color: #fca5a5;
  color: var(--unsupported-fg);
}

.wasm-dialect-bar {
  display: flex;
  flex-wrap: wrap;
  gap: 0.4rem;
  margin-bottom: 0.7rem;
}

.dialect-pill {
  border: 1px solid var(--border);
  background: var(--surface-alt);
  color: var(--text);
  border-radius: 999px;
  padding: 0.3rem 0.75rem;
  font-size: 0.8rem;
  font-weight: 700;
  cursor: pointer;
}
.dialect-pill:hover {
  border-color: var(--accent);
}
.dialect-pill.active {
  background: #0f172a;
  border-color: #0f172a;
  color: #ffffff;
}

.wasm-input-title-wrap {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.45rem;
}

.wasm-input-actions {
  display: flex;
  align-items: center;
  gap: 0.4rem;
}

.btn-sm {
  padding: 0.35rem 0.7rem;
  font-size: 0.8rem;
}

.detected-pill {
  font-size: 0.74rem;
  font-weight: 700;
  padding: 0.18rem 0.55rem;
  border-radius: 999px;
  background: #e0f2fe;
  color: #075985;
  border: 1px solid #bae6fd;
}

.wasm-primary-textarea {
  width: 100%;
  min-height: 155px;
  padding: 0.75rem 0.85rem;
  border: 1.5px solid #94a3b8;
  border-radius: 8px;
  background: var(--surface);
  color: var(--text);
  font-family: var(--font-mono);
  font-size: 0.84rem;
  line-height: 1.5;
  resize: vertical;
  box-sizing: border-box;
}
.wasm-primary-textarea:focus {
  outline: none;
  border-color: var(--accent);
  box-shadow: 0 0 0 3px rgba(37, 99, 235, 0.14);
}

.wasm-paste-hint {
  margin-top: 0.35rem;
  font-size: 0.76rem;
  color: var(--text-muted);
}
.wasm-paste-hint kbd {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 4px;
  padding: 0.05rem 0.3rem;
  font-family: var(--font-mono);
  font-size: 0.72rem;
}

.wasm-examples-box {
  margin-top: 0.8rem;
  padding-top: 0.7rem;
  border-top: 1px solid var(--border);
}

.wasm-examples-header {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  margin-bottom: 0.45rem;
}

.wasm-examples-label {
  font-size: 0.78rem;
  font-weight: 700;
  color: var(--text-muted);
  text-transform: uppercase;
  letter-spacing: 0.04em;
}

.wasm-preset-select-compact {
  padding: 0.3rem 0.55rem;
  border: 1px solid var(--border);
  border-radius: 6px;
  font-size: 0.78rem;
  background: var(--surface);
  color: var(--text);
  max-width: 100%;
}

.wasm-preset-note {
  margin: 0.45rem 0 0;
  font-size: 0.78rem;
}

.wasm-preset-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
}

.preset-chip {
  border: 1px solid var(--border);
  background: var(--surface);
  border-radius: 999px;
  padding: 0.24rem 0.6rem;
  font-size: 0.74rem;
  font-weight: 600;
  cursor: pointer;
  color: var(--text);
}
.preset-chip:hover {
  border-color: #0284c7;
}
.preset-chip.active {
  background: #0284c7;
  border-color: #0284c7;
  color: #ffffff;
}

.wasm-advanced-drawer {
  margin-top: 0.8rem;
  border: 1px solid var(--border);
  border-radius: 8px;
  background: var(--surface);
  padding: 0.55rem 0.75rem;
}

.wasm-advanced-summary {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 0.5rem;
  cursor: pointer;
  font-size: 0.8rem;
  font-weight: 700;
  color: var(--text);
  list-style: none;
}
.wasm-advanced-summary::-webkit-details-marker {
  display: none;
}
.wasm-advanced-summary::before {
  content: "+ ";
  font-family: var(--font-mono);
  color: var(--accent);
}
.wasm-advanced-drawer[open] .wasm-advanced-summary::before {
  content: "- ";
}
.wasm-advanced-drawer[open] .wasm-form-fields {
  margin-top: 0.65rem;
  padding-top: 0.6rem;
  border-top: 1px solid var(--border);
}

.assumptions-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.45rem;
  padding: 0.5rem 0.7rem;
  margin-bottom: 0.7rem;
  border-radius: 7px;
  border: 1px solid #cbd5e1;
  background: #f8fafc;
  font-size: 0.78rem;
  color: #334155;
}
.assumptions-bar.hidden {
  display: none;
}
.assumptions-list {
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
}
.assumption-chip {
  background: #e2e8f0;
  color: #1e293b;
  padding: 0.14rem 0.45rem;
  border-radius: 5px;
  font-family: var(--font-mono);
  font-size: 0.72rem;
}

.wasm-report-bar {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 0.6rem;
  padding: 0.65rem 0.8rem;
  border: 1px solid var(--border);
  border-radius: 8px;
  background: var(--surface);
  font-size: 0.8rem;
}
.wasm-report-bar.is-error {
  border-color: #fca5a5;
  background: #fef2f2;
}
.wasm-report-text {
  display: flex;
  flex-direction: column;
  gap: 0.15rem;
}
.wasm-report-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.45rem;
}
.btn-report {
  display: inline-flex;
  align-items: center;
  padding: 0.42rem 0.8rem;
  border-radius: 6px;
  background: #0f172a;
  color: #ffffff;
  font-size: 0.8rem;
  font-weight: 700;
  text-decoration: none;
}
.btn-report:hover {
  background: #1e293b;
}
.wasm-report-bar.is-error .btn-report {
  background: #b91c1c;
}
.wasm-report-bar.is-error .btn-report:hover {
  background: #991b1b;
}

.wasm-workspace-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr) minmax(0, 1.15fr);
  gap: 1rem;
  margin-top: 0.75rem;
  align-items: start;
}

.wasm-input-pane,
.wasm-output-pane {
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.85rem;
  background: var(--surface-alt);
}

.wasm-input-header,
.wasm-eval-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 0.5rem;
  margin-bottom: 0.65rem;
}

.wasm-form-fields {
  display: flex;
  flex-direction: column;
  gap: 0.6rem;
}

.wasm-field {
  display: flex;
  flex-direction: column;
  gap: 0.22rem;
  font-size: 0.78rem;
  font-weight: 700;
  color: var(--text-muted);
}

.wasm-field input,
.wasm-field textarea,
.wasm-field select {
  font-family: var(--font-mono);
  font-size: 0.8rem;
  padding: 0.45rem 0.55rem;
  border: 1px solid var(--border);
  border-radius: 6px;
  background: var(--surface);
  color: var(--text);
}

.wasm-field textarea {
  resize: vertical;
  min-height: 62px;
}

.wasm-field-row {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 0.55rem;
}

.pushdown-banner {
  border-radius: 8px;
  padding: 0.7rem 0.85rem;
  margin-bottom: 0.75rem;
  font-size: 0.86rem;
  border: 1px solid var(--border);
  background: var(--surface);
}
.pushdown-banner.level-full_pushdown {
  background: #dcfce7;
  border-color: #22c55e;
  color: #14532d;
}
.pushdown-banner.level-hybrid_pushdown {
  background: #dbeafe;
  border-color: #3b82f6;
  color: #1e3a8a;
}
.pushdown-banner.level-residual_scan {
  background: #fef3c7;
  border-color: #f59e0b;
  color: #78350f;
}
.pushdown-banner.level-unsupported {
  background: #fee2e2;
  border-color: #ef4444;
  color: #7f1d1d;
}

.pushdown-split-grid {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 0.65rem;
  margin-bottom: 0.75rem;
}

.split-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 7px;
  padding: 0.65rem 0.75rem;
  font-size: 0.8rem;
}
.split-card-pushed {
  border-left: 4px solid #16a34a;
}
.split-card-residual {
  border-left: 4px solid #d97706;
}
.split-card-title {
  font-weight: 700;
  margin-bottom: 0.35rem;
  font-size: 0.82rem;
}
.split-kv {
  margin: 0.2rem 0;
  word-break: break-word;
}

.gcp-preview-box,
.wasm-eval-box {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.65rem 0.75rem;
  margin-bottom: 0.7rem;
}

.preview-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
  margin-bottom: 0.55rem;
}

.preview-tab {
  border: 1px solid var(--border);
  background: var(--surface-alt);
  color: var(--text);
  padding: 0.28rem 0.6rem;
  border-radius: 6px;
  font-size: 0.76rem;
  font-weight: 700;
  cursor: pointer;
}
.preview-tab.active {
  background: #0f172a;
  border-color: #0f172a;
  color: #f8fafc;
}

.code-preview {
  margin: 0;
  padding: 0.7rem 0.8rem;
  background: #0f172a;
  color: #e2e8f0;
  border-radius: 6px;
  overflow-x: auto;
  white-space: pre-wrap;
  word-break: break-word;
  font-size: 0.78rem;
  line-height: 1.45;
  max-height: 290px;
}

.code-preview-sm {
  max-height: 210px;
}

/* ---- Existing Filters, Slug Grid & Manifest Reference ---- */
.filters-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 0.75rem;
}

.filter-search { grid-column: span 2; }

.filter-field {
  display: flex;
  flex-direction: column;
  gap: 0.25rem;
  font-size: 0.8rem;
  font-weight: 600;
  color: var(--text-muted);
}

.filter-field input,
.filter-field select {
  padding: 0.5rem 0.65rem;
  border: 1px solid var(--border);
  border-radius: 6px;
  font-size: 0.9rem;
  background: var(--surface);
  color: var(--text);
}

.status-legend {
  margin-top: 0.85rem;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.5rem;
}

.result-summary {
  margin-left: auto;
  font-size: 0.85rem;
  color: var(--text-muted);
  font-weight: 600;
}

.slugs-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(225px, 1fr));
  gap: 0.65rem;
}

.slug-chip {
  text-align: left;
  border: 1px solid var(--border);
  background: var(--surface-alt);
  border-radius: 8px;
  padding: 0.6rem 0.75rem;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 0.28rem;
}
.slug-chip:hover,
.slug-chip.active {
  border-color: var(--accent);
  background: var(--accent-soft);
}
.slug-chip-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 0.4rem;
}
.slug-title {
  font-family: var(--font-mono);
  font-size: 0.82rem;
  font-weight: 700;
  color: var(--text);
}
.slug-meta {
  font-size: 0.76rem;
  color: var(--text-muted);
}

.portal-workspace {
  display: grid;
  grid-template-columns: 320px minmax(0, 1fr);
  gap: 1.15rem;
  align-items: start;
}

.manifest-list {
  list-style: none;
  margin: 0.75rem 0 0;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: 0.5rem;
}

.manifest-item-btn {
  width: 100%;
  text-align: left;
  border: 1px solid var(--border);
  background: var(--surface);
  border-radius: 8px;
  padding: 0.65rem 0.75rem;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 0.3rem;
}
.manifest-item-btn:hover,
.manifest-item-btn.active {
  border-color: var(--accent);
  background: #eff6ff;
}
.manifest-item-title { font-weight: 700; font-size: 0.9rem; color: var(--text); }
.manifest-item-sub {
  font-size: 0.78rem;
  color: var(--text-muted);
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
  align-items: center;
}

.detail-section {
  margin-top: 1.25rem;
  padding-top: 1rem;
  border-top: 1px solid var(--border);
}
.detail-section h3 { margin: 0 0 0.65rem; font-size: 1rem; }

.meta-cards {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 0.75rem;
  margin-top: 0.75rem;
}
.meta-card {
  background: var(--surface-alt);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.7rem 0.85rem;
  font-size: 0.84rem;
}
.meta-card strong { display: block; margin-bottom: 0.25rem; }

.table-wrap { overflow-x: auto; }
table { width: 100%; border-collapse: collapse; font-size: 0.84rem; }
th, td {
  border-bottom: 1px solid var(--border);
  padding: 0.5rem 0.55rem;
  text-align: left;
  vertical-align: top;
}
th { background: var(--surface-alt); font-weight: 700; color: var(--text); }

.alert-item {
  border-left: 4px solid var(--accent);
  background: var(--surface-alt);
  padding: 0.65rem 0.85rem;
  border-radius: 0 6px 6px 0;
  margin-bottom: 0.6rem;
  font-size: 0.85rem;
}
.alert-item.sev-high,
.alert-item.sev-critical { border-left-color: #dc2626; }
.alert-item.sev-medium,
.alert-item.sev-warning { border-left-color: #d97706; }

.portal-footer {
  border-top: 1px solid var(--border);
  background: var(--surface);
  padding: 1rem 0;
  font-size: 0.8rem;
  color: var(--text-muted);
}
.footer-inner {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 0.75rem;
}

@media (max-width: 1020px) {
  .component-hero,
  .api-comparator-grid,
  .wasm-workspace-grid,
  .fn-compare-cards,
  .pushdown-split-grid,
  .portal-workspace {
    grid-template-columns: 1fr;
  }
  .hero-arrow { padding: 0.2rem 0; }
  .filter-search { grid-column: span 1; }
}

/* ==========================================================================
   Multi-Section Documentation Portal Shell (Google Cloud / K8s / AWS Style)
   ========================================================================== */
.docs-topnav {
  position: sticky;
  top: 0;
  z-index: 40;
  background: rgba(15, 23, 42, 0.97);
  backdrop-filter: blur(8px);
  border-bottom: 1px solid #1e293b;
  color: #f8fafc;
}
.docs-topnav-inner {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 0.9rem;
  min-height: 58px;
  padding-top: 0.4rem;
  padding-bottom: 0.4rem;
  flex-wrap: wrap;
}
.docs-brand {
  display: flex;
  align-items: center;
  gap: 0.55rem;
}
.docs-brand-btn {
  display: inline-flex;
  align-items: center;
  gap: 0.5rem;
  background: transparent;
  border: none;
  color: #f8fafc;
  font-weight: 700;
  font-size: 0.96rem;
  cursor: pointer;
  padding: 0.2rem 0;
}
.docs-brand-mark {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  background: linear-gradient(135deg, #2563eb, #0284c7);
  color: #ffffff;
  font-size: 0.72rem;
  font-weight: 800;
  letter-spacing: 0.04em;
  padding: 0.22rem 0.45rem;
  border-radius: 6px;
}
.docs-version-pill {
  font-size: 0.72rem;
  font-weight: 600;
  background: rgba(56, 189, 248, 0.16);
  color: #7dd3fc;
  border: 1px solid rgba(125, 211, 252, 0.35);
  border-radius: 999px;
  padding: 0.12rem 0.52rem;
}
.docs-nav-tabs {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 0.25rem;
}
.docs-nav-btn {
  background: transparent;
  border: 1px solid transparent;
  color: #cbd5e1;
  font-size: 0.84rem;
  font-weight: 600;
  padding: 0.4rem 0.72rem;
  border-radius: 7px;
  cursor: pointer;
  transition: background 0.15s ease, color 0.15s ease, border-color 0.15s ease;
}
.docs-nav-btn:hover {
  background: rgba(148, 163, 184, 0.14);
  color: #ffffff;
}
.docs-nav-btn.active {
  background: #1d4ed8;
  color: #ffffff;
  border-color: #3b82f6;
}
.docs-nav-btn-accent {
  border-color: rgba(56, 189, 248, 0.38);
  color: #bae6fd;
}
.docs-nav-btn-accent.active {
  background: #0284c7;
  border-color: #38bdf8;
  color: #ffffff;
}
.docs-gh-link {
  color: #cbd5e1;
  text-decoration: none;
  font-size: 0.82rem;
  font-weight: 600;
  padding: 0.36rem 0.65rem;
  border-radius: 7px;
  border: 1px solid rgba(148, 163, 184, 0.3);
}
.docs-gh-link:hover {
  color: #ffffff;
  border-color: #94a3b8;
}

.docs-layout {
  display: grid;
  grid-template-columns: 228px minmax(0, 1fr);
  gap: 1.5rem;
  align-items: start;
  padding-top: 1.4rem;
  padding-bottom: 2.5rem;
}
.docs-sidebar {
  position: sticky;
  top: 74px;
}
.docs-sidebar-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 1rem;
  box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
}
.docs-sidebar-eyebrow {
  margin: 0 0 0.25rem 0;
  font-size: 0.7rem;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.07em;
  color: var(--text-muted);
}
.docs-sidebar-heading {
  margin: 0 0 0.7rem 0;
  font-size: 0.98rem;
  color: var(--text);
}
.docs-sidebar-list {
  list-style: none;
  margin: 0;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: 0.2rem;
}
.docs-side-link,
.docs-side-section {
  width: 100%;
  text-align: left;
  background: transparent;
  border: none;
  border-radius: 6px;
  padding: 0.36rem 0.55rem;
  font-size: 0.82rem;
  color: var(--text-muted);
  cursor: pointer;
}
.docs-side-link:hover,
.docs-side-section:hover {
  background: var(--surface-alt);
  color: var(--accent);
}
.docs-side-section.active {
  background: var(--accent-soft);
  color: var(--accent);
  font-weight: 700;
}
.docs-side-sep {
  margin: 0.75rem 0 0.25rem 0;
  padding-top: 0.65rem;
  border-top: 1px solid #e2e8f0;
  font-size: 0.69rem;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: #64748b;
}

.docs-main {
  min-width: 0;
}
.portal-view.hidden {
  display: none;
}

.docs-hero {
  background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 60%, #0369a1 100%);
  color: #f8fafc;
  border-radius: 14px;
  padding: 2rem 2.1rem;
  margin-bottom: 1.35rem;
  box-shadow: 0 10px 26px rgba(15, 23, 42, 0.14);
}
.docs-eyebrow {
  margin: 0 0 0.45rem 0;
  font-size: 0.74rem;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: #2563eb;
}
.docs-hero .docs-eyebrow {
  color: #7dd3fc;
}
.docs-hero-title {
  margin: 0 0 0.75rem 0;
  font-size: 1.95rem;
  line-height: 1.18;
  letter-spacing: -0.02em;
}
.docs-hero-lead {
  margin: 0 0 1.25rem 0;
  font-size: 1.03rem;
  line-height: 1.55;
  color: #e2e8f0;
  max-width: 74ch;
}
.docs-cta-row {
  display: flex;
  flex-wrap: wrap;
  gap: 0.65rem;
  margin-bottom: 1.4rem;
}
.docs-cta-btn {
  padding: 0.6rem 1.05rem;
  font-size: 0.9rem;
}
.docs-hero .btn-secondary {
  background: rgba(255, 255, 255, 0.12);
  color: #ffffff;
  border-color: rgba(255, 255, 255, 0.35);
}
.docs-hero .btn-secondary:hover {
  background: rgba(255, 255, 255, 0.22);
}
.docs-kpi-strip {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(135px, 1fr));
  gap: 0.65rem;
  margin-bottom: 1.1rem;
}
.docs-kpi-tile {
  background: rgba(15, 23, 42, 0.42);
  border: 1px solid rgba(148, 163, 184, 0.28);
  border-radius: 10px;
  padding: 0.7rem 0.85rem;
  display: flex;
  flex-direction: column;
}
.docs-kpi-num {
  font-size: 1.4rem;
  font-weight: 800;
  color: #ffffff;
  line-height: 1.1;
}
.docs-kpi-lbl {
  font-size: 0.74rem;
  color: #cbd5e1;
  margin-top: 0.2rem;
}
.docs-hero .docs-callout-note {
  background: rgba(15, 23, 42, 0.46);
  border-color: rgba(125, 211, 252, 0.45);
  color: #e2e8f0;
}
.docs-hero .docs-callout-title {
  color: #bae6fd;
}

.docs-panel {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 1.45rem 1.55rem;
  margin-bottom: 1.35rem;
  box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
}
.docs-panel-head {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
  margin-bottom: 0.5rem;
}
.docs-page-title {
  margin: 0 0 0.55rem 0;
  font-size: 1.55rem;
  line-height: 1.24;
  color: var(--text);
}
.docs-section-title {
  margin: 0 0 0.5rem 0;
  font-size: 1.24rem;
  color: var(--text);
}
.docs-sub-title {
  margin: 0 0 0.45rem 0;
  font-size: 1.06rem;
  color: var(--text);
}
.docs-mini-title {
  margin: 1rem 0 0.45rem 0;
  font-size: 0.9rem;
  font-weight: 700;
  color: var(--text);
}
.docs-section-lead {
  margin: 0 0 1.05rem 0;
  font-size: 0.94rem;
  line-height: 1.55;
  color: var(--text-muted);
}

.docs-pill {
  display: inline-block;
  font-size: 0.72rem;
  font-weight: 700;
  padding: 0.16rem 0.52rem;
  border-radius: 999px;
}
.docs-pill-blue { background: #dbeafe; color: #1e40af; }
.docs-pill-green { background: #dcfce7; color: #166534; }
.docs-pill-amber { background: #fef3c7; color: #92400e; }
.docs-pill-neutral { background: #e2e8f0; color: #334155; }

.docs-stage-grid {
  display: grid;
  grid-template-columns: 1fr auto 1fr auto 1fr;
  gap: 0.75rem;
  align-items: stretch;
  margin-bottom: 0.9rem;
}
.docs-stage-card {
  background: #f8fafc;
  border: 1px solid #cbd5e1;
  border-radius: 10px;
  padding: 1rem;
}
.docs-stage-head {
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
  margin-bottom: 0.5rem;
}
.docs-stage-arrow {
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 1.2rem;
  font-weight: 800;
  color: #2563eb;
}
.docs-storage-bar {
  background: linear-gradient(90deg, #eff6ff, #f0fdf4);
  border: 1px solid #93c5fd;
  border-radius: 9px;
  padding: 0.75rem 1rem;
  font-size: 0.85rem;
  font-weight: 600;
  color: #1e3a8a;
  text-align: center;
}

.docs-card-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
  gap: 0.9rem;
}
.docs-journey-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 0.85rem;
}
.docs-two-col {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 0.95rem;
}
.docs-four-col {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
  gap: 0.85rem;
}
.docs-feature-card,
.docs-journey-card,
.docs-decision-card,
.docs-info-card {
  background: #f8fafc;
  border: 1px solid #e2e8f0;
  border-radius: 10px;
  padding: 1rem 1.05rem;
  display: flex;
  flex-direction: column;
  gap: 0.45rem;
}
.docs-card-title {
  margin: 0.1rem 0 0 0;
  font-size: 0.98rem;
  color: var(--text);
}
.docs-card-body {
  margin: 0;
  font-size: 0.87rem;
  line-height: 1.5;
  color: #334155;
}
.docs-journey-role,
.docs-decision-q {
  font-size: 0.92rem;
  color: #0f172a;
}
.docs-muted-sm {
  margin: 0;
  font-size: 0.82rem;
  color: var(--text-muted);
}
.docs-muted-xs {
  margin: 0.15rem 0 0 0;
  font-size: 0.76rem;
  color: var(--text-muted);
}
.docs-link-btn {
  margin-top: auto;
  align-self: flex-start;
  background: transparent;
  border: none;
  padding: 0.25rem 0 0 0;
  color: var(--accent);
  font-weight: 700;
  font-size: 0.84rem;
  cursor: pointer;
}
.docs-link-btn:hover { text-decoration: underline; }
.docs-ext-link {
  color: var(--accent);
  font-weight: 600;
  font-size: 0.84rem;
  text-decoration: none;
}
.docs-ext-link:hover { text-decoration: underline; }

.docs-check-list,
.docs-warn-list,
.docs-link-list {
  margin: 0.25rem 0 0 0;
  padding-left: 1.15rem;
  font-size: 0.85rem;
  line-height: 1.48;
  color: #334155;
}
.docs-check-list li,
.docs-warn-list li,
.docs-link-list li {
  margin-bottom: 0.3rem;
}
.docs-link-list {
  list-style: none;
  padding-left: 0;
}

.docs-callout {
  border-left: 4px solid #2563eb;
  background: #eff6ff;
  border-radius: 0 9px 9px 0;
  padding: 0.85rem 1rem;
  margin: 0.85rem 0;
}
.docs-callout-tip {
  border-left-color: #16a34a;
  background: #f0fdf4;
}
.docs-callout-important {
  border-left-color: #d97706;
  background: #fffbeb;
}
.docs-callout-title {
  display: block;
  font-size: 0.85rem;
  margin-bottom: 0.25rem;
  color: #0f172a;
}
.docs-callout-body {
  margin: 0;
  font-size: 0.85rem;
  line-height: 1.48;
  color: #334155;
}

.docs-pill-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 0.45rem;
  margin: 0.9rem 0 1.1rem 0;
}
.docs-pill-tab {
  background: var(--surface-alt);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.48rem 0.82rem;
  font-size: 0.83rem;
  font-weight: 600;
  color: var(--text);
  cursor: pointer;
}
.docs-pill-tab:hover {
  border-color: var(--accent);
}
.docs-pill-tab.active {
  background: var(--accent);
  border-color: var(--accent);
  color: #ffffff;
}

.docs-steps-list {
  list-style: none;
  margin: 0;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: 1rem;
}
.docs-step-card {
  background: #f8fafc;
  border: 1px solid #cbd5e1;
  border-radius: 10px;
  padding: 1.05rem 1.15rem;
}
.docs-step-head {
  display: flex;
  align-items: center;
  gap: 0.65rem;
  margin-bottom: 0.4rem;
}
.docs-step-num {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  background: #1d4ed8;
  color: #ffffff;
  font-size: 0.74rem;
  font-weight: 700;
  padding: 0.18rem 0.55rem;
  border-radius: 999px;
  white-space: nowrap;
}
.docs-step-title {
  margin: 0;
  font-size: 1rem;
  color: var(--text);
}
.docs-step-desc {
  margin: 0 0 0.65rem 0;
  font-size: 0.87rem;
  line-height: 1.5;
  color: #334155;
}

.docs-code-card {
  background: #0f172a;
  border: 1px solid #1e293b;
  border-radius: 9px;
  overflow: hidden;
  margin: 0.6rem 0;
}
.docs-code-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 0.5rem;
  background: #1e293b;
  padding: 0.42rem 0.75rem;
  border-bottom: 1px solid #334155;
}
.docs-code-label {
  font-size: 0.75rem;
  font-weight: 600;
  color: #cbd5e1;
}
.docs-code-tabs {
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
}
.docs-code-tab {
  background: transparent;
  border: 1px solid transparent;
  color: #94a3b8;
  font-size: 0.76rem;
  font-weight: 600;
  padding: 0.22rem 0.55rem;
  border-radius: 6px;
  cursor: pointer;
}
.docs-code-tab.active {
  background: #0f172a;
  color: #7dd3fc;
  border-color: #38bdf8;
}
.docs-copy-btn {
  background: rgba(148, 163, 184, 0.16);
  border: 1px solid rgba(148, 163, 184, 0.35);
  color: #f8fafc;
  font-size: 0.73rem;
  font-weight: 600;
  padding: 0.2rem 0.55rem;
  border-radius: 6px;
  cursor: pointer;
}
.docs-copy-btn:hover { background: rgba(148, 163, 184, 0.28); }
.docs-copy-btn.copied { background: #16a34a; border-color: #22c55e; }
.docs-code-pre {
  margin: 0;
  padding: 0.85rem 1rem;
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 0.8rem;
  line-height: 1.48;
  color: #e2e8f0;
  overflow-x: auto;
  white-space: pre;
}
.docs-code-inline {
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 0.8em;
  background: #f1f5f9;
  border: 1px solid #e2e8f0;
  padding: 0.08rem 0.34rem;
  border-radius: 4px;
  color: #0f172a;
}

.docs-flow-strip {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
  gap: 0.65rem;
  margin: 0.85rem 0 1.15rem 0;
}
.docs-flow-step {
  background: #eff6ff;
  border: 1px solid #bfdbfe;
  border-radius: 9px;
  padding: 0.75rem 0.85rem;
  font-size: 0.82rem;
  line-height: 1.45;
  color: #1e293b;
}
.docs-flow-step p { margin: 0.4rem 0 0 0; }

.docs-filter-bar {
  display: flex;
  flex-wrap: wrap;
  gap: 0.6rem;
  margin-bottom: 1rem;
}
.docs-search-input {
  flex: 1 1 240px;
  padding: 0.5rem 0.75rem;
  border: 1px solid var(--border);
  border-radius: 8px;
  font-size: 0.86rem;
}
.docs-select {
  padding: 0.5rem 0.65rem;
  border: 1px solid var(--border);
  border-radius: 8px;
  background: var(--surface);
  font-size: 0.84rem;
}

.docs-spec-list {
  display: flex;
  flex-direction: column;
  gap: 1rem;
}
.docs-spec-card {
  border: 1px solid #cbd5e1;
  border-radius: 11px;
  padding: 1.15rem 1.25rem;
  background: #ffffff;
}
.docs-spec-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 0.75rem;
  margin-bottom: 0.55rem;
}
.docs-badge-row {
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
  margin-bottom: 0.4rem;
}
.docs-spec-title {
  margin: 0.2rem 0 0.2rem 0;
  font-size: 1.08rem;
}
.docs-spec-target {
  margin: 0;
  font-size: 0.84rem;
  font-weight: 600;
  color: #1d4ed8;
}
.docs-spec-meta {
  display: flex;
  flex-wrap: wrap;
  align-content: flex-start;
  gap: 0.4rem;
}
.docs-meta-chip {
  background: #f1f5f9;
  border: 1px solid #cbd5e1;
  border-radius: 7px;
  padding: 0.28rem 0.58rem;
  font-size: 0.78rem;
  font-weight: 600;
  color: #334155;
}
.docs-spec-actions {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.6rem;
  margin-top: 0.9rem;
  padding-top: 0.75rem;
  border-top: 1px solid #e2e8f0;
}

.docs-tf-explorer {
  display: grid;
  grid-template-columns: 240px minmax(0, 1fr);
  gap: 1rem;
  align-items: start;
}
.docs-tf-mod-list {
  display: flex;
  flex-direction: column;
  gap: 0.35rem;
  max-height: 760px;
  overflow-y: auto;
  padding-right: 0.25rem;
}
.docs-tf-mod-btn {
  text-align: left;
  background: #f8fafc;
  border: 1px solid #cbd5e1;
  border-radius: 8px;
  padding: 0.55rem 0.7rem;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 0.1rem;
}
.docs-tf-mod-btn:hover {
  border-color: var(--accent);
}
.docs-tf-mod-btn.active {
  background: #eff6ff;
  border-color: #2563eb;
  box-shadow: inset 3px 0 0 #2563eb;
}
.docs-tf-mod-btn strong {
  font-size: 0.84rem;
  color: #0f172a;
}
.docs-tf-mod-detail {
  min-width: 0;
  border: 1px solid #e2e8f0;
  border-radius: 10px;
  padding: 1.05rem 1.15rem;
  background: #ffffff;
}
.docs-topo-detail {
  border: 1px solid #e2e8f0;
  border-radius: 10px;
  padding: 1rem 1.1rem;
  background: #f8fafc;
  margin-bottom: 0.9rem;
}

.docs-table {
  width: 100%;
  border-collapse: collapse;
  font-size: 0.83rem;
}
.docs-table th,
.docs-table td {
  text-align: left;
  padding: 0.58rem 0.7rem;
  border-bottom: 1px solid #e2e8f0;
  vertical-align: top;
}
.docs-table th {
  background: #f8fafc;
  font-weight: 700;
  color: #334155;
  white-space: nowrap;
}
.docs-td-strong {
  font-weight: 700;
  color: #0f172a;
}
.docs-next-row {
  display: flex;
  flex-wrap: wrap;
  gap: 0.65rem;
  margin-top: 1.15rem;
}
.compat-hero-panel {
  background: linear-gradient(135deg, #f8fafc 0%, #eff6ff 100%);
  border-color: #bfdbfe;
}
.compat-hero-panel .kpi-card {
  background: #ffffff;
  color: var(--text);
  border: 1px solid #bfdbfe;
}
.compat-hero-panel .kpi-value {
  color: #1d4ed8;
}
.compat-hero-panel .kpi-label {
  color: var(--text-muted);
}

@media (max-width: 1080px) {
  .docs-layout {
    grid-template-columns: 1fr;
  }
  .docs-sidebar {
    position: static;
  }
  .docs-stage-grid,
  .docs-two-col,
  .docs-tf-explorer {
    grid-template-columns: 1fr;
  }
  .docs-stage-arrow {
    transform: rotate(90deg);
  }
}
"""


def render_app_js() -> str:
    return r"""/* Interactive AWS/Azure -> GCP API & Live Wasm Query Explorer */
(function () {
  "use strict";

  const state = {
    data: null,
    cloudTab: "all",
    selectedComponentId: null,
    selectedOpKey: null,
    opSearch: "",
    opStatus: "all",
    selectedBridgeId: null,
    filters: {
      search: "",
      tier: "all",
      cloud: "all",
      status: "all",
      plane: "all",
      auth: "all",
    },
    wasm: {
      kernel: null,
      loading: false,
      dialect: "auto",
      presetId: "cosmos-sql-pushdown",
      activePresetObj: null,
      advancedTouched: false,
      previewTab: "firestore",
      lastCompile: null,
      lastMode: null,
      lastCustomResult: null,
      lastReport: null,
    },
  };

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== null && typeof text !== "undefined") {
      node.textContent = String(text);
    }
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function makeBadge(text, kind) {
    return el("span", "badge badge-" + kind, text);
  }

  function showLoadError(err) {
    const banner = document.getElementById("load-alert");
    clearNode(banner);
    banner.classList.remove("hidden");

    banner.appendChild(el("strong", "", "Unable to fetch ./data.json in this browser context. "));
    if (window.location && window.location.protocol === "file:") {
      banner.appendChild(
        el(
          "span",
          "",
          "Browsers block fetch('./data.json') over file:// origins due to CORS. Serve docs/portal/ over HTTP locally with: "
        )
      );
      banner.appendChild(el("code", "", "python3 -m http.server --directory docs/portal 8000"));
      banner.appendChild(el("span", "", " and open http://127.0.0.1:8000/"));
    } else {
      banner.appendChild(el("span", "", String(err && err.message ? err.message : err)));
    }
  }

  function getBridgeById(bridgeId) {
    if (!state.data) return null;
    return (
      state.data.bridges.find(function (b) {
        return b.bridgeId === bridgeId;
      }) || null
    );
  }

  function getComponentById(componentId) {
    if (!state.data || !state.data.cloudComponents) return null;
    return (
      state.data.cloudComponents.find(function (c) {
        return c.componentId === componentId;
      }) || null
    );
  }

  function getComponentOperations(comp) {
    if (!comp) return [];
    const bridge = getBridgeById(comp.bridgeId);
    if (!bridge) return [];
    const allowed = new Set(comp.subServices || []);
    const ops = bridge.operations.filter(function (op) {
      return allowed.size === 0 || allowed.has(op.subService);
    });
    return ops.length > 0 ? ops : bridge.operations;
  }

  function opKey(op) {
    return (op.subService || "") + "::" + (op.operation || "");
  }

  // ---- Step 1: Component Cards ----
  function renderComponentCards() {
    const grid = document.getElementById("component-cards-grid");
    clearNode(grid);
    if (!state.data || !state.data.cloudComponents) return;

    const visible = state.data.cloudComponents.filter(function (c) {
      return state.cloudTab === "all" || c.sourceCloud === state.cloudTab;
    });

    if (
      !state.selectedComponentId ||
      !visible.some(function (c) {
        return c.componentId === state.selectedComponentId;
      })
    ) {
      state.selectedComponentId = visible.length > 0 ? visible[0].componentId : null;
    }

    visible.forEach(function (comp) {
      const btn = el("button", "component-card");
      btn.type = "button";
      if (comp.componentId === state.selectedComponentId) {
        btn.classList.add("active");
      }

      const top = el("div", "component-card-top");
      const leftBadges = el("div");
      leftBadges.appendChild(makeBadge(comp.sourceCloud.toUpperCase(), comp.sourceCloud));
      leftBadges.appendChild(document.createTextNode(" "));
      leftBadges.appendChild(makeBadge(comp.tier, comp.tier));
      top.appendChild(leftBadges);

      if (comp.wasmDialects && comp.wasmDialects.length > 0) {
        top.appendChild(makeBadge("Live Wasm", "wasm"));
      }
      btn.appendChild(top);

      btn.appendChild(el("div", "component-source-name", comp.sourceName));
      btn.appendChild(el("div", "component-gcp-target", "-> " + comp.gcpComponent));

      const sc = comp.statusCounts || {};
      const total = Math.max(1, comp.operationCount || 1);
      const bar = el("div", "support-bar");
      const segs = [
        ["supported", sc.supported || 0],
        ["discovery", sc.discovery_only || 0],
        ["guarded", (sc.ddl_guarded || 0) + (sc.dev_only || 0)],
        ["unsupported", sc.unsupported || 0],
      ];
      segs.forEach(function (pair) {
        if (pair[1] > 0) {
          const seg = el("div", "support-bar-seg-" + pair[0]);
          seg.style.width = ((pair[1] / total) * 100).toFixed(1) + "%";
          bar.appendChild(seg);
        }
      });
      btn.appendChild(bar);

      const foot = el("div", "component-card-foot");
      foot.appendChild(
        el(
          "span",
          "",
          (sc.supported || 0) +
            " supported | " +
            (sc.unsupported || 0) +
            " unsupported (" +
            comp.operationCount +
            " APIs)"
        )
      );
      foot.appendChild(el("span", "", comp.category));
      btn.appendChild(foot);

      btn.addEventListener("click", function () {
        selectComponent(comp.componentId, true);
      });
      grid.appendChild(btn);
    });
  }

  function selectComponent(componentId, syncWasm) {
    state.selectedComponentId = componentId;
    state.selectedOpKey = null;
    state.opSearch = "";
    state.opStatus = "all";
    const opSearchEl = document.getElementById("op-search-input");
    const opStatusEl = document.getElementById("op-status-select");
    if (opSearchEl) opSearchEl.value = "";
    if (opStatusEl) opStatusEl.value = "all";

    const comp = getComponentById(componentId);
    if (comp) {
      state.selectedBridgeId = comp.bridgeId;
      if (syncWasm && comp.defaultPresetId) {
        selectWasmPreset(comp.defaultPresetId, false);
      }
    }
    renderComponentCards();
    renderComponentExplorer();
    renderAll();
  }

  // ---- Step 2: Component Hero & API Function Comparator ----
  function renderComponentExplorer() {
    const comp = getComponentById(state.selectedComponentId);
    const heroEl = document.getElementById("component-hero-card");
    const pillsEl = document.getElementById("component-status-pills");
    const listEl = document.getElementById("api-function-list");
    const inspEl = document.getElementById("api-function-inspector");
    clearNode(heroEl);
    clearNode(pillsEl);
    clearNode(listEl);
    clearNode(inspEl);

    if (!comp) {
      heroEl.appendChild(el("p", "muted-note", "Select an AWS or Azure service component above."));
      return;
    }

    const bridge = getBridgeById(comp.bridgeId);
    const allOps = getComponentOperations(comp);
    const sc = comp.statusCounts || {};

    // Status quick filter pills
    const pillSpecs = [
      ["all", "All (" + allOps.length + ")", "neutral"],
      ["supported", "Supported (" + (sc.supported || 0) + ")", "supported"],
      ["discovery_only", "Discovery (" + (sc.discovery_only || 0) + ")", "discovery_only"],
      ["dev_only", "Dev Only (" + (sc.dev_only || 0) + ")", "dev_only"],
      ["ddl_guarded", "DDL Guarded (" + (sc.ddl_guarded || 0) + ")", "ddl_guarded"],
      ["unsupported", "Unsupported (" + (sc.unsupported || 0) + ")", "unsupported"],
    ];
    pillSpecs.forEach(function (spec) {
      if (spec[0] !== "all" && spec[1].indexOf("(0)") !== -1) return;
      const b = el("button", "status-pill-btn");
      b.type = "button";
      if (state.opStatus === spec[0]) b.classList.add("active");
      b.appendChild(makeBadge(spec[1], spec[2]));
      b.addEventListener("click", function () {
        state.opStatus = spec[0];
        const sel = document.getElementById("op-status-select");
        if (sel) sel.value = spec[0];
        renderComponentExplorer();
      });
      pillsEl.appendChild(b);
    });

    // Component Hero: Source -> GCP
    const leftSide = el("div", "hero-side");
    const leftTop = el("div");
    leftTop.appendChild(makeBadge(comp.sourceCloud.toUpperCase() + " Source Component", comp.sourceCloud));
    leftTop.appendChild(document.createTextNode(" "));
    leftTop.appendChild(makeBadge(comp.stage2Tier, "neutral"));
    leftSide.appendChild(leftTop);
    leftSide.appendChild(el("h3", "", comp.sourceName));
    leftSide.appendChild(
      el(
        "div",
        "hero-meta-line",
        "Ports: " +
          (comp.ports || []).map(function (p) { return ":" + p; }).join(", ") +
          " | Bridge manifest: " +
          comp.bridgeId
      )
    );
    if (comp.envVars && comp.envVars.length > 0) {
      const envLine = el("div", "hero-meta-line");
      envLine.appendChild(el("span", "", "Env override(s): "));
      comp.envVars.slice(0, 4).forEach(function (v, idx) {
        if (idx > 0) envLine.appendChild(el("span", "", ", "));
        envLine.appendChild(el("code", "", v));
      });
      leftSide.appendChild(envLine);
    }

    const midArrow = el("div", "hero-arrow");
    midArrow.appendChild(el("span", "", "->"));
    midArrow.appendChild(makeBadge("BILINGUAL_NATIVE", "gcp"));
    if (comp.wasmDialects && comp.wasmDialects.length > 0) {
      midArrow.appendChild(makeBadge("Wasm: " + comp.wasmDialects.join(", "), "wasm"));
    }

    const rightSide = el("div", "hero-side hero-side-gcp");
    const rightTop = el("div");
    rightTop.appendChild(makeBadge("Corresponding GCP Component", "gcp"));
    rightSide.appendChild(rightTop);
    rightSide.appendChild(el("h3", "", comp.gcpComponent));
    if (bridge && bridge.gcpTargets && bridge.gcpTargets.defaultProfile) {
      const dp = bridge.gcpTargets.defaultProfile;
      rightSide.appendChild(
        el("div", "hero-meta-line", "Default GCP Services: " + (dp.gcpServices || []).join(", "))
      );
      if (dp.leastPrivilegeIamRoles && dp.leastPrivilegeIamRoles.length > 0) {
        rightSide.appendChild(
          el("div", "hero-meta-line", "Least-Privilege IAM: " + dp.leastPrivilegeIamRoles.join(", "))
        );
      }
      const plug = bridge.gcpTargets.pluggableProfiles || [];
      if (plug.length > 0) {
        rightSide.appendChild(
          el(
            "div",
            "hero-meta-line",
            "Alternative Profiles: " +
              plug
                .map(function (p) {
                  return p.name;
                })
                .join(" | ")
          )
        );
      }
    }

    heroEl.appendChild(leftSide);
    heroEl.appendChild(midArrow);
    heroEl.appendChild(rightSide);

    // Filter operations list
    const q = state.opSearch.trim().toLowerCase();
    const filteredOps = allOps.filter(function (op) {
      if (state.opStatus !== "all" && op.status !== state.opStatus) return false;
      if (q) {
        const hay = [
          op.operation,
          op.subService,
          op.gcpMapping,
          op.notes || "",
          op.remediation || "",
          op.status,
        ]
          .join(" ")
          .toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    if (
      !state.selectedOpKey ||
      !filteredOps.some(function (o) {
        return opKey(o) === state.selectedOpKey;
      })
    ) {
      state.selectedOpKey = filteredOps.length > 0 ? opKey(filteredOps[0]) : null;
    }

    if (filteredOps.length === 0) {
      listEl.appendChild(el("li", "muted-note", "No API functions match the current filter."));
      inspEl.appendChild(el("p", "muted-note", "Clear the operation filter to inspect APIs for this component."));
      return;
    }

    let activeOp = filteredOps[0];
    filteredOps.forEach(function (op) {
      const k = opKey(op);
      if (k === state.selectedOpKey) activeOp = op;
      const li = el("li");
      const btn = el("button", "api-fn-btn status-" + op.status);
      btn.type = "button";
      if (k === state.selectedOpKey) btn.classList.add("active");

      const left = el("div");
      left.appendChild(el("div", "api-fn-name", op.operation));
      left.appendChild(el("div", "api-fn-sub", op.subService + " | " + op.plane));
      btn.appendChild(left);

      const right = el("div");
      if (op.wasmPresetId) {
        right.appendChild(makeBadge("Wasm", "wasm"));
        right.appendChild(document.createTextNode(" "));
      }
      right.appendChild(makeBadge(op.status, op.status));
      btn.appendChild(right);

      btn.addEventListener("click", function () {
        state.selectedOpKey = k;
        renderComponentExplorer();
      });
      li.appendChild(btn);
      listEl.appendChild(li);
    });

    renderFunctionInspector(comp, bridge, activeOp, inspEl);
  }

  function renderFunctionInspector(comp, bridge, op, container) {
    clearNode(container);
    const hdr = el("div", "panel-header");
    hdr.style.marginBottom = "0.5rem";
    const titleWrap = el("div");
    titleWrap.appendChild(el("h3", "", op.subService + "." + op.operation));
    titleWrap.appendChild(
      el(
        "p",
        "muted-note",
        "Plane: " + op.plane + " | Bridge: " + comp.bridgeId + " | Mode: BILINGUAL_NATIVE"
      )
    );
    hdr.appendChild(titleWrap);
    hdr.appendChild(makeBadge(op.status, op.status));
    container.appendChild(hdr);

    const compare = el("div", "fn-compare-cards");

    const srcCard = el("div", "fn-box");
    srcCard.appendChild(el("div", "fn-box-label", comp.sourceCloud.toUpperCase() + " Source API Function"));
    srcCard.appendChild(el("div", "fn-box-value", op.subService + "." + op.operation));
    srcCard.appendChild(el("div", "muted-note", comp.sourceName));
    compare.appendChild(srcCard);

    const gcpCard = el(
      "div",
      "fn-box " + (op.status === "unsupported" ? "fn-box-unsupported" : "fn-box-gcp")
    );
    gcpCard.appendChild(el("div", "fn-box-label", "Corresponding Google Cloud API / Implementation"));
    gcpCard.appendChild(el("div", "fn-box-value", op.gcpMapping));
    if (bridge && bridge.gcpTargets && bridge.gcpTargets.defaultProfile) {
      gcpCard.appendChild(
        el("div", "muted-note", "GCP Service(s): " + bridge.gcpTargets.defaultProfile.gcpServices.join(", "))
      );
    }
    compare.appendChild(gcpCard);
    container.appendChild(compare);

    if (op.notes) {
      const notesCard = el("div", "meta-card");
      notesCard.appendChild(el("strong", "", "Translation Semantics & Notes"));
      notesCard.appendChild(el("div", "", op.notes));
      container.appendChild(notesCard);
    }

    if (op.status === "unsupported" || op.status === "ddl_guarded" || op.status === "dev_only") {
      const rem = el(
        "div",
        "remediation-box" + (op.status === "unsupported" ? "" : " warn")
      );
      const heading =
        op.status === "unsupported"
          ? "Unsupported API — Migration Action Required"
          : op.status === "ddl_guarded"
          ? "DDL Guarded (AUTO_PROVISION_DEV=false in Production)"
          : "Dev/Test Only Operation (Blocked in Production by Default)";
      rem.appendChild(el("strong", "", heading));
      rem.appendChild(
        el(
          "div",
          "",
          op.remediation ||
            "Provision and manage this resource declaratively via Terraform (" +
              (bridge ? bridge.terraformModules.join(", ") : "//terraform/modules/...") +
              ") or adopt the native Stage 3 Google Cloud SDK."
        )
      );
      container.appendChild(rem);
    }

    if (op.wasmPresetId) {
      const callout = el("div", "wasm-launch-callout");
      const txt = el("div");
      txt.appendChild(el("strong", "", "Live Wasm Query / Filter Translation Available"));
      txt.appendChild(
        el(
          "div",
          "muted-note",
          "Compile and evaluate this operation live inside bridge-kernel.wasm with pushdown highlighting."
        )
      );
      callout.appendChild(txt);
      const btn = el("button", "btn-primary", "Translate Live in Wasm ->");
      btn.type = "button";
      btn.addEventListener("click", function () {
        selectWasmPreset(op.wasmPresetId, true);
        const sec = document.getElementById("wasm-translator-section");
        if (sec && typeof sec.scrollIntoView === "function") {
          sec.scrollIntoView({ behavior: "smooth", block: "start" });
        }
      });
      callout.appendChild(btn);
      container.appendChild(callout);
    }
  }

  // ---- Step 3: Paste-First Live In-Browser Wasm Query Translator ----
  const DIALECT_PILLS = [
    { id: "auto", label: "Auto-Detect" },
    { id: "cosmos-sql", label: "Cosmos SQL" },
    { id: "ddb-partiql", label: "DynamoDB PartiQL" },
    { id: "ddb-expr", label: "DynamoDB Query / Expr" },
    { id: "table-odata", label: "Table OData" },
    { id: "cosmos-patch", label: "Cosmos Patch" },
    { id: "sns-filter", label: "SNS FilterPolicy" },
    { id: "sb-sql", label: "Service Bus SQL" },
  ];

  function getWasmPresets() {
    if (!window.BridgeWasmTranslator) return [];
    return window.BridgeWasmTranslator.QUERY_PRESETS || [];
  }

  function getPresetById(id) {
    return (
      getWasmPresets().find(function (p) {
        return p.id === id;
      }) || getWasmPresets()[0] || null
    );
  }

  function setWasmStatus(text, cls) {
    const pill = document.getElementById("wasm-kernel-status");
    if (!pill) return;
    pill.textContent = text;
    pill.className = "wasm-status-pill" + (cls ? " " + cls : "");
  }

  function updateDetectedBadge() {
    const badge = document.getElementById("wasm-detected-badge");
    const T = window.BridgeWasmTranslator;
    const raw = readField("wasm-query-input");
    if (!badge || !T) return;
    const eff = T.detectQueryDialect(raw, state.wasm.dialect);
    const meta = (T.DIALECT_META && T.DIALECT_META[eff]) || { label: eff };
    badge.textContent =
      (state.wasm.dialect === "auto" ? "Auto-detected: " : "Dialect: ") + meta.label;
  }

  function effDialectForForm() {
    const T = window.BridgeWasmTranslator;
    if (!T) return "cosmos-sql";
    return T.detectQueryDialect(readField("wasm-query-input"), state.wasm.dialect);
  }

  function renderDialectBar() {
    const bar = document.getElementById("wasm-dialect-bar");
    if (!bar) return;
    clearNode(bar);
    DIALECT_PILLS.forEach(function (item) {
      const btn = el("button", "dialect-pill", item.label);
      btn.type = "button";
      btn.setAttribute("role", "tab");
      const active = state.wasm.dialect === item.id;
      if (active) btn.classList.add("active");
      btn.setAttribute("aria-selected", active ? "true" : "false");
      btn.addEventListener("click", function () {
        state.wasm.dialect = item.id;
        const inputEl = document.getElementById("wasm-query-input");
        const T = window.BridgeWasmTranslator;
        if (inputEl && T && T.DIALECT_META && T.DIALECT_META[item.id]) {
          inputEl.placeholder = T.DIALECT_META[item.id].placeholder;
        }
        renderDialectBar();
        updateDetectedBadge();
        renderAdvancedFields(effDialectForForm(), state.wasm.activePresetObj);
      });
      bar.appendChild(btn);
    });
  }

  function renderWasmPresetControls() {
    const presets = getWasmPresets();
    const sel = document.getElementById("wasm-preset-select");
    const chips = document.getElementById("wasm-preset-chips");
    if (!sel || !chips) return;

    clearNode(sel);
    clearNode(chips);

    const customOpt = el("option", "", "-- Pick an example query (12 scenarios) --");
    customOpt.value = "";
    if (!state.wasm.presetId) customOpt.selected = true;
    sel.appendChild(customOpt);

    const featuredIds = {
      "cosmos-sql-pushdown": "Cosmos SQL (Full Pushdown)",
      "cosmos-sql-strict-reject": "Cosmos ST_DISTANCE (Strict 400)",
      "ddb-pk-sk-pushdown": "DynamoDB Query (PK+SK)",
      "ddb-gsi-shadow": "DynamoDB GSI Shadow Index",
      "ddb-partiql-pk": "DynamoDB PartiQL",
      "cosmos-table-odata": "Table OData $filter",
      "sns-filter-pubsub": "SNS -> Pub/Sub Filter",
      "sb-sql-filter-pubsub": "Service Bus SQL",
    };

    presets.forEach(function (p) {
      const opt = el("option", "", "[" + p.mode + "] " + p.title);
      opt.value = p.id;
      if (p.id === state.wasm.presetId) opt.selected = true;
      sel.appendChild(opt);

      if (Object.prototype.hasOwnProperty.call(featuredIds, p.id)) {
        const chip = el("button", "preset-chip", featuredIds[p.id]);
        chip.type = "button";
        if (p.id === state.wasm.presetId) chip.classList.add("active");
        chip.addEventListener("click", function () {
          selectWasmPreset(p.id, true);
        });
        chips.appendChild(chip);
      }
    });
  }

  function addField(parent, id, labelText, value, isTextarea, rows) {
    const wrap = el("label", "wasm-field");
    wrap.appendChild(el("span", "", labelText));
    const ctrl = isTextarea ? el("textarea") : el("input");
    ctrl.id = id;
    if (isTextarea && rows) ctrl.rows = rows;
    ctrl.value =
      value === null || typeof value === "undefined"
        ? ""
        : typeof value === "string"
        ? value
        : JSON.stringify(value, null, 2);
    ctrl.addEventListener("input", function () {
      state.wasm.advancedTouched = true;
      updateAdvancedBadge();
    });
    wrap.appendChild(ctrl);
    parent.appendChild(wrap);
    return ctrl;
  }

  function updateAdvancedBadge() {
    const badge = document.getElementById("wasm-advanced-badge");
    if (!badge) return;
    if (state.wasm.advancedTouched) {
      badge.textContent = "Custom overrides active";
      return;
    }
    const p = state.wasm.activePresetObj;
    if (p && ((p.sampleDocs && p.sampleDocs.length > 0) || p.doc || p.attributes || p.message)) {
      badge.textContent = "Example params & sample data loaded";
      return;
    }
    badge.textContent = "Auto-inferred (click to customize)";
  }

  function renderAdvancedFields(mode, preset) {
    const form = document.getElementById("wasm-form-fields");
    if (!form) return;
    clearNode(form);
    const p = preset && preset.mode === mode ? preset : null;

    if (mode === "cosmos-sql") {
      const row = el("div", "wasm-field-row");
      addField(row, "wf-container", "Container ID", p ? p.containerId || "orders" : "orders", false);
      addField(row, "wf-pk", "PartitionKey (blank = cross-partition)", p ? p.partitionKey || "" : "", false);
      form.appendChild(row);
      addField(
        form,
        "wf-params",
        "SQL Parameters JSON (optional — unbound @params auto-fill)",
        p && p.params && Object.keys(p.params).length > 0 ? p.params : "",
        true,
        2
      );
      addField(
        form,
        "wf-docs",
        "Sample Cosmos Documents JSON Array (optional)",
        p && p.sampleDocs ? p.sampleDocs : "",
        true,
        4
      );
    } else if (mode === "ddb-expr") {
      const row = el("div", "wasm-field-row");
      addField(row, "wf-index", "IndexName Override (optional)", p ? p.indexName || "" : "", false);
      addField(row, "wf-limit", "Limit Override (0 = from query)", p && p.limit ? String(p.limit) : "", false);
      form.appendChild(row);
      addField(
        form,
        "wf-params",
        "Extra ExpressionAttributeValues JSON (optional — plain JSON or AttributeValue)",
        "",
        true,
        2
      );
      addField(
        form,
        "wf-names",
        "Extra ExpressionAttributeNames JSON (optional)",
        "",
        true,
        2
      );
      addField(
        form,
        "wf-schema",
        "Custom TableSchema JSON (optional — PK/SK/GSI auto-inferred)",
        p && p.tableSchema ? p.tableSchema : "",
        true,
        4
      );
      addField(
        form,
        "wf-docs",
        "Sample Plain JSON Items Array (optional)",
        p && p.sampleDocs ? p.sampleDocs : "",
        true,
        4
      );
    } else if (mode === "ddb-partiql") {
      addField(
        form,
        "wf-params",
        "Positional ? Parameters JSON Array (optional — auto-filled)",
        p && p.params && p.params.length > 0 ? p.params : "",
        true,
        2
      );
      addField(
        form,
        "wf-schema",
        "Custom TableSchema JSON (optional — table & PK auto-inferred)",
        p && p.tableSchema ? p.tableSchema : "",
        true,
        3
      );
      addField(
        form,
        "wf-docs",
        "Sample Plain JSON Items Array (optional)",
        p && p.sampleDocs ? p.sampleDocs : "",
        true,
        4
      );
    } else if (mode === "table-odata") {
      const row = el("div", "wasm-field-row");
      addField(row, "wf-table", "Table Name", p ? p.table || "shipments" : "shipments", false);
      addField(
        row,
        "wf-select",
        "$select Fields (comma-separated, optional)",
        p && p.selectFields ? p.selectFields.join(", ") : "",
        false
      );
      form.appendChild(row);
      addField(
        form,
        "wf-docs",
        "Sample Table Entities JSON Array (optional)",
        p && p.sampleDocs ? p.sampleDocs : "",
        true,
        4
      );
    } else if (mode === "cosmos-patch") {
      addField(
        form,
        "wf-doc",
        "Sample Input Document JSON Object (optional)",
        p && p.doc ? p.doc : "",
        true,
        3
      );
    } else if (mode === "sns-filter") {
      addField(
        form,
        "wf-scope",
        "FilterPolicyScope",
        p ? p.scope || "MessageAttributes" : "MessageAttributes",
        false
      );
      addField(
        form,
        "wf-attrs",
        "Sample MessageAttributes JSON (optional)",
        p && p.attributes ? p.attributes : "",
        true,
        4
      );
    } else if (mode === "sb-sql") {
      addField(form, "wf-action", "Service Bus SQL Action (optional)", p ? p.action || "" : "", false);
      addField(
        form,
        "wf-msg",
        "Sample Service Bus Message JSON (optional)",
        p && p.message ? p.message : "",
        true,
        4
      );
    }
    updateAdvancedBadge();
  }

  function readField(id) {
    const node = document.getElementById(id);
    return node ? node.value : "";
  }

  function parseOptionalJSONField(id, label) {
    const raw = readField(id).trim();
    if (!raw) return null;
    try {
      return JSON.parse(raw);
    } catch (err) {
      throw new Error("Invalid JSON in " + label + ": " + err.message);
    }
  }

  function selectWasmPreset(presetId, shouldRun) {
    const preset = getPresetById(presetId);
    const T = window.BridgeWasmTranslator;
    if (!preset || !T) return;
    state.wasm.presetId = preset.id;
    state.wasm.activePresetObj = preset;
    state.wasm.advancedTouched = false;
    state.wasm.dialect = "auto";

    const inputEl = document.getElementById("wasm-query-input");
    if (inputEl) {
      inputEl.value = T.formatPresetAsPrimaryInput(preset);
    }
    const descEl = document.getElementById("wasm-preset-description");
    if (descEl) {
      descEl.textContent = preset.description || "";
    }
    renderDialectBar();
    renderWasmPresetControls();
    renderAdvancedFields(preset.mode, preset);
    updateDetectedBadge();

    if (shouldRun) {
      runActiveWasmPreset();
    }
  }

  function clearWasmInput() {
    state.wasm.presetId = "";
    state.wasm.activePresetObj = null;
    state.wasm.advancedTouched = false;
    const inputEl = document.getElementById("wasm-query-input");
    if (inputEl) {
      inputEl.value = "";
      inputEl.focus();
    }
    const descEl = document.getElementById("wasm-preset-description");
    if (descEl) descEl.textContent = "";
    renderWasmPresetControls();
    renderAdvancedFields(effDialectForForm(), null);
    updateDetectedBadge();
  }

  async function ensureWasmKernel() {
    if (state.wasm.kernel) return state.wasm.kernel;
    if (!window.BridgeWasmTranslator) {
      throw new Error("wasm_translator.js failed to load");
    }
    setWasmStatus("Loading bridge-kernel.wasm.gz...", "");
    const kernel = await window.BridgeWasmTranslator.loadBridgeKernel();
    state.wasm.kernel = kernel;
    const kb = kernel.loadInfo && kernel.loadInfo.transferBytes
      ? (kernel.loadInfo.transferBytes / 1024).toFixed(0) + " KiB gz"
      : "loaded";
    const ms = kernel.loadInfo && typeof kernel.loadInfo.loadMs === "number"
      ? kernel.loadInfo.loadMs + " ms"
      : "";
    setWasmStatus("Wasm kernel active (" + kb + (ms ? ", " + ms : "") + ", 0 leaks)", "ready");
    return kernel;
  }

  function renderPushdownBanner(level, titleText, detailText) {
    const banner = document.getElementById("wasm-pushdown-banner");
    clearNode(banner);
    banner.className = "pushdown-banner level-" + level;
    banner.appendChild(el("strong", "", titleText + " — "));
    banner.appendChild(el("span", "", detailText));
  }

  function renderAssumptionsBar(assumptions) {
    const bar = document.getElementById("wasm-assumptions-bar");
    if (!bar) return;
    clearNode(bar);
    if (!assumptions || assumptions.length === 0) {
      bar.classList.add("hidden");
      return;
    }
    bar.classList.remove("hidden");
    const listWrap = el("div", "assumptions-list");
    listWrap.appendChild(el("strong", "", "Assumed defaults: "));
    assumptions.forEach(function (note) {
      listWrap.appendChild(el("span", "assumption-chip", note));
    });
    bar.appendChild(listWrap);

    const openBtn = el("button", "btn-secondary btn-sm", "Customize");
    openBtn.type = "button";
    openBtn.addEventListener("click", function () {
      const det = document.getElementById("wasm-advanced-details");
      if (det) {
        det.open = true;
        if (typeof det.scrollIntoView === "function") {
          det.scrollIntoView({ behavior: "smooth", block: "nearest" });
        }
      }
    });
    bar.appendChild(openBtn);
  }

  function updateReportBar(reportCtx) {
    const T = window.BridgeWasmTranslator;
    const bar = document.getElementById("wasm-report-bar");
    const link = document.getElementById("wasm-report-issue-link");
    const heading = document.getElementById("wasm-report-heading");
    if (!T || !bar || !link) return;

    const wasmSha =
      state.data && state.data.wasmKernel && state.data.wasmKernel.rawSha256
        ? state.data.wasmKernel.rawSha256
        : "";
    const report = T.buildIssueReport(Object.assign({ wasmSha256: wasmSha }, reportCtx || {}));
    state.wasm.lastReport = report;
    link.href = report.githubUrl;

    const isErr = Boolean(reportCtx && reportCtx.error);
    bar.classList.toggle("is-error", isErr);
    if (heading) {
      heading.textContent = isErr
        ? "Query rejected or failed — submit this directly as a GitHub Bug Report:"
        : "Unexpected GCP translation or pushdown plan? Submit it with 1 click:";
    }
  }

  function renderSplitCards(pushedLines, residualLines) {
    const grid = document.getElementById("wasm-pushdown-split");
    clearNode(grid);

    const left = el("div", "split-card split-card-pushed");
    left.appendChild(el("div", "split-card-title", "Pushed Down to Google Cloud Backend"));
    pushedLines.forEach(function (line) {
      left.appendChild(el("div", "split-kv", line));
    });
    grid.appendChild(left);

    const right = el("div", "split-card split-card-residual");
    right.appendChild(el("div", "split-card-title", "Residual Evaluation in Bridge / Wasm Kernel"));
    residualLines.forEach(function (line) {
      right.appendChild(el("div", "split-kv", line));
    });
    grid.appendChild(right);
  }

  function refreshGcpCodePreview() {
    const codeEl = document.getElementById("wasm-gcp-code");
    const T = window.BridgeWasmTranslator;
    if (!codeEl || !T) return;

    if (state.wasm.lastCustomResult) {
      const cr = state.wasm.lastCustomResult;
      if (state.wasm.previewTab === "raw") {
        codeEl.textContent = JSON.stringify(cr.raw, null, 2);
      } else {
        codeEl.textContent = cr.previewText;
      }
      return;
    }

    const comp = state.wasm.lastCompile;
    if (!comp) {
      codeEl.textContent = "Run a query to view the corresponding GCP backend query.";
      return;
    }
    if (state.wasm.previewTab === "firestore") {
      codeEl.textContent = T.buildFirestorePreview(comp);
    } else if (state.wasm.previewTab === "spanner") {
      codeEl.textContent = T.buildSpannerPreview(comp);
    } else if (state.wasm.previewTab === "bigtable") {
      codeEl.textContent = T.buildBigtablePreview(comp);
    } else {
      codeEl.textContent = JSON.stringify(comp, null, 2);
    }
  }

  function collectAdvancedOptions(detectedMode) {
    const usePresetDefaults =
      !state.wasm.advancedTouched &&
      state.wasm.activePresetObj &&
      state.wasm.activePresetObj.mode === detectedMode;
    const p = usePresetDefaults ? state.wasm.activePresetObj : null;

    const opts = { dialect: state.wasm.dialect };
    if (detectedMode === "cosmos-sql") {
      opts.containerId = readField("wf-container").trim() || (p ? p.containerId : "orders");
      opts.partitionKey = readField("wf-pk").trim();
      opts.partitionKeyPaths = p && p.partitionKeyPaths ? p.partitionKeyPaths : ["/tenantId"];
      opts.params = parseOptionalJSONField("wf-params", "SQL Parameters") || (p ? p.params : null);
      opts.sampleDocs = parseOptionalJSONField("wf-docs", "Sample Documents") || (p ? p.sampleDocs : []);
    } else if (detectedMode === "ddb-expr") {
      opts.indexName = readField("wf-index").trim();
      opts.limit = parseInt(readField("wf-limit").trim() || "0", 10) || 0;
      opts.names = parseOptionalJSONField("wf-names", "ExpressionAttributeNames");
      opts.params = parseOptionalJSONField("wf-params", "ExpressionAttributeValues");
      opts.tableSchema = parseOptionalJSONField("wf-schema", "TableSchema") || (p ? p.tableSchema : null);
      opts.sampleDocs = parseOptionalJSONField("wf-docs", "Sample Items") || (p ? p.sampleDocs : []);
    } else if (detectedMode === "ddb-partiql") {
      opts.params = parseOptionalJSONField("wf-params", "Parameters") || (p ? p.params : null);
      opts.tableSchema = parseOptionalJSONField("wf-schema", "TableSchema") || (p ? p.tableSchema : null);
      opts.sampleDocs = parseOptionalJSONField("wf-docs", "Sample Items") || (p ? p.sampleDocs : []);
    } else if (detectedMode === "table-odata") {
      opts.table = readField("wf-table").trim() || (p ? p.table : "shipments");
      const selStr = readField("wf-select").trim();
      opts.selectFields = selStr
        ? selStr.split(",").map(function (s) { return s.trim(); }).filter(Boolean)
        : p && p.selectFields
        ? p.selectFields
        : [];
      opts.sampleDocs = parseOptionalJSONField("wf-docs", "Sample Table Entities") || (p ? p.sampleDocs : []);
    } else if (detectedMode === "cosmos-patch") {
      opts.sampleDoc = parseOptionalJSONField("wf-doc", "Input Document") || (p ? p.doc : null);
    } else if (detectedMode === "sns-filter") {
      opts.scope = readField("wf-scope").trim() || (p ? p.scope : "MessageAttributes");
      opts.sampleAttrs = parseOptionalJSONField("wf-attrs", "Sample MessageAttributes") || (p ? p.attributes : null);
    } else if (detectedMode === "sb-sql") {
      opts.action = readField("wf-action").trim() || (p ? p.action : "");
      opts.sampleMessage = parseOptionalJSONField("wf-msg", "Sample Service Bus Message") || (p ? p.message : null);
    }
    return opts;
  }

  async function runActiveWasmPreset() {
    const T = window.BridgeWasmTranslator;
    const evalOut = document.getElementById("wasm-eval-output");
    const evalMeta = document.getElementById("wasm-eval-meta");
    if (!T) return;

    const rawText = readField("wasm-query-input");
    const detectedMode = T.detectQueryDialect(rawText, state.wasm.dialect);
    updateDetectedBadge();

    let prepared = null;
    try {
      const advOpts = collectAdvancedOptions(detectedMode);
      prepared = T.preparePastedQuery(rawText, advOpts);
      renderAssumptionsBar(prepared.assumptions);

      const kernel = await ensureWasmKernel();
      const t0 = typeof performance !== "undefined" ? performance.now() : Date.now();
      state.wasm.lastCompile = null;
      state.wasm.lastCustomResult = null;
      state.wasm.lastMode = prepared.mode;

      let pushdownSummary = "";

      if (
        prepared.mode === "ddb-expr" ||
        prepared.mode === "ddb-partiql" ||
        prepared.mode === "cosmos-sql" ||
        prepared.mode === "table-odata"
      ) {
        const comp = kernel.compileQuery(prepared.compileReq);
        state.wasm.lastCompile = comp;
        const cls = T.classifyPushdownStatus(comp);
        pushdownSummary = cls.label + ": " + cls.summary;
        renderPushdownBanner(cls.level, cls.label, cls.summary);

        const q = comp.pushdownPlan.query;
        const kr = q.keyRange || {};
        if (prepared.mode === "ddb-expr") {
          renderSplitCards(
            [
              "Target Collection: " + (q.collection || "(default)"),
              "KeyRange Prefix: " + (kr.prefixId || "(none)"),
              "KeyRange Bounds: startAt=" + JSON.stringify(kr.startAt) + ", endAt=" + JSON.stringify(kr.endAt) + ", endBefore=" + JSON.stringify(kr.endBefore),
              "Limit Pushed Down: " + String(comp.pushdownPlan.canPushLimit) + (kr.limit ? " (limit=" + kr.limit + ")" : ""),
            ],
            [
              "hasResidual: " + String(comp.hasResidual),
              "selectKind: " + comp.selectKind,
              "referencedFields (projection split): " + JSON.stringify(comp.referencedFields),
              "fallbackReason: " + (comp.pushdownPlan.fallbackReason || "(none)"),
              "maxScanDocs guard: " + String(q.maxScanDocs || 10000),
            ]
          );
        } else if (prepared.mode === "ddb-partiql") {
          renderSplitCards(
            [
              "Target Collection: " + (q.collection || "(default)"),
              "PartiQL PK Routing Prefix: " + (kr.prefixId || "(full scan)"),
              "Bounds: startAt=" + JSON.stringify(kr.startAt) + ", endBefore=" + JSON.stringify(kr.endBefore),
            ],
            [
              "hasResidual: " + String(comp.hasResidual),
              "selectKind: " + comp.selectKind,
              "referencedFields: " + JSON.stringify(comp.referencedFields),
              "fallbackReason: " + (comp.pushdownPlan.fallbackReason || "(none)"),
            ]
          );
        } else if (prepared.mode === "cosmos-sql") {
          renderSplitCards(
            [
              "Collection: " + (q.collection || prepared.compileReq.containerId),
              "Pushed Where Predicates (" + (q.filters || []).length + "): " +
                ((q.filters || []).length > 0
                  ? q.filters.map(function (f) { return f.path + " " + f.op + " " + JSON.stringify(f.value); }).join(" AND ")
                  : "(none)"),
              "OrderBy: " + ((q.orderBy || []).map(function (o) { return o.path + (o.descending ? " DESC" : " ASC"); }).join(", ") || "(default)"),
              "Limit Pushed: " + String(comp.pushdownPlan.canPushLimit),
            ],
            [
              "hasResidual: " + String(comp.hasResidual),
              "selectKind: " + comp.selectKind,
              "referencedFields: " + JSON.stringify(comp.referencedFields),
              "fallbackReason: " + (comp.pushdownPlan.fallbackReason || "(none)"),
            ]
          );
        } else {
          renderSplitCards(
            [
              "Collection: " + (q.collection || prepared.compileReq.table),
              "PartitionKey Prefix: " + (kr.prefixId || "(none)"),
              "RowKey Bounds: startAt=" + JSON.stringify(kr.startAt) + ", endAt=" + JSON.stringify(kr.endAt),
            ],
            [
              "hasResidual: " + String(comp.hasResidual),
              "selectKind: " + comp.selectKind,
              "selectFields: " + JSON.stringify(prepared.compileReq.selectFields || []),
              "referencedFields: " + JSON.stringify(comp.referencedFields),
            ]
          );
        }

        const sampleDocs = prepared.sampleDocs || [];
        if (sampleDocs.length > 0 && prepared.evalBaseReq) {
          const evalPayload = Object.assign({}, prepared.evalBaseReq, {
            docs: sampleDocs.map(function (d) {
              return new T.RawJsonValue(JSON.stringify(d));
            }),
          });
          const rawRes = kernel.evalResidualBatch(evalPayload);
          const shown =
            rawRes.kind === "indices"
              ? {
                  matchedCount: rawRes.indices.length,
                  matchedIndices: rawRes.indices,
                  matchedItems: rawRes.indices.map(function (i) { return sampleDocs[i]; }),
                }
              : rawRes;
          evalOut.textContent = JSON.stringify(shown, null, 2);
        } else {
          evalOut.textContent =
            "Query compiled cleanly! Expand Advanced Options to add optional sample JSON documents if you want to test live item matching.";
        }
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
      } else if (prepared.mode === "cosmos-patch") {
        const pr = prepared.patchReq;
        const patched = kernel.evalCosmosPatch({
          doc: new T.RawJsonValue(JSON.stringify(pr.doc)),
          condition: pr.condition,
          operations: pr.operations,
        });
        pushdownSummary = "Atomic Conditional JSON Patch Evaluated in Wasm";
        renderPushdownBanner(
          "full_pushdown",
          pushdownSummary,
          "Evaluated inside Firestore/Spanner ACID read-modify-write transaction with BigInt (>2^53) preservation."
        );
        renderSplitCards(
          [
            "Backend Execution: Firestore/Spanner RunTx (optimistic _etag check)",
            "Condition: " + (pr.condition || "(unconditional)"),
          ],
          ["Operations Applied: " + pr.operations.length, "BigInt Preservation: RawJSON exact int64"]
        );
        state.wasm.lastCustomResult = {
          previewText:
            "// GCP Execution: Atomic read-modify-write transaction in nosqlstore\n" +
            "store.RunTx(ctx, func(tx) {\n" +
            "  doc := tx.Get(collection, docID)\n" +
            "  patched := wasmKernel.EvalCosmosPatch(doc, condition, operations)\n" +
            "  tx.Put(collection, docID, patched)\n" +
            "})",
          raw: { before: pr.doc, after: patched },
        };
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(patched, null, 2);
      } else if (prepared.mode === "sns-filter") {
        const sr = prepared.snsReq;
        const compiled = kernel.evalSnsFilter({ op: "compile", policy: sr.policyStr, scope: sr.scope });
        const matched = kernel.evalSnsFilter({
          op: "match",
          policy: sr.policyStr,
          scope: sr.scope,
          attributes: sr.attributes,
        });
        if (compiled && compiled.ok && compiled.compiled) {
          pushdownSummary = "Pushed Down to Native GCP Pub/Sub Subscription Filter";
          renderPushdownBanner(
            "full_pushdown",
            pushdownSummary,
            "Zero wasted subscriber deliveries — compiled filter runs natively inside Google Cloud Pub/Sub."
          );
        } else {
          pushdownSummary = "Bridge-Side Residual Filter Evaluation";
          renderPushdownBanner(
            "residual_scan",
            pushdownSummary + " (Zero False Negatives)",
            "Policy uses constructs outside Pub/Sub's <=256B filter grammar (e.g. numeric ranges or MessageBody); safely evaluated in-bridge."
          );
        }
        renderSplitCards(
          [
            "Pub/Sub Native Filter Pushdown: " + String(Boolean(compiled && compiled.ok)),
            "Compiled Filter: " + ((compiled && compiled.compiled) || "(none — full bridge evaluation)"),
          ],
          ["Scope: " + sr.scope, "Sample Message Matched: " + String(Boolean(matched))]
        );
        state.wasm.lastCustomResult = {
          previewText:
            compiled && compiled.ok && compiled.compiled
              ? "# Terraform google_pubsub_subscription filter:\nfilter = " + JSON.stringify(compiled.compiled)
              : "# Pub/Sub filter omitted (evaluated in bridge Wasm kernel for 100% SNS fidelity):\n# Policy: " + sr.policyStr,
          raw: { compile: compiled, sampleMatch: matched },
        };
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(
          {
            pubsubPushdownOk: Boolean(compiled && compiled.ok),
            compiledPubSubFilter: (compiled && compiled.compiled) || "",
            sampleMessageMatched: Boolean(matched),
          },
          null,
          2
        );
      } else if (prepared.mode === "sb-sql") {
        const br = prepared.sbReq;
        const compiled = kernel.evalSbSqlFilter({ op: "compile", expr: br.expr });
        const matched = kernel.evalSbSqlFilter({ op: "match", expr: br.expr, message: br.message });
        const acted = br.action
          ? kernel.evalSbSqlFilter({ op: "action", action: br.action, message: br.message })
          : null;

        if (compiled && compiled.ok && compiled.compiled) {
          pushdownSummary = "Service Bus SQL Filter Pushed Down to GCP Pub/Sub";
          renderPushdownBanner(
            "full_pushdown",
            pushdownSummary,
            "Compiled to native Google Cloud Pub/Sub subscription filter + optional bridge-side SQL Action."
          );
        } else {
          pushdownSummary = "Bridge-Side Service Bus SQL Filter Evaluation";
          renderPushdownBanner(
            "residual_scan",
            pushdownSummary,
            "Expression uses predicates outside native Pub/Sub filter syntax; safely evaluated inside Wasm kernel."
          );
        }
        renderSplitCards(
          [
            "Pub/Sub Native Filter Pushdown: " + String(Boolean(compiled && compiled.ok)),
            "Compiled Filter: " + ((compiled && compiled.compiled) || "(bridge residual)"),
          ],
          [
            "Sample Message Matched: " + String(Boolean(matched)),
            "SQL Action Applied: " + (br.action ? "yes" : "none"),
          ]
        );
        state.wasm.lastCustomResult = {
          previewText:
            compiled && compiled.ok && compiled.compiled
              ? "# Terraform google_pubsub_subscription filter:\nfilter = " + JSON.stringify(compiled.compiled)
              : "# Evaluated in bridge Wasm kernel for full Azure Service Bus SQL92 fidelity:\n# Expression: " + br.expr,
          raw: { compile: compiled, sampleMatch: matched, afterAction: acted },
        };
        const dt = ((typeof performance !== "undefined" ? performance.now() : Date.now()) - t0).toFixed(2);
        evalMeta.textContent = "Wasm exec: " + dt + " ms | live_alloc_count: " + kernel.liveAllocCount();
        evalOut.textContent = JSON.stringify(
          {
            pubsubPushdownOk: Boolean(compiled && compiled.ok),
            compiledPubSubFilter: (compiled && compiled.compiled) || "",
            sampleMessageMatched: Boolean(matched),
            messageAfterAction: acted,
          },
          null,
          2
        );
      }

      refreshGcpCodePreview();
      updateReportBar({
        bridgeId: prepared.bridgeId,
        mode: prepared.mode,
        opName: prepared.opName,
        rawQuery: prepared.rawQuery,
        assumptions: prepared.assumptions,
        pushdownSummary: pushdownSummary,
      });
    } catch (err) {
      const isKernelErr = err && err.name === "BridgeKernelError";
      const isStrict = isKernelErr && err.errorOrigin === "bridge-semantic-strict";
      renderPushdownBanner(
        "unsupported",
        isStrict
          ? "Unsupported Construct — Rejected by BRIDGE_SEMANTIC_MODE=strict"
          : isKernelErr
          ? "Kernel Validation Error (" + err.code + ")"
          : "Input Error",
        (isKernelErr ? "HTTP " + err.httpStatus + (err.hasSubStatus ? " / SubStatus " + err.subStatus : "") + " [" + (err.errorOrigin || "kernel") + "]: " : "") +
          String(err && err.message ? err.message : err)
      );
      renderSplitCards(
        [
          "Pushdown Status: Blocked (0 backend reads issued)",
          "HTTP Status: " + (isKernelErr ? String(err.httpStatus) : "N/A"),
          "X-Bridge-Error-Origin: " + (isKernelErr ? err.errorOrigin || "(none)" : "client"),
        ],
        [
          "Error Code: " + (isKernelErr ? err.code : "ClientError"),
          "SubStatus: " + (isKernelErr && err.hasSubStatus ? String(err.subStatus) : "(none)"),
          "Behavior: Fail loud rather than silently returning incorrect query results.",
        ]
      );
      state.wasm.lastCustomResult = {
        previewText:
          "// Rejected cleanly before touching Firestore / Spanner / Bigtable:\n" +
          "// HTTP " + (isKernelErr ? err.httpStatus : 400) +
          (isKernelErr && err.hasSubStatus ? " (x-ms-substatus: " + err.subStatus + ")" : "") +
          "\n// X-Bridge-Error-Origin: " + (isKernelErr ? err.errorOrigin : "bridge-validation") +
          "\n// Message: " + String(err && err.message ? err.message : err),
        raw: isKernelErr
          ? {
              httpStatus: err.httpStatus,
              code: err.code,
              subStatus: err.subStatus,
              hasSubStatus: err.hasSubStatus,
              errorOrigin: err.errorOrigin,
              message: err.message,
            }
          : { error: String(err && err.message ? err.message : err) },
      };
      refreshGcpCodePreview();
      if (evalMeta) {
        evalMeta.textContent = state.wasm.kernel
          ? "live_alloc_count: " + state.wasm.kernel.liveAllocCount()
          : "";
      }
      if (evalOut) {
        evalOut.textContent = JSON.stringify(state.wasm.lastCustomResult.raw, null, 2);
      }
      const meta = (T.DIALECT_META && T.DIALECT_META[detectedMode]) || {};
      updateReportBar({
        bridgeId: (prepared && prepared.bridgeId) || meta.bridgeId || "aws-dynamodb",
        mode: (prepared && prepared.mode) || detectedMode,
        opName: (prepared && prepared.opName) || meta.opName || detectedMode,
        rawQuery: rawText,
        assumptions: prepared ? prepared.assumptions : [],
        error: isKernelErr ? err : { message: String(err && err.message ? err.message : err), errorOrigin: "client" },
      });
    }
  }

  // ---- Existing Full Matrix, 15-Slug Grid & Manifest Detail ----
  function operationMatches(op, bridge) {
    const f = state.filters;
    if (f.status !== "all" && op.status !== f.status) return false;
    if (f.plane !== "all" && op.plane !== f.plane) return false;
    if (f.search) {
      const q = f.search;
      const hay = [
        bridge.bridgeId,
        bridge.displayName,
        bridge.sourceService,
        bridge.canonicalSlugs.join(" "),
        bridge.terraformModules.join(" "),
        op.operation,
        op.subService,
        op.gcpMapping,
        op.notes || "",
        op.remediation || "",
      ]
        .join(" ")
        .toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  }

  function bridgeMatches(bridge) {
    const f = state.filters;
    if (f.tier !== "all" && bridge.tier !== f.tier) return false;
    if (f.cloud !== "all" && bridge.sourceCloud !== f.cloud) return false;
    if (f.auth !== "all") {
      const supported = (bridge.authModes && bridge.authModes.supportedModes) || [];
      if (!supported.includes(f.auth)) return false;
    }

    const matchingOps = bridge.operations.filter(function (op) {
      return operationMatches(op, bridge);
    });
    if (matchingOps.length > 0) return true;

    if (f.status === "all" && f.plane === "all" && f.search) {
      const metaHay = [
        bridge.bridgeId,
        bridge.displayName,
        bridge.sourceService,
        bridge.canonicalSlugs.join(" "),
        bridge.ports.join(" "),
        bridge.terraformModules.join(" "),
        bridge.envOverrides
          .map(function (e) { return e.variable + " " + e.sidecarDefaultValue; })
          .join(" "),
        bridge.wireProtocols
          .map(function (w) { return w.name + " " + w.transport; })
          .join(" "),
        JSON.stringify(bridge.sdkIdentifiers),
      ]
        .join(" ")
        .toLowerCase();
      return metaHay.includes(f.search);
    }

    return false;
  }

  function parseBridgeHash() {
    const h = window.location.hash || "";
    if (h.startsWith("#bridge=")) {
      try {
        return decodeURIComponent(h.slice("#bridge=".length));
      } catch (_err) {
        return null;
      }
    }
    return null;
  }

  function selectBridge(bridgeId, updateHash) {
    state.selectedBridgeId = bridgeId;
    if (updateHash && window.history && window.history.replaceState) {
      window.history.replaceState(null, "", "#bridge=" + encodeURIComponent(bridgeId));
    }
    renderAll();
  }

  function renderSlugGrid(visibleBridgeIds) {
    const grid = document.getElementById("canonical-slugs-grid");
    clearNode(grid);

    state.data.canonicalSlugs.forEach(function (entry) {
      const btn = el("button", "slug-chip");
      btn.type = "button";
      if (state.selectedBridgeId === entry.bridgeId) {
        btn.classList.add("active");
      }
      if (!visibleBridgeIds.has(entry.bridgeId)) {
        btn.style.opacity = "0.5";
      }

      const top = el("div", "slug-chip-top");
      top.appendChild(el("span", "slug-title", entry.slug));
      top.appendChild(makeBadge(entry.tier, entry.tier));
      btn.appendChild(top);

      const portsText = entry.ports.map(function (p) { return ":" + p; }).join(", ");
      btn.appendChild(
        el("div", "slug-meta", entry.sourceCloud + " | ports " + portsText + " | manifest: " + entry.bridgeId)
      );

      btn.addEventListener("click", function () {
        selectBridge(entry.bridgeId, true);
      });
      grid.appendChild(btn);
    });
  }

  function renderManifestList(filteredBridges) {
    const list = document.getElementById("manifest-list");
    clearNode(list);

    if (filteredBridges.length === 0) {
      list.appendChild(el("li", "muted-note", "No bridge manifests match the current filters."));
      return;
    }

    filteredBridges.forEach(function (bridge) {
      const li = el("li");
      const btn = el("button", "manifest-item-btn");
      btn.type = "button";
      if (bridge.bridgeId === state.selectedBridgeId) {
        btn.classList.add("active");
      }

      btn.appendChild(el("div", "manifest-item-title", bridge.bridgeId));
      const sub = el("div", "manifest-item-sub");
      sub.appendChild(makeBadge(bridge.tier, bridge.tier));
      sub.appendChild(makeBadge(bridge.sourceCloud, "neutral"));
      const matchedOps = bridge.operations.filter(function (op) {
        return operationMatches(op, bridge);
      }).length;
      sub.appendChild(el("span", "", matchedOps + "/" + bridge.operationCount + " ops"));
      btn.appendChild(sub);

      btn.addEventListener("click", function () {
        selectBridge(bridge.bridgeId, true);
      });
      li.appendChild(btn);
      list.appendChild(li);
    });
  }

  function renderDetail(bridge) {
    const container = document.getElementById("bridge-detail");
    clearNode(container);

    if (!bridge) {
      container.appendChild(
        el("p", "muted-note", "No matching bridge selected. Adjust filters or reset to inspect all 11 manifests.")
      );
      return;
    }

    const header = el("div", "panel-header");
    const titleWrap = el("div");
    titleWrap.appendChild(el("h2", "", bridge.displayName));
    titleWrap.appendChild(
      el(
        "p",
        "muted-note",
        "bridgeId: " +
          bridge.bridgeId +
          " | service: " +
          bridge.sourceService +
          " | slugs: " +
          bridge.canonicalSlugs.join(", ")
      )
    );
    header.appendChild(titleWrap);

    const badges = el("div", "status-legend");
    badges.style.marginTop = "0";
    badges.appendChild(makeBadge(bridge.tier, bridge.tier));
    badges.appendChild(makeBadge(bridge.sourceCloud, "neutral"));
    badges.appendChild(makeBadge(bridge.authModes.defaultMode, "neutral"));
    badges.appendChild(makeBadge("lifecycle:" + (bridge.lifecycleStatus || "active"), "neutral"));
    header.appendChild(badges);
    container.appendChild(header);

    const metaCards = el("div", "meta-cards");

    const tfCard = el("div", "meta-card");
    tfCard.appendChild(el("strong", "", "Terraform Modules & Specs"));
    tfCard.appendChild(el("div", "", "Modules: " + bridge.terraformModules.join(", ")));
    tfCard.appendChild(el("div", "", "Specs: " + bridge.specPaths.join(", ")));
    if (bridge.category0Target) {
      const c0 =
        typeof bridge.category0Target === "string"
          ? bridge.category0Target
          : bridge.category0Target.targetService + " (" + bridge.category0Target.guidePath + ")";
      tfCard.appendChild(el("div", "", "Category 0 Target: " + c0));
    }
    metaCards.appendChild(tfCard);

    const authCard = el("div", "meta-card");
    authCard.appendChild(el("strong", "", "Identity & 4-Layer Audit"));
    authCard.appendChild(
      el(
        "div",
        "",
        "Default: " +
          bridge.authModes.defaultMode +
          " (supported: " +
          bridge.authModes.supportedModes.join(", ") +
          ")"
      )
    );
    authCard.appendChild(
      el(
        "div",
        "",
        "Audit: " + bridge.authModes.auditSchemaVersion + " (" + bridge.authModes.defaultAuditProfile + ")"
      )
    );
    authCard.appendChild(el("div", "muted-note", bridge.authModes.callerVerificationMechanism));
    metaCards.appendChild(authCard);

    const gcpCard = el("div", "meta-card");
    gcpCard.appendChild(el("strong", "", "GCP Targets & Schema Mode"));
    gcpCard.appendChild(
      el(
        "div",
        "",
        "Default Data Mode: " +
          bridge.gcpTargets.defaultDataMode +
          " | Strict Envelope Opt-In: " +
          String(bridge.gcpTargets.strictEnvelopeOptIn)
      )
    );
    gcpCard.appendChild(
      el(
        "div",
        "",
        "Default Profile: " +
          bridge.gcpTargets.defaultProfile.name +
          " (" +
          bridge.gcpTargets.defaultProfile.gcpServices.join(", ") +
          ")"
      )
    );
    metaCards.appendChild(gcpCard);
    container.appendChild(metaCards);

    // Wire protocols & Env overrides
    const wireSec = el("div", "detail-section");
    wireSec.appendChild(el("h3", "", "Wire Protocols & Environment Overrides"));
    const wireTableWrap = el("div", "table-wrap");
    const wireTable = el("table");
    const wireHead = el("thead");
    const wireHr = el("tr");
    ["Protocol", "Cloud", "Transport", "Port", "Routing Match"].forEach(function (h) {
      wireHr.appendChild(el("th", "", h));
    });
    wireHead.appendChild(wireHr);
    wireTable.appendChild(wireHead);
    const wireBody = el("tbody");
    bridge.wireProtocols.forEach(function (wp) {
      const tr = el("tr");
      tr.appendChild(el("td", "", wp.name));
      tr.appendChild(el("td", "", wp.sourceCloud));
      tr.appendChild(el("td", "", wp.transport));
      tr.appendChild(el("td", "", ":" + wp.defaultSidecarPort));
      tr.appendChild(el("td", "", wp.routingMatch));
      wireBody.appendChild(tr);
    });
    wireTable.appendChild(wireBody);
    wireTableWrap.appendChild(wireTable);
    wireSec.appendChild(wireTableWrap);

    const envTableWrap = el("div", "table-wrap");
    envTableWrap.style.marginTop = "0.75rem";
    const envTable = el("table");
    const envHead = el("thead");
    const envHr = el("tr");
    ["Environment Variable", "Default Value", "Required", "Description"].forEach(function (h) {
      envHr.appendChild(el("th", "", h));
    });
    envHead.appendChild(envHr);
    envTable.appendChild(envHead);
    const envBody = el("tbody");
    bridge.envOverrides.forEach(function (ev) {
      const tr = el("tr");
      const varTd = el("td");
      varTd.appendChild(el("code", "", ev.variable));
      tr.appendChild(varTd);
      const valTd = el("td");
      valTd.appendChild(el("code", "", ev.sidecarDefaultValue));
      tr.appendChild(valTd);
      tr.appendChild(el("td", "", ev.required ? "yes" : "optional"));
      tr.appendChild(el("td", "", ev.description));
      envBody.appendChild(tr);
    });
    envTable.appendChild(envBody);
    envTableWrap.appendChild(envTable);
    wireSec.appendChild(envTableWrap);
    container.appendChild(wireSec);

    // 5-Language Stage 2 SDK matrix
    const sdkSec = el("div", "detail-section");
    sdkSec.appendChild(el("h3", "", "Stage 2 5-Language SDK Coordinates"));
    const sdkWrap = el("div", "table-wrap");
    const sdkTable = el("table");
    const sdkHead = el("thead");
    const sdkHr = el("tr");
    ["Language", "Stage 2 Package", "Escape Hatch", "Source Packages Detected"].forEach(function (h) {
      sdkHr.appendChild(el("th", "", h));
    });
    sdkHead.appendChild(sdkHr);
    sdkTable.appendChild(sdkHead);
    const sdkBody = el("tbody");
    ["python", "typescript", "java", "csharp", "go"].forEach(function (lang) {
      const spec = bridge.sdkIdentifiers[lang];
      const tr = el("tr");
      tr.appendChild(el("td", "", lang));
      const pkgTd = el("td");
      pkgTd.appendChild(el("code", "", spec.stage2WrapperPackage));
      tr.appendChild(pkgTd);
      const escTd = el("td");
      escTd.appendChild(el("code", "", spec.nativeEscapeHatchType));
      tr.appendChild(escTd);
      tr.appendChild(el("td", "", spec.packageNames.join(", ")));
      sdkBody.appendChild(tr);
    });
    sdkTable.appendChild(sdkBody);
    sdkWrap.appendChild(sdkTable);
    sdkSec.appendChild(sdkWrap);
    container.appendChild(sdkSec);

    // Operations matrix
    const opSec = el("div", "detail-section");
    const filteredOps = bridge.operations.filter(function (op) {
      return operationMatches(op, bridge);
    });
    const opsToShow = filteredOps.length > 0 ? filteredOps : bridge.operations;
    opSec.appendChild(
      el(
        "h3",
        "",
        "Operations Compatibility Matrix (" + opsToShow.length + " shown / " + bridge.operationCount + " total)"
      )
    );
    const opWrap = el("div", "table-wrap");
    const opTable = el("table");
    const opHead = el("thead");
    const opHr = el("tr");
    ["Operation", "Sub-Service", "Plane", "Status", "GCP Mapping & Notes"].forEach(function (h) {
      opHr.appendChild(el("th", "", h));
    });
    opHead.appendChild(opHr);
    opTable.appendChild(opHead);
    const opBody = el("tbody");
    opsToShow.forEach(function (op) {
      const tr = el("tr");
      const nameTd = el("td");
      nameTd.appendChild(el("code", "", op.operation));
      tr.appendChild(nameTd);
      tr.appendChild(el("td", "", op.subService));
      tr.appendChild(el("td", "", op.plane));
      const stTd = el("td");
      stTd.appendChild(makeBadge(op.status, op.status));
      tr.appendChild(stTd);
      const mapTd = el("td");
      mapTd.appendChild(el("div", "", op.gcpMapping));
      if (op.notes) {
        mapTd.appendChild(el("div", "muted-note", op.notes));
      }
      if (op.remediation) {
        mapTd.appendChild(el("div", "muted-note", "Remediation: " + op.remediation));
      }
      tr.appendChild(mapTd);
      opBody.appendChild(tr);
    });
    opTable.appendChild(opBody);
    opWrap.appendChild(opTable);
    opSec.appendChild(opWrap);
    container.appendChild(opSec);

    // Known Limitations & Scaling Alerts
    const limSec = el("div", "detail-section");
    limSec.appendChild(el("h3", "", "Known Limitations & Scaling Alerts"));
    bridge.knownLimitations.forEach(function (lim) {
      const card = el("div", "alert-item sev-" + lim.severity);
      card.appendChild(el("strong", "", "[" + lim.id + " | " + lim.severity + "] " + lim.summary));
      card.appendChild(el("div", "", lim.detail));
      card.appendChild(el("div", "muted-note", "Mitigation: " + lim.mitigation));
      limSec.appendChild(card);
    });
    bridge.scalingAlerts.forEach(function (sa) {
      const card = el("div", "alert-item sev-" + sa.severity);
      card.appendChild(el("strong", "", "[" + sa.id + " | " + sa.severity + "] " + sa.title));
      card.appendChild(el("div", "", "Quota/Limit: " + sa.gcpLimitOrQuota));
      card.appendChild(el("div", "muted-note", "Recommendation: " + sa.recommendation));
      limSec.appendChild(card);
    });
    container.appendChild(limSec);
  }

  function renderAll() {
    if (!state.data) return;

    const filteredBridges = state.data.bridges.filter(bridgeMatches);
    const visibleBridgeIds = new Set(
      filteredBridges.map(function (b) { return b.bridgeId; })
    );

    if (!state.selectedBridgeId || !visibleBridgeIds.has(state.selectedBridgeId)) {
      state.selectedBridgeId = filteredBridges.length > 0 ? filteredBridges[0].bridgeId : null;
    }

    const totalMatchingOps = filteredBridges.reduce(function (acc, b) {
      return acc + b.operations.filter(function (op) { return operationMatches(op, b); }).length;
    }, 0);

    const summaryEl = document.getElementById("filter-result-summary");
    summaryEl.textContent =
      "Showing " +
      filteredBridges.length +
      " of " +
      state.data.summary.manifestCount +
      " manifests (" +
      totalMatchingOps +
      " matching operations across " +
      state.data.summary.totalOperations +
      " total)";

    renderSlugGrid(visibleBridgeIds);
    renderManifestList(filteredBridges);

    const activeBridge =
      filteredBridges.find(function (b) { return b.bridgeId === state.selectedBridgeId; }) || null;
    renderDetail(activeBridge);
  }

  function bindControls() {
    // Cloud component tabs
    document.querySelectorAll("[data-cloud-tab]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        state.cloudTab = btn.getAttribute("data-cloud-tab") || "all";
        document.querySelectorAll("[data-cloud-tab]").forEach(function (b) {
          const active = b === btn;
          b.classList.toggle("active", active);
          b.setAttribute("aria-selected", active ? "true" : "false");
        });
        renderComponentCards();
        renderComponentExplorer();
      });
    });

    const jumpWasm = document.getElementById("jump-wasm-btn");
    if (jumpWasm) {
      jumpWasm.addEventListener("click", function () {
        const sec = document.getElementById("wasm-translator-section");
        if (sec && typeof sec.scrollIntoView === "function") {
          sec.scrollIntoView({ behavior: "smooth", block: "start" });
        }
        runActiveWasmPreset();
      });
    }

    const opSearchEl = document.getElementById("op-search-input");
    const opStatusEl = document.getElementById("op-status-select");
    if (opSearchEl) {
      opSearchEl.addEventListener("input", function () {
        state.opSearch = opSearchEl.value;
        renderComponentExplorer();
      });
    }
    if (opStatusEl) {
      opStatusEl.addEventListener("change", function () {
        state.opStatus = opStatusEl.value;
        renderComponentExplorer();
      });
    }

    // Wasm translator controls
    const presetSel = document.getElementById("wasm-preset-select");
    if (presetSel) {
      presetSel.addEventListener("change", function () {
        if (presetSel.value) {
          selectWasmPreset(presetSel.value, true);
        }
      });
    }
    const queryInput = document.getElementById("wasm-query-input");
    if (queryInput) {
      let lastRenderedAdvMode = effDialectForForm();
      queryInput.addEventListener("input", function () {
        // When the user pastes or edits their own query, detach stale preset state so
        // auto-inference cleanly analyzes the pasted query without leftover preset params/docs.
        if (state.wasm.presetId) {
          state.wasm.presetId = "";
          state.wasm.activePresetObj = null;
          state.wasm.advancedTouched = false;
          const descEl = document.getElementById("wasm-preset-description");
          if (descEl) descEl.textContent = "";
          renderWasmPresetControls();
          renderAdvancedFields(effDialectForForm(), null);
        } else {
          const nextMode = effDialectForForm();
          if (nextMode !== lastRenderedAdvMode && !state.wasm.advancedTouched) {
            renderAdvancedFields(nextMode, null);
          }
        }
        lastRenderedAdvMode = effDialectForForm();
        updateDetectedBadge();
      });
      queryInput.addEventListener("keydown", function (ev) {
        if ((ev.ctrlKey || ev.metaKey) && ev.key === "Enter") {
          ev.preventDefault();
          runActiveWasmPreset();
        }
      });
    }
    const clearBtn = document.getElementById("wasm-clear-btn");
    if (clearBtn) {
      clearBtn.addEventListener("click", function () {
        clearWasmInput();
      });
    }
    const runBtn = document.getElementById("wasm-run-btn");
    if (runBtn) {
      runBtn.addEventListener("click", function () {
        runActiveWasmPreset();
      });
    }
    const copyReproBtn = document.getElementById("wasm-copy-repro-btn");
    if (copyReproBtn) {
      copyReproBtn.addEventListener("click", function () {
        const rep = state.wasm.lastReport;
        if (!rep || !rep.reproJson) return;
        if (navigator.clipboard && typeof navigator.clipboard.writeText === "function") {
          navigator.clipboard.writeText(rep.reproJson).then(function () {
            const orig = copyReproBtn.textContent;
            copyReproBtn.textContent = "Copied!";
            setTimeout(function () {
              copyReproBtn.textContent = orig;
            }, 1500);
          });
        }
      });
    }
    document.querySelectorAll("[data-preview-tab]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        state.wasm.previewTab = btn.getAttribute("data-preview-tab") || "firestore";
        document.querySelectorAll("[data-preview-tab]").forEach(function (b) {
          b.classList.toggle("active", b === btn);
        });
        refreshGcpCodePreview();
      });
    });

    // Global matrix filters
    const searchEl = document.getElementById("search-input");
    const tierEl = document.getElementById("filter-tier");
    const cloudEl = document.getElementById("filter-cloud");
    const statusEl = document.getElementById("filter-status");
    const planeEl = document.getElementById("filter-plane");
    const authEl = document.getElementById("filter-auth");
    const resetEl = document.getElementById("reset-filters");

    searchEl.addEventListener("input", function () {
      state.filters.search = searchEl.value.trim().toLowerCase();
      renderAll();
    });
    tierEl.addEventListener("change", function () {
      state.filters.tier = tierEl.value;
      renderAll();
    });
    cloudEl.addEventListener("change", function () {
      state.filters.cloud = cloudEl.value;
      renderAll();
    });
    statusEl.addEventListener("change", function () {
      state.filters.status = statusEl.value;
      renderAll();
    });
    planeEl.addEventListener("change", function () {
      state.filters.plane = planeEl.value;
      renderAll();
    });
    authEl.addEventListener("change", function () {
      state.filters.auth = authEl.value;
      renderAll();
    });
    resetEl.addEventListener("click", function () {
      searchEl.value = "";
      tierEl.value = "all";
      cloudEl.value = "all";
      statusEl.value = "all";
      planeEl.value = "all";
      authEl.value = "all";
      state.filters = {
        search: "",
        tier: "all",
        cloud: "all",
        status: "all",
        plane: "all",
        auth: "all",
      };
      renderAll();
    });
  }
""" + render_docs_portal_js() + r"""
  function init() {
    bindControls();
    selectWasmPreset(state.wasm.presetId, false);

    fetch("./data.json")
      .then(function (resp) {
        if (!resp.ok) {
          throw new Error("HTTP " + resp.status + " loading ./data.json");
        }
        return resp.json();
      })
      .then(function (data) {
        state.data = data;
        document.getElementById("kpi-manifests").textContent = String(data.summary.manifestCount);
        document.getElementById("kpi-slugs").textContent = String(data.summary.canonicalSlugCount);
        document.getElementById("kpi-ops").textContent = String(data.summary.totalOperations);
        const compKpi = document.getElementById("kpi-components");
        if (compKpi && data.summary.cloudComponentCount) {
          compKpi.textContent = String(data.summary.cloudComponentCount);
        }

        const hashId = parseBridgeHash();
        const hasHashMatch =
          hashId &&
          data.bridges.some(function (b) { return b.bridgeId === hashId; });
        state.selectedBridgeId = hasHashMatch
          ? hashId
          : data.bridges.length > 0
          ? data.bridges[0].bridgeId
          : null;

        if (data.cloudComponents && data.cloudComponents.length > 0) {
          const matchingComp = data.cloudComponents.find(function (c) {
            return c.bridgeId === state.selectedBridgeId;
          });
          state.selectedComponentId = matchingComp
            ? matchingComp.componentId
            : data.cloudComponents[0].componentId;
        }

        renderComponentCards();
        renderComponentExplorer();
        renderAll();
        initDocsPortalShell();
      })
      .catch(showLoadError);
  }

  document.addEventListener("DOMContentLoaded", init);
})();
"""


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
    gz = gzip.compress(raw, compresslevel=9, mtime=0)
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

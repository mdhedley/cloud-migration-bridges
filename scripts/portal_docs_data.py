"""Ground-truth documentation & Terraform metadata builder for the docs portal.

Extracts real Terraform variables/outputs from terraform/modules/*, combines them
with manifest-derived bridge specs and curated architectural guides (Quickstart
Hero Demos, 3 Auth Paths, 15 Component Specs, Terraform Topologies & Entry Points,
and Day-2 Operations), and returns a deterministic JSON-serializable payload for
docs/portal/data.json.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

GITHUB_REPO_URL = "https://github.com/mdhedley/cloud-migration-bridges"
GITHUB_BLOB_BASE = f"{GITHUB_REPO_URL}/blob/main"
RELEASE_TAG = "v0.5.1"

CANONICAL_18_INPUT_NAMES: tuple[str, ...] = (
    "project_id",
    "region",
    "name_prefix",
    "deployment_topology",
    "auth_mode",
    "workforce_identity_pool_id",
    "oidc_jwks_uri",
    "oidc_issuer",
    "sts_session_kms_key_id",
    "audit_profile",
    "immutable_audit_retention_days",
    "backend_profile",
    "schema_mode",
    "auto_provision_dev",
    "workload_sa_email",
    "bridge_image_tag",
    "vpc_network_id",
    "labels",
)

CANONICAL_6_OUTPUT_NAMES: tuple[str, ...] = (
    "app_env_vars",
    "cloud_run_sidecar_container",
    "k8s_native_sidecar_spec",
    "internal_service_uri",
    "stage2_sdk_config",
    "gcp_resource_ids",
)

_BLOCK_START_RE = re.compile(r'^(variable|output)\s+"([A-Za-z0-9_-]+)"\s*\{\s*$')
_DESC_RE = re.compile(r'^\s*description\s*=\s*"((?:[^"\\]|\\.)*)"\s*$')
_TYPE_RE = re.compile(r"^\s*type\s*=\s*(.+?)\s*$")
_DEFAULT_RE = re.compile(r"^\s*default\s*=\s*(.+?)\s*$")
_CONTAINS_RE = re.compile(r'contains\(\s*\[([^\]]+)\]\s*,\s*var\.backend_profile\s*\)')


def _extract_hcl_blocks(tf_path: Path, expected_kind: str) -> list[dict[str, Any]]:
    """Deterministically parse top-level variable/output blocks from a .tf file."""
    if not tf_path.is_file():
        return []
    lines = tf_path.read_text(encoding="utf-8").splitlines()
    results: list[dict[str, Any]] = []
    idx = 0
    total = len(lines)

    while idx < total:
        match = _BLOCK_START_RE.match(lines[idx])
        if not match or match.group(1) != expected_kind:
            idx += 1
            continue

        name = match.group(2)
        depth = lines[idx].count("{") - lines[idx].count("}")
        body_lines: list[str] = []
        idx += 1
        while idx < total and depth > 0:
            line = lines[idx]
            depth += line.count("{") - line.count("}")
            if depth > 0:
                body_lines.append(line)
            idx += 1

        description = ""
        var_type = ""
        default_val: str | None = None
        has_default = False
        allowed_profiles: list[str] = []

        for b_idx, bline in enumerate(body_lines):
            if not description:
                dm = _DESC_RE.match(bline)
                if dm:
                    description = dm.group(1).replace('\\"', '"')
            if expected_kind == "variable":
                if not var_type:
                    tm = _TYPE_RE.match(bline)
                    if tm:
                        raw_t = tm.group(1).strip()
                        if raw_t.endswith("(") or raw_t.endswith("{"):
                            # Summarize complex structured HCL types cleanly.
                            var_type = raw_t.rstrip("({").strip() + "(...)"
                        else:
                            var_type = raw_t
                if not has_default:
                    defm = _DEFAULT_RE.match(bline)
                    if defm:
                        has_default = True
                        raw_def = defm.group(1).strip()
                        if raw_def in ("{", "["):
                            # Check if single-line or multi-line literal.
                            next_line = body_lines[b_idx + 1].strip() if b_idx + 1 < len(body_lines) else ""
                            if (raw_def == "{" and next_line == "}") or (raw_def == "[" and next_line == "]"):
                                default_val = "{}" if raw_def == "{" else "[]"
                            else:
                                default_val = "{ ... }" if raw_def == "{" else "[ ... ]"
                        else:
                            default_val = raw_def
                if name == "backend_profile":
                    cm = _CONTAINS_RE.search(bline)
                    if cm:
                        allowed_profiles = re.findall(r'"([^"]+)"', cm.group(1))

        entry: dict[str, Any] = {
            "name": name,
            "description": description,
        }
        if expected_kind == "variable":
            entry["type"] = var_type or "any"
            entry["required"] = not has_default
            entry["default"] = None if not has_default else default_val
            if allowed_profiles:
                entry["allowedValues"] = allowed_profiles
        results.append(entry)

    return results


# Curated per-bridge architectural enrichment (merged with live manifest & Terraform data).
BRIDGE_ARCHITECTURAL_SPECS: dict[str, dict[str, Any]] = {
    "aws-dynamodb": {
        "shortTitle": "AWS DynamoDB + Streams",
        "category": "NoSQL & Key-Value",
        "primaryGcpTarget": "Firestore Enterprise (Default) · Cloud Spanner · Cloud Bigtable",
        "stage2Tier": "tier-a-wasm",
        "stage2Label": "Tier-A (Shared Go 1.24 Wasm Kernel)",
        "apiComponentIds": ["aws-dynamodb"],
        "defaultPresetId": "ddb-pk-sk-pushdown",
        "summary": (
            "Wire-compatible AWS DynamoDB JSON/CBOR gateway with KeyRange SK pushdown, "
            "atomic sparse GSI shadow indexes (__idx__<table>__<index>), PartiQL routing, "
            "transactional writes, TTL expiry, and DynamoDB Streams backed by Firestore, Spanner, or Bigtable."
        ),
        "capabilities": [
            "Single-item CRUD, BatchGetItem/BatchWriteItem, TransactWriteItems/TransactGetItems",
            "KeyConditionExpression SK range pushdown (begins_with, BETWEEN, >=, <=) + Limit pushdown",
            "Atomic sparse GSI shadow collections (__idx__<table>__<index>) with projection enforcement",
            "PartiQL ExecuteStatement/BatchExecuteStatement routed through the canonical Go 1.24 Wasm kernel",
            "BILINGUAL_NATIVE storage writes clean Firestore/Spanner/Bigtable schemas readable by native Stage 3 apps",
        ],
        "scalingNotes": [
            "Default binaries include Firestore + Memory; compile with -tags nosql_multi_backend for Cloud Spanner & Bigtable.",
            "Set BRIDGE_MAX_RESIDUAL_SCAN_DOCS to bound unindexed Scan read amplification in production.",
            "Hot partition keys can be distributed on Bigtable/Firestore via hash_prefix_buckets.",
        ],
        "tfResources": [
            "Firestore Enterprise DB / fields / composite indexes (default)",
            "Optional Cloud Spanner instance/DB or Cloud Bigtable instance/table",
            "Least-privilege workload SA IAM + Layer 4 bridge.audit.v1 sink",
        ],
        "tfExample": """module "dynamodb_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"          # or "cloud_run_internal" | "resources_only"
  auth_mode           = "FEDERATED_PRINCIPAL"   # default zero-static-secret mode
  backend_profile     = "firestore-native"      # or "cloud-spanner" | "cloud-bigtable"
  workload_sa_email   = google_service_account.orders_app.email

  workforce_identity_pool_id = var.workforce_identity_pool_id
  oidc_jwks_uri              = var.oidc_jwks_uri
  oidc_issuer                = var.oidc_issuer
  sts_session_kms_key_id     = var.sts_session_kms_key_id

  tables = [
    {
      name          = "Orders"
      hash_key      = "pk"
      range_key     = "sk"
      ttl_attribute = "expires_at"
      global_secondary_indexes = [
        { name = "StatusIdx", hash_key = "status", range_key = "created_at" }
      ]
    }
  ]
}""",
    },
    "azure-cosmos-nosql": {
        "shortTitle": "Azure Cosmos DB (NoSQL, Table & Change Feed)",
        "category": "NoSQL & Key-Value",
        "primaryGcpTarget": "Firestore Enterprise (Default) · Cloud Spanner · Cloud Bigtable",
        "stage2Tier": "tier-a-wasm",
        "stage2Label": "Tier-A (Shared Go 1.24 Wasm Kernel)",
        "apiComponentIds": ["azure-cosmos-nosql"],
        "defaultPresetId": "cosmos-sql-pushdown",
        "summary": (
            "Native HTTPS Cosmos DB Gateway-mode bridge supporting Cosmos SQL queries with predicate pushdown, "
            "JSON Patch (conditional & unconditional), TransactionalBatch, Change Feed, and Azure Table OData."
        ),
        "capabilities": [
            "Cosmos SQL AST compiler with WherePath/JSON_VALUE pushdown to Firestore/Spanner/Bigtable",
            "Conditional & unconditional Cosmos JSON Patch (add, set, replace, remove, incr)",
            "Azure Table Storage OData $filter translation and PartitionKey/RowKey range pushdown",
            "Automatic large-item overflow chunking (AUTO_CHUNK) for 2 MB Cosmos docs exceeding Firestore's 1 MiB limit",
            "Native HTTPS/TLS listener serving /_explorer/emulator.pem for unmodified Azure SDK trust",
        ],
        "scalingNotes": [
            "Always configure Azure Cosmos SDKs in Gateway mode (Direct TCP/RNTBD mode is unsupported by HTTP gateways).",
            "Unsupported spatial/UDF constructs (e.g. ST_DISTANCE) fail closed with 400 + X-Bridge-Error-Origin: bridge-semantic-strict.",
            "Compile with -tags nosql_multi_backend when targeting Cloud Spanner or Cloud Bigtable.",
        ],
        "tfResources": [
            "Firestore Enterprise DB / indexes (default) or Cloud Spanner / Cloud Bigtable",
            "Container & Azure Table metadata + least-privilege IAM + Layer 4 audit sink",
        ],
        "tfExample": """module "cosmos_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/azure-cosmos-nosql?ref=v0.5.1"

  project_id               = var.project_id
  region                   = var.region
  deployment_topology      = "sidecar_spec"
  auth_mode                = "FEDERATED_PRINCIPAL"
  backend_profile          = "firestore-native" # or "cloud-spanner" | "cloud-bigtable"
  large_item_overflow_mode = "AUTO_CHUNK"       # or "REJECT_413"
  workload_sa_email        = google_service_account.cosmos_app.email

  oidc_jwks_uri = "https://login.microsoftonline.com/${var.entra_tenant_id}/discovery/v2.0/keys"
  oidc_issuer   = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"

  databases = {
    shop = {
      containers = {
        orders = { partition_key_paths = ["/tenantId"] }
      }
    }
  }
}""",
    },
    "aws-sqs-sns": {
        "shortTitle": "AWS SQS (Standard/FIFO) & SNS",
        "category": "Messaging & Pub/Sub",
        "primaryGcpTarget": "Cloud Pub/Sub (+ Cloud Tasks & Firestore FIFO Dedup)",
        "stage2Tier": "tier-a-wasm",
        "stage2Label": "Tier-A (Shared Go 1.24 Wasm Kernel)",
        "apiComponentIds": ["aws-sqs-sns"],
        "defaultPresetId": "sns-filter-pubsub",
        "summary": (
            "Drop-in SQS (Standard & FIFO) and SNS wire bridge translating queues, topics, DLQs, "
            "long polling, visibility timeouts (>600s via lease heartbeats), and SNS FilterPolicies via the Wasm kernel."
        ),
        "capabilities": [
            "SQS SendMessage/Batch, ReceiveMessage long-polling, ChangeMessageVisibility, DeleteMessage, DLQ redrive",
            "SNS Publish/PublishBatch with canonical Wasm FilterPolicy evaluation (exact, prefix, numeric, exists, anything-but)",
            "FIFO MessageGroupId mapped to Pub/Sub ordering keys + optional 5-minute Firestore deduplication",
            "Delayed delivery (>0s DelaySeconds) routed cleanly via Cloud Tasks when enabled",
            "BILINGUAL_NATIVE Pub/Sub messages directly consumable by native GCP Cloud Run / Dataflow subscribers",
        ],
        "scalingNotes": [
            "Automatically sets sidecar_cpu_idle = false on Cloud Run so background visibility-timeout lease heartbeats are never CPU-throttled.",
            "Pub/Sub ordering keys cap at 1 MB/s per key; shard high-volume FIFO MessageGroupIds accordingly.",
        ],
        "tfResources": [
            "Cloud Pub/Sub topics, subscriptions, and dead-letter topics",
            "Optional Cloud Tasks delay queue + Firestore FIFO dedup state + custom Pub/Sub Seek IAM role",
        ],
        "tfExample": """module "sqs_sns_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-sqs-sns?ref=v0.5.1"

  project_id              = var.project_id
  region                  = var.region
  deployment_topology     = "sidecar_spec"
  auth_mode               = "FEDERATED_PRINCIPAL"
  enable_delayed_delivery = true
  enable_firestore_state  = true
  workload_sa_email       = google_service_account.worker_sa.email

  queues = {
    "orders.fifo" = { fifo = true, visibility_timeout_seconds = 120 }
  }
  sns_topics = {
    "order-events" = {}
  }
}""",
    },
    "azure-servicebus-queues": {
        "shortTitle": "Azure Service Bus & Queue Storage",
        "category": "Messaging & Pub/Sub",
        "primaryGcpTarget": "Cloud Pub/Sub (+ Firestore Sessions & Cloud Tasks)",
        "stage2Tier": "tier-a-wasm",
        "stage2Label": "Tier-A (Shared Go 1.24 Wasm Kernel)",
        "apiComponentIds": ["azure-servicebus-queues"],
        "defaultPresetId": "sb-sql-filter-pubsub",
        "summary": (
            "Dual-protocol Azure Service Bus (AMQP 1.0 on :5672 + REST on :8084) and Azure Queue Storage bridge "
            "with SQL Filter / CorrelationFilter compilation via the shared Go 1.24 Wasm kernel."
        ),
        "capabilities": [
            "Native AMQP 1.0 wire framing (:5672) for unmodified Azure Service Bus SDKs across .NET, Java, JS, Python, Go",
            "Peek-Lock, Complete, Abandon, Defer, Dead-Letter, and Lock Renewal with >600s lease heartbeats",
            "Service Bus SQL Filter & Rule Action evaluation compiled in the canonical Go 1.24 Wasm kernel",
            "CorrelationFilter native pushdown to Cloud Pub/Sub subscription filter expressions",
            "ScheduledEnqueueTimeUtc backed by Cloud Tasks and optional Firestore session locking",
        ],
        "scalingNotes": [
            "Automatically disables Cloud Run CPU throttling (sidecar_cpu_idle = false) for long-lived AMQP 1.0 links and lock renewals.",
            "Supports CMEK encryption on provisioned Pub/Sub topics via sts_session_kms_key_id.",
        ],
        "tfResources": [
            "Cloud Pub/Sub topics, filtered subscriptions, and dead-letter topics (CMEK-capable)",
            "Optional Cloud Tasks scheduled-delivery queue + custom Pub/Sub Seek IAM role",
        ],
        "tfExample": """module "servicebus_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/azure-servicebus-queues?ref=v0.5.1"

  project_id                    = var.project_id
  region                        = var.region
  deployment_topology           = "sidecar_spec"
  auth_mode                     = "FEDERATED_PRINCIPAL"
  create_cloud_tasks_delay_queue = true
  workload_sa_email             = google_service_account.sb_worker.email

  servicebus_queues = {
    "fulfillment" = { requires_session = false, lock_duration_seconds = 60 }
  }
}""",
    },
    "aws-eventbridge": {
        "shortTitle": "AWS EventBridge",
        "category": "Event Routing",
        "primaryGcpTarget": "Eventarc Advanced + Cloud Pub/Sub",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Stage 1 Gateway -> Stage 3 Native)",
        "apiComponentIds": ["aws-eventbridge"],
        "defaultPresetId": None,
        "summary": (
            "EventBridge PutEvents gateway compiling EventBridge JSON event patterns into Eventarc Advanced "
            "CEL Enrollments and CloudEvents over Pub/Sub with zero static credentials."
        ),
        "capabilities": [
            "PutEvents batch ingestion with 256 KB payload enforcement and CloudEvents 1.0 envelope mapping",
            "Terraform-time compilation of EventBridge rule patterns to Eventarc CEL expressions",
            "Optional GCS event archiving and multi-bus fanout via Eventarc MessageBus & Pipelines",
        ],
        "scalingNotes": [
            "Tier-B service: run Stage 1 wire bridge initially and graduate directly to Stage 3 Eventarc/Pub/Sub (resources_only).",
            "Rules and buses are provisioned via Terraform (control-plane DDL mutations fail closed when AUTO_PROVISION_DEV=false).",
        ],
        "tfResources": [
            "Eventarc Advanced MessageBus, Pipelines, and CEL Enrollments",
            "Backing Cloud Pub/Sub topics + least-privilege IAM + Layer 4 audit sink",
        ],
        "tfExample": """module "eventbridge_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-eventbridge?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  backend_profile     = "eventarc-advanced"
  workload_sa_email   = google_service_account.events_app.email

  event_buses = { "orders-bus" = {} }
}""",
    },
    "azure-eventgrid": {
        "shortTitle": "Azure Event Grid",
        "category": "Event Routing",
        "primaryGcpTarget": "Eventarc + Cloud Pub/Sub",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Stage 1 Gateway -> Stage 3 Native)",
        "apiComponentIds": ["azure-eventgrid"],
        "defaultPresetId": None,
        "summary": (
            "Azure Event Grid bridge supporting Custom Topics, Event Domains, and Namespace Pull Delivery "
            "with native CloudEvents 1.0 and EventGridEvent schema translation to Eventarc & Pub/Sub."
        ),
        "capabilities": [
            "Publish to Custom Topics, Event Domains (egdomaintopic), and Event Grid Namespaces",
            "Namespace Receive / Acknowledge / Release / Reject pull delivery mapped to Pub/Sub subscriptions",
            "1 MB event size enforcement and Entra ID JWT / aeg-sas-token / aeg-sas-key authentication",
        ],
        "scalingNotes": [
            "Tier-B service: graduates directly from Stage 1 to Stage 3 native Eventarc/Pub/Sub via resources_only.",
            "Supports per-topic CMEK encryption and selectable eventarc-pubsub or eventarc-advanced profiles.",
        ],
        "tfResources": [
            "Eventarc MessageBuses / Pipelines / Enrollments and/or Cloud Pub/Sub topics & pull subscriptions",
            "Least-privilege IAM + Layer 4 audit sink",
        ],
        "tfExample": """module "eventgrid_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/azure-eventgrid?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  backend_profile     = "eventarc-pubsub"
  workload_sa_email   = google_service_account.events_app.email

  custom_topics = { "billing-events" = { backend = "pubsub" } }
}""",
    },
    "aws-kinesis": {
        "shortTitle": "AWS Kinesis Data Streams",
        "category": "Streaming & Ingestion",
        "primaryGcpTarget": "Cloud Pub/Sub Ordered Topics (Alt: Managed Kafka)",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Stage 1 Gateway -> Stage 3 Native)",
        "apiComponentIds": ["aws-kinesis"],
        "defaultPresetId": None,
        "summary": (
            "Kinesis Data Streams JSON/CBOR & HTTP/2 EventStream bridge supporting PutRecord/PutRecords, "
            "KPL protobuf deaggregation, virtual-shard Pub/Sub subscriptions, and Enhanced Fan-Out (SubscribeToShard)."
        ),
        "capabilities": [
            "PutRecord / PutRecords with PartitionKey -> deterministic virtual shard + Pub/Sub ordering key",
            "Automatic KPL (Kinesis Producer Library) aggregated record deaggregation",
            "GetShardIterator (TRIM_HORIZON, LATEST, AT_TIMESTAMP via Pub/Sub Seek) & GetRecords",
            "HTTP/2 h2c SubscribeToShard EventStream streaming (enable_http2 = true by default)",
        ],
        "scalingNotes": [
            "Automatically sets sidecar_cpu_idle = false and enable_http2 = true on Cloud Run for EventStream consumers.",
            "For multi-GB/s Kafka-style workloads, evaluate Category 0 Google Cloud Managed Service for Apache Kafka.",
        ],
        "tfResources": [
            "Cloud Pub/Sub ordered topics (CMEK-capable) + virtual-shard filtered subscriptions",
            "Custom Pub/Sub Seek IAM role + optional Cloud Monitoring sink",
        ],
        "tfExample": """module "kinesis_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-kinesis?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  virtual_shard_count = 4
  kpl_deaggregate     = true
  workload_sa_email   = google_service_account.stream_app.email

  streams = { "clickstream" = { shard_count = 4 } }
}""",
    },
    "azure-eventhubs": {
        "shortTitle": "Azure Event Hubs",
        "category": "Streaming & Ingestion",
        "primaryGcpTarget": "Cloud Pub/Sub Ordered Topics (Alt: Managed Kafka)",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Stage 1 Gateway -> Stage 3 Native)",
        "apiComponentIds": ["azure-eventhubs"],
        "defaultPresetId": None,
        "summary": (
            "Dual-protocol Azure Event Hubs bridge (AMQP 1.0 on :5673 + REST on :8088) backed by "
            "partitioned Cloud Pub/Sub subscriptions with native GCS and BigQuery Capture export subscriptions."
        ),
        "capabilities": [
            "Native AMQP 1.0 (:5673) and HTTPS REST (:8088) batch publish and partitioned consumption",
            "Event Hubs Capture natively implemented via Pub/Sub Cloud Storage and BigQuery export subscriptions",
            "Checkpoint/offset management and timestamp replay via Pub/Sub Seek",
        ],
        "scalingNotes": [
            "Automatically disables Cloud Run CPU idle throttling (sidecar_cpu_idle = false) for persistent AMQP connections.",
            "Event Hubs Kafka-protocol clients can connect directly to Category 0 Managed Service for Apache Kafka.",
        ],
        "tfResources": [
            "Cloud Pub/Sub ordered topics (CMEK-capable) + partition-filtered subscriptions",
            "Optional GCS / BigQuery Capture export subscriptions + custom Pub/Sub Seek IAM role",
        ],
        "tfExample": """module "eventhubs_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/azure-eventhubs?ref=v0.5.1"

  project_id              = var.project_id
  region                  = var.region
  deployment_topology     = "sidecar_spec"
  default_partition_count = 4
  enable_capture_gcs      = true
  capture_gcs_bucket      = google_storage_bucket.capture.name
  workload_sa_email       = google_service_account.telemetry_app.email

  event_hubs = { "telemetry" = { partition_count = 4 } }
}""",
    },
    "azure-blob-storage": {
        "shortTitle": "Azure Blob Storage",
        "category": "Object Storage",
        "primaryGcpTarget": "Cloud Storage (GCS)",
        "stage2Tier": "tier-a-native",
        "stage2Label": "Tier-A (Native 6-Way Sync SDK)",
        "apiComponentIds": ["azure-blob-storage"],
        "defaultPresetId": None,
        "summary": (
            "Azure Blob Storage REST/XML bridge over Cloud Storage (GCS) supporting Block, Append, and Page Blobs, "
            "multi-stage PutBlock/PutBlockList (>32 blocks via recursive 32-ary GCS Compose), leases, and User-Delegation SAS."
        ),
        "capabilities": [
            "Block Blobs (PutBlob, PutBlock, PutBlockList with recursive 32-ary GCS Compose trees for >32 blocks)",
            "Append Blobs & optional Page Blob profile, conditional ETags, metadata, and soft-delete/versioning",
            "Entra ID Bearer JWT + User-Delegation SAS (skoid) + SharedKey/Account SAS verification",
            "BILINGUAL_NATIVE objects stored as plain GCS blobs readable directly by BigQuery, Dataflow, and native GCS SDKs",
        ],
        "scalingNotes": [
            "Automatic staging-prefix lifecycle cleanup (_bridge_staging/) prevents orphaned uncommitted PutBlock parts.",
            "GCS enforces 1 write/sec per object name; avoid rapid single-object AppendBlob bursts.",
        ],
        "tfResources": [
            "Google Cloud Storage buckets (with UBLA, versioning, optional CMEK kms_key_name, and staging abort lifecycle)",
            "Least-privilege bucket IAM + Layer 4 audit sink",
        ],
        "tfExample": """module "blob_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/azure-blob-storage?ref=v0.5.1"

  project_id           = var.project_id
  region               = var.region
  deployment_topology  = "sidecar_spec"
  storage_account_name = "contosodata"
  workload_sa_email    = google_service_account.storage_app.email

  containers = {
    "invoices" = { versioning_enabled = true }
  }
}""",
    },
    "aws-s3-advanced": {
        "shortTitle": "AWS S3 (Advanced & Workload Identity)",
        "category": "Object Storage",
        "primaryGcpTarget": "Cloud Storage (GCS)",
        "stage2Tier": "tier-a-native",
        "stage2Label": "Tier-A (Native 6-Way Sync SDK)",
        "apiComponentIds": ["aws-s3-advanced"],
        "defaultPresetId": None,
        "summary": (
            "Full-fidelity AWS S3 XML gateway for features beyond GCS XML Interop: keyless Workload Identity / STS SigV4, "
            "O(1) streaming aws-chunked uploads, Multipart Upload (>32 parts Compose tree), Object Tagging, Batch Delete, and Object Lock."
        ),
        "capabilities": [
            "Unmodified AWS SDK v2/v3 streaming aws-chunked SHA-256 verification in O(1) memory",
            "Multipart Upload with recursive 32-ary GCS Compose (>32 parts) and automatic _bridge_staging/ lifecycle abort",
            "Object Tagging, Multi-Object Delete, Presigned URLs, ListObjectsV2, and Object Lock GOVERNANCE/COMPLIANCE",
            "Built-in AWS STS broker eliminates static HMAC keys while writing standard BILINGUAL_NATIVE GCS objects",
        ],
        "scalingNotes": [
            "Verified against ceph/s3-tests, rclone, DuckDB, and Terraform S3 backend in conformance gauntlets.",
            "GCS XML Interop alone requires static HMAC keys and lacks aws-chunked/STS; use this bridge for keyless WIF & full SDK parity.",
        ],
        "tfResources": [
            "Google Cloud Storage buckets (UBLA, versioning, Object Lock retention, CMEK kms_key_name, staging lifecycle)",
            "Least-privilege bucket IAM + KMS IAM + Layer 4 audit sink",
        ],
        "tfExample": """module "s3_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-s3-advanced?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  enable_sts_broker   = true
  workload_sa_email   = google_service_account.media_app.email

  buckets = {
    "media-assets" = { versioning_enabled = true }
  }
}""",
    },
    "secrets-config-kms": {
        "shortTitle": "Secrets, Config & KMS (AWS + Azure)",
        "category": "Security, Secrets & Config",
        "primaryGcpTarget": "Secret Manager + Parameter Manager + Cloud KMS",
        "stage2Tier": "tier-a-native",
        "stage2Label": "Tier-A (Native 6-Way Sync SDK)",
        "apiComponentIds": ["aws-secrets-ssm-kms", "azure-keyvault-appconfig"],
        "defaultPresetId": None,
        "summary": (
            "Unified multi-cloud security plane bridge translating AWS Secrets Manager, SSM Parameter Store, and KMS "
            "alongside Azure Key Vault (Secrets & Keys) and App Configuration to GCP Secret Manager, Parameter Manager, and Cloud KMS."
        ),
        "capabilities": [
            "AWS Secrets Manager GetSecretValue/PutSecretValue + SSM GetParameter/GetParametersByPath",
            "Azure Key Vault Secrets & Cryptographic Keys + Azure App Configuration key-value & label queries",
            "AWS KMS & Azure Key Vault Encrypt, Decrypt, GenerateDataKey, Sign, and Verify routed to Cloud KMS",
            "In-memory TTL caching (cache_ttl_seconds) reduces Secret Manager/KMS quota pressure on bursty cold starts",
        ],
        "scalingNotes": [
            "Default 60s TTL cache absorbs cold-start storms without tripping Secret Manager / Cloud KMS read quotas.",
            "Never logs plaintext secret material; AUDIT_LOG_RAW_KEYS defaults to false.",
        ],
        "tfResources": [
            "Secret Manager secrets, Cloud KMS KeyRing & CryptoKeys (symmetric/asymmetric/MAC), and per-resource IAM",
            "Layer 4 immutable bridge.audit.v1 sink",
        ],
        "tfExample": """module "secrets_kms_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/secrets-config-kms?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  cache_ttl_seconds   = 60
  workload_sa_email   = google_service_account.app_sa.email

  secrets      = { "db-password" = {} }
  kms_keys     = { "envelope-key" = { purpose = "ENCRYPT_DECRYPT" } }
}""",
    },
    "serverless-runtime-shims": {
        "shortTitle": "AWS Lambda & Azure Functions Shims",
        "category": "Serverless & Compute",
        "primaryGcpTarget": "Cloud Run + Cloud Run Functions + Eventarc",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Stage 1 Runtime Shim -> Stage 3 Cloud Run)",
        "apiComponentIds": ["aws-lambda-shim", "azure-functions-shim"],
        "defaultPresetId": None,
        "summary": (
            "Localhost runtime & event-envelope adapter letting unmodified AWS Lambda handlers (Runtime API on :9001) "
            "and Azure Functions HTTP/event handlers run natively on Cloud Run with automatic CloudEvents -> AWS/Azure event translation."
        ),
        "capabilities": [
            "AWS Lambda Runtime Interface (:9001) + API Gateway v1/v2, ALB, Function URL, SQS, SNS, S3, and EventBridge event translation",
            "Azure Functions HTTP, Queue, Blob, Service Bus, and Event Grid trigger translation from Eventarc/Pub/Sub",
            "Safe Lambda single-concurrency default (max_instance_request_concurrency = 1) prevents thread-unsafe handler races",
            "Supports Cloud Scheduler cron triggers, GCS finalized triggers, and Firestore document triggers",
        ],
        "scalingNotes": [
            "AWS Lambda handlers assume single-request-per-instance isolation; keep concurrency=1 until verified thread-safe.",
            "Azure Functions defaults to concurrency=80 on Cloud Run for higher density.",
        ],
        "tfResources": [
            "Eventarc triggers (GCS, Firestore, custom), Pub/Sub push subscriptions, and Cloud Scheduler jobs",
            "Cloud Run invoker IAM + hardened sidecar container spec",
        ],
        "tfExample": """module "lambda_shim" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/serverless-runtime-shims?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  source_runtime      = "aws-lambda" # auto-sets concurrency=1 safe default
  http_format         = "APIGW_V2"
  workload_sa_email   = google_service_account.fn_sa.email
}""",
    },
    "genai-bedrock-aoai": {
        "shortTitle": "AWS Bedrock & Azure OpenAI (GenAI)",
        "category": "Tier-2: GenAI",
        "primaryGcpTarget": "Vertex AI Model Garden + Model Armor",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Tier-2 Gateway -> Stage 3 Vertex AI)",
        "apiComponentIds": ["aws-bedrock", "azure-openai"],
        "defaultPresetId": None,
        "summary": (
            "Strict zero-forced-migration GenAI gateway routing AWS Bedrock Runtime (Converse, InvokeModel, streaming) "
            "and Azure OpenAI (Responses API, Chat Completions, Embeddings) to Vertex AI Model Garden with Model Armor guardrails."
        ),
        "capabilities": [
            "4-tier zero-forced-migration routing: Anthropic Claude 4.x/5.x (:rawPredict), OpenAI GPT-6 (/publishers/openai/v1/responses), OpenAI MaaS, and direct Gemini 4 opt-in",
            "Fail-closed BRIDGE_SEMANTIC_MODE=strict rejects unmapped/deprecated model IDs with bridge-semantic-strict (zero silent model swaps)",
            "Optional Google Cloud Model Armor prompt-injection, jailbreak, RAI, and Sensitive Data Protection scanning",
            "Multi-region Vertex AI fallback locations (vertex_fallback_locations) for quota resilience",
        ],
        "scalingNotes": [
            "Strict model routing guarantees you never silently change LLM weights/behavior without an explicit model_routing_map entry.",
            "Supports streaming SSE and Bedrock EventStream framing with O(1) memory overhead.",
        ],
        "tfResources": [
            "Optional Model Armor template (prompt injection / jailbreak / RAI / SDP filters)",
            "Vertex AI & Model Armor least-privilege IAM + Data Access audit logging",
        ],
        "tfExample": """module "genai_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/genai-bedrock-aoai?ref=v0.5.1"

  project_id                  = var.project_id
  region                      = var.region
  deployment_topology         = "sidecar_spec"
  backend_profile             = "vertex-gemini-and-model-armor"
  create_model_armor_template = true
  workload_sa_email           = google_service_account.ai_app.email
}""",
    },
    "workflows-stepfunctions": {
        "shortTitle": "AWS Step Functions & Azure Logic Apps",
        "category": "Tier-2: Orchestration",
        "primaryGcpTarget": "Google Cloud Workflows (+ Cloud Tasks)",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Tier-2 Gateway + ASL Transpiler)",
        "apiComponentIds": ["aws-stepfunctions"],
        "defaultPresetId": None,
        "summary": (
            "Orchestration bridge + offline bridge-asl-transpiler translating AWS Step Functions ASL definitions "
            "and Azure Logic Apps triggers into Google Cloud Workflows executions and Cloud Tasks Distributed Map fanout."
        ),
        "capabilities": [
            "StartExecution, StartSyncExecution, DescribeExecution, StopExecution, SendTaskSuccess/Failure callbacks",
            "bridge-asl-transpiler converts Step Functions ASL (Task, Choice, Wait, Parallel, Map, Catch/Retry) to Cloud Workflows YAML",
            "High-fanout Distributed Map backed by rate-limited Cloud Tasks queues",
            "90-day execution idempotency window matching Step Functions deduplication semantics",
        ],
        "scalingNotes": [
            "Tune distributed_map_max_dispatches_per_second and distributed_map_max_concurrent_dispatches to protect downstream services.",
        ],
        "tfResources": [
            "Google Cloud Workflows definitions + optional Cloud Tasks Distributed Map queue",
            "Workflows invoker/editor IAM + Data Access audit logging",
        ],
        "tfExample": """module "workflows_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/workflows-stepfunctions?ref=v0.5.1"

  project_id                    = var.project_id
  region                        = var.region
  deployment_topology           = "sidecar_spec"
  enable_distributed_map_queue  = true
  workload_sa_email             = google_service_account.orchestrator.email
}""",
    },
    "identity-cognito-entra": {
        "shortTitle": "AWS Cognito & Entra External ID",
        "category": "Tier-2: Identity & Auth",
        "primaryGcpTarget": "Cloud Identity Platform (+ Blocking Functions & Firestore)",
        "stage2Tier": "tier-b-direct",
        "stage2Label": "Tier-B (Tier-2 Identity Bridge -> Identity Platform)",
        "apiComponentIds": ["aws-cognito", "azure-entra-external-id"],
        "defaultPresetId": None,
        "summary": (
            "Customer identity bridge mapping AWS Cognito User Pools (InitiateAuth, SignUp, AdminGetUser) and "
            "Microsoft Entra External ID / B2C multi-tenant OIDC flows to Google Cloud Identity Platform."
        ),
        "capabilities": [
            "Cognito InitiateAuth, RespondToAuthChallenge, SignUp, ConfirmSignUp, GetUser, GlobalSignOut",
            "Multi-tenant Identity Platform provisioning with OIDC & SAML IdP federation",
            "Automatic Firestore custom-claims overflow store (_bridge_idp_claims) when JWT claims exceed Identity Platform's 1,000-byte limit",
            "Cloud Run Blocking Functions hooks (beforeSignIn / beforeCreate) mirroring Cognito Lambda Triggers",
        ],
        "scalingNotes": [
            "Admin mutation APIs default to disabled (enable_admin_mutations = false) for least privilege.",
            "Custom claims >950 bytes automatically spill into Firestore via claims_overflow_collection.",
        ],
        "tfResources": [
            "Cloud Identity Platform config, multi-tenant tenants, OIDC/SAML IdPs, and blocking function wiring",
            "Optional Firestore claims overflow collection + IAM + audit sink",
        ],
        "tfExample": """module "identity_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/identity-cognito-entra?ref=v0.5.1"

  project_id                  = var.project_id
  region                      = var.region
  deployment_topology         = "sidecar_spec"
  enable_claims_overflow_store = true
  workload_sa_email           = google_service_account.auth_app.email
}""",
    },
}

SHARED_OPTIONAL_GROUPS: list[dict[str, Any]] = [
    {
        "id": "identity-federation",
        "title": "Identity, OIDC & Keyless Federation Entry Points",
        "description": "Configure Workforce/Workload Identity Pools, OIDC JWKS/Issuer/Audiences, and stateless Cloud KMS STS sealing.",
        "variables": [
            "workforce_identity_pool_id",
            "workload_identity_pool_id",
            "oidc_jwks_uri",
            "oidc_issuer",
            "oidc_audiences",
            "sts_session_kms_key_id",
            "enable_kms_sts_iam",
        ],
    },
    {
        "id": "network-transport",
        "title": "VPC, DirectPath & Transport Entry Points",
        "description": "Wire VPC-internal Cloud Run gateways with Direct VPC Egress, DirectPath gRPC, HTTP/2 h2c, and AMQP 1.0 TCP ports.",
        "variables": [
            "vpc_network_id",
            "vpc_subnetwork_id",
            "vpc_egress",
            "direct_path_enabled",
            "enable_http2",
            "listen_port",
            "amqp_tcp_port",
        ],
    },
    {
        "id": "cloud-run-sizing",
        "title": "Cloud Run Autoscaling, Sizing & Drain Entry Points",
        "description": "Control Cloud Run v2 min/max instances, concurrency, CPU/memory limits, cpu_idle lease protection, and graceful SIGTERM drain.",
        "variables": [
            "min_instance_count",
            "max_instance_count",
            "cloud_run_max_concurrency",
            "sidecar_cpu_limit",
            "sidecar_memory_limit",
            "sidecar_cpu_idle",
            "sidecar_startup_cpu_boost",
            "shutdown_drain_delay",
            "shutdown_timeout",
            "startup_probe_period_seconds",
            "deletion_protection",
        ],
    },
    {
        "id": "gke-sidecar",
        "title": "GKE 1.29+ Native Sidecar Entry Points",
        "description": "Tune Kubernetes initContainer (restartPolicy = Always) requests, image pull policy, and pod termination grace period.",
        "variables": [
            "k8s_cpu_request",
            "k8s_memory_request",
            "k8s_image_pull_policy",
            "k8s_termination_grace_period_seconds",
        ],
    },
    {
        "id": "audit-guardrails",
        "title": "Audit, Guardrails & Pub/Sub Seek Entry Points",
        "description": "Control Layer 4 immutable Cloud Logging buckets, Data Access audit configs, raw key logging, dev DDL guards, and custom Pub/Sub Seek IAM.",
        "variables": [
            "audit_profile",
            "immutable_audit_retention_days",
            "enable_immutable_audit_sink",
            "audit_log_bucket_location",
            "audit_config_services",
            "audit_log_raw_keys",
            "audit_read_sample_rate",
            "enable_audit_log_writer_iam",
            "auto_provision_dev",
            "allow_destructive_dev",
            "enable_pubsub_seek_role",
            "pubsub_seek_role_id",
            "pubsub_seek_subscription_ids",
            "enable_pubsub_seek_subscription_iam",
        ],
    },
]


def _load_tier_a_packages(repo_root: Path) -> dict[str, dict[str, str]]:
    """Read manifests/tier-a-parity.json to expose real 5-language package info."""
    parity_path = repo_root / "manifests" / "tier-a-parity.json"
    if not parity_path.is_file():
        return {}
    raw = json.loads(parity_path.read_text(encoding="utf-8"))
    out: dict[str, dict[str, str]] = {}
    for entry in raw.get("tier_a_bridges", []):
        if isinstance(entry, dict) and isinstance(entry.get("slug"), str):
            out[entry["slug"]] = {
                "parityMode": str(entry.get("parity_mode", "")),
                "goPath": str(entry.get("go", "")),
                "pythonPath": str(entry.get("python", "")),
                "typescriptPath": str(entry.get("typescript", "")),
                "javaPath": str(entry.get("java", "")),
                "dotnetPath": str(entry.get("dotnet", "")),
            }
    return out


def _build_terraform_catalog(
    repo_root: Path,
    canonical_slugs: list[dict[str, Any]],
) -> dict[str, Any]:
    tf_root = repo_root / "terraform" / "modules"
    shared_vars = _extract_hcl_blocks(tf_root / "_shared" / "variables.tf", "variable")
    shared_outs = _extract_hcl_blocks(tf_root / "_shared" / "outputs.tf", "output")
    shared_var_map = {v["name"]: v for v in shared_vars}
    canonical_18_set = set(CANONICAL_18_INPUT_NAMES)
    canonical_6_set = set(CANONICAL_6_OUTPUT_NAMES)

    canonical_18_inputs = [
        shared_var_map[name] for name in CANONICAL_18_INPUT_NAMES if name in shared_var_map
    ]
    canonical_6_outputs = [
        o for o in shared_outs if o["name"] in canonical_6_set
    ]
    supplementary_shared_outputs = [
        o for o in shared_outs if o["name"] not in canonical_6_set
    ]

    grouped_optional: list[dict[str, Any]] = []
    for grp in SHARED_OPTIONAL_GROUPS:
        vars_in_group = [
            shared_var_map[vname] for vname in grp["variables"] if vname in shared_var_map
        ]
        grouped_optional.append(
            {
                "id": grp["id"],
                "title": grp["title"],
                "description": grp["description"],
                "variables": vars_in_group,
            }
        )

    modules: list[dict[str, Any]] = []
    for slug_info in canonical_slugs:
        slug = slug_info["slug"]
        mod_dir = tf_root / slug
        mod_vars = _extract_hcl_blocks(mod_dir / "variables.tf", "variable")
        mod_outs = _extract_hcl_blocks(mod_dir / "outputs.tf", "output")

        backend_var = next((v for v in mod_vars if v["name"] == "backend_profile"), None)
        default_profile = ""
        allowed_profiles: list[str] = []
        if backend_var:
            if isinstance(backend_var.get("default"), str):
                default_profile = backend_var["default"].strip('"')
            allowed_profiles = list(backend_var.get("allowedValues", []))
            if default_profile and default_profile not in allowed_profiles:
                allowed_profiles.insert(0, default_profile)

        specific_inputs = [v for v in mod_vars if v["name"] not in canonical_18_set]
        extra_outputs = [o for o in mod_outs if o["name"] not in canonical_6_set]
        spec = BRIDGE_ARCHITECTURAL_SPECS.get(slug, {})

        modules.append(
            {
                "slug": slug,
                "shortTitle": spec.get("shortTitle", slug),
                "category": spec.get("category", "Bridge"),
                "tier": slug_info["tier"],
                "sourceCloud": slug_info["sourceCloud"],
                "ports": slug_info["ports"],
                "sourcePath": f"terraform/modules/{slug}",
                "gitSource": f"git::{GITHUB_REPO_URL}.git//terraform/modules/{slug}?ref={RELEASE_TAG}",
                "githubUrl": f"{GITHUB_BLOB_BASE}/terraform/modules/{slug}/variables.tf",
                "defaultBackendProfile": default_profile,
                "allowedBackendProfiles": allowed_profiles,
                "topologies": ["sidecar_spec", "cloud_run_internal", "resources_only"],
                "totalInputCount": len(mod_vars),
                "specificInputCount": len(specific_inputs),
                "specificInputs": specific_inputs,
                "extraOutputs": extra_outputs,
                "provisionedResources": spec.get("tfResources", []),
                "exampleHcl": spec.get("tfExample", ""),
            }
        )

    topologies = [
        {
            "id": "sidecar_spec",
            "name": "sidecar_spec (Default — Cloud Run & GKE Native Sidecar)",
            "badge": "Recommended Default",
            "summary": (
                "Provisions backing GCP resources + least-privilege IAM and outputs hardened localhost (127.0.0.1) "
                "container specs for Cloud Run multi-container services and GKE 1.29+ native sidecar initContainers."
            ),
            "whenToChoose": "Best for 90% of workloads: <1.2 ms loopback latency, zero extra network hops, clean per-service isolation.",
            "allowedAuthModes": ["FEDERATED_PRINCIPAL", "VERIFIED_HMAC_MAPPING", "WORKLOAD_PASSTHROUGH"],
            "hclTabs": [
                {
                    "id": "cloud-run",
                    "label": "Cloud Run Multi-Container",
                    "code": """resource "google_cloud_run_v2_service" "orders_api" {
  name     = "orders-api"
  location = var.region

  template {
    service_account = google_service_account.orders_app.email

    # 1. Your unmodified application container
    containers {
      name  = "app"
      image = "us-central1-docker.pkg.dev/${var.project_id}/apps/orders:v1"
      ports { container_port = 8080 }

      # Injects AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081 (etc.)
      dynamic "env" {
        for_each = module.dynamodb_bridge.app_env_vars
        content {
          name  = env.key
          value = env.value
        }
      }
      depends_on = [module.dynamodb_bridge.app_container_depends_on]
    }

    # 2. Hardened non-root bridge sidecar (UID 65532, startup probe, SIGTERM drain)
    containers {
      name  = module.dynamodb_bridge.cloud_run_sidecar_container.name
      image = module.dynamodb_bridge.cloud_run_sidecar_container.image
      dynamic "env" {
        for_each = module.dynamodb_bridge.cloud_run_sidecar_container.env
        content {
          name  = env.value.name
          value = env.value.value
        }
      }
      resources {
        limits   = module.dynamodb_bridge.cloud_run_sidecar_container.resources.limits
        cpu_idle = module.dynamodb_bridge.cloud_run_sidecar_container.resources.cpu_idle
      }
    }
  }
}""",
                },
                {
                    "id": "gke-sidecar",
                    "label": "GKE 1.29+ Native Sidecar",
                    "code": """# Splat module.<bridge>.k8s_native_sidecar_spec into your Deployment's init_container
# (uses Kubernetes 1.29+ native sidecar restartPolicy = "Always" so the bridge starts
# before your app container and drains cleanly after your app stops on SIGTERM).
locals {
  sidecar = module.dynamodb_bridge.k8s_native_sidecar_spec
}

# Expose to your app Pod spec:
#   termination_grace_period_seconds = module.dynamodb_bridge.k8s_termination_grace_period_seconds
#   init_container {
#     name           = local.sidecar.name
#     image          = local.sidecar.image
#     restart_policy = "Always"
#     security_context {
#       run_as_non_root            = true
#       run_as_user                = 65532
#       read_only_root_filesystem  = true
#       allow_privilege_escalation = false
#     }
#   }""",
                },
            ],
        },
        {
            "id": "cloud_run_internal",
            "name": "cloud_run_internal (Shared VPC-Internal Gateway)",
            "badge": "Shared VPC Gateway",
            "summary": (
                "Deploys a standalone regional Cloud Run v2 gateway locked to INGRESS_TRAFFIC_INTERNAL_ONLY "
                "with Direct VPC Egress so legacy VMs, Compute Engine, or multi-pod apps share one managed bridge endpoint."
            ),
            "whenToChoose": "Best for Compute Engine VMs, legacy monoliths, or multi-service VPC access where sidecars cannot be attached.",
            "allowedAuthModes": ["FEDERATED_PRINCIPAL", "VERIFIED_HMAC_MAPPING"],
            "hclTabs": [
                {
                    "id": "vpc-internal",
                    "label": "VPC-Internal Gateway",
                    "code": """module "dynamodb_gateway" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "cloud_run_internal"
  auth_mode           = "FEDERATED_PRINCIPAL" # WORKLOAD_PASSTHROUGH is hard-rejected here!
  vpc_network_id      = google_compute_network.app_vpc.id
  workload_sa_email   = google_service_account.gateway_sa.email

  workforce_identity_pool_id = var.workforce_identity_pool_id
  oidc_jwks_uri              = var.oidc_jwks_uri
  oidc_issuer                = var.oidc_issuer
  sts_session_kms_key_id     = var.sts_session_kms_key_id
}

# Deterministic plan-time internal URL:
output "gateway_url" {
  value = module.dynamodb_gateway.internal_service_uri
}""",
                }
            ],
        },
        {
            "id": "resources_only",
            "name": "resources_only (Stage 3 Native GCP Retirement)",
            "badge": "Zero-Downtime Exit Ramp",
            "summary": (
                "Retires sidecars and internal gateways in place with a single 1-line variable change while preserving "
                "100% of your live Firestore/Spanner/GCS/PubSub resources, IAM bindings, and audit sinks — zero data migration."
            ),
            "whenToChoose": "Use once your service runs native GCP SDKs (Stage 3) or Stage 2 in-process SDKs and no longer calls a Stage 1 wire endpoint.",
            "allowedAuthModes": ["FEDERATED_PRINCIPAL", "VERIFIED_HMAC_MAPPING", "WORKLOAD_PASSTHROUGH"],
            "hclTabs": [
                {
                    "id": "stage3-retire",
                    "label": "1-Line Sidecar Retirement",
                    "code": """module "dynamodb_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "resources_only" # <-- 1-line flip retires the bridge!
  backend_profile     = "firestore-native"
  workload_sa_email   = google_service_account.orders_app.email

  # Same tables block -> Terraform keeps Firestore/Spanner/Bigtable + IAM untouched!
  tables = [
    {
      name     = "Orders"
      hash_key = "pk"
      range_key = "sk"
    }
  ]
}""",
                }
            ],
        },
    ]

    return {
        "moduleCount": len(modules) + 1,
        "bridgeModuleCount": len(modules),
        "sharedSourcePath": "terraform/modules/_shared",
        "sharedGithubUrl": f"{GITHUB_BLOB_BASE}/terraform/modules/_shared/variables.tf",
        "canonical18Inputs": canonical_18_inputs,
        "canonical6Outputs": canonical_6_outputs,
        "sharedOptionalGroups": grouped_optional,
        "sharedSupplementaryOutputs": supplementary_shared_outputs,
        "topologies": topologies,
        "modules": modules,
        "minimalStarterHcl": """# Minimal 10-line starter for an individual developer or personal GCP project
# (No GCP Org, no KMS, no VPC required — sensible defaults handle everything else!)
module "dynamodb_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id = var.project_id
  region     = "us-central1"
  auth_mode  = "WORKLOAD_PASSTHROUGH" # 127.0.0.1 sidecar using Cloud Run's built-in Service Account

  tables = [
    { name = "Items", hash_key = "pk" }
  ]
}""",
        "externalInfraNote": (
            "Security boundaries like Cloud Armor policies, External/Internal Load Balancers, and Custom Domain mappings "
            "are intentionally left to your platform team's ingress Terraform; cloud_run_internal strictly binds "
            "INGRESS_TRAFFIC_INTERNAL_ONLY with Direct VPC Egress. Customer-Managed Encryption Keys (CMEK) are supported "
            "natively via sts_session_kms_key_id and per-resource kms_key_name inputs."
        ),
    }


def _build_component_specs(
    repo_root: Path,
    bridges_out: list[dict[str, Any]],
    canonical_slugs: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    bridges_by_id = {b["bridgeId"]: b for b in bridges_out}
    tier_a_map = _load_tier_a_packages(repo_root)
    specs: list[dict[str, Any]] = []

    for slug_info in canonical_slugs:
        slug = slug_info["slug"]
        bridge = bridges_by_id[slug_info["bridgeId"]]
        arch = BRIDGE_ARCHITECTURAL_SPECS.get(slug, {})
        tier_a = tier_a_map.get(slug)

        specs.append(
            {
                "slug": slug,
                "shortTitle": arch.get("shortTitle", slug),
                "category": arch.get("category", "Bridge"),
                "tier": slug_info["tier"],
                "sourceCloud": slug_info["sourceCloud"],
                "manifestBridgeId": slug_info["bridgeId"],
                "ports": slug_info["ports"],
                "wireProtocols": bridge.get("wireProtocols", []),
                "envOverrides": bridge.get("envOverrides", []),
                "primaryGcpTarget": arch.get("primaryGcpTarget", ""),
                "gcpTargets": bridge.get("gcpTargets", {}),
                "stage2Tier": arch.get("stage2Tier", "tier-b-direct"),
                "stage2Label": arch.get("stage2Label", "Tier-B"),
                "stage2Packages": tier_a,
                "statusCounts": bridge.get("statusCounts", {}),
                "operationCount": bridge.get("operationCount", 0),
                "summary": arch.get("summary", ""),
                "capabilities": arch.get("capabilities", []),
                "scalingNotes": arch.get("scalingNotes", []),
                "knownLimitations": bridge.get("knownLimitations", []),
                "terraformModule": f"//terraform/modules/{slug}",
                "specPath": slug_info["specPath"],
                "specGithubUrl": f"{GITHUB_BLOB_BASE}/{slug_info['specPath']}",
                "apiComponentIds": arch.get("apiComponentIds", []),
                "defaultPresetId": arch.get("defaultPresetId"),
            }
        )
    return specs


def build_docs_portal_data(
    repo_root: Path,
    bridges_out: list[dict[str, Any]],
    canonical_slugs: list[dict[str, Any]],
    cloud_components: list[dict[str, Any]],
) -> dict[str, Any]:
    """Assemble the complete ground-truth docsPortal object for docs/portal/data.json."""
    del cloud_components  # Already embedded at top-level data.json
    terraform_catalog = _build_terraform_catalog(repo_root, canonical_slugs)
    component_specs = _build_component_specs(repo_root, bridges_out, canonical_slugs)

    return {
        "releaseVersion": RELEASE_TAG,
        "repoUrl": GITHUB_REPO_URL,
        "overview": {
            "tagline": (
                "Migrate AWS and Azure workloads to Google Cloud immediately without rewriting data-plane code—then "
                "modernize to native GCP services on your own schedule with zero data re-migration."
            ),
            "disclaimer": (
                "Independent personal open-source project (Apache 2.0). Not an official Google or Google Cloud product."
            ),
            "twoTracks": [
                {
                    "id": "track-dev",
                    "badge": "Individual Developer · Prototype · Side Project",
                    "title": "Move Fast in 5 Minutes (Zero Enterprise Overhead)",
                    "summary": (
                        "Just want to run an AWS or Azure app on Google Cloud without learning Workforce Identity Pools or KMS? "
                        "Run locally with Docker in 60 seconds, or point a personal GCP project at Firestore + Cloud Run using a "
                        "10-line Terraform module and WORKLOAD_PASSTHROUGH sidecar."
                    ),
                    "bullets": [
                        "No GCP Organization, no Entra ID, and no Cloud KMS required to start",
                        "Keep your existing boto3, AWS SDK, or Azure SDK code untouched",
                        "Data lands in clean native Firestore/GCS/PubSub so you can inspect it right in the GCP Console",
                    ],
                    "ctaLabel": "Start 5-Minute Quickstart",
                    "targetView": "quickstart",
                },
                {
                    "id": "track-enterprise",
                    "badge": "Enterprise Platform · Security · Regulated Workloads",
                    "title": "Production-Grade Security, Audit & Multi-Cloud Governance",
                    "summary": (
                        "Built from the ground up for enterprise review: fail-closed FEDERATED_PRINCIPAL identity federation, "
                        "stateless Cloud KMS AEAD STS sealing, 4-layer locked Cloud Audit Logs, strict semantic guards, "
                        "pluggable Spanner/Bigtable backends, and deterministic Terraform modules."
                    ),
                    "bullets": [
                        "Zero static cloud keys; per-user principalSubject attribution across all 4 audit layers",
                        "Hardened distroless non-root (UID 65532) sidecars or VPC-internal Cloud Run gateways",
                        "bridge-compass static scanner, staging traffic replay, and 1-line resources_only cutover",
                    ],
                    "ctaLabel": "Review Enterprise Auth & Terraform",
                    "targetView": "auth",
                },
            ],
            "plainEnglishTerms": [
                {
                    "term": "What is a Sidecar Bridge?",
                    "plain": "A tiny (<30 MB) container that runs right next to your app on 127.0.0.1. Your AWS/Azure SDK talks to localhost, and the bridge translates each call to Google Cloud in <1.2 ms.",
                },
                {
                    "term": "What is BILINGUAL_NATIVE?",
                    "plain": "Instead of hiding your data in opaque wrapper blobs, bridges write normal Firestore documents, normal GCS objects, and normal Pub/Sub messages—so native GCP apps can read the exact same data immediately.",
                },
                {
                    "term": "Do I have to use Stage 2 SDKs?",
                    "plain": "No! Most teams go straight from Stage 1 (drop-in bridge) to Stage 3 (native GCP SDKs + resources_only). Stage 2 is purely optional for gradual method-by-method refactoring.",
                },
                {
                    "term": "Do I need a GCP Organization to try this?",
                    "plain": "Never. Local emulators need zero cloud accounts, and personal GCP projects work out of the box with WORKLOAD_PASSTHROUGH or Project-level Workload Identity Pools.",
                },
            ],
            "stages": [
                {
                    "stage": "Stage 1",
                    "title": "Drop-In Go Wire Bridge",
                    "badge": "Drop-In Cutover · Zero Code Changes",
                    "summary": (
                        "Run unmodified AWS & Azure SDKs pointed at a hardened 127.0.0.1 sidecar (or VPC-internal Cloud Run gateway) "
                        "via standard AWS_ENDPOINT_URL_* or Azure endpoint env vars."
                    ),
                    "highlights": [
                        "Zero application code edits",
                        "<1.2 ms p99 loopback sidecar overhead",
                        "Writes clean BILINGUAL_NATIVE GCP schemas",
                    ],
                },
                {
                    "stage": "Stage 2 (Optional)",
                    "title": "5-Language Progressive SDKs",
                    "badge": "Optional Accelerator · 40 Packages",
                    "summary": (
                        "Adopt in-process source-compatible SDKs (Python, TypeScript, Java, .NET, Go) for Tier-A stateful bridges, "
                        "powered by the shared Go 1.24 Wasm kernel and a .native GCP client escape hatch."
                    ),
                    "highlights": [
                        "5 core packages + 35 Tier-A stateful bridge packages",
                        "Refactor method-by-method via .native / .NativeClient",
                        "Zero-hop in-process execution with with_audit_actor(...)",
                    ],
                },
                {
                    "stage": "Stage 3 (Default Target)",
                    "title": "Native Google Cloud",
                    "badge": "1-Line resources_only Retirement",
                    "summary": (
                        "Switch services to idiomatic Google Cloud SDKs directly on the exact same live Firestore, Spanner, GCS, "
                        "and Pub/Sub resources, then flip deployment_topology = \"resources_only\" to retire sidecars."
                    ),
                    "highlights": [
                        "Zero ETL, zero dual-writes, zero data re-migration",
                        "Stage 1 and Stage 3 services coexist on live data",
                        "Unlocks native Spanner SQL, Eventarc, BigQuery zero-ETL",
                    ],
                },
            ],
            "capabilityCards": [
                {
                    "title": "15 Composable Migration Bridges",
                    "badge": "12 Tier-1 · 3 Tier-2",
                    "description": (
                        "Wire-compatible Go 1.24 bridges for DynamoDB, Cosmos DB, SQS/SNS, Service Bus, EventBridge, Event Grid, "
                        "Kinesis, Event Hubs, Azure Blob, S3, Secrets/KMS, Lambda/Functions, GenAI, Step Functions, and Cognito/Entra."
                    ),
                    "ctaLabel": "Explore Component Specs",
                    "targetView": "components",
                },
                {
                    "title": "3-Path Keyless Auth & 4-Layer Audit",
                    "badge": "FEDERATED_PRINCIPAL Default",
                    "description": (
                        "Eliminate static cloud keys with Workforce/Workload Identity Federation, built-in AWS STS + Cloud KMS AEAD, "
                        "Secret Manager HMAC fallback for legacy VMs, and non-repudiable 4-layer Cloud Audit Logs."
                    ),
                    "ctaLabel": "Read Auth Guide",
                    "targetView": "auth",
                },
                {
                    "title": "16 Composable Terraform Modules",
                    "badge": "Cloud Run · GKE · resources_only",
                    "description": (
                        "Direct Git-subpath Terraform modules with a uniform Canonical 18 input / Canonical 6 output contract, "
                        "hardened non-root sidecars, VPC-internal gateways, and 1-line Stage 3 sidecar retirement."
                    ),
                    "ctaLabel": "Browse Terraform Modules",
                    "targetView": "terraform",
                },
                {
                    "title": "Live Wasm Query & Pushdown Lab",
                    "badge": "In-Browser Go 1.24 Wasm",
                    "description": (
                        "Paste real Cosmos DB SQL, DynamoDB PartiQL/Expressions, Azure Table OData, SNS FilterPolicies, or "
                        "Service Bus SQL filters directly in your browser to inspect GCP pushdown plans and file 1-click repros."
                    ),
                    "ctaLabel": "Open API & Wasm Lab",
                    "targetView": "compatibility",
                },
                {
                    "title": "5-Minute Hero Demo Quickstart",
                    "badge": "Unmodified AWS & Azure Apps",
                    "description": (
                        "Follow a step-by-step guide to run official unmodified AWS DynamoDB and Azure Cosmos DB sample apps "
                        "locally or against live Google Cloud Firestore and Cloud Run."
                    ),
                    "ctaLabel": "Start Quickstart",
                    "targetView": "quickstart",
                },
                {
                    "title": "bridge-compass & Day-2 Operations",
                    "badge": "Scan · Doctor · Replay",
                    "description": (
                        "Scan repos statically for migration blockers, scaffold starter Terraform, diagnose live sidecars with "
                        "doctor, replay sanitized traffic, and track Stage 1 -> Stage 3 burn-down."
                    ),
                    "ctaLabel": "View Operations Guide",
                    "targetView": "operations",
                },
            ],
            "personaJourneys": [
                {
                    "persona": "Evaluating for the first time",
                    "goal": "Get a working unmodified AWS or Azure app running on GCP Firestore in 5 minutes.",
                    "targetView": "quickstart",
                    "ctaLabel": "Go to Quickstart",
                },
                {
                    "persona": "Security or Platform Architect",
                    "goal": "Choose between the 3 auth paths, set up WIF/Entra/STS, and review Terraform topologies.",
                    "targetView": "auth",
                    "ctaLabel": "Go to Auth & Security",
                },
                {
                    "persona": "Application Developer",
                    "goal": "Check whether your exact AWS/Azure API calls and DynamoDB/Cosmos queries push down cleanly.",
                    "targetView": "compatibility",
                    "ctaLabel": "Open API & Wasm Lab",
                },
                {
                    "persona": "SRE / Migration Lead",
                    "goal": "Run bridge-compass scans, inspect Terraform optional entry points, and plan Stage 3 cutover.",
                    "targetView": "operations",
                    "ctaLabel": "Go to Operations",
                },
                {
                    "persona": "Coding Agent / AI Harness (Claude Code, Codex, agy)",
                    "goal": "Point your AI coding agent at llms.txt and docs/AGENT_ADOPTION.md for deterministic zero-hallucination adoption.",
                    "targetView": "operations",
                    "ctaLabel": "Get Agent Adoption Prompt",
                },
            ],
            "categoryDecision": [
                {
                    "category": "Category 0 — Native GCP Wire Compatibility",
                    "examples": "MongoDB -> Firestore MongoDB compatibility; Cassandra -> Bigtable Cassandra proxy; Kafka -> Managed Service for Apache Kafka; Redis -> Memorystore",
                    "guidance": "Do NOT deploy a bridge. Use Google Cloud's native wire-compatible service directly.",
                },
                {
                    "category": "Tier-1 Bridges (12 Core Services)",
                    "examples": "DynamoDB, Cosmos DB, SQS/SNS, Service Bus, EventBridge, Event Grid, Kinesis, Event Hubs, Azure Blob, S3 Advanced, Secrets/KMS, Lambda/Functions",
                    "guidance": "Deploy the Stage 1 Go bridge sidecar (default) and graduate via Stage 3 resources_only (or optional Stage 2 Tier-A SDKs for the 7 stateful Tier-A bridges (DynamoDB, Cosmos DB, SQS/SNS, Service Bus, Azure Blob, S3 Advanced, and Secrets/KMS)).",
                },
                {
                    "category": "Tier-2 Bridges (3 Platform Extensions)",
                    "examples": "Bedrock / Azure OpenAI -> Vertex AI Model Garden + Model Armor; Step Functions / Logic Apps -> Cloud Workflows; Cognito / Entra External ID -> Identity Platform",
                    "guidance": "Deploy targeted Tier-2 gateways with strict semantic mode and graduate directly from Stage 1 to Stage 3.",
                },
            ],
        },
        "quickstart": {
            "intro": (
                "Follow one of three progressive paths to see unmodified AWS and Azure applications running against "
                "Google Cloud with zero source-code rewrites—from a 60-second local emulator check to live GCP Firestore and Cloud Run."
            ),
            "prerequisites": [
                "Local Emulator Path: Docker + Docker Compose v2, curl, git (single-language smoke.sh --lang <python|typescript|java|dotnet|go> only requires that language's toolchain; --no-compose reuses an already-running stack).",
                "Live GCP Hero Demo Path: Google Cloud project with billing enabled, gcloud CLI authenticated, Go 1.24, git, and uv (DynamoDB demo) or Node.js/npm (Cosmos demo).",
                "Cloud Run Terraform Path: Terraform >= 1.9.0 and an authenticated gcloud session with Cloud Run & IAM permissions.",
            ],
            "paths": [
                {
                    "id": "live-gcp-hero",
                    "title": "Path A: 5-Minute Live GCP Hero Demo (Personal Project — No Org Needed)",
                    "badge": "Solo Dev & Quick Win · ~5 min",
                    "summary": (
                        "Works on any personal or sandbox Google Cloud project (no GCP Organization, no KMS, no Entra ID needed). "
                        "Enable Firestore Native and run official, completely unmodified AWS (awsdocs/aws-doc-sdk-examples) or "
                        "Microsoft (Azure-Samples) apps live against Google Cloud—then view the clean native documents in the GCP Console."
                    ),
                    "steps": [
                        {
                            "number": 1,
                            "title": "Configure your GCP project and enable required APIs",
                            "description": (
                                "Export your target project ID and region, then enable Firestore, Cloud Run, IAM, STS, "
                                "Cloud KMS, Artifact Registry, and Cloud Logging APIs."
                            ),
                            "code": """export GCP_PROJECT_ID="your-gcp-project-id"
export GCP_REGION="us-central1"

gcloud config set project "$GCP_PROJECT_ID"

gcloud services enable \\
  firestore.googleapis.com \\
  run.googleapis.com \\
  artifactregistry.googleapis.com \\
  iam.googleapis.com \\
  iamcredentials.googleapis.com \\
  sts.googleapis.com \\
  cloudkms.googleapis.com \\
  logging.googleapis.com \\
  --project="$GCP_PROJECT_ID" """,
                            "note": "Only Firestore + ADC are strictly needed for the Hero Demo scripts below; the remaining APIs prepare your project for Cloud Run & FEDERATED_PRINCIPAL.",
                        },
                        {
                            "number": 2,
                            "title": "Create the Firestore Native (default) database & authenticate ADC",
                            "description": (
                                "Provision a Firestore Native database (skip if your project already has a (default) database) "
                                "and acquire Application Default Credentials so the local bridge writes to your real GCP project."
                            ),
                            "code": """# Create Firestore Native (default) database (skip if already created)
gcloud firestore databases create \\
  --project="$GCP_PROJECT_ID" \\
  --location="$GCP_REGION" \\
  --type=firestore-native

# Authenticate Application Default Credentials for local bridge execution
gcloud auth application-default login""",
                            "note": "Verify your account has roles/datastore.user (or roles/datastore.owner during dev auto-provisioning) on $GCP_PROJECT_ID.",
                        },
                        {
                            "number": 3,
                            "title": "Clone the repo and run an unmodified Official Hero Demo against live GCP",
                            "description": (
                                "Pick either the AWS DynamoDB Hero Demo (awsdocs/aws-doc-sdk-examples Python Flask Item Tracker) "
                                "or the Azure Cosmos DB Hero Demo (official Azure-Samples Node.js task-tracker app over native HTTPS). "
                                "The harness clones a pinned upstream commit at runtime, runs the bridge on localhost, exercises CRUD & queries, "
                                "verifies native Firestore REST readback, and asserts git diff is empty."
                            ),
                            "tabs": [
                                {
                                    "id": "aws-hero",
                                    "label": "AWS DynamoDB Hero Demo (Live GCP)",
                                    "code": """git clone https://github.com/mdhedley/cloud-migration-bridges.git
cd cloud-migration-bridges

# Runs unmodified awsdocs/aws-doc-sdk-examples (dynamodb_item_tracker) against live GCP Firestore
# Add --with-ui to also launch the React frontend on http://127.0.0.1:3000
./examples/hero-demos/run-dynamodb-demo.sh --gcp-project "$GCP_PROJECT_ID" """,
                                },
                                {
                                    "id": "azure-hero",
                                    "label": "Azure Cosmos DB Hero Demo (Live GCP)",
                                    "code": """git clone https://github.com/mdhedley/cloud-migration-bridges.git
cd cloud-migration-bridges

# Runs the unmodified official Azure-Samples Cosmos DB Node.js sample app over native HTTPS (:8082)
# Automatically trusts /_explorer/emulator.pem via NODE_EXTRA_CA_CERTS
./examples/hero-demos/run-cosmos-demo.sh --gcp-project "$GCP_PROJECT_ID" """,
                                },
                            ],
                            "note": "Pass --keep to keep the app and bridge running interactively so you can browse the web UI and inspect live documents in the Google Cloud Console -> Firestore.",
                        },
                        {
                            "number": 4,
                            "title": "Verify native BILINGUAL_NATIVE documents & zero upstream code changes",
                            "description": (
                                "Open Google Cloud Console -> Firestore -> Data in $GCP_PROJECT_ID. You will see clean, human-readable "
                                "native Firestore documents (no opaque binary blobs)—immediately readable by native Stage 3 GCP apps."
                            ),
                            "code": """# Confirm expected terminal output includes:
#   - Upstream repo cloned with 0 modified files (empty git diff)
#   - CRUD + Query checks passed against live bridge endpoint
#   - Native Firestore REST API readback verified BILINGUAL_NATIVE fields

# Optional: inspect health & Prometheus metrics while running with --keep:
curl -fsS http://127.0.0.1:8081/healthz/ready    # DynamoDB bridge
curl -fsSk https://127.0.0.1:8082/healthz/ready  # Cosmos DB bridge""",
                        },
                        {
                            "number": 5,
                            "title": "Clean up local containers & temporary demo state",
                            "description": "Stop any local Docker Compose emulator containers when finished.",
                            "code": """docker compose -f examples/hero-demos/docker-compose.yml --profile all down -v --remove-orphans""",
                        },
                    ],
                },
                {
                    "id": "local-60s",
                    "title": "Path B: 60-Second Local Emulator Quickstart (Zero Cloud Credentials)",
                    "badge": "Offline · 60 seconds",
                    "summary": (
                        "Run stock AWS DynamoDB or Azure Cosmos DB SDKs across Python, TypeScript, Java, .NET, and Go "
                        "against a local Firestore emulator + Stage 1 Go bridge using Docker Compose."
                    ),
                    "steps": [
                        {
                            "number": 1,
                            "title": "Start the local Firestore emulator + Go bridge",
                            "description": "Use either the DynamoDB or Cosmos DB quickstart directory (uses AUTH_MODE=WORKLOAD_PASSTHROUGH and AUTO_PROVISION_DEV=true locally).",
                            "tabs": [
                                {
                                    "id": "local-ddb",
                                    "label": "DynamoDB (:8081)",
                                    "code": """cd examples/quickstart-dynamodb
docker compose up -d --build
curl -fsS http://127.0.0.1:8081/healthz/ready""",
                                },
                                {
                                    "id": "local-cosmos",
                                    "label": "Cosmos DB HTTPS (:8082)",
                                    "code": """cd examples/quickstart-cosmos
docker compose up -d --build
# Download the bridge's self-signed TLS certificate for stock Azure SDK trust:
curl -fsSk https://127.0.0.1:8082/_explorer/emulator.pem -o emulator.pem
curl -fsS --cacert emulator.pem https://127.0.0.1:8082/healthz/ready""",
                                },
                            ],
                        },
                        {
                            "number": 2,
                            "title": "Run the 5-language smoke test or local Hero Demo",
                            "description": "Execute unmodified AWS/Azure SDK snippets across Python, TypeScript, Java, .NET, and Go (or filter to one installed toolchain via --lang <python|typescript|java|dotnet|go> and reuse an existing Compose stack with --no-compose)—or run the official Hero Demos in --local mode.",
                            "tabs": [
                                {
                                    "id": "local-smoke",
                                    "label": "5-Language Smoke Test",
                                    "code": """# Inside examples/quickstart-dynamodb/ or examples/quickstart-cosmos/
./smoke.sh
# Or target a single installed toolchain and preserve an already-running Compose stack:
./smoke.sh --lang python --no-compose""",
                                },
                                {
                                    "id": "local-hero",
                                    "label": "Local Hero Demos (--local)",
                                    "code": """./examples/hero-demos/run-dynamodb-demo.sh --local
./examples/hero-demos/run-cosmos-demo.sh --local""",
                                },
                            ],
                        },
                        {
                            "number": 3,
                            "title": "Tear down local containers",
                            "description": "Stop and remove the quickstart containers and volumes.",
                            "code": """docker compose down -v --remove-orphans""",
                        },
                    ],
                },
                {
                    "id": "cloud-run-deploy",
                    "title": "Path C: Deploy to Cloud Run with Composable Terraform",
                    "badge": "Production Pattern · ~10 min",
                    "summary": (
                        "Deploy your application + hardened Stage 1 bridge sidecar onto Google Cloud Run v2 using "
                        "the composable Terraform module and verify it live."
                    ),
                    "steps": [
                        {
                            "number": 1,
                            "title": "Create a dedicated workload Service Account",
                            "description": "Grant least-privilege IAM to your Cloud Run service's dedicated service account (Terraform binds table/bucket/topic IAM automatically).",
                            "code": """gcloud iam service-accounts create orders-app-sa \\
  --project="$GCP_PROJECT_ID" \\
  --display-name="Orders App Workload SA" """,
                        },
                        {
                            "number": 2,
                            "title": "Instantiate the bridge Terraform module & wire into Cloud Run v2",
                            "description": (
                                "Choose the 10-line Solo / Dev starter if you want to deploy immediately on a personal project, "
                                "or the Enterprise Production config with FEDERATED_PRINCIPAL + Cloud KMS + locked audit sinks."
                            ),
                            "tabs": [
                                {
                                    "id": "qs-tf-solo",
                                    "label": "Solo / Prototype Starter (10 lines)",
                                    "code": """module "dynamodb_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  auth_mode           = "WORKLOAD_PASSTHROUGH" # 127.0.0.1 sidecar — zero OIDC/KMS setup
  workload_sa_email   = "orders-app-sa@${var.project_id}.iam.gserviceaccount.com"

  tables = [
    { name = "Orders", hash_key = "PK", range_key = "SK" }
  ]
}""",
                                },
                                {
                                    "id": "qs-tf-enterprise",
                                    "label": "Enterprise Production (FEDERATED_PRINCIPAL)",
                                    "code": """module "dynamodb_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  audit_profile       = "compliance_strict"
  backend_profile     = "firestore-native"
  workload_sa_email   = "orders-app-sa@${var.project_id}.iam.gserviceaccount.com"

  workforce_identity_pool_id = var.workforce_identity_pool_id
  oidc_jwks_uri              = var.oidc_jwks_uri
  oidc_issuer                = var.oidc_issuer
  sts_session_kms_key_id     = var.sts_session_kms_key_id

  tables = [
    { name = "Orders", hash_key = "PK", range_key = "SK" }
  ]
}""",
                                },
                            ],
                            "note": "Need to build your own bridge image instead of ghcr.io/mdhedley/cloud-migration-bridges/<slug>:v0.5.1? Build bridges/Dockerfile.bridge with --build-arg BRIDGE=aws-dynamodb (add --build-arg GO_TAGS=nosql_multi_backend for Spanner/Bigtable).",
                        },
                        {
                            "number": 3,
                            "title": "Apply Terraform and verify against the live endpoint",
                            "description": "Apply your configuration and run the stock 5-language smoke suite against an authorized Cloud Run proxy.",
                            "code": """terraform init && terraform apply

# Verify an already-running bridge endpoint (e.g., via gcloud run services proxy):
gcloud run services proxy orders-api --region="$GCP_REGION" --port=8081 &
bash examples/quickstart-dynamodb/smoke.sh --no-compose --endpoint "http://127.0.0.1:8081" """,
                        },
                    ],
                },
            ],
        },
        "auth": {
            "intro": (
                "Authentication across cloud boundaries is one of the hardest parts of any migration. "
                "cloud-migration-bridges gives you a clean progression—start simple for local or solo projects, "
                "and step up to enterprise zero-secret federation with zero code changes."
            ),
            "approachabilityNote": (
                "Starting on a personal project or prototype? Pick WORKLOAD_PASSTHROUGH on a 127.0.0.1 sidecar—it uses "
                "Cloud Run or GKE's built-in service account with zero OIDC, zero KMS, and zero GCP Org setup. "
                "When you are ready for multi-user or enterprise production, switch auth_mode to FEDERATED_PRINCIPAL."
            ),
            "enterpriseAssurance": [
                {
                    "title": "Cryptographic Verification",
                    "detail": "Asymmetric OIDC JWTs (RS256/PS256/ES256, >=2048-bit RSA; HS256 rejected in prod) + full AWS4-HMAC-SHA256 SigV4 (±5m skew, O(1) streaming aws-chunked).",
                },
                {
                    "title": "Stateless Multi-Replica STS",
                    "detail": "Built-in AWS STS broker seals ephemeral ASIA... sessions with Cloud KMS AES-256-GCM (KMSEnvelopeSealer, 6h DEK rotation) so any replica verifies tokens statelessly.",
                },
                {
                    "title": "Anti-Smuggling & Fail-Closed Guards",
                    "detail": "Rejects multi-Authorization header smuggling, unknown AUTH_MODE values, static AKIA... under FEDERATED_PRINCIPAL, and non-loopback WORKLOAD_PASSTHROUGH at both terraform plan and Go startup.",
                },
                {
                    "title": "Compliance Audit Retention",
                    "detail": "audit_profile = \"compliance_strict\" enables DATA_READ + DATA_WRITE audit logs and locks the dedicated bridge.audit.v1 Cloud Logging bucket (1 to 3,650 days).",
                },
            ],
            "decisionMatrix": [
                {
                    "mode": "FEDERATED_PRINCIPAL",
                    "badge": "Default & Production Recommended",
                    "bestFor": "Production workloads, regulated environments (SOC2/HIPAA/PCI), multi-tenant apps, user-attributed APIs, and any shared cloud_run_internal gateway.",
                    "callerCredential": "Entra ID v2.0 / Okta / Cognito OIDC JWTs, GKE projected SA OIDC tokens, or ephemeral AWS STS SigV4 (ASIA... sealed with Cloud KMS).",
                    "gcpIdentity": "GCP Workforce Identity Pool (human/OBO) or Workload Identity Pool (services/hybrid/no-Org) via RFC 8693 STS.",
                    "auditPrincipal": "Exact external user/workload principal://.../subject/<email|sub> in all 4 Cloud Audit layers.",
                    "allowedTopologies": "sidecar_spec, cloud_run_internal, resources_only",
                    "staticSecrets": "Zero static secrets",
                },
                {
                    "mode": "VERIFIED_HMAC_MAPPING",
                    "badge": "Legacy Static-Key Transition",
                    "bestFor": "Legacy VMs, appliances, or COTS software that cannot be updated to emit OIDC tokens and still hold hardcoded AKIA... / Azure SharedKey / SAS credentials.",
                    "callerCredential": "AWS SigV4 (AKIA...), Azure SharedKey/SAS, Cosmos Master Key, or Event Grid API keys verified against GCP Secret Manager.",
                    "gcpIdentity": "Per-caller GCP Service Account impersonation via iamcredentials.googleapis.com:generateAccessToken.",
                    "auditPrincipal": "Impersonated caller GCP SA (principalEmail) + delegation chain + verified AccessKeyId in Layer 2/4.",
                    "allowedTopologies": "sidecar_spec, cloud_run_internal, resources_only",
                    "staticSecrets": "Bridge-scoped verifier secrets in GCP Secret Manager",
                },
                {
                    "mode": "WORKLOAD_PASSTHROUGH",
                    "badge": "Local Dev & Loopback Workers Only",
                    "bestFor": "Local Docker emulators, 60-second quickstarts, or headless single-tenant 127.0.0.1 sidecar cron/queue workers with no end-user principal.",
                    "callerCredential": "Loopback socket isolation (127.0.0.1 / ::1) only; skips per-request SigV4/SAS crypto checks.",
                    "gcpIdentity": "Attached Cloud Run / GKE Workload Identity Service Account (ADC).",
                    "auditPrincipal": "Workload SA + trace ID (plus optional fail-closed X-Bridge-Actor-Token user identity in Layers 2-4).",
                    "allowedTopologies": "sidecar_spec ONLY (hard-rejected on cloud_run_internal at terraform plan and Go startup)",
                    "staticSecrets": "Zero static secrets (loopback trust boundary)",
                },
            ],
            "quickPicker": [
                {
                    "question": "Deploying to production, staging, regulated environments, or a shared VPC gateway?",
                    "answer": "Choose FEDERATED_PRINCIPAL (default). Zero static secrets and full per-user Cloud Audit Logs.",
                    "pathId": "path-federated",
                },
                {
                    "question": "Running a legacy VM / COTS binary with hardcoded AKIA... or Azure SharedKey that cannot speak OIDC yet?",
                    "answer": "Choose VERIFIED_HMAC_MAPPING as a temporary transition path, then migrate to FEDERATED_PRINCIPAL.",
                    "pathId": "path-hmac",
                },
                {
                    "question": "Running local emulators or a headless single-tenant background worker with a 127.0.0.1 sidecar?",
                    "answer": "Choose WORKLOAD_PASSTHROUGH (add X-Bridge-Actor-Token if you still need per-user audit tags).",
                    "pathId": "path-passthrough",
                },
            ],
            "paths": [
                {
                    "id": "path-federated",
                    "mode": "FEDERATED_PRINCIPAL",
                    "title": "Path 1: FEDERATED_PRINCIPAL (Production Default — Zero Static Secrets)",
                    "badge": "Default & Recommended",
                    "summary": (
                        "Validates upstream OIDC JWTs (RS256/PS256/ES256, >=2048-bit RSA) or built-in AWS STS SigV4 sessions "
                        "(sealed statelessly across replicas with Cloud KMS AES-256-GCM) and exchanges them via RFC 8693 "
                        "sts.googleapis.com into a real GCP Workforce or Workload Identity principal."
                    ),
                    "flowSteps": [
                        "Client presents Entra/Okta/Cognito Bearer JWT (Azure/OIDC) OR calls bridge's built-in AWS STS AssumeRoleWithWebIdentity to mint an ephemeral ASIA... + KMS-sealed X-Amz-Security-Token.",
                        "Bridge verifies JWT signature against cached HTTPS JWKS (15m refresh, 24h stale tolerance) and/or verifies full AWS4-HMAC-SHA256 SigV4 (±5m clock skew; static AKIA... rejected).",
                        "Bridge exchanges the verified assertion via RFC 8693 sts.googleapis.com/v1/token (singleflight encrypted cache) against your GCP Workforce or Workload Identity Pool.",
                        "Every outbound GCP call carries the federated token + X-Goog-Request-Reason + custom audit headers + Layer 4 bridge.audit.v1 log.",
                    ],
                    "poolChoice": [
                        {
                            "option": "Option A: Workforce Identity Pool (workforcePools)",
                            "scope": "Organization-level (requires GCP Org + roles/iam.workforcePoolAdmin)",
                            "when": "Human end-users and On-Behalf-Of (OBO) flows from Entra ID, Okta, or Cognito.",
                            "tfVar": "workforce_identity_pool_id",
                        },
                        {
                            "option": "Option B: Workload Identity Pool (workloadIdentityPools)",
                            "scope": "Project-level (NO GCP Organization required)",
                            "when": "Microservices, Azure Managed Identities, AWS EKS IRSA, hybrid AWS IAM Roles, or projects without a GCP Org.",
                            "tfVar": "workload_identity_pool_id",
                        },
                    ],
                    "steps": [
                        {
                            "number": 1,
                            "title": "Create a GCP Workload Identity Pool (or Workforce Pool) + OIDC Provider",
                            "description": "Use a Workload Identity Pool for services or standalone projects without a GCP Org, or a Workforce Pool for human OBO users at Org scope.",
                            "tabs": [
                                {
                                    "id": "gcp-wif-cli",
                                    "label": "Project-Level Workload Pool (gcloud)",
                                    "code": """export GCP_PROJECT_ID="my-gcp-prod"
export GCP_PROJECT_NUMBER="$(gcloud projects describe "$GCP_PROJECT_ID" --format='value(projectNumber)')"
export ENTRA_TENANT_ID="00000000-0000-0000-0000-000000000000"

gcloud iam workload-identity-pools create bridge-federated-pool \\
  --project="$GCP_PROJECT_ID" --location="global" \\
  --display-name="Bridge Federated Workload Pool"

gcloud iam workload-identity-pools providers create-oidc entra-id-oidc \\
  --project="$GCP_PROJECT_ID" --location="global" \\
  --workload-identity-pool="bridge-federated-pool" \\
  --issuer-uri="https://login.microsoftonline.com/${ENTRA_TENANT_ID}/v2.0" \\
  --allowed-audiences="api://${ENTRA_TENANT_ID}/cloud-migration-bridges" \\
  --attribute-mapping="google.subject=assertion.sub,attribute.tid=assertion.tid,attribute.oid=assertion.oid" \\
  --attribute-condition="assertion.tid=='${ENTRA_TENANT_ID}'" """,
                                },
                                {
                                    "id": "gcp-workforce-cli",
                                    "label": "Org-Level Workforce Pool (gcloud)",
                                    "code": """export GCP_ORG_ID="123456789012"
export ENTRA_TENANT_ID="00000000-0000-0000-0000-000000000000"

gcloud iam workforce-pools create corp-workforce-pool \\
  --organization="$GCP_ORG_ID" --location="global" \\
  --display-name="Corporate Entra Workforce Pool"

gcloud iam workforce-pools providers create-oidc entra-id-oidc \\
  --workforce-pool="corp-workforce-pool" --location="global" \\
  --issuer-uri="https://login.microsoftonline.com/${ENTRA_TENANT_ID}/v2.0" \\
  --client-id="api://${ENTRA_TENANT_ID}/cloud-migration-bridges" \\
  --attribute-mapping="google.subject=assertion.email != null ? assertion.email : assertion.sub,attribute.tid=assertion.tid" \\
  --attribute-condition="assertion.tid=='${ENTRA_TENANT_ID}'" """,
                                },
                            ],
                            "note": "Entra ID critical check: set requested_access_token_version = 2 in your Entra App Registration manifest so tokens use the v2.0 issuer (https://login.microsoftonline.com/<tenant>/v2.0).",
                        },
                        {
                            "number": 2,
                            "title": "Create a Cloud KMS key for stateless multi-replica AWS STS sealing (AWS bridges)",
                            "description": "When serving AWS SDKs via the built-in STS broker across multiple Cloud Run/GKE replicas, create a symmetric Cloud KMS key so any replica can unseal X-Amz-Security-Token without shared state.",
                            "code": """gcloud kms keyrings create bridge-sts-ring \\
  --project="$GCP_PROJECT_ID" --location="$GCP_REGION"

gcloud kms keys create sts-session-aead \\
  --project="$GCP_PROJECT_ID" --location="$GCP_REGION" \\
  --keyring="bridge-sts-ring" --purpose="encryption" \\
  --rotation-period="30d" --next-rotation-time="$(date -u -d '+30 days' +%Y-%m-%dT%H:%M:%SZ)" """,
                            "note": "Terraform modules automatically bind roles/cloudkms.cryptoKeyEncrypterDecrypter on sts_session_kms_key_id to your workload_sa_email.",
                        },
                        {
                            "number": 3,
                            "title": "Grant least-privilege IAM to the federated principalSet & wire Terraform",
                            "description": "Grant backing resource access to the federated principal (or impersonated SA) and pass the pool, JWKS, issuer, and KMS key into your bridge Terraform module.",
                            "code": """# Example: allow an attribute-scoped federated principalSet to access a single Firestore database
gcloud projects add-iam-policy-binding "$GCP_PROJECT_ID" \\
  --member="principalSet://iam.googleapis.com/projects/${GCP_PROJECT_NUMBER}/locations/global/workloadIdentityPools/bridge-federated-pool/attribute.app/orders-service" \\
  --role="roles/datastore.user" \\
  --condition='expression=resource.name == "projects/'"${GCP_PROJECT_ID}"'/databases/(default)" || resource.name.startsWith("projects/'"${GCP_PROJECT_ID}"'/databases/(default)/"),title=scoped-firestore-db'

# In Terraform (child bridge modules accept workforce_identity_pool_id;
# direct //terraform/modules/_shared composition also accepts workload_identity_pool_id):
#   auth_mode                  = "FEDERATED_PRINCIPAL"
#   workforce_identity_pool_id = "locations/global/workforcePools/bridge-federated-pool"
#   # workload_identity_pool_id = "//iam.googleapis.com/projects/${var.gcp_project_number}/locations/global/workloadIdentityPools/bridge-federated-pool/providers/entra-id-oidc" # (_shared only)
#   oidc_jwks_uri              = "https://login.microsoftonline.com/${var.entra_tenant_id}/discovery/v2.0/keys"
#   oidc_issuer                = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"
#   sts_session_kms_key_id     = "projects/${var.gcp_project_id}/locations/${var.gcp_region}/keyRings/bridge-sts-ring/cryptoKeys/sts-session-aead" """,
                        },
                    ],
                },
                {
                    "id": "path-hmac",
                    "mode": "VERIFIED_HMAC_MAPPING",
                    "title": "Path 2: VERIFIED_HMAC_MAPPING (Legacy Static Keys & COTS Appliances)",
                    "badge": "Transition Mode",
                    "summary": (
                        "Cryptographically verifies legacy AWS SigV4 (AKIA...), Azure SharedKey/SAS, Cosmos Master Keys, "
                        "and API keys against verifier secrets stored in GCP Secret Manager, then impersonates a distinct "
                        "per-caller GCP Service Account via iamcredentials.googleapis.com:generateAccessToken."
                    ),
                    "flowSteps": [
                        "Legacy client signs request with static AWS AccessKeyId (AKIA...) or Azure SharedKey / SAS token.",
                        "Bridge loads the corresponding HMACKeyRecord from GCP Secret Manager and cryptographically recomputes the SigV4 / SharedKey / SAS signature.",
                        "Bridge impersonates that caller's mapped TargetServiceAccount via Cloud IAM Credentials API (short-lived token).",
                        "Cloud Audit Logs record the impersonated caller SA, serviceAccountDelegationInfo, and verified AccessKeyId.",
                    ],
                    "steps": [
                        {
                            "number": 1,
                            "title": "Create per-caller target GCP Service Accounts & grant Token Creator",
                            "description": "Isolate each legacy caller to its own least-privilege target SA and grant the bridge's workload SA permission to impersonate only those target SAs.",
                            "code": """gcloud iam service-accounts create legacy-erp-caller --project="$GCP_PROJECT_ID"

# Allow the bridge workload SA to impersonate this specific legacy caller SA
gcloud iam service-accounts add-iam-policy-binding \\
  "legacy-erp-caller@${GCP_PROJECT_ID}.iam.gserviceaccount.com" \\
  --member="serviceAccount:bridge-gateway-sa@${GCP_PROJECT_ID}.iam.gserviceaccount.com" \\
  --role="roles/iam.serviceAccountTokenCreator" """,
                        },
                        {
                            "number": 2,
                            "title": "Store the verifier secret mapping in GCP Secret Manager",
                            "description": "Store bridge-scoped verifier records in Secret Manager and grant roles/secretmanager.secretAccessor to the bridge workload SA.",
                            "code": """gcloud secrets create bridge-hmac-legacy-erp --project="$GCP_PROJECT_ID" --replication-policy="automatic"

printf '%s' '{"accessKeyId":"AKIAEXAMPLELEGACY01","secretAccessKey":"<rotated-bridge-secret>","targetServiceAccount":"legacy-erp-caller@'"$GCP_PROJECT_ID"'.iam.gserviceaccount.com","principalLabel":"legacy-erp-vm"}' \\
  | gcloud secrets versions add bridge-hmac-legacy-erp --data-file=-

gcloud secrets add-iam-policy-binding bridge-hmac-legacy-erp \\
  --member="serviceAccount:bridge-gateway-sa@${GCP_PROJECT_ID}.iam.gserviceaccount.com" \\
  --role="roles/secretmanager.secretAccessor" """,
                        },
                        {
                            "number": 3,
                            "title": "Enable VERIFIED_HMAC_MAPPING in Terraform",
                            "description": "Set auth_mode = \"VERIFIED_HMAC_MAPPING\" on either sidecar_spec or cloud_run_internal, and schedule a follow-up ticket to migrate the caller to FEDERATED_PRINCIPAL.",
                            "code": """module "legacy_s3_gateway" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-s3-advanced?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "cloud_run_internal"
  auth_mode           = "VERIFIED_HMAC_MAPPING"
  vpc_network_id      = google_compute_network.app_vpc.id
  workload_sa_email   = "bridge-gateway-sa@${var.project_id}.iam.gserviceaccount.com"
}""",
                        },
                    ],
                },
                {
                    "id": "path-passthrough",
                    "mode": "WORKLOAD_PASSTHROUGH",
                    "title": "Path 3: WORKLOAD_PASSTHROUGH (Local Dev & Headless Loopback Sidecars)",
                    "badge": "Loopback Only (127.0.0.1)",
                    "summary": (
                        "Relies exclusively on OS loopback socket isolation (127.0.0.1 / ::1) and executes outbound GCP calls "
                        "using the container's attached GCP Workload Identity Service Account (ADC). Hard-blocked on "
                        "network-exposed gateways (ErrNonLoopbackPassthrough) at both terraform plan and Go startup."
                    ),
                    "flowSteps": [
                        "App container sends requests over localhost (127.0.0.1:<port>) inside the same Cloud Run revision or GKE Pod.",
                        "Bridge enforces loopback-only binding at startup (refuses 0.0.0.0 unless explicit dev override BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true).",
                        "Bridge calls GCP using the pod/service attached Workload Identity Service Account (ADC).",
                        "Optional 3-Tier Web App boost: attach X-Bridge-Actor-Token: <User OIDC JWT> (verified fail-closed in <0.05 ms via JWKS) to stamp verified user identity into Audit Layers 2-4 with zero STS RTT!",
                    ],
                    "steps": [
                        {
                            "number": 1,
                            "title": "Use sidecar_spec with WORKLOAD_PASSTHROUGH for headless workers",
                            "description": "Only valid for sidecar_spec (never cloud_run_internal). Ideal for batch jobs, queue consumers, and local emulators.",
                            "code": """module "worker_sqs_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-sqs-sns?ref=v0.5.1"

  project_id          = var.project_id
  region              = var.region
  deployment_topology = "sidecar_spec"         # cloud_run_internal is REJECTED by Terraform validation!
  auth_mode           = "WORKLOAD_PASSTHROUGH"
  workload_sa_email   = google_service_account.batch_worker.email
}""",
                        },
                        {
                            "number": 2,
                            "title": "Optional: High-QPS 3-Tier Web App Pattern (X-Bridge-Actor-Token)",
                            "description": (
                                "If you have a high-QPS web app sharing DB connection pools across users, pass the caller's "
                                "OIDC JWT in X-Bridge-Actor-Token (Stage 1) or with_audit_actor(...) (Stage 2). Works in ALL 3 auth modes "
                                "and verifies signatures fail-closed locally via JWKS in <0.05 ms with zero STS overhead."
                            ),
                            "code": """# Configure OIDC_JWKS_URI + OIDC_ISSUER on the bridge, then send per-request:
#   X-Bridge-Actor-Token: <eyJhbGciOiJSUzI1NiIs...>
# Stage 2 SDK equivalent (Python context manager; TS/Java/.NET/Go helpers also available):
#   with client.with_audit_actor(oidc_token=jwt_token): ...""",
                        },
                    ],
                },
            ],
            "auditLayers": [
                {
                    "layer": "Layer 1",
                    "name": "GCP IAM Principal (principalSubject)",
                    "detail": "Recorded natively in Cloud Audit Logs authenticationInfo.principalSubject (federated principal://...) or impersonated SA delegation chain.",
                },
                {
                    "layer": "Layer 2",
                    "name": "X-Goog-Request-Reason Header",
                    "detail": "Propagated on gRPC/HTTP calls to GCP backends carrying trace ID, source bridge operation, and verified actor subject.",
                },
                {
                    "layer": "Layer 3",
                    "name": "Backend-Native Custom Audit Fields",
                    "detail": "GCS x-goog-custom-audit-* headers, Cloud Spanner RequestTag, and Pub/Sub ce-actorsubject attributes.",
                },
                {
                    "layer": "Layer 4",
                    "name": "Immutable bridge.audit.v1 Cloud Logging Sink",
                    "detail": "Dedicated analytics-enabled Cloud Logging bucket (locked retention under audit_profile = \"compliance_strict\", 1-3650 days).",
                },
            ],
            "envVars": [
                {"name": "AUTH_MODE", "default": "FEDERATED_PRINCIPAL", "purpose": "Selects FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH (unknown values fail closed)."},
                {"name": "BRIDGE_LISTEN_ADDR", "default": "127.0.0.1:<port>", "purpose": "Loopback enforced for WORKLOAD_PASSTHROUGH and BRIDGE_TLS_AUTO_SELF_SIGNED."},
                {"name": "WORKFORCE_IDENTITY_POOL_ID", "default": "(empty)", "purpose": "Org-level GCP Workforce Identity Pool/provider path for human/OBO RFC 8693 exchange."},
                {"name": "WORKLOAD_IDENTITY_POOL_ID", "default": "(empty)", "purpose": "Project-level GCP Workload Identity Pool/provider path for services, hybrid compute, or no-Org projects."},
                {"name": "OIDC_JWKS_URI / OIDC_ISSUER / OIDC_AUDIENCE", "default": "(empty)", "purpose": "Asymmetric OIDC JWT verification (RS256/PS256/ES256, >=2048-bit RSA); Entra must use v2.0 issuer."},
                {"name": "STS_SESSION_KMS_KEY_ID", "default": "(empty)", "purpose": "Cloud KMS CryptoKey resource ID for stateless multi-replica AWS STS AEAD session sealing."},
                {"name": "AUDIT_PROFILE", "default": "mutations_and_denials", "purpose": "mutations_and_denials | compliance_strict (DATA_READ+DATA_WRITE + locked bucket) | minimal."},
                {"name": "SCHEMA_MODE", "default": "BILINGUAL_NATIVE", "purpose": "BILINGUAL_NATIVE (clean native GCP schemas) | STRICT_ENVELOPE (opt-in edge-case preservation)."},
                {"name": "AUTO_PROVISION_DEV / ALLOW_DESTRUCTIVE_DEV", "default": "false / false", "purpose": "Production control-plane guard: blocks mutating DDL (403 bridge-cpguard) so Terraform owns infrastructure."},
                {"name": "BRIDGE_SEMANTIC_MODE", "default": "strict", "purpose": "strict (fail-closed 400/501 bridge-semantic-strict on unsupported constructs) | relaxed_all."},
            ],
        },
        "components": {
            "bridges": component_specs,
            "nosqlBackends": [
                {
                    "profile": "firestore-native",
                    "name": "Firestore Enterprise (Default)",
                    "buildTag": "Included in default binary",
                    "envVars": "BACKEND_PROFILE=firestore-native, FIRESTORE_DATABASE_ID",
                    "whenToChoose": "Best default for most DynamoDB & Cosmos DB workloads: serverless scaling, native document model, automatic composite pushdown.",
                },
                {
                    "profile": "cloud-spanner",
                    "name": "Cloud Spanner",
                    "buildTag": "Requires -tags nosql_multi_backend",
                    "envVars": "BACKEND_PROFILE=cloud-spanner, SPANNER_INSTANCE_ID, SPANNER_DATABASE_ID",
                    "whenToChoose": "Global multi-region strong consistency, high-throughput SQL pushdown (JSON_VALUE), and >1 MiB relational/document hybrid workloads.",
                },
                {
                    "profile": "cloud-bigtable",
                    "name": "Cloud Bigtable",
                    "buildTag": "Requires -tags nosql_multi_backend",
                    "envVars": "BACKEND_PROFILE=cloud-bigtable, BIGTABLE_INSTANCE_ID, BIGTABLE_TABLE_NAME",
                    "whenToChoose": "Massive high-QPS key-range workloads (IoT, ad-tech, time-series, wide-column DynamoDB/Cosmos tables) with predictable low latency.",
                },
                {
                    "profile": "memory",
                    "name": "In-Memory Store (Dev / Unit Tests)",
                    "buildTag": "Included in default binary",
                    "envVars": "BRIDGE_STORE_DRIVER=memory",
                    "whenToChoose": "Zero-dependency unit tests and Dockerless local development; never use in production.",
                },
            ],
            "stage2Ecosystem": {
                "totalPackages": 40,
                "corePackages": 5,
                "tierAPackages": 35,
                "languages": ["Python 3.12+", "TypeScript / Node.js", "Java 21", "C# / .NET 8", "Go 1.24"],
                "wasmBacked": ["aws-dynamodb", "azure-cosmos-nosql", "aws-sqs-sns", "azure-servicebus-queues"],
                "nativeSync": ["azure-blob-storage", "aws-s3-advanced", "secrets-config-kms"],
                "summary": (
                    "Stage 2 is optional—most teams graduate directly from Stage 1 (wire bridge) to Stage 3 (native GCP + resources_only). "
                    "When you want method-by-method incremental refactoring inside application code, 40 packages (5 core + 35 Tier-A stateful bridges) "
                    "provide source-compatible APIs with a .native / .NativeClient escape hatch and shared Go 1.24 Wasm query execution."
                ),
            },
            "compassCommands": [
                {
                    "cmd": "bridge-compass version",
                    "stage": "Info",
                    "description": "Prints the embedded CLI and manifest release version (v0.5.1).",
                },
                {
                    "cmd": "bridge-compass scan <path> [--runtime-profile <ndjson>] [--format json|markdown|html]",
                    "stage": "Pre-Migration Assessment",
                    "description": "Statically scans Python, TS/JS, Java, C#/.NET, Go, Terraform, CloudFormation, and Bicep codebases and emits PASS_NATIVE_GCP, PASS_STAGE1, WARN_CONFIG_OR_SCALE, or BLOCKER_UNSUPPORTED verdicts.",
                },
                {
                    "cmd": "bridge-compass init-terraform <path> --out-dir <dir> [--topology sidecar_spec|cloud_run_internal|resources_only]",
                    "stage": "Initial Scaffolding",
                    "description": "Generates terraform fmt-compliant starter HCL referencing //terraform/modules/<slug> for every bridge detected in your repo.",
                },
                {
                    "cmd": "bridge-compass doctor --bridge <slug> --bridge-url <url> --config <stage2_sdk_config.json> [--strict]",
                    "stage": "Live Diagnostics",
                    "description": "Validates live sidecar health, auth mode alignment, schema mode, and backing GCP connectivity (--strict fails CI on WARN).",
                },
                {
                    "cmd": "bridge-compass replay --capture <file.ndjson> [--target <url>] [--filter-errors] [--export-repro <out.json>]",
                    "stage": "Staging Verification",
                    "description": "Replays sanitized staging traffic captures with p99 latency regression checks and exports bridge.repro.v1 bundles for bug reports.",
                },
                {
                    "cmd": "bridge-compass plan-evolution <path> [--target-stage 1|2|3|all] [--to-category0] [--metrics-url <url>]",
                    "stage": "Stage 3 Cutover",
                    "description": "Maps file/line call sites across Stages 1->2->3, generates Category 0 graduation checklists, and computes live exit-ramp burn-down scores.",
                },
            ],
        },
        "terraform": terraform_catalog,
        "operations": {
            "lifecycleSteps": [
                {
                    "step": "1. Assess",
                    "command": "bridge-compass scan ./my-service --format markdown -o readiness.md",
                    "detail": "Identify AWS/Azure SDK call sites, Category 0 native opportunities, and any unsupported or strict-mode operations before writing Terraform.",
                },
                {
                    "step": "2. Scaffold",
                    "command": "bridge-compass init-terraform ./my-service --out-dir ./infra --topology sidecar_spec",
                    "detail": "Generate starter Terraform modules pinned to v0.5.1 with FEDERATED_PRINCIPAL and AUTO_PROVISION_DEV=false defaults.",
                },
                {
                    "step": "3. Pre-Flight Doctor",
                    "command": "bridge-compass doctor --bridge aws-dynamodb --bridge-url http://127.0.0.1:8081 --config stage2_sdk_config.json --strict",
                    "detail": "Verify live readiness, identity pool wiring, schema mode, and backing resource discovery before shifting traffic.",
                },
                {
                    "step": "4. Staging Replay",
                    "command": "bridge-compass replay --capture staging-capture.ndjson --target http://127.0.0.1:8081 --max-p99-regression-ms 15",
                    "detail": "Replay sanitized staging workloads to verify semantic parity and latency budgets; export repro bundles with --export-repro if any edge case surfaces.",
                },
                {
                    "step": "5. Track Exit Ramp & Retire",
                    "command": "bridge-compass plan-evolution ./my-service --target-stage 3 --metrics-url http://127.0.0.1:8081/metrics",
                    "detail": "Monitor Stage 1 traffic burn-down to zero, then switch deployment_topology = \"resources_only\" in Terraform to retire the sidecar cleanly.",
                },
            ],
            "errorOrigins": [
                {
                    "header": "bridge-cpguard",
                    "httpStatus": "403 Forbidden",
                    "meaning": "Mutating control-plane DDL (CreateTable, CreateQueue, CreateBucket, DeleteTable) was blocked because AUTO_PROVISION_DEV=false.",
                    "remediation": "Provision the table, queue, or bucket declaratively via your bridge Terraform module. Only set AUTO_PROVISION_DEV=true in local dev/ephemeral sandboxes.",
                },
                {
                    "header": "bridge-semantic-strict",
                    "httpStatus": "400 / 501",
                    "meaning": "Query, filter, or model ID uses an unsupported semantic construct (e.g., Cosmos ST_DISTANCE, unmapped Bedrock model ID) under BRIDGE_SEMANTIC_MODE=strict.",
                    "remediation": "Rewrite the query using supported operators, add an explicit model_routing_map entry, or test in the API & Wasm Lab and click 'Report Query on GitHub'.",
                },
                {
                    "header": "bridge-auth",
                    "httpStatus": "401 / 403",
                    "meaning": "OIDC JWT signature/issuer/audience mismatch, expired SigV4 (±5m clock skew), static AKIA... sent under FEDERATED_PRINCIPAL, or missing/invalid X-Bridge-Actor-Token.",
                    "remediation": "Verify OIDC_ISSUER (Entra v2.0), OIDC_JWKS_URI, OIDC_AUDIENCE, and STS KMS key IAM. Run bridge-compass doctor --strict.",
                },
                {
                    "header": "bridge-validation",
                    "httpStatus": "400 Bad Request",
                    "meaning": "Malformed wire request, invalid DynamoDB reserved keyword (e.g. unaliased 'status'), or schema constraint violation.",
                    "remediation": "Check the error message (for DynamoDB reserved keywords, alias via ExpressionAttributeNames like #status).",
                },
                {
                    "header": "gcp-upstream",
                    "httpStatus": "4xx / 5xx",
                    "meaning": "The underlying Google Cloud API (Firestore, Spanner, GCS, Pub/Sub, KMS, Vertex AI) returned an error or quota limit.",
                    "remediation": "Inspect Cloud Audit Logs / workload SA IAM permissions, verify the backing resource exists in GCP, and check quota limits.",
                },
            ],
            "scalingMitigations": [
                {
                    "bottleneck": "Cloud Run CPU throttling during background leases",
                    "impact": "SQS/Service Bus >600s visibility-timeout heartbeats or AMQP 1.0 connections stall when no HTTP request is active.",
                    "mitigation": "Terraform _shared automatically sets sidecar_cpu_idle = false for aws-sqs-sns, azure-servicebus-queues, aws-kinesis, and azure-eventhubs.",
                },
                {
                    "bottleneck": "Pub/Sub 1 MB/s ordering-key throughput limit",
                    "impact": "Single hot SQS FIFO MessageGroupId or Kinesis PartitionKey saturates Pub/Sub per-key publish quota.",
                    "mitigation": "Shard high-volume FIFO MessageGroupIds and monitor Pub/Sub ordering-key latency; consider Managed Kafka for multi-GB/s streams.",
                },
                {
                    "bottleneck": "GCS 32-component Compose limit & 1 write/sec/object",
                    "impact": "S3 Multipart Uploads or Azure PutBlockList with >32 parts fail naive single-pass GCS Compose.",
                    "mitigation": "S3 and Azure Blob bridges automatically build recursive 32-ary GCS Compose trees and expire abandoned parts via _bridge_staging/ lifecycle rules.",
                },
                {
                    "bottleneck": "Firestore 1 MiB document size vs Cosmos DB 2 MiB items",
                    "impact": "Large Cosmos JSON items >1 MiB fail raw Firestore writes.",
                    "mitigation": "azure-cosmos-nosql supports large_item_overflow_mode = \"AUTO_CHUNK\" (or switch backend_profile to cloud-spanner).",
                },
                {
                    "bottleneck": "Unindexed NoSQL scans causing read amplification",
                    "impact": "Full table scans read thousands of documents per request.",
                    "mitigation": "Define GSIs/composite indexes in Terraform, test pushdown in the Wasm Lab, and enforce BRIDGE_MAX_RESIDUAL_SCAN_DOCS.",
                },
                {
                    "bottleneck": "STS / KMS / Secret Manager burst latency on cold starts",
                    "impact": "Thundering-herd token exchange or secret reads trigger upstream rate limits.",
                    "mitigation": "Bridges use singleflight encrypted RFC 8693 token caches, 6h KMS DEK rotation, and configurable cache_ttl_seconds (60s default).",
                },
            ],
            "agentAdoption": {
                "title": "Using Coding Agents (Claude Code, Codex, Antigravity agy, Cursor)",
                "summary": (
                    "The repository includes dedicated machine-readable entry points so coding agents can scan your AWS/Azure "
                    "repo, scaffold pinned Terraform, wire endpoints, and verify locally without guessing flags or auth rules."
                ),
                "files": [
                    {"label": "llms.txt (Compact Agent Index)", "url": f"{GITHUB_BLOB_BASE}/llms.txt", "desc": "Dense root index with exact 15 bridge slugs, ports, Terraform subpaths, and hard guardrails."},
                    {"label": "docs/AGENT_ADOPTION.md (6-Step Playbook)", "url": f"{GITHUB_BLOB_BASE}/docs/AGENT_ADOPTION.md", "desc": "Deterministic procedure for migrating an external AWS or Azure repo onto Google Cloud."},
                    {"label": "docs/portal/data.json (Full Machine Catalog)", "url": "./data.json", "desc": "Structured JSON of all 11 manifests, 169 API operations, and live-parsed Terraform module schemas."},
                ],
                "prompt": """Migrate this service to Google Cloud using https://github.com/mdhedley/cloud-migration-bridges (v0.5.1).
First read `llms.txt` and `docs/AGENT_ADOPTION.md` in that repo.
1. Run `bridge-compass scan` on this repo and report any Category 0 native GCP matches or BLOCKER_UNSUPPORTED calls.
2. Ask me whether this is a solo/prototype deployment (`WORKLOAD_PASSTHROUGH` sidecar) or enterprise production (`FEDERATED_PRINCIPAL`).
3. Scaffold pinned `//terraform/modules/<slug>?ref=v0.5.1` Terraform config using `sidecar_spec` (keep `BILINGUAL_NATIVE` and `AUTO_PROVISION_DEV=false`).
4. Wire endpoint env overrides without rewriting our business logic, and verify locally against the Firestore/PubSub/GCS emulator before finishing.""",
            },
            "docsDirectory": [
                {
                    "group": "Migration Playbooks",
                    "items": [
                        {"title": "AWS End-to-End Migration Playbook", "url": f"{GITHUB_BLOB_BASE}/docs/playbooks/aws-migration-playbook.md", "desc": "DynamoDB, SQS/SNS, EventBridge, S3, Secrets/KMS, and Lambda on Cloud Run."},
                        {"title": "Azure End-to-End Migration Playbook", "url": f"{GITHUB_BLOB_BASE}/docs/playbooks/azure-migration-playbook.md", "desc": "Cosmos DB, Service Bus, Blob, Event Grid, Key Vault, and Functions on GKE/Cloud Run."},
                        {"title": "Identity Federation Setup Guide (GCP, AWS & Azure)", "url": f"{GITHUB_BLOB_BASE}/docs/playbooks/identity-federation-setup.md", "desc": "Complete Terraform & CLI setup for Workforce/Workload pools, Entra ID, AWS STS, and KMS."},
                        {"title": "Stage 1 -> Stage 3 Evolution Walkthrough", "url": f"{GITHUB_BLOB_BASE}/docs/playbooks/stage1-to-stage3-evolution.md", "desc": "From bridge-compass scan to BILINGUAL_NATIVE coexistence and resources_only retirement."},
                    ],
                },
                {
                    "group": "Core Architecture Guides",
                    "items": [
                        {"title": "01 — System Architecture", "url": f"{GITHUB_BLOB_BASE}/docs/architecture/01-system-architecture.md", "desc": "Multi-protocol Go router, control-plane guard, and OpenTelemetry observability."},
                        {"title": "02 — 3-Stage Evolution & Bilingual Contract", "url": f"{GITHUB_BLOB_BASE}/docs/architecture/02-three-stage-evolution-model.md", "desc": "BILINGUAL_NATIVE vs STRICT_ENVELOPE storage guarantees."},
                        {"title": "03 — Terraform Modules & Deployment Topologies", "url": f"{GITHUB_BLOB_BASE}/docs/architecture/03-terraform-and-deployment-topologies.md", "desc": "Sidecar specs, VPC-internal Cloud Run, and resources_only upgrade contract."},
                        {"title": "04 — Scaling Concerns, Quotas & Performance", "url": f"{GITHUB_BLOB_BASE}/docs/architecture/04-scaling-and-performance-guide.md", "desc": "Cloud physics mismatches, <1.2 ms sidecar budgets, and mitigations."},
                        {"title": "05 — bridge-compass CLI & Conformance", "url": f"{GITHUB_BLOB_BASE}/docs/architecture/05-bridge-compass-and-conformance.md", "desc": "Static AST readiness scanner and cross-stage conformance testing."},
                        {"title": "06 — Identity, Principal Attribution & 4-Layer Audit", "url": f"{GITHUB_BLOB_BASE}/docs/architecture/06-identity-and-audit-architecture.md", "desc": "Cryptographic design of FEDERATED_PRINCIPAL, HMAC mapping, and audit sinks."},
                        {"title": "11 — GenAI Model Garden Strict Routing", "url": f"{GITHUB_BLOB_BASE}/docs/architecture/11-genai-model-garden-routing-spec.md", "desc": "Zero-forced-migration routing across Claude 4.x/5.x, GPT-6, and Gemini 4."},
                    ],
                },
                {
                    "group": "Quickstarts & Hero Demos",
                    "items": [
                        {"title": "Unmodified Official-Repo Hero Demos", "url": f"{GITHUB_BLOB_BASE}/examples/hero-demos/README.md", "desc": "Turnkey AWS DynamoDB Item Tracker and Azure Cosmos DB Node.js sample harnesses."},
                        {"title": "DynamoDB 60-Second 5-Language Quickstart", "url": f"{GITHUB_BLOB_BASE}/examples/quickstart-dynamodb/README.md", "desc": "Local Firestore emulator + Python, TS, Java, .NET, Go stock SDK snippets."},
                        {"title": "Cosmos DB 60-Second HTTPS 5-Language Quickstart", "url": f"{GITHUB_BLOB_BASE}/examples/quickstart-cosmos/README.md", "desc": "Native HTTPS + emulator.pem trust across all 5 languages."},
                        {"title": "AWS SQS & SNS 60-Second Local Quickstart", "url": f"{GITHUB_BLOB_BASE}/examples/quickstart-sqs-sns/README.md", "desc": "Local Pub/Sub emulator + Python & Go queue/topic smoke checks (:8083)."},
                        {"title": "AWS S3 Advanced 60-Second Local Quickstart", "url": f"{GITHUB_BLOB_BASE}/examples/quickstart-s3-advanced/README.md", "desc": "Local fake-gcs-server + Python & Go object, CRC32, and tagging checks (:8090)."},
                        {"title": "Secrets, Config & KMS 60-Second Local Quickstart", "url": f"{GITHUB_BLOB_BASE}/examples/quickstart-secrets-kms/README.md", "desc": "Local GCP mock backend + AWS/Azure secrets, config, and KMS checks (:8091)."},
                        {"title": "GenAI (Bedrock + Azure OpenAI) 60-Second Local Quickstart", "url": f"{GITHUB_BLOB_BASE}/examples/quickstart-genai/README.md", "desc": "Local Vertex AI & Model Armor mock backend + Bedrock/AOAI checks (:8092)."},
                    ],
                },
            ],
        },
    }

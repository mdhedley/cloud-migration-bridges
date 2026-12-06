# Platform Drift Defense, Semantic Fidelity & Day-2 Production Resilience

## 1. Why Migration Bridges Fail in Practice—and How `cloud-migration-bridges` Prevents It

Historically, multi-cloud wire-protocol proxies and database compatibility layers fail for two structural reasons:

1. **Unbounded Platform Drift & Maintenance-Surface Explosion:** Source cloud providers continuously add operations, alter default SDK wire encodings (such as AWS SDKs enabling Smithy `rpc-v2-cbor` or `x-amz-checksum-crc32` by default), and introduce new API versions (`x-ms-version`), while hand-maintaining bespoke wrapper SDKs across `N bridges × M languages` overwhelms maintainers.
2. **Real-World Production Brittleness:** Solutions pass synthetic CRUD unit tests against mocks/emulators, only to fail in production due to opinionated ORM/framework quirks (`Spring Cloud AWS`, `DynamoDBMapper`, `ElectroDB`, `EF Core Cosmos`, `MassTransit`, `Celery`), silent semantic mismatches (eventual vs. strong consistency, partial batch atomicity), dynamic runtime expressions invisible to static AST scanners, sidecar startup/shutdown race conditions, or opaque `500` errors during cutover.

This specification defines the seven engineering subsystems that harden `cloud-migration-bridges` against both failure modes across the **`v0.5.0`** platform and future GA releases.

```mermaid
flowchart TB
    subgraph Drift["Part I: Anti-Drift & Bounded Maintenance Surface"]
        SpecLock["Multi-Cloud Spec Lock &\nExpanded Live Wire Probes\n(Botocore + Azure TypeSpec + GCP)"]
        PolyCanary["Weekly Unpinned Polyglot\nLatest-SDK Wire Canary ($0)\n(Go / Java / JS / .NET / Python)"]
        ScopeFreeze["Data-Plane 80/20 Freeze,\nTiered Stage 2 SDKs,\n& Category 0 Retirement SLA"]
    end

    subgraph Resilience["Part II: Query Correctness, Real-World Fidelity & Day-2 Operability"]
        QueryCorpus["Differential Query & Filter\nConformance Corpus (>=1,500 Vectors)\n(Upstream OSS + Oracle + 4-Way Pushdown)"]
        StrictSem["Fail-Loudly Strict Semantics\n(BRIDGE_SEMANTIC_MODE) &\nORM/Framework Conformance Gate"]
        Observe["Passive Runtime Observe &\nSanitized Traffic Record/Replay\n(bridge.capture.v1 -> bridge-compass)"]
        Day2Ops["Sidecar Drain Lifecycle,\nX-Bridge-Error-Origin, doctor CLI,\n& Exit-Ramp Burn-Down Metrics"]
    end

    SpecLock --> PolyCanary --> ScopeFreeze
    QueryCorpus --> StrictSem --> Observe --> Day2Ops
    Drift -->|"Protects Wire & SDK Contracts"| Resilience
```

---

## 2. Multi-Cloud Upstream Specification Lock & Live Wire Probe Expansion

### 2.1 Current Baseline & Identified Gaps
- [`conformance/scripts/check_upstream_api_drift.py`](../../conformance/scripts/check_upstream_api_drift.py) currently locks **10 AWS `botocore` Smithy service models** in [`conformance/vectors/upstream-spec-lock.json`](../../conformance/vectors/upstream-spec-lock.json), leaving **Azure** specifications unlocked.
- [`conformance/scripts/record_golden_vectors.py`](../../conformance/scripts/record_golden_vectors.py) captures live wire vectors for **8 AWS services** and **3 Azure Storage services** (Blob, Queue, Table), leaving Cosmos DB NoSQL, Service Bus, Event Grid, Event Hubs, Key Vault, and App Configuration unprobed against live Azure endpoints.

### 2.2 Unified Upstream Specification Lock (`conformance/vectors/upstream-spec-lock.json` v2)

`conformance/scripts/check_upstream_api_drift.py` is extended to inspect **both** AWS Botocore Smithy models and official Microsoft Azure REST/TypeSpec definitions from `Azure/azure-rest-api-specs` (fetched via sparse GitHub tarball/tree API at `$0` cloud cost):

| Cloud | Source Specification Artifact | Services & API Versions Locked in `upstream-spec-lock.json` | Drift Signals Monitored |
|---|---|---|---|
| **AWS** | Latest PyPI `botocore` (`service-2.json` Smithy models) | `dynamodb`, `dynamodbstreams`, `sqs`, `sns`, `events`, `kinesis`, `s3`, `secretsmanager`, `ssm`, `kms`, `bedrock-runtime`, `states`, `cognito-idp` | `protocol`, `protocols` array (e.g., `rpc-v2-cbor` additions), `checksumFormat`, `httpChecksum` traits (`requestChecksumRequired`), `targetPrefix`, added/removed `operations`. |
| **Azure** | `Azure/azure-rest-api-specs` (`specification/*/data-plane/**/stable/*.json` & `preview/*.json`) | `cosmos-db` (Data Plane REST + headers), `servicebus` (`2021-05` REST + `$management`), `eventgrid` (`2018-01-01`, `2024-06-01`), `eventhubs`, `storage` (`2023-11-03`+), `keyvault` (`7.4`–`7.6`+), `azconfig` (`2023-11-01`+) | Latest stable `api-version` / `x-ms-version` date string, `operationId` catalog, required `x-ms-*` request/response headers, error schema shapes. |
| **GCP (Target)** | `bridges/go.mod` (`cloud.google.com/go/*` module versions) + `mockgcp` proto descriptors | `firestore`, `spanner`, `bigtable`, `pubsub`, `storage`, `kms`, `secretmanager`, `parametermanager`, `cloudtasks`, `eventarc` | gRPC method signatures, `google.rpc.ErrorInfo` reason codes, local emulator image digests in `conformance/emulators/docker-compose.emulators.yml`. |

#### CLI & Exit Code Contract (`check_upstream_api_drift.py`)
```bash
python3 conformance/scripts/check_upstream_api_drift.py \
  --cloud both \
  --baseline-file conformance/vectors/upstream-spec-lock.json \
  --manifests-dir manifests \
  --report-out /tmp/upstream-drift-report.md
```
- **Exit `0`:** Upstream AWS + Azure specs match `upstream-spec-lock.json`, and every data-plane operation in `upstream-spec-lock.json` is explicitly classified in `manifests/*.manifest.json` (`supported`, `discovery_only`, or `unsupported`).
- **Exit `2`:** Upstream drift or unclassified operation detected; writes a Markdown diff table with exact `manifests/*.manifest.json` classification instructions and opens/updates a deduplicated `upstream-api-drift` GitHub Issue via [`.github/workflows/weekly-golden-vectors.yml`](../../.github/workflows/weekly-golden-vectors.yml).

### 2.3 Expanded Live Azure & AWS Golden Wire Probes (`record_golden_vectors.py`)

`conformance/scripts/record_golden_vectors.py` adds ephemeral, Free/Serverless/Basic-tier Azure probes inside `rg-gcp-bridge-vectors` (`eastus`, protected by `try ... finally:` resource deletion and the existing `$10/mo` Azure consumption budget):

1. **Azure Cosmos DB (`azure-cosmos`):** Serverless account (`EnableServerless` capability) → `CreateDatabaseIfNotExists`, `CreateContainerIfNotExists`, `UpsertItem`, `ReadItem` (`If-Match` / `If-None-Match` `_etag` format), `QueryItems` (`x-ms-documentdb-query-enablecrosspartition`, `x-ms-continuation`, `x-ms-request-charge`), and `409`/`412` error JSON shapes.
2. **Azure Service Bus (`azure-servicebus`):** Basic/Standard namespace → Queue create, `send_messages` + `receive_messages` over **both** AMQP 1.0 (`5671`), AMQP-over-WebSockets (`443`), and HTTPS REST `PeekLock` (`BrokerProperties` JSON header format).
3. **Azure Key Vault & App Configuration (`azure-keyvault-secrets`, `azure-keyvault-keys`, `azure-appconfiguration`):** Ephemeral vault (`soft_delete` purged in `finally:`) + Free/Standard store → Secret `set`/`get`, Key `encrypt`/`decrypt` (`RSA-OAEP-256`), and ConfigurationSetting `etag` conditional read.
4. **AWS Kinesis (`kinesis`):** On-Demand stream (`gcp-bridge-vec-<run_id>`) → `PutRecord`, `GetShardIterator`, `GetRecords`, and `DescribeStreamSummary` (capturing JSON 1.1 vs CBOR content-type negotiation).

---

## 3. Weekly Unpinned Polyglot "Latest-SDK" Wire Canary

### 3.1 Problem Solved
`record_golden_vectors.py` executes Python `boto3` and `azure-*`. However, **AWS SDK for Go v2, Java v2, JavaScript v3, and .NET v3.7+/v4**—as well as **Azure SDKs for .NET, Java, JS, and Go**—ship independent wire-level behavioral changes. Examples from recent cloud history include:
- AWS SDKs enabling `x-amz-checksum-crc32` + `aws-chunked` trailers by default on S3 (`request_checksum_calculation = WHEN_SUPPORTED`) in early 2025—breaking S3-compatible proxies overnight.
- AWS SDK for Java v2 and Go v2 migrating DynamoDB, SQS, and Kinesis clients from `AWSQuery` / `json-1.0` to `json-1.0` `@awsQueryCompatible` or Smithy `rpc-v2-cbor`.
- Azure `.NET` and `Java` SDKs bumping default `x-ms-version` headers on minor package releases.

### 3.2 Architecture & Workspace Layout (`conformance/canary/polyglot/`)

A zero-cloud-cost (`$0.00`) polyglot wire-canary harness runs against local **Stage 1 Go bridge binaries + `mockgcp` + local GCP emulators** every Saturday at `02:30 UTC` via `.github/workflows/weekly-polyglot-sdk-canary.yml` (and locally via `make test-sdk-canary`):

```text
conformance/canary/polyglot/
├── README.md
├── run_canary.py              # Orchestrates Stage 1 bridges + wire-tap proxy + 5-language runners
├── python/                    # pip install -U boto3 azure-cosmos azure-servicebus azure-storage-blob ...
├── typescript/                # pnpm add @aws-sdk/client-dynamodb@latest @azure/cosmos@latest ...
├── java/                      # MavenLATEST version range ([2.0,)) for software.amazon.awssdk:* & com.azure:*
├── dotnet/                    # dotnet add package AWSSDK.* --prerelease=false (latest stable) & Azure.*
└── go/                        # go get -u github.com/aws/aws-sdk-go-v2/... github.com/Azure/azure-sdk-for-go/...
```

### 3.3 Mandatory Wire Assertions Per Language
Each language canary executes a compact 12-operation smoke matrix routed through an in-process raw HTTP/AMQP wire recorder (`run_canary.py`) into the Stage 1 Go bridges:
1. **CRUD + Error Round-Trip:** `PutItem`/`GetItem`/`ConditionalCheckFailedException`, `SendMessage`/`ReceiveMessage`/`DeleteMessage`, `PutObject` (streaming + buffered)/`GetObject`, `GetSecretValue`, `Encrypt`/`Decrypt`, Cosmos `UpsertItem`/`QueryItems`, Service Bus `Send`/`Complete`, Blob `Upload`/`Download`.
2. **Default Checksum & Framing Inspection:** Logs and diffs the exact wire headers emitted by each `@latest` SDK (`Content-Type`, `smithy-protocol`, `x-amz-checksum-*`, `x-amz-content-sha256`, `Transfer-Encoding`, `x-amzn-query-mode`, `x-ms-version`, `User-Agent`).
3. **Automated Issue Filing:** On any failure or unexpected wire-protocol shift, `.github/workflows/weekly-polyglot-sdk-canary.yml` attaches the raw sanitized HTTP request/response dump and opens/updates a deduplicated GitHub Issue labeled `sdk-wire-drift`.

---

## 4. Bounded Maintenance Surface: Data-Plane 80/20 Freeze, Tiered Stage 2 SDKs & Category 0 Graduation

### 4.1 Rule 1: Data-Plane 80/20 Scope Freeze (`manifests/schema.json` Enforcement)
Bridges MUST NOT chase 100% control-plane parity with AWS or Azure (e.g., S3's 116 operations or SSM's 154 operations). Every operation in `upstream-spec-lock.json` maps to one of four immutable statuses in `manifests/*.manifest.json`:
- `"supported"`: Core data-plane operation implemented and covered by Layer 1 + Layer 2 + E2E tests.
- `"discovery_only"`: Read-only startup metadata operation (`DescribeTable`, `GetQueueUrl`, `HeadBucket`) synthesized when `AUTO_PROVISION_DEV=false`.
- `"ddl_guarded"`: Mutating resource creation (`CreateTable`, `CreateQueue`) blocked in production (`AUTO_PROVISION_DEV=false` → idempotent verify only) and owned by Terraform.
- `"unsupported"`: Control-plane, billing, replication, or niche proprietary operation explicitly out of scope, paired with a `remediation` string pointing to Terraform or a native GCP service.

### 4.2 Rule 2: Tiered Stage 2 SDK Strategy (`core` + Tier-A vs. Direct Stage 3)
Hand-writing and maintaining **75 independent Stage 2 SDK libraries** (`15 bridges × 5 languages`) creates an unsustainable long-term surface area. Stage 2 SDKs are therefore bounded to **40 packages** (`5 core + 35 Tier-A`):

| Stage 2 Tier | Applicable Bridges | Implementation Mechanism | Rationale |
|---|---|---|---|
| **Tier-A: Rich Idiomatic Wrapper SDKs** | `aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`, `azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms` | Shared `sdks/<lang>/core` + service-specific codec/client packages tested against `conformance/vectors/stage2-*.golden.json`. | High call-site density (hundreds of call sites per repo) where a drop-in Stage 2 client saves weeks of refactoring while retiring the sidecar. |
| **Tier-B: Direct Stage 1 &rarr; Stage 3 (+ `sdks/*/core`)** | `aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`, plus Tier-2 (`genai`, `workflows`, `identity`) | **Stage 1 Go Gateways &rarr; direct Stage 3 native Google Cloud SDKs** (`resources_only`), optionally using shared `Stage2SDKConfig` + `Stage2Envelope` (`.native`, `with_audit_actor(...)`) in `sdks/*/core`—with zero separate Tier-B Stage 2 wrapper packages. | Event buses, streaming consumers, and serverless entrypoints typically have `<5` call sites per service; consolidating config/audit binding once in `sdks/*/core` avoids maintaining 40 redundant wrapper packages. |

### 4.3 Rule 3: Category 0 Native GCP Graduation Policy
Whenever Google Cloud launches general-availability (GA) native wire compatibility for a bridged protocol (for example, Firestore with MongoDB compatibility or Bigtable Cassandra proxy):
1. `manifests/<bridge>.manifest.json` sets `"lifecycleStatus": "maintenance_category0_available"` and `"category0Target": "<GCP Native Service + Migration Guide URL>"`.
2. `bridge-compass scan` automatically reclassifies call sites for new migrations from `PASS_STAGE1` to `PASS_NATIVE_GCP` (recommending the native GCP endpoint for greenfield cutovers).
3. Existing Stage 1/2 users receive **12 months (or 2 minor release cycles) of security and bug-fix support** plus an automated `bridge-compass plan-evolution --to-category0` guide before the bridge enters archive mode.

---

## 5. Strict Semantic Fidelity Guards & ORM/Framework Conformance Gate

### 5.1 Fail-Loudly Semantic Fidelity Contract (`bridges/pkg/bridgecore/semantics`)
Silent semantic approximations cause subtle production bugs weeks after initial cutover. Every Stage 1 bridge and Stage 2 Tier-A SDK enforces **`BRIDGE_SEMANTIC_MODE=strict`** by default:

| Environment Variable | Allowed Values | Default | Runtime Behavior |
|---|---|---|---|
| `BRIDGE_SEMANTIC_MODE` | `strict` \| `relaxed_all` | `strict` | In `strict` mode, any request parameter or query construct whose source-cloud consistency, atomicity, isolation, or ordering guarantee cannot be honored by the active `BACKEND_PROFILE` is **rejected immediately** with a wire-accurate `400`/`501` error and `X-Bridge-Error-Origin: bridge-semantic-strict`. |
| `BRIDGE_ALLOW_RELAXED_SEMANTICS` | Comma-separated guard IDs (e.g., `ddb.gsi_consistent_read,sqs.fifo_dedup_window`) | `""` (empty) | Granularly permits specific documented approximations in `strict` mode while keeping all other semantic guards active. Every relaxed execution increments `gcp_bridge_semantic_rejections_total{mode="relaxed_allowed"}` and `gcp_bridge_unmapped_feature_warnings_total`. |

#### Canonical Semantic Guard Catalog (Enforced Across Bridges)

| Guard ID | Bridge & Condition Triggered | `strict` Mode Action (Default) | `relaxed` Opt-In Behavior (`BRIDGE_ALLOW_RELAXED_SEMANTICS`) |
|---|---|---|---|
| `ddb.gsi_consistent_read` | `aws-dynamodb`: `Query`/`Scan` on a GSI with `ConsistentRead=true` (or table `ConsistentRead=true` on an eventually consistent profile). | Rejects with `400 ValidationException` explaining GSI strong-consistency profile requirements (`spanner` vs `firestore`). | Executes read and increments warning counter. |
| `ddb.transact_limit_exceeded` | `aws-dynamodb`: Transaction exceeds backend atomic mutation limit (e.g., `bigtable` profile multi-row `TransactWriteItems`). | Rejects with `400 ValidationException` (`backend_profile=bigtable does not support multi-row ACID transactions; use firestore_enterprise or spanner`). | **Never relaxable** (prevents silent non-atomic writes!). |
| `cosmos.unsupported_sql_builtin` | `azure-cosmos-nosql`: Cosmos SQL query invokes unmapped spatial/`UDF.*`/cross-partition window function. | Rejects with `400 BadRequest` (`x-ms-substatus: 1001`) naming the exact AST node. | Not relaxable (prevents returning wrong result sets). |
| `cosmos.consistency_level_mismatch` | `azure-cosmos-nosql`: Request header `x-ms-consistency-level: Linearizable` on non-linearizable backend profile. | Rejects with `400 BadRequest` explaining Spanner external-consistency profile option. | Downgrades to strong/session consistency with metric warning. |
| `sqs.visibility_exceeds_max_heartbeat` | `aws-sqs-sns`: `VisibilityTimeout` > configured `BRIDGE_MAX_LEASE_DURATION` (default `12h`) or `cpu_idle=true` detected via env hint. | Rejects `ChangeMessageVisibility` / `ReceiveMessage` above ceiling with `400 InvalidParameterValue`. | Caps at `BRIDGE_MAX_LEASE_DURATION` with warning metric. |
| `s3.non_uniform_acl_grant` | `aws-s3-advanced`: `PutObjectAcl` or `x-amz-acl` other than `private` / `bucket-owner-full-control` when GCS Uniform Bucket-Level Access (UBLA) is enabled. | Rejects with `400 AccessControlListNotSupported` (matching AWS S3 `BucketOwnerEnforced` error code!). | Ignores canned ACL header and relies on bucket IAM, emitting audit + metric warning. |
| `azblob.pageblob_unaligned_or_unsupported` | `azure-blob-storage`: `PutPage` on standard GCS profile when `pageblob_mode` is disabled. | Rejects with `400 InvalidBlobType` pointing to `enable_pageblob_profile = true`. | Not relaxable. |

### 5.2 Opinionated ORM & Framework Conformance Gate (`conformance/frameworks/`)

Real enterprise applications rarely invoke low-level SDK clients directly; they use ORMs, message buses, and spring/serverless starters that depend on exact pagination tokens, `ETag` quoting, reflection metadata, and startup discovery probes.

Before any bridge transitions from **Alpha → Beta (`v0.5.0`)** or **RC → GA (`v1.0.0`)**, it MUST pass its dedicated local Layer 2 **Framework Conformance Suite** (`conformance/frameworks/`, executed in CI via `make test-frameworks` against local emulators + `mockgcp`):

| Ecosystem | Frameworks Tested Unmodified Against Stage 1 Bridges (`conformance/frameworks/`) | Critical Edge Cases Verified |
|---|---|---|
| **Java / Spring** | `Spring Cloud AWS 3.x` (`@SqsListener`, `DynamoDbTemplate`, `S3Template`, Secrets/SSM `config.import`), `AWS SDK v2 DynamoDbEnhancedClient` (`@DynamoDbVersionAttribute` optimistic locking), `Spring Cloud Azure 5.x` (`CosmosRepository`, `ServiceBusProcessorClient`). | Boot-time `GetQueueUrl` / `DescribeTable` under `AUTO_PROVISION_DEV=false`, optimistic-lock `ConditionalCheckFailedException` mapping, multipart S3 uploads. |
| **Python** | `PynamoDB`, `boto3.resource('dynamodb')` (`Table` batch_writer & paginators), `Celery` (`kombu` SQS broker transport), `AWS Lambda Powertools` (Idempotency + BatchProcessor). | `LastEvaluatedKey` round-trip serialization, `BatchWriteItem` `UnprocessedItems` retry contract, long-polling empty response timing. |
| **TypeScript / Node** | `ElectroDB` & `@aws-sdk/lib-dynamodb` (`DynamoDBDocumentClient`), `@azure/cosmos` hierarchical partition keys & ` FeedIterator`, `@aws-sdk/lib-storage` (`Upload` parallel multipart). | Complex single-table `UpdateExpression` (`SET #a = if_not_exists(#a, :z) + :inc`), ETag quoting (`"\"<gen>\""`), 32+ part multipart upload `ETag` format. |
| **C# / .NET 8** | `EF Core Azure Cosmos Provider` (`Microsoft.EntityFrameworkCore.Cosmos`), `AWSSDK.DynamoDBv2.DataModel` (`DynamoDBContext`), `MassTransit` (`8.x` `Apache-2.0` — Amazon SQS/SNS & Azure Service Bus transports); `NServiceBus` *(optional / manual — excluded from automated OSS CI due to its commercial license)*. | Cosmos discriminator queries, `_etag` concurrency tokens (`DbUpdateConcurrencyException`), SNS→SQS topic topology verification, AMQP `$cbs` token renewal & lock renewal. |
| **Go** | `aws-sdk-go-v2/feature/dynamodb/attributevalue` + `expression`, `aws-sdk-go-v2/feature/s3/manager` (`Uploader`/`Downloader`), `gocloud.dev` (`docstore`, `pubsub`, `blob`). | Concurrent range-GET `Content-Range` byte offsets, binary set (`BS`)/number set (`NS`) fidelity, streaming `io.Reader` uploads without `Content-Length`. |

---

## 6. Passive Runtime Observe, Sanitized Traffic Replay & Dynamic `bridge-compass`

### 6.1 Closing the Static-Analysis Blind Spot
`bridge-compass scan` uses static AST/pattern rules, which cannot see **dynamically constructed queries or parameters** (e.g., runtime-assembled DynamoDB `FilterExpression` strings, interpolated Cosmos SQL queries, or config-driven SQS queue attributes).

To achieve 100% pre-cutover certainty, `bridges/pkg/bridgecore/observe` adds an opt-in, zero-PII **Runtime Observation & Sanitized Wire Capture Middleware**:

| `BRIDGE_OBSERVE_MODE` | Overhead | What Is Recorded (`BRIDGE_OBSERVE_OUT=/var/run/bridge/observe.ndjson` or stdout) | PII / Secret Safety Guarantee |
|---|---|---|---|
| `off` *(Prod Default)* | `0 ns` (middleware bypassed) | Nothing. | N/A |
| `passive` *(Staging / Shadow Default)* | `< 0.05 ms` (in-memory atomic counters flushed every `10s`) | Emits `bridge.observe.summary.v1` JSON records containing: `bridgeId`, `sourceOp`, HTTP method, normalized expression AST skeleton (e.g., `SET #attr = list_append(#attr, :val)` with all identifier/literal values stripped!), Cosmos SQL AST skeleton, header keys present, payload size buckets, and any `semantic_guard` / `unmapped_feature` triggered. | **Zero payload keys, item attribute names, user IDs, tokens, or literal values ever leave memory.** |
| `record_sanitized` *(Pre-Cutover Replay Capture)* | `< 0.25 ms` (bounded ring buffer / rate-limited sampler `BRIDGE_OBSERVE_SAMPLE_RATE=0.1`) | Emits `bridge.capture.v1` NDJSON request/response pairs where **every scalar value** (strings, numbers, bytes, Authorization headers, Account IDs, Keys) is deterministically replaced with type-and-length-preserving synthetic placeholders (e.g., `"S": "str_len12_a9f1"`, `"N": "42"`, `Authorization: "<REDACTED_SIGV4>"`) while preserving exact JSON/XML structure, wire headers, status codes, and expression syntax! | Scrubbing runs *before* buffering or disk write; `Authorization`, `X-Amz-Security-Token`, SAS signatures, KMS `Plaintext`/`CiphertextBlob`, and Secret Manager `SecretString`/`SecretBinary` payloads are unconditionally replaced with synthetic test bytes. |

### 6.2 Dynamic `bridge-compass` Integration (`scan --runtime-profile` & `replay`)

`tools/bridge-compass` consumes both artifacts directly:

```bash
# 1. Merge static source scan with staging runtime telemetry for a 100% accurate readiness score:
bridge-compass scan ./my-service \
  --runtime-profile ./staging-observe.ndjson \
  --format markdown --output readiness-verified.md

# 2. Replay sanitized staging wire captures against a local or staging bridge release & diff behavior:
bridge-compass replay \
  --capture ./staging-capture.ndjson \
  --target http://127.0.0.1:8081 \
  --concurrency 16 \
  --max-p99-regression-ms 1.5 \
  --report-out replay-diff.md
```
- **`replay` Exit Criteria:** Fails (`exit 1`) if any captured operation returns a different HTTP status class, unexpected `X-Bridge-Error-Origin`, missing wire header (`x-amz-crc32`, `ETag`, `x-ms-request-id`), or violates `--max-p99-regression-ms`.

---

## 7. Day-2 Operational Hardening: Lifecycle, Diagnostics, `doctor` & Exit-Ramp Telemetry

### 7.1 Zero-Drop Container Startup & Shutdown Lifecycle (`terraform/modules/_shared` & `bridgeboot`)

In production Kubernetes and Cloud Run deployments, sidecar proxies fail if the application container starts sending traffic before `127.0.0.1:<port>` is bound, or if the sidecar exits on `SIGTERM` while the application is still flushing final SQS `DeleteMessage` / Service Bus `Complete` / database writes.

`terraform/modules/_shared` and `bridges/internal/bridgeboot` enforce a deterministic 4-phase container lifecycle:

1. **Startup Ordering (Zero Cold-Start Connection Refused):**
   - **Cloud Run (`cloud_run_sidecar_container`):** Exposes `startup_probe` on `GET /healthz/ready` (`period_seconds = 1`, `initial_delay_seconds = 0`) AND exports `app_container_depends_on = [local.container_name]` so the main Cloud Run ingress container does not start until the Go bridge sidecar passes `/healthz/ready`.
   - **GKE (`k8s_native_sidecar_spec`):** Renders as a Kubernetes 1.29+ native sidecar (`initContainers` with `restartPolicy: Always` + `startupProbe` on `/healthz/ready`), guaranteeing `kubelet` starts the bridge and verifies readiness *before* starting the application container, and sends `SIGTERM` to the bridge *after* the application container exits.
2. **Graceful `SIGTERM` Drain Window (`BRIDGE_SHUTDOWN_DRAIN_DELAY`):**
   - On `SIGTERM` (especially in Cloud Run where all containers receive `SIGTERM` simultaneously), `bridgecore.Server.Shutdown` immediately flips `/healthz/ready` to `503 Service Unavailable`, **keeps the `127.0.0.1:<port>` listener open and serving new loopback requests** for `BRIDGE_SHUTDOWN_DRAIN_DELAY` (default **`5s`** in `sidecar_spec`, **`3s`** in `cloud_run_internal`), then drains in-flight HTTP/h2c/AMQP connections up to `BRIDGE_SHUTDOWN_TIMEOUT` (default **`25s`**), cleanly Nacks/releases or flushes `lease.Manager` heartbeats, and flushes OpenTelemetry/audit buffers last.

### 7.2 Instant Fault Isolation via `X-Bridge-Error-Origin` (`bridges/pkg/bridgecore/errmap`)

When an unmodified AWS or Azure SDK receives an error from a migration bridge, on-call engineers must immediately know *which layer failed* without reading source code. `errmap.DomainError` attaches an `Origin ErrorOrigin` field emitted on **every HTTP `>= 400` response** as `X-Bridge-Error-Origin` (and on AMQP condition `info["x-bridge-error-origin"]`, plus structured Cloud Logging field `errorOrigin`):

| `X-Bridge-Error-Origin` Value | Exact Meaning | Immediate On-Call Action |
|---|---|---|
| `bridge-auth` | SigV4 signature mismatch, expired STS session, invalid Entra/OIDC JWT, or WIF STS exchange rejection. | Run `bridge-compass doctor` to inspect `AUTH_MODE`, clock skew, JWKS URI, or WIF pool bindings. |
| `bridge-cpguard` | Mutating/destructive DDL call (`CreateTable`, `DeleteBucket`) blocked because `AUTO_PROVISION_DEV=false`. | Provision the resource via `//terraform/modules/<bridge>` (or enable `AUTO_PROVISION_DEV=true` in local dev). |
| `bridge-unsupported` | Operation is classified `"unsupported"` in `manifests/<bridge>.manifest.json`. | Check `manifests/<bridge>.manifest.json` remediation (Stage 3 native GCP API or Terraform). |
| `bridge-semantic-strict` | Request rejected by `BRIDGE_SEMANTIC_MODE=strict` guard to prevent silent behavioral degradation. | Switch `BACKEND_PROFILE` (e.g., `spanner`) or consciously opt in via `BRIDGE_ALLOW_RELAXED_SEMANTICS=<guard_id>`. |
| `bridge-validation` | Malformed client wire payload, invalid expression syntax, or failed `ConditionalCheckFailedException` / `412` ETag precondition. | Normal application-level validation/optimistic-lock error; inspect client request. |
| `gcp-iam` | Downstream GCP service returned `codes.PermissionDenied` (`403`) or `codes.Unauthenticated` (`401`). | Check `workload_sa_email` or `workforce_principal_set` IAM bindings in Terraform. |
| `gcp-quota` | Downstream GCP service returned `codes.ResourceExhausted` (`429`) or `codes.Aborted` contention. | Inspect GCP Service Quotas, hot partition keys, or Pub/Sub `1 MB/s` ordering key limits (see [`04-scaling-and-performance-guide.md`](04-scaling-and-performance-guide.md)). |
| `gcp-backend` | Downstream GCP service returned `NotFound`, `AlreadyExists`, `Unavailable`, or `DeadlineExceeded`. | Normal resource miss (`ResourceNotFoundException` / `404`) or transient GCP availability retry. |
| `bridge-internal` | Unexpected internal bridge error (`500`). | File bug with `x-amzn-RequestId` / `x-ms-request-id` trace correlation ID. |

*(Note: For extreme legacy clients that reject any non-AWS/Azure HTTP response headers, setting `BRIDGE_SUPPRESS_DIAGNOSTIC_HEADERS=true` omits `X-Bridge-Error-Origin` on the wire while keeping `errorOrigin` in structured logs and Prometheus metrics.)*

### 7.3 Pre-Cutover Environment Verifier: `bridge-compass doctor`

`tools/bridge-compass` adds a fast (`< 5s`), read-only/non-destructive pre-flight command run in CI/CD or a pod debug shell prior to traffic cutover:

```bash
bridge-compass doctor \
  --bridge aws-dynamodb \
  --bridge-url http://127.0.0.1:8081 \
  --config ./stage2_sdk_config.json \
  --format markdown
```

#### 6-Stage Verification Pipeline & Exit Codes
1. **Sidecar Liveness & Readiness:** Calls `GET /healthz/live`, `GET /healthz/ready`, and `GET /metrics` on `--bridge-url`.
2. **ADC & Identity Federation Check:** Validates GCP Application Default Credentials, WIF pool existence (`workforce_identity_pool_id` / `workload_identity_pool_id`), and OIDC JWKS endpoint reachability + TLS validity.
3. **KMS Session Sealer Check (when `AUTH_MODE=FEDERATED_PRINCIPAL` on AWS bridges):** Performs a 16-byte dry-run `Encrypt`/`Decrypt` round-trip against `sts_session_kms_key_id`.
4. **Least-Privilege IAM Dry-Run (`testIamPermissions`):** Calls GCP `testIamPermissions` on every configured Firestore database, Spanner database, Bigtable instance, Pub/Sub topic/subscription, GCS bucket, or Secret Manager secret in `gcp_resource_ids`—flagging missing roles *before* the app runs.
5. **Backing Resource Schema & Mode Check:** Confirms target tables/topics/buckets exist and match `BACKEND_PROFILE` (e.g., Pub/Sub subscription `enable_message_ordering = true` for FIFO queues; GCS Uniform Bucket-Level Access state).
6. **Audit Sink Verification:** Confirms the `bridge.audit.v1` logging sink / bucket is reachable when `audit_profile != "minimal"`.
- **Exit Codes:** `0` = all checks `PASS`; `1` = one or more `FAIL` blockers; `2` = `PASS` with `WARN` advisories (unless `--strict` is set).

### 7.4 Exit-Ramp Burn-Down Telemetry & Graduation Planner

The ultimate defense against long-term platform drift is ensuring teams **graduate off Stage 1** rather than running temporary migration shims indefinitely.

1. **Additive Prometheus Metrics (`bridges/pkg/bridgecore/telemetry`):**
   Alongside the 5 mandatory `gcp_bridge_*` metrics, every bridge exports:
   - `gcp_bridge_error_origins_total{bridge, source_op, origin, status_code}`
   - `gcp_bridge_semantic_rejections_total{bridge, source_op, semantic_guard, mode}`
   - `gcp_bridge_graduation_ops_total{bridge, source_op, complexity_class}` — where `complexity_class` is mapped from the bridge manifest:
     - `"trivial_1to1"` (e.g., `GetItem`, `PutItem`, `PutObject`, `GetSecretValue` — direct 1:1 native GCP SDK call)
     - `"moderate_query_or_batch"` (e.g., `Query` with filter expression, `BatchWriteItem`, `SendMessageBatch`)
     - `"stateful_or_complex"` (e.g., `TransactWriteItems` with complex expressions, `ReceiveMessage` with `>600s` visibility heartbeats, AMQP sessions)

2. **Metric-Driven `bridge-compass plan-evolution` Burn-Down Ranking:**
   ```bash
   bridge-compass plan-evolution ./workspace \
     --target-stage 3 \
     --metrics-url http://127.0.0.1:8081/metrics \
     --format markdown --output graduation-roadmap.md
   ```
   Combines static call-site counts with live `gcp_bridge_graduation_ops_total` traffic weights to compute a **Graduation Effort Score** per microservice:
   $$\text{EffortScore} = 1 \cdot N_{\text{trivial}} + 3 \cdot N_{\text{moderate}} + 8 \cdot N_{\text{complex}}$$
   Services with low `EffortScore` and high QPS (highest sidecar CPU savings per developer hour) are ranked #1 for immediate Stage 3 (`deployment_topology = "resources_only"`) cutover—turning migration completion into a measurable engineering KPI.

---

## 8. Differential Query, Expression & Filter Conformance Corpus (`conformance/queries/`)

### 8.1 Why Query & Filter Engines Are the Highest-Risk Bug Surface
Across the data and messaging bridges, query and filter languages represent the deepest combinatorial surface area—and the #1 source of subtle correctness bugs because execution splits between **backend index/subscription pushdown** (`Firestore`, `Spanner`, `Bigtable`, `Pub/Sub` 256-byte filter strings) and **in-process AST evaluation**. Canonical pure Go `1.24` query/filter engines live in `bridges/pkg/querycore/{ddbcore,cosmoscore,snscore,sbcore}` (shared directly with `sdks/wasm/bridge-kernel.wasm`) and are re-exported by `bridges/internal/{ddb,cosmos,sqssns,servicebus}/`:

| DSL ID | Bridge(s) & Stage 2 Packages | Canonical `querycore` & Bridge Re-Export Packages |
|---|---|---|
| **`ddb-expr`** | `aws-dynamodb` (`sdks/*/aws-dynamodb`) | `bridges/pkg/querycore/ddbcore` (re-exported via `bridges/internal/ddb/{expr_ast,expr_eval}.go`): `KeyConditionExpression`, `FilterExpression`, `ConditionExpression`, `UpdateExpression` (`SET`, `REMOVE`, `ADD`, `DELETE`), `ProjectionExpression` (`attribute_exists`, `attribute_not_exists`, `attribute_type`, `begins_with`, `contains`, `size`, `if_not_exists`, `list_append`). |
| **`ddb-partiql`** | `aws-dynamodb` | `bridges/pkg/querycore/ddbcore` (re-exported via `bridges/internal/ddb/partiql.go`): DynamoDB PartiQL `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `EXISTS(...)`, `?` parameters, 3-valued `MISSING` vs `NULL` logic. |
| **`cosmos-sql`** | `azure-cosmos-nosql` (`sdks/*/azure-cosmos-nosql`) | `bridges/pkg/querycore/cosmoscore` (re-exported via `bridges/internal/cosmos/{sql_ast,sql_eval}.go`): `SELECT VALUE`/`DISTINCT`/`TOP`, `JOIN ... IN`, 60+ built-in functions (`STRINGEQUALS`, `CONTAINS`, `STARTSWITH`, `REGEXMATCH`, `ARRAY_CONTAINS` 2/3-arg, `ARRAY_SLICE`, `IS_DEFINED`/`IS_NULL`/`IS_*`, `DateTime*`, `IIF`, `COALESCE`, `??`), `GROUP BY`, `ORDER BY`, `OFFSET LIMIT`. |
| **`cosmos-patch`** | `azure-cosmos-nosql` | `bridges/pkg/querycore/cosmoscore` (re-exported via `bridges/internal/cosmos/patch.go`): Conditional JSON Patch (`from c where ...` filter predicate + RFC 6902 `add`/`set`/`replace`/`remove`/`incr`/`move`). |
| **`table-odata`** | `azure-cosmos-nosql` & `azure-blob-storage` | `bridges/pkg/querycore/cosmoscore` (re-exported via `bridges/internal/cosmos/table_odata.go`): Azure Table OData `$filter` & `$select` (`eq`, `ne`, `gt`, `ge`, `lt`, `le`, `and`, `or`, `not`, `datetime'...'`, `guid'...'`, `X'...'`/`binary'...'`, `64L` int64s, `'O''Neil'` quote escaping) + Blob Index Tag SQL filters. |
| **`sns-eventbridge-pattern`** | `aws-sqs-sns` & `aws-eventbridge` | `bridges/pkg/querycore/snscore` (re-exported via `bridges/internal/sqssns/filter.go`, `bridges/internal/eventbridge/`): JSON `FilterPolicy` (`MessageAttributes` & nested `MessageBody`) and `EventPattern`: `prefix`, `suffix`, `equals-ignore-case`, `wildcard`, `anything-but`, `numeric`, IPv4/IPv6 `cidr`, `exists`, `$or` + `<=256B` Pub/Sub filter compilation. |
| **`servicebus-eventgrid-filter`** | `azure-servicebus-queues` & `azure-eventgrid` | `bridges/pkg/querycore/sbcore` (re-exported via `bridges/internal/servicebus/sql_filter.go`, `bridges/internal/eventgrid/`): SQL92 `SqlFilter` (`LIKE ... ESCAPE`, `IN`, `IS NULL`, `sys.*`, `user.*`), `SqlRuleAction` (`SET`/`REMOVE`), `CorrelationFilter`, and Event Grid Advanced Filters + `<=256B` Pub/Sub filter compilation. |

### 8.2 Curated Permissively Licensed Upstream GitHub Query Suites & License Firewall

Rather than inventing edge cases solely from scratch, `conformance/queries/import_upstream_suites.py` harvests and normalizes test cases from **six permissively licensed (`Apache-2.0` / `MIT`) upstream GitHub repositories** pinned to immutable commit SHAs, recording full license attribution in `conformance/queries/THIRD_PARTY_NOTICES.md`:

| Upstream GitHub Repository | SPDX License | Target DSL(s) | Imported Test Corpus Scope |
|---|---|---|---|
| **[`partiql/partiql-tests`](https://github.com/partiql/partiql-tests)** (`partiql-pts/`) | `Apache-2.0` | `ddb-partiql`, `cosmos-sql` | Official semi-structured query conformance vectors covering nested path navigation (`a.b[0].c`), **3-valued `MISSING` vs `NULL` propagation**, type coercions, `JOIN` unnesting, and `GROUP BY` aggregations. |
| **[`aws/event-ruler`](https://github.com/aws/event-ruler)** (`src/test/java/software/amazon/event/ruler/`) | `Apache-2.0` | `sns-eventbridge-pattern` | AWS's production matching engine for EventBridge and SNS `FilterPolicy`: `prefix`/`suffix`/`wildcard`, `anything-but` lists/prefixes, IEEE-754 `numeric` ranges, IPv4/IPv6 `cidr`, `exists: true|false`, and nested `$or`. |
| **[`architect/dynalite`](https://github.com/architect/dynalite)** (`test/`) | `MIT` | `ddb-expr` | Adversarial DynamoDB tokenization & validation cases: overlapping paths (`SET a.b = :x, a = :y` → `ValidationException`), `BETWEEN a AND b AND c` ambiguity, unused `#names`/`:values`, 38-digit decimal bounds, and `REMOVE list[i]` index compaction. |
| **[`getmoto/moto`](https://github.com/getmoto/moto)** (`tests/test_dynamodb/expressions/`, `test_sns/`, `test_events/`) | `Apache-2.0` | `ddb-expr`, `ddb-partiql`, `sns-eventbridge-pattern` | Real-world `boto3`/`PynamoDB` regression queries (`if_not_exists`, `list_append`, `attribute_type`, reserved keywords, `FilterExpression` primary-key prohibition on `Query`). |
| **[`vercel/cosmosdb-query`](https://github.com/vercel/cosmosdb-query)** (`test/`) | `MIT` | `cosmos-sql` | Cosmos DB SQL parser & execution suite (`SELECT VALUE`, `JOIN ... IN`, 2-arg and 3-arg partial-object `ARRAY_CONTAINS`, `STARTSWITH`/`CONTAINS`/`STRINGEQUALS`, `ORDER BY`, continuation pagination). |
| **[`Azure/azure-sdk-for-net`](https://github.com/Azure/azure-sdk-for-net)** (`sdk/tables/Azure.Data.Tables/tests`) & **[`Azure/azure-cosmos-dotnet-v3`](https://github.com/Azure/azure-cosmos-dotnet-v3)** | `MIT` | `table-odata`, `cosmos-sql`, `cosmos-patch` | Official OData `$filter` literal/escaping vectors (`'O''Neil'`, `guid'...'`, `datetime'...'`, `binary'...'`, `64L`) and LINQ-generated Cosmos SQL expressions (`IIF`, `COALESCE`, `??`, `IS_DEFINED`). |

> **Strict Clean-Room License Firewall:** Contributors and automation scripts MUST ONLY import test vectors from repositories licensed under `Apache-2.0`, `MIT`, `MIT-0`, or `BSD-3-Clause`. Copying or translating test suites from copyleft or source-available repositories—specifically **`scylladb/scylla/tree/master/test/alternator` (`AGPL-3.0`)**, SSPL, or BSL codebases—is **strictly prohibited**.

### 8.3 Canonical "Torture Dataset" & Combinatorial Synthetic Generator

To guarantee systematic coverage of every built-in function and type interaction beyond upstream unit tests, `conformance/queries/` pairs a deterministic 50-record fixture with a combinatorial matrix generator (`>= 1,500` total vectors):

```text
conformance/
├── queries/
│   ├── README.md
│   ├── THIRD_PARTY_NOTICES.md          # SPDX attributions & pinned upstream commit SHAs
│   ├── datasets/
│   │   └── torture-seed.v1.json        # 50 pathological items/documents/messages shared across all 7 DSLs
│   ├── docker-compose.oracles.yml      # Local $0 oracles: amazon/dynamodb-local, cosmos vnext, azurite
│   ├── import_upstream_suites.py       # Normalizes Apache-2.0/MIT upstream test cases into vector schema
│   ├── generate_synthetic_matrix.py    # Generates Function x Type matrix + AST precedence combinators
│   └── record_query_oracle.py          # Executes corpus against Local $0 / Live OIDC Oracles -> golden JSON
└── vectors/
    └── queries/                        # Committed $0 PR CI Golden Vectors (bridge.query.vector.v1)
        ├── ddb-expr.golden.json
        ├── ddb-partiql.golden.json
        ├── cosmos-sql.golden.json
        ├── cosmos-patch.golden.json
        ├── table-odata.golden.json
        ├── sns-eventbridge-pattern.golden.json
        └── servicebus-eventgrid-filter.golden.json
```

#### 1. `torture-seed.v1.json` Mandatory Pathological Value Shapes
Every query in the synthetic matrix runs against a deterministic 50-document/message seed containing:
- **Tri-State Presence (`MISSING` vs `NULL` vs Empty):** Absent field `{}`, explicit `null` (`{"NULL": true}` / JSON `null`), `""`, `"   "`, `[]`, `{}`—explicitly verifying that DynamoDB `attribute_exists(a)` evaluates to **`true`** when `a = {"NULL": true}`, whereas Cosmos `IS_DEFINED(c.a)` is `true` and `IS_NULL(c.a)` is `true` while `c.missing = null` yields `undefined` (falsy)!
- **Numeric & `elen.go` Sort-Order Boundaries:** `-99999999999999999999999999999999999999` (38-digit DynamoDB min), `-1e125`, `-1`, `-0.0000001`, `0`, `0.0000001`, `42`, `9007199254740993` (`2^53 + 1` exceeding IEEE-754 float64 exact integer range), and `99999999999999999999999999999999999999`—directly testing lexicographic `elen.go` byte-sortable encoding in `bridges/internal/nosqlstore/elen.go`.
- **Unicode, Collation & Injection Characters:** Surrogate pairs and multi-codepoint grapheme clusters (`"🚀"`, `"👨‍👩‍👧‍👦"`—catching UTF-8 byte length vs UTF-16 code unit vs rune mismatches in `size()`, `LENGTH()`, and `SUBSTRING()`), NFC vs NFD (`"café"` vs `"cafe\u0301"`), SQL/OData wildcards & quotes (`'O''Neil'`, `%`, `_`, `\`, `\u0000`), and reserved keywords (`status`, `value`, `count`, `c`, `root`, `order`, `select`, `end`).
- **Deep & Heterogeneous Nesting:** 16-level nested maps/lists, mixed-type arrays `[1, "1", true, null, {"k": "v"}]`, DynamoDB sets (`SS`, `NS`, `BS`), and `0x00`/`0xFF` binary blobs.

#### 2. `generate_synthetic_matrix.py` Combinatorial Coverage Rules
- **Function × Type Matrix:** Crosses every supported built-in function in `manifests/*.manifest.json` against all 9 value categories in `torture-seed.v1.json` (verifying silent `undefined` omission in Cosmos SQL vs `400 ValidationException` type errors in DynamoDB).
- **Precedence & Mutation Edge Cases:** Generates multi-clause `NOT A OR B AND C BETWEEN D AND E`, parenthesized overrides, out-of-bounds DynamoDB list appends (`SET arr[999] = :v`), `ADD`/`DELETE` set mutations, conditional JSON Patch predicates, and negative cases requiring exact error codes (`ValidationException` vs `ConditionalCheckFailedException` precedence when both syntax/path and condition fail).

### 8.4 Differential Ground-Truth Oracle Seeding (`record_query_oracle.py`)

Expected outputs and error codes in `conformance/vectors/queries/*.golden.json` are **never hand-authored by guesswork**. Instead, `record_query_oracle.py` computes authoritative expected results directly from upstream reference engines:

1. **Local `$0` Reference Oracles (`docker-compose.oracles.yml`):**
   - `amazon/dynamodb-local:latest` for `ddb-expr` and `ddb-partiql`.
   - `mcr.microsoft.com/cosmosdb/linux/azure-cosmos-emulator:vnext-preview` for `cosmos-sql` and `cosmos-patch`.
   - `mcr.microsoft.com/azure-storage/azurite:latest` for `table-odata`.
   - `aws/event-ruler` JVM runner for `sns-eventbridge-pattern`.
2. **Live Cloud Oracle Verification (`--oracle live`, `< $0.05/run`):**
   - Executed on seed/refresh via keyless OIDC in `.github/workflows/weekly-golden-vectors.yml` against live AWS DynamoDB, SNS, EventBridge, Azure Cosmos DB Serverless, Azure Table Storage, and Azure Service Bus—resolving any known upstream emulator quirks so committed golden vectors reflect **true live cloud behavior**.

### 8.5 4-Way Backend Pushdown Equivalence & Zero-False-Negative Filter Gate (`make test-queries`)

Every pull request runs the committed `conformance/vectors/queries/*.golden.json` corpus at `$0` cloud cost across two mandatory verification gates:

1. **4-Way `nosqlstore` Backend Equivalence Gate (Layer 1 & Layer 2):**
   Every `ddb-expr`, `ddb-partiql`, `cosmos-sql`, `cosmos-patch`, and `table-odata` golden vector executes identically across **in-memory** AND **all local GCP storage emulators** (plus Stage 2 Tier-A SDK query evaluators):
   $$\text{Eval}_{\text{memory}}(Q, D) \equiv \text{Eval}_{\text{firestore}}(Q, D) \equiv \text{Eval}_{\text{spanner}}(Q, D) \equiv \text{Eval}_{\text{bigtable}}(Q, D) \equiv \text{Oracle}(Q, D)$$
   Any discrepancy in matched item IDs, `ORDER BY` sort sequence, projected attributes, continuation pagination, mutated post-state, or error class (`400` vs `412`) fails CI immediately—eliminating bugs where Firestore/Spanner/Bigtable index pushdowns diverge from fallback in-memory evaluation.
2. **Zero-False-Negative Messaging Pushdown Invariant (`FuzzFilterPushdownSoundness`):**
   For `sns-eventbridge-pattern` (`sqssns/filter.go`) and `servicebus-eventgrid-filter` (`servicebus/sql_filter.go`), both golden vector tests and Go native fuzzing (`go test -fuzz=FuzzFilterPushdownSoundness`) prove that whenever `CompileToPubSub(F)` emits a non-empty `<= 256B` GCP Pub/Sub subscription filter, it is a **sound conservative superset** of full evaluation:
   $$\forall (F, m):\quad \text{FullEval}(F, m) = \text{true} \implies \text{PubSubPushdownEval}(\text{CompileToPubSub}(F), m) = \text{true}$$
   guaranteeing Pub/Sub never silently drops a message that AWS SNS/EventBridge or Azure Service Bus/Event Grid would have delivered.

### 8.6 Mandatory NoSQL Backend Query & Index Pushdown Architecture (`nosqlstore`, `ddb`, `cosmos`)

Passing differential query semantic correctness on 50-item fixtures is insufficient for production if queries still pull entire collections into sidecar Go memory:

1. **Current Full-Scan Bottlenecks Identified in Code:**
   - [`bridges/internal/nosqlstore/store.go`](../../bridges/internal/nosqlstore/store.go) currently exposes only `Get`, `BatchGet`, `Put`, `Delete`, and lexicographical ID `ScanRange` (no secondary index lookup or `WHERE` predicate pushdown).
   - [`bridges/internal/ddb/handler.go`](../../bridges/internal/ddb/handler.go): Base-table `Query` narrows by `PrefixForPK`, **but** does not push sort-key range bounds (`BETWEEN`, `>=`, `begins_with`) or `Limit` into `KeyRange{StartAfter, EndAt, Limit}`; **GSI/LSI `Query` scans the entire table collection** (`ScanRange{Collection: ts.Name}`); [`bridges/internal/ddb/partiql.go`](../../bridges/internal/ddb/partiql.go) `ExecuteStatement` scans the collection instead of routing `WHERE pk = ?` to a point or PK-prefix lookup.
   - [`bridges/internal/cosmos/handler.go`](../../bridges/internal/cosmos/handler.go): `QueryItems` narrows single-partition queries by `PrefixID`, but evaluates all `WHERE` predicates and `TOP`/`OFFSET LIMIT` in Go memory after loading the full partition, and **cross-partition queries (`!hasPK`) scan the entire collection into sidecar RAM**.

2. **`nosqlstore.QueryStore` Extension Interface & Hard Memory Safety Guard (`bridges/internal/nosqlstore/store.go`):**
   - Introduce an optional extension interface `QueryStore` implemented by [`FirestoreStore`](../../bridges/internal/nosqlstore/firestore.go), [`SpannerStore`](../../bridges/internal/nosqlstore/spanner.go), [`BigtableStore`](../../bridges/internal/nosqlstore/bigtable.go), and `MemoryStore`:
     - `type FilterOp string` supporting `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `ARRAY_CONTAINS`, and `PREFIX`;
     - `type FieldFilter struct { Path string; Op FilterOp; Value any }`, `type SortClause struct { Path string; Descending bool }`;
     - `type StructuredQuery struct { Collection string; KeyRange KeyRange; Filters []FieldFilter; OrderBy []SortClause; Limit int; MaxScanDocs int }`;
     - `Query(ctx context.Context, q StructuredQuery) ([]*Document, bool, error)` returning matched candidates + `hasMore`, or `ErrScanLimitExceeded`.
   - **Hard Residual Scan Guard (`BRIDGE_MAX_RESIDUAL_SCAN_DOCS`):** Default `10000` (set `0` only for explicitly unlimited local unit harnesses). Whenever a query lacks backend pushdown coverage (e.g., cross-partition unindexed scan or fallback after `FailedPrecondition`) and scanned candidate documents exceed `MaxScanDocs`, the bridge MUST abort immediately with HTTP `400` / `501` (`ErrScanLimitExceeded` + `X-Bridge-Error-Origin: bridge-semantic-strict`) rather than OOMing Cloud Run or GKE sidecar containers.
   - **Telemetry:** Export `gcp_bridge_nosql_scan_docs_total{bridge, backend, mode}` (`mode="pushdown"` vs `mode="residual_scan"`) and `gcp_bridge_nosql_pushdown_fallbacks_total{bridge, reason}` (`missing_composite_index`, `unsupported_expr`, `non_conjunctive_or`).

3. **DynamoDB Query, Index & PartiQL Pushdown Blueprint ([`ddb/handler.go`](../../bridges/internal/ddb/handler.go), [`ddb/partiql.go`](../../bridges/internal/ddb/partiql.go)):**
   - **Base-Table `Query`:** Compile `KeyConditionExpression` sort-key bounds (`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `begins_with`) and `ExclusiveStartKey` into ELEN-ordered `KeyRange{PrefixID, StartAfter, EndAt, Descending}`; pass `Limit` directly to `ScanRange` when `FilterExpression == ""`, and page in bounded batches (`max(Limit*2, 100)`) preserving DynamoDB `ScannedCount`, `Count`, and `LastEvaluatedKey` semantics when `FilterExpression != ""`.
   - **GSI & LSI `Query` (Eliminate Full-Table Scans):** Maintain portable sparse shadow index rows in collection `__idx__<table>__<index>` with ELEN-encoded `doc_id = <indexPK>#~#<indexSK>#~#<baseDocID>` (omitting items lacking the index key attributes, preserving DynamoDB sparse index semantics, and honoring `KEYS_ONLY` / `INCLUDE` / `ALL` projections). Update shadow entries atomically inside `RunTx` across `PutItem`, `UpdateItem`, `DeleteItem`, `BatchWriteItem`, and `TransactWriteItems` on `FirestoreStore`, `SpannerStore`, and `MemoryStore` (with asynchronous best-effort write + conditional fallback on `BigtableStore`, matching DynamoDB GSI eventual consistency)—turning GSI/LSI queries into `O(matched_items)` `ScanRange` reads. Where Terraform provisions native Firestore composite or Spanner secondary indexes, `QueryStore` may fulfill directly against those native indexes.
   - **PartiQL `ExecuteStatement`:** Extract top-level conjunctive equality/range constraints on table PK/SK (or `"Table"."Index"`) from `WHERE` to dispatch directly to `Get` (point lookup when PK+SK are fixed), PK/SK-bounded `ScanRange`, or sparse GSI shadow index scan, falling back to `ScanRange` (capped by `BRIDGE_MAX_RESIDUAL_SCAN_DOCS`) only when no key predicate exists.

4. **Cosmos DB SQL & Table OData Pushdown Blueprint ([`cosmos/handler.go`](../../bridges/internal/cosmos/handler.go), [`sql_ast.go`](../../bridges/internal/cosmos/sql_ast.go), [`sql_eval.go`](../../bridges/internal/cosmos/sql_eval.go), [`table_odata.go`](../../bridges/internal/cosmos/table_odata.go)):**
   - **Plan Extraction (`planCosmosPushdown(q *SelectQuery)` & OData equivalent):** Extract conservative conjunctive pushdown predicates (`KeyRange` PK prefix when `id` or partition key is constrained + top-level `FieldFilter`s + simple `ORDER BY` + `TOP`/`OFFSET LIMIT` when no Go-side `GROUP BY`/`JOIN`/residual filter expands cardinality):
     - **`FirestoreStore.Query`:** Maps conjunctive `FieldFilter`s onto `firestore.Query.WherePath(...)` + `.OrderByPath(...)` + `.Limit(...)` (`Collection(q.Collection)` directly, keeping `BILINGUAL_NATIVE` paths intact). If Cloud Firestore returns `codes.FailedPrecondition` (missing composite index on multiple properties / inequality + sort), record a structured warning with the required Firestore composite index definition, increment `gcp_bridge_nosql_pushdown_fallbacks_total{reason="missing_composite_index"}`, and fall back to the most selective single-field/PK-prefix query capped strictly by `BRIDGE_MAX_RESIDUAL_SCAN_DOCS`.
     - **`SpannerStore.Query`:** Compiles conjunctive predicates against `bridge_documents.fields_json` into parameterized Spanner SQL (`JSON_VALUE(fields_json, '$.path')` for strings, `CAST(JSON_VALUE(...) AS FLOAT64)` for numerics, `STARTS_WITH(doc_id, @prefix)`, `ORDER BY`, `LIMIT`), attaching `spannerRequestTag(ctx)`.
     - **`BigtableStore.Query`:** Pushes `KeyRange` bounds (`PrefixID`, `StartAfter`, `EndAt`, `Limit`) directly into Bigtable `RowRange` + `RowLimit` filters, enforcing `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` before evaluating residual filters in Go.
   - **Hybrid Residual Safety & Strict Fail-Loudly Boundary:** Always execute [`ExecuteCosmosSQL`](../../bridges/internal/cosmos/sql_eval.go) in Go over the backend-narrowed candidate slice for complex residual expressions (`REGEXMATCH`, partial-object `ARRAY_CONTAINS`, `JOIN`, `GROUP BY`, `LIKE`, arithmetic projections) so exact 4-way backend equivalence (`memory == firestore == spanner == bigtable`) holds identically. Under `BRIDGE_SEMANTIC_MODE=strict` (§5), reject unsupported non-OLTP SQL constructs (geospatial `ST_*`, UDFs `udf.*`, correlated `EXISTS`/`ARRAY(SELECT ...)` subqueries) immediately with HTTP `400` (`X-Bridge-Error-Origin: bridge-semantic-strict`) and flag them statically in `bridge-compass scan`.

5. **Mandatory 2,000-Document Spy Read-Amplification Gate (`make test-queries`):**
   - Implement row-counting spy wrappers (`bridges/internal/nosqlstore/pushdown_test.go`, `bridges/internal/ddb/pushdown_test.go`, `bridges/internal/cosmos/pushdown_test.go`) over seeded `2,000`-document tables/collections spanning multiple partitions and GSIs, asserting:
     1. DynamoDB base-table `Query` with `SK BETWEEN` and `Limit: 10` reads `<= 15` backend rows (not `2,000`);
     2. DynamoDB GSI `Query` reads `O(matched)` shadow index entries (never `2,000`-row full table scan);
     3. DynamoDB PartiQL `WHERE PK = ?` reads `<=` single-partition rows (`<< 2,000`);
     4. Cosmos DB selective `WHERE` queries push predicates into `FirestoreStore.Query` / `SpannerStore.Query` reading `O(matched)` rows;
     5. Unindexed scans exceeding `BRIDGE_MAX_RESIDUAL_SCAN_DOCS=50` fail deterministically with HTTP `400`/`501` and `X-Bridge-Error-Origin: bridge-semantic-strict`.

---

## 9. Implementation Mapping & Verification Matrix

| Subsystem | Release Scope | Primary Repository Paths | Automated Verification Gate |
|---|---|---|---|
| **Multi-Cloud Spec Lock & Live Probes** | `v0.5.0` | `conformance/scripts/check_upstream_api_drift.py`, `conformance/scripts/record_golden_vectors.py`, `conformance/vectors/upstream-spec-lock.json` | `.github/workflows/weekly-golden-vectors.yml` verifies AWS Botocore + Azure TypeSpec locks + expanded live probes. |
| **Unpinned Polyglot Wire Canary** | `v0.5.0` | `conformance/canary/polyglot/{python,typescript,java,dotnet,go}/`, `.github/workflows/weekly-polyglot-sdk-canary.yml` | `make test-sdk-canary` passes all 5 unpinned `@latest` SDK suites against Stage 1 bridges + emulators (`$0` cloud spend). |
| **80/20 Freeze & Tiered Stage 2 SDKs** | `v0.5.0` | `sdks/*/core`, `manifests/schema.json`, `manifests/*.manifest.json`, `GOVERNANCE.md` | 40-package (`5 core + 35 Tier-A`) workspace tests pass; 100% of `upstream-spec-lock.json` ops classified in manifests. |
| **Differential Query Corpus & Pushdown** | `v0.5.0` | `conformance/queries/`, `conformance/vectors/queries/*.golden.json`, `bridges/pkg/querycore/{ddbcore,cosmoscore,snscore,sbcore}/`, `bridges/internal/{ddb,cosmos,sqssns,servicebus,nosqlstore}/` | `make test-queries` passes `>= 1,500` oracle-recorded vectors with 4-way `memory`/`firestore`/`spanner`/`bigtable` equivalence + `FuzzFilterPushdownSoundness` + `nosqlstore.QueryStore` pushdown (DDB SK/Limit + GSI shadow index + PartiQL PK, Cosmos Firestore `WherePath` & Spanner `JSON_VALUE` SQL, `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` guard, and 2,000-doc spy read-count assertions). |
| **Strict Semantic Guards & ORM Gate** | `v0.5.0` / GA | `bridges/pkg/bridgecore/semantics/`, `conformance/frameworks/{java,python,typescript,dotnet,go}/` | Unit tests for `BRIDGE_SEMANTIC_MODE=strict` vs `BRIDGE_ALLOW_RELAXED_SEMANTICS`; `make test-frameworks` gates releases. |
| **Passive Observe & Replay CLI** | `v0.5.0` | `bridges/pkg/bridgecore/observe/`, `tools/bridge-compass/internal/{observe,replay}/` | Zero-PII redaction fuzz tests (`go test -fuzz=FuzzSanitizeCapture`); `bridge-compass replay` E2E round-trip test. |
| **Drain, Error Origin & `doctor` CLI** | `v0.5.0` / GA | `bridges/pkg/bridgecore/errmap/`, `bridges/pkg/bridgecore/telemetry/`, `terraform/modules/_shared/`, `tools/bridge-compass/internal/doctor/` | `X-Bridge-Error-Origin` header assertions across all error kinds; `terraform test` drain/probe checks; `bridge-compass doctor` against `mockgcp`. |

> **Companion Adversarial Battle-Testing Specification:** For differential crypto signer fuzzing, Mini-Jepsen transaction & lease-expiry chaos, `ceph/s3-tests` + `rclone` + `terraform` S3/DDB dogfooding, binary framing & aborted-stream leak torture, stateful Stage 1 ↔ Stage 3 `BILINGUAL_NATIVE` ping-pong fuzzing, and ASL/serverless event-envelope conformance, see **[`09-adversarial-battle-testing-and-chaos-gauntlets.md`](09-adversarial-battle-testing-and-chaos-gauntlets.md)**.

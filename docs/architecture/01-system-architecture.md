# System Architecture: `cloud-migration-bridges`

## 1. Architectural Overview

`cloud-migration-bridges` provides a modular, open-source translation suite enabling workloads written against proprietary **AWS** and **Microsoft Azure** SDKs to run on **Google Cloud Platform (GCP)** with zero initial code changes, and then evolve cleanly to native GCP services.

The architecture is deliberately constrained by five operational guardrails to avoid the fragility of traditional cloud emulators:

1. **Zero-Code Endpoint Override, Zero Network Spoofing:** Clients route to the bridge via standard SDK environment variables (`AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_<SERVICE>`, Azure connection strings / `*_ENDPOINT`)—never via split-horizon DNS hijacking or MITM Private CA certificates.
2. **3-Mode Zero-Secret Identity & Non-Repudiable User Audit (`AUTH_MODE`):** Rather than collapsing user actions onto a single generic Service Account, bridges default user-attributed workloads to **`FEDERATED_PRINCIPAL`**—validating Azure Entra/OIDC `Bearer` JWTs or issuing AEAD-sealed AWS STS temporary sessions (`AssumeRoleWithWebIdentity` / `AssumeRole`) with full **SigV4 cryptographic verification**, exchanging principals via **GCP Workforce/Workload Identity Federation**, and stamping verified end-user identities across **4 Cloud Audit Log layers** (`principalSubject`, `X-Goog-Request-Reason`, GCS `x-goog-custom-audit-*`, and a locked audit sink). Also supports **`VERIFIED_HMAC_MAPPING`** (multi-caller Secret Manager verification + SA impersonation) and **`WORKLOAD_PASSTHROUGH`** (explicit opt-in for `127.0.0.1` headless background workers). See [`06-identity-and-audit-architecture.md`](06-identity-and-audit-architecture.md).
3. **Pure GCP Runtime Translation:** Bridges are lightweight, low-latency protocol translators targeting GCP backends only—bulk historical data movement and live cutover replication remain cleanly separated in GCP Storage Transfer Service, Datastream, Database Migration Service, and Dataflow.
4. **Data-Plane First + Safe Discovery Control Plane:** Production bridges (`AUTO_PROVISION_DEV=false`) execute 100% of data-plane operations plus read-only discovery control-plane operations (`Describe*`, `GetQueueUrl`, `List*`, `Head*`) needed by application frameworks on startup, while Terraform strictly owns resource DDL and IAM. An opt-in `AUTO_PROVISION_DEV=true` flag enables idempotent `Create*` calls for local/CI workflows.
5. **Single Go Core Engine:** Every Stage 1 wire-protocol bridge is compiled in **Go** into a static, `gcr.io/distroless/static-debian12:nonroot` container (<30 MB image, <32–64 MB idle RSS, sub-50ms startup) built atop official `cloud.google.com/go` gRPC clients.

---

## 2. End-to-End Request Flow & Component Topology

```mermaid
flowchart LR
    subgraph Pod["Cloud Run Service / GKE Pod"]
        App["Unmodified AWS / Azure App\n(boto3, @aws-sdk, Azure.*)"]
        subgraph Bridge["Go Wire-Protocol Bridge (127.0.0.1:<port>)"]
            Router["Protocol Demux\n(AWS JSON / CBOR / XML /\nAzure REST / AMQP 1.0)"]
            Auth["Identity & Audit Engine\n(STS Broker, SigV4 / JWKS Verifier,\nWIF STS Cache, 4-Layer Audit)"]
            Guard["Control-Plane Guard\n(AUTO_PROVISION_DEV)"]
            Codec["Schema & Expression Codec\n(BILINGUAL_NATIVE | STRICT_ENVELOPE)"]
            ErrMap["Wire-Accurate Error Mapper\n(+ Checksums / ETags / RequestId)"]
        end
        App -->|"HTTP / AMQP\n(STS SigV4 / Entra JWT / Loopback)"| Router
        Router --> Auth --> Guard --> Codec --> ErrMap
    end

    subgraph GCP["Google Cloud Backing Services + Cloud Audit Logs"]
        FS["Firestore Enterprise"]
        SP["Cloud Spanner"]
        BT["Cloud Bigtable"]
        PS["Cloud Pub/Sub + Eventarc"]
        GCS["Cloud Storage (GCS)"]
        SM["Secret Manager + Cloud KMS"]
    end

    Codec -->|"gRPC + Per-Principal Federated Token / ADC\n+ X-Goog-Request-Reason"| FS
    Codec -->|"gRPC + Principal / RequestTag"| SP
    Codec -->|"gRPC + Principal"| BT
    Codec -->|"gRPC + Principal"| PS
    Codec -->|"gRPC / JSON + x-goog-custom-audit-*"| GCS
    Codec -->|"gRPC + Principal + TTL Cache"| SM
```

---

## 3. Internal Architecture of a Stage 1 Go Wire Bridge

All 15 wire bridges (12 Tier-1 + 3 Tier-2: `genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`, alongside the companion `bridge-asl-transpiler` CLI) share a common Go `1.24` foundation (`bridges/pkg/bridgecore/`) and pure Go query/filter engine (`bridges/pkg/querycore/`) so cross-cutting operational behaviors are implemented once and audited uniformly:

### 3.1 Multi-Protocol Listener & Demultiplexer (`bridges/pkg/bridgecore/protocol`)

AWS and Azure SDKs use six distinct wire encodings across generations of client libraries. A single unified bridge port (or dedicated AMQP port) demultiplexes requests deterministically:

| Source Encoding | Detection Signal | Used By | Bridge Framing Responsibility |
|---|---|---|---|
| **AWS JSON 1.0 / 1.1** | `POST /` + `Content-Type: application/x-amz-json-1.0` or `1.1` + `X-Amz-Target: <Prefix>.<Op>` | DynamoDB, SQS (modern SDKs), Kinesis, EventBridge, Secrets Mgr, SSM, KMS | Parse JSON body, attach `x-amzn-RequestId`, compute `x-amz-crc32` (IEEE CRC32 of response bytes—mandatory for DynamoDB SDKs!). |
| **AWS Smithy RPC v2 CBOR** | `POST /service/<Service>/operation/<Op>` + `smithy-protocol: rpc-v2-cbor` (or `application/x-amz-cbor-1.1`) | Kinesis KCL/KPL, AWS SDK v2/v3 CBOR-enabled clients | Decode/encode RFC 8949 CBOR (tag 1 epoch timestamps, raw byte slices without Base64 inflation). |
| **AWS Query / REST-XML** | `POST /` `application/x-www-form-urlencoded` (`Action=<Op>`) or REST path + XML | STS Identity Broker, Legacy SQS, SNS, S3 (`aws-chunked` + XML) | Parse form/XML payloads, verify streaming `aws-chunked` signatures when `AUTH_MODE != WORKLOAD_PASSTHROUGH`, emit exact XML namespaces & `<ResponseMetadata>`. |
| **AWS HTTP/2 EventStream** | `application/vnd.amazon.eventstream` binary framing | Kinesis `SubscribeToShard`, S3 Select, Bedrock `ConverseStream` | Frame binary prelude + headers + CRC32 prelude/message checksums over HTTP/2 streaming responses. |
| **Azure Versioned REST** | Path resource hierarchy + `x-ms-version` header or `?api-version=` query param | Cosmos DB NoSQL/Table, Azure Blob, Queue Storage, Event Grid, Key Vault, App Config | Enforce conditional `If-Match`/`If-None-Match` against GCP generation/updateTime ETags, emit `x-ms-request-id`, `x-ms-version`, `x-ms-request-charge`. |
| **Azure AMQP 1.0 + CBS/Mgmt** | TCP `5672`/`5671` or WebSocket `/$servicebus/websocket` (`WS-AMQP`) | Azure Service Bus, Azure Event Hubs | Validate Entra JWT / SAS tokens on `/$cbs` link, handle `/$management` request/reply frames, bridge sender/receiver link credits to Pub/Sub `StreamingPull`. |

### 3.2 Identity, Principal Attribution & Security Boundary (`bridges/pkg/bridgecore/auth`)

Full specification in **[`06-identity-and-audit-architecture.md`](06-identity-and-audit-architecture.md)**. `bridges/pkg/bridgecore/auth` eliminates the false choice between "manage static cloud secrets" and "lose per-user audit trails" via three configurable modes (`AUTH_MODE`):

1. **`FEDERATED_PRINCIPAL` (Recommended Default for User-Attributed & Shared Gateways):**
   - **Azure / OIDC:** Cryptographically verifies incoming `Authorization: Bearer <JWT>` tokens against cached Entra ID / IdP JWKS keys and exchanges them (with `singleflight` + encrypted in-memory caching) via **GCP Workforce / Workload Identity Federation (`sts.googleapis.com`)** so GCP executes and logs the action directly under `principalSubject` (`alice@corp.com`).
   - **AWS STS + SigV4:** Exposes a built-in **AWS STS Broker (`AssumeRoleWithWebIdentity` / `AssumeRole`)** at `AWS_ENDPOINT_URL_STS` that validates user OIDC JWTs / session tags, mints ephemeral `ASIA...` credentials with an AEAD-sealed `X-Amz-Security-Token`, and **verifies full `AWS4-HMAC-SHA256` signatures** on every subsequent DynamoDB/S3/SQS/KMS request!
   - **3-Tier Shared-Pool Actor Attribution:** Supports local `<0.05ms` JWKS verification of `X-Bridge-Actor-Token` (and Stage 2 `with_audit_actor(...)`) for high-QPS apps sharing a single database pool.
2. **`VERIFIED_HMAC_MAPPING` (Legacy Multi-Caller Static Key / SAS Estates):**
   - Verifies SigV4 (`AKIA...`) or Azure SharedKey/SAS signatures against verifier material in **GCP Secret Manager** and impersonates a mapped least-privilege **GCP Service Account** per caller (`iamcredentials.googleapis.com`).
3. **`WORKLOAD_PASSTHROUGH` (Explicit Opt-In for `127.0.0.1` Headless Background Workers):**
   - Restricted strictly to loopback (`127.0.0.1`) sidecars where no human user is in scope; uses synthetic local SDK credentials (`AWS_ACCESS_KEY_ID=gcp-bridge`) and delegates authorization to the pod's attached GCP Workload Identity (ADC).
4. **4-Layer Cloud Audit Attribution:**
   Every verified principal is stamped simultaneously across: (1) GCP IAM `principalSubject` / `serviceAccountDelegationInfo`, (2) `X-Goog-Request-Reason`, (3) service-native audit metadata (`x-goog-custom-audit-actor` on GCS, `RequestTag` on Spanner), and (4) a structured `bridge.audit.v1` stream routed to a **Locked Cloud Logging Bucket**.

### 3.3 Control-Plane Guard (`bridges/pkg/bridgecore/cpguard`)

Application frameworks (Spring Cloud AWS, MassTransit, NServiceBus, Celery, KCL, Hibernate/DynamoDB Mapper) routinely invoke metadata APIs on boot. Every bridge classifies operations into three tiers:

| Operation Class | Examples | `AUTO_PROVISION_DEV=false` (Prod Default) | `AUTO_PROVISION_DEV=true` (Dev / Emulator) |
|---|---|---|---|
| **Data Plane** | `GetItem`, `PutItem`, `SendMessage`, `PutBlock`, `GetSecretValue` | **Allowed** (translated to GCP data plane) | **Allowed** |
| **Discovery Control Plane** | `DescribeTable`, `ListTables`, `GetQueueUrl`, `GetQueueAttributes`, `HeadBucket`, `DescribeStream` | **Allowed** (synthesized from live GCP metadata / bridge config map) | **Allowed** |
| **Mutating Control Plane (DDL)** | `CreateTable`, `CreateQueue`, `CreateTopic`, `CreateContainer` | **Idempotent Verify Only:** Returns `200 OK` *if and only if* the Terraform-provisioned GCP resource already exists; otherwise returns `AccessDeniedException` with a message pointing to Terraform! | **Auto-Creates** the backing GCP resource with default dev settings. |
| **Destructive Control Plane** | `DeleteTable`, `DeleteQueue`, `DeleteBucket`, `ScheduleKeyDeletion` | **Blocked (`AccessDeniedException`)** — Terraform owns lifecycle. | **Allowed** (only when `ALLOW_DESTRUCTIVE_DEV=true`). |

### 3.4 Wire-Accurate Error & Retry Semantics (`bridges/pkg/bridgecore/errmap`)

AWS and Azure SDKs contain sophisticated built-in retry loops, exponential backoff, jitter, and circuit breakers that trigger *only* on exact error codes and HTTP status codes:

- **Throttling / Backpressure:** GCP `codes.ResourceExhausted` (`429`) or `codes.Aborted` (contention) MUST map to:
  - AWS: HTTP `400` `ProvisionedThroughputExceededException` / `ThrottlingException` or S3 HTTP `503` `SlowDown`.
  - Azure: HTTP `429` `RequestRateTooLarge` + `x-ms-retry-after-ms: <ms>` header (Cosmos DB) or AMQP `com.microsoft:server-busy` condition.
- **Optimistic Concurrency / Preconditions:** GCP `codes.FailedPrecondition` / `codes.AlreadyExists` MUST map to:
  - AWS: `ConditionalCheckFailedException` / `TransactionCanceledException` (including ordered `CancellationReasons` array!) or S3 `412 PreconditionFailed`.
  - Azure: HTTP `412 PreconditionFailed` (`If-Match` ETag mismatch) or `409 Conflict` (`EntityAlreadyExists` / `BlobAlreadyExists`).

### 3.5 Unified Observability (`bridges/pkg/bridgecore/telemetry`)

Every bridge emits structured JSON logs compatible with **Cloud Logging** and instruments requests via **OpenTelemetry** (`otelhttp` + `otelgrpc`) alongside `bridges/pkg/bridgecore/{audit,cache,codec,gcpclient,lease,observe,semantics}` and `bridges/pkg/querycore/`:

- **Trace Propagation:** Extracts incoming W3C `traceparent`, AWS `X-Amzn-Trace-Id` (X-Ray format—converted to W3C TraceContext!), or Azure `Request-Id` / `Diagnostic-Id`, linking the application's span directly to the downstream GCP Spanner/Firestore/PubSub gRPC spans in **Cloud Trace**.
- **Bridge Metrics (Prometheus `/metrics` + Cloud Monitoring):**
  - `gcp_bridge_requests_total{bridge, source_op, status_code, gcp_backend}`
  - `gcp_bridge_translation_duration_seconds` (pure bridge CPU overhead—target p99 < 1.5ms)
  - `gcp_bridge_backend_duration_seconds` (downstream GCP gRPC latency)
  - `gcp_bridge_unmapped_feature_warnings_total{bridge, feature}` (surfaces subtle semantic approximations in staging!)
  - `gcp_bridge_active_leases{bridge}` (tracks active SQS/Service Bus visibility/peek-lock heartbeats)

---

## 4. Monorepo Workspace Layout

```text
cloud-migration-bridges/
├── README.md                          # Project overview, quickstart & 15-bridge catalog
├── LICENSE                            # Apache License 2.0
├── NOTICE                             # Apache 2.0 attribution notices
├── THIRD_PARTY_NOTICES.md             # Upstream conformance/vector license attributions
├── CHANGELOG.md                       # Keep a Changelog release history (v0.5.0)
├── ROADMAP.md                         # Public OSS roadmap (v0.5.0 -> v1.0.0 GA)
├── CONTRIBUTING.md                    # Developer onboarding & spec-first workflow
├── CODE_OF_CONDUCT.md                 # Contributor Covenant code of conduct
├── GOVERNANCE.md                      # Open-source maintainer & RFC governance
├── SECURITY.md                        # Vulnerability disclosure & Workload Identity model
├── SUPPORT.md                         # Community support & triage channels
├── Makefile                           # Build, test, Wasm, portal & Layer 3 cohort targets
├── AGENTS.md / CLAUDE.md / GEMINI.md  # Repo AI coding rules & llms.txt index
├── docs/
│   ├── README.md & AGENT_ADOPTION.md  # Documentation hub & agent-assisted migration guide
│   ├── research/                      # AWS precedent review & AWS/Azure->GCP gap matrix
│   ├── architecture/                  # System design, 3-stage evolution, Terraform, CLI, resilience
│   ├── benchmarks/                    # Reproducible k6/ghz scale, chaos & Wasm kernel benchmarks
│   ├── playbooks/                     # End-to-end AWS, Azure, Stage 1->3 & Identity Federation guides
│   ├── portal/                        # Interactive compatibility explorer & live Wasm query portal
│   ├── specs/
│   │   ├── tier-1/                    # 12 exhaustive Tier-1 bridge requirement specs
│   │   └── tier-2/                    # 3 implemented Tier-2 bridge specs (GenAI, Workflows, Identity)
│   └── plan/                          # OSS certification & launch plan
├── examples/                          # 6 runnable 60s quickstarts + unmodified official hero demos
├── manifests/                         # 11 compatibility manifests (15 bridges) + JSON Schema
├── bridges/                           # Stage 1 Go 1.24 wire-protocol bridge workspace
│   ├── cmd/                           # 15 bridge binaries + bridge-asl-transpiler CLI
│   ├── internal/                      # Per-bridge handlers, nosqlstore, gcsstore & bridgeboot
│   ├── pkg/bridgecore/                # Shared protocol, auth, cpguard, errmap, semantics, observe, telemetry
│   └── pkg/querycore/                 # Pure Go 1.24 Sans-I/O query/filter engine (shared with Wasm)
├── sdks/                              # Stage 2 source-compatible libraries (40 packages + Wasm kernel)
│   ├── python/                        # PyPI workspace (cloud-migration-bridges-*)
│   ├── typescript/                    # npm workspace (@cloud-migration-bridges/*)
│   ├── java/                          # Maven multi-module (io.github.mdhedley:*)
│   ├── dotnet/                        # NuGet solution (CloudMigrationBridges.*)
│   ├── go/                            # Go SDK modules (importing querycore/bridgecore in-process)
│   └── wasm/                          # Deterministic bridge-kernel.wasm + SHA-256 checksum
├── terraform/
│   └── modules/                       # _shared + 15 composable bridge Terraform modules
├── tools/
│   ├── bridge-compass/                # Static & runtime readiness, replay, doctor & evolution CLI
│   └── maintbot/                      # Autonomous upstream API drift & triage monitor
├── infra/
│   └── ci-bootstrap/                  # Multi-cloud OIDC federation & FinOps guardrail Terraform/scripts
├── scripts/                           # Portal generator (portal_templates/), PR decision card, parity & Wasm scripts
└── conformance/                       # E2E, query oracle, crypto fuzz, chaos, storage, canary & cohort suites
```

# Project Execution Plan & Open-Source Launch Roadmap

## 1. Strategic Delivery Approach

Building 12 Tier-1 wire-protocol bridges, 60 Stage-2 language SDK packages (12 bridges × 5 languages), composable Terraform modules, and the `bridge-compass` static analyzer requires **wave-based execution** anchored on shared foundations so engineering effort compounds across bridges.

```mermaid
flowchart LR
    W0["Wave 0: Shared Foundations\n(bridgecore, Terraform base,\nconformance harness, manifests)"]
    W1["Wave 1: Flagship AWS & Azure Trio\n(DynamoDB, Cosmos NoSQL,\nSQS/SNS, Service Bus)"]
    W2["Wave 2: Object Storage & Secrets\n(Azure Blob, S3 Advanced,\nSecrets/SSM/KeyVault/KMS)"]
    W3["Wave 3: Eventing, Streaming & Shims\n(EventBridge, Event Grid, Kinesis,\nEvent Hubs, Lambda/Func Shims)"]
    W4["Wave 4: OSS v1.0 Launch & Tier-2\n(Security Audit, Benchmarks,\nGenAI/Workflows/Identity)"]

    W0 --> W1 --> W2 --> W3 --> W4
```

---

## 2. Detailed Engineering Workstreams & Waves

### Wave 0: Core Framework, Emulator Harness & `bridge-compass` MVP (Weeks 1–3)

**Goal:** Build the reusable "rails" once so every subsequent bridge only implements service-specific protocol parsing and codec translation.

- **Workstream 0.1 — `bridges/pkg/bridgecore` (Go):**
  - Multi-protocol router supporting AWS JSON 1.0/1.1 (`X-Amz-Target` + automatic `x-amz-crc32` response calculation), Smithy RPC v2 CBOR, Query/XML, Azure versioned REST (`x-ms-version`), and AMQP 1.0 (`go-amqp` listener + WebSockets adapter + `/$cbs` authenticator).
  - **3-Mode Identity & 4-Layer Audit Engine (`pkg/auth`):** `FEDERATED_PRINCIPAL` (Entra/OIDC JWKS validator + GCP Workforce/Workload Identity STS exchange with `singleflight` encrypted cache + built-in AWS STS Broker & streaming `AWS4-HMAC-SHA256` SigV4 verifier), `VERIFIED_HMAC_MAPPING`, `WORKLOAD_PASSTHROUGH` loopback guard, and 4-layer Cloud Audit attribution (`principalSubject`, `X-Goog-Request-Reason`, `x-goog-custom-audit-*`, locked `bridge.audit.v1` sink).
  - Control-plane guard middleware (`AUTO_PROVISION_DEV`, idempotent existence checks).
  - OpenTelemetry (`otelhttp`, `otelgrpc`, X-Ray/Azure trace header propagation) + `/healthz/ready` and `/metrics`.
  - gRPC channel pool factory with DirectPath awareness and `PerRPCCredentials` principal multiplexing.
- **Workstream 0.2 — Multi-Language Stage 2 SDK Scaffold (`sdks/`):**
  - Workspace build/test/publish pipelines for **Python** (`uv`/`hatch`), **TypeScript** (`pnpm`/`tsup`/`vitest`), **Java 21+** (`Maven`), **C# / .NET 8/9+** (`dotnet`), and **Go 1.23+**.
  - Base `BridgeClient<TNative>` generic interface pattern standardizing `.native` / `.NativeClient` escape hatches, `with_audit_actor(...)` principal propagation, and `BILINGUAL_NATIVE` / `STRICT_ENVELOPE` configuration.
- **Workstream 0.3 — Composable Terraform Blueprints (`terraform/`):**
  - Reusable sidecar rendering helpers (`sidecar_cloud_run`, `sidecar_gke`), `cloud_run_internal` service template, Workforce/Workload Identity Pool + Locked Audit Bucket modules (`audit_profile`), and `tflint` + `terraform test` validation gates.
- **Workstream 0.4 — 3-Layer Testing Harness, FinOps Train & `bridge-compass` v0.1 (`conformance/`, `tools/bridge-compass/`):**
  - **Layer 1 & 2 Local/PR Harness (`$0` cloud cost):** Cross-language golden vector runner + Docker Compose stack (Spanner, Firestore, Bigtable, Pub/Sub, GCS emulators) + deterministic `mockgcp` gRPC contract & audit-header verifier for Cloud KMS, Secret Manager, Cloud Tasks, and GCP STS.
  - **Layer 3 Weekly Test Train & FinOps Guardrails (`conformance/cohort/cohort-catalog.json`):** GitHub Actions Weekly Test Train (`cron` + dirty-diff skip + `gcp-live-train` protected singleton environment), `kind`-in-runner K8s sidecar harness, 30-minute TTL Reaper Cloud Run Job, GCP Consumer Quota hard caps (`<=100` Spanner PUs, `<=1` Bigtable node), and `$25/month` Cloud Billing kill-switch.
  - `bridge-compass scan` CLI reading `manifests/*.manifest.json` to detect AWS/Azure imports and method calls across all 5 languages.

**Exit Criteria:** A reference bridge passes Layer 1 & Layer 2 offline across all 5 SDK ecosystems, Terraform `test` mock validation, `bridge-compass` scanning, and a dry-run Weekly Test Train cycle (`<$0.25` spend) with verified TTL Reaper cleanup.

---

### Wave 1: High-Gravity NoSQL & Queue Bridges (Weeks 4–8 — Alpha Release `v0.2.0`)

**Why First:** Over 75% of cloud-native AWS and Azure microservices depend on **DynamoDB + SQS/SNS** (AWS) or **Cosmos DB + Service Bus** (Azure). Solving these four unlocks immediate real-world pilot migrations.

- **Bridge 01 (`aws-dynamodb`):** Expression AST compiler (`KeyCondition`, `Filter`, `Update`, `Condition`), Firestore Enterprise default + Spanner & Bigtable drivers, `TransactWriteItems`, DynamoDB Streams adapter, 5-language Stage 2 SDKs, Terraform module.
- **Bridge 02 (`azure-cosmos-nosql`):** Cosmos SQL AST compiler (`SELECT`, `JOIN IN`, `ARRAY_CONTAINS`), JSON Patch, `TransactionalBatch`, `_etag` preconditions, Table API OData profile, Change Feed, 5-language Stage 2 SDKs (with deep `.NET` `Microsoft.Azure.Cosmos` parity), Terraform module.
- **Bridge 03 (`aws-sqs-sns`):** Dual AWS JSON 1.0 + Query/XML support, `StreamingPull` long polling, >600s `VisibilityTimeout` lease heartbeating, FIFO `ordering_key`, SNS fanout + filter compilation, Cloud Tasks delay profile, 5-language Stage 2 SDKs, Terraform module.
- **Bridge 04 (`azure-servicebus-queues`):** AMQP 1.0 TCP + WebSockets listener, `$management` lock renewal & scheduled messages (Cloud Tasks), Firestore-backed Message Sessions, Queue Storage REST API, MassTransit/NServiceBus integration tests, 5-language Stage 2 SDKs, Terraform module.

**Exit Criteria:** Unmodified sample microservices (e.g., AWS Order Processing in Python/TS/Java and Azure eShop in C#/.NET) deploy to Cloud Run & GKE via Terraform with zero code changes and pass cross-stage bilingual round-trip tests.

---

### Wave 2: Object Storage, Secrets, Config & KMS Bridges (Weeks 9–12 — Beta Release `v0.5.0`)

- **Bridge 09 (`azure-blob-storage`):** Streaming `BlockBlob` (`PutBlock` + logarithmic 32-ary `Compose` tree for >32 blocks), `AppendBlob` write-coalescing + compose engine, `PageBlob` profile, Lease manager, Stage 2 SAS → GCS V4 Signed URL helper, 5-language Stage 2 SDKs, Terraform module.
- **Bridge 10 (`aws-s3-advanced`):** Zero-HMAC Workload Identity S3 proxy, `aws-chunked` trailing checksum decoder (`CRC32`/`CRC32C`/`SHA256`), `DeleteObjects` batch XML, Object Tagging → GCS metadata, Eventarc S3 notification bridge, 5-language Stage 2 SDKs, Terraform module.
- **Bridge 11 (`secrets-config-kms`):** Secrets Manager + SSM Parameter Store + KMS (`TrentService`) + Azure Key Vault (`7.6`) + App Configuration, built-in sidecar/SDK LRU+TTL cache with jitter, KMS keyless `CiphertextBlob` envelope & AAD canonicalization, 5-language Stage 2 SDKs, Terraform module.

**Exit Criteria:** Zero-heap-growth 5 GiB streaming blob benchmark passes; Secrets cache reduces downstream Secret Manager calls by >99% under 5,000 RPS load test.

---

### Wave 3: Event Buses, Streaming & Serverless Runtime Shims (Weeks 13–17 — RC Release `v0.9.0`)

- **Bridge 05 (`aws-eventbridge`) & Bridge 06 (`azure-eventgrid`):** `PutEvents` / EventGrid & CloudEvents ingestion, attribute promotion + Eventarc/PubSub filter compilation, Webhook validation handshake, Event Grid Namespaces pull/ack API.
- **Bridge 07 (`aws-kinesis`) & Bridge 08 (`azure-eventhubs`):** JSON + CBOR Kinesis wire support, KPL de-aggregation, virtual shard/partition mapping over Pub/Sub `Seek` + `StreamingPull`, KCL (via Bridge 01) & `EventProcessorClient` (via Bridge 09) end-to-end validation.
- **Bridge 12 (`serverless-runtime-shims`):** `aws-lambda-shim` (`2018-06-01` Runtime API + API GW v1/v2, SQS, SNS, S3, DDB Streams event translators, `concurrency=1` safe default) and `azure-functions-shim` Isolated Worker binding adapter on Cloud Run.

**Exit Criteria:** Existing AWS Lambda container images and Azure Functions `.NET 8/9` isolated workers deploy directly to Cloud Run via Terraform and process live HTTP + Eventarc triggers unmodified.

---

### Wave 4: Hardening, Scale Benchmarks, Security Audit & Open-Source v1.0 Launch (Weeks 18–20)

- **Performance & Chaos Certification:** Publish reproducible `k6`/`ghz` load-test reports in `docs/benchmarks/` verifying `<1.2ms` p99 sidecar translation overhead and graceful `429`/`SlowDown` backpressure under simulated GCP quota exhaustion.
- **Supply-Chain & Security Hardening:**
  - SLSA Level 3 provenance attestations, Sigstore `cosign` keyless container signing, SBOM (`spdx-json`) generation on every release.
  - Distroless non-root containers (`UID 65532`), read-only root filesystem (`readOnlyRootFilesystem: true`), zero capabilities (`drop: ["ALL"]`).
- **Developer Documentation & Launch Assets:**
  - Interactive compatibility explorer generated from `manifests/*.manifest.json`.
  - Step-by-step migration playbooks ("AWS DynamoDB + SQS + Lambda → Cloud Run + Spanner + Pub/Sub in 60 Minutes", "Azure .NET AKS + Cosmos DB + Service Bus + Blob → GKE Autopilot + Firestore + Pub/Sub + GCS").
- **Tier-2 Kickoff (`v1.1+`):** Begin implementation of GenAI (`genai-bedrock-aoai`), Workflows (`workflows-stepfunctions` ASL transpiler), and Identity (`identity-cognito-entra`).

---

## 3. Cross-Wave Track: Platform Drift & Real-World Resilience Hardening

Wire-protocol migration bridges typically fail either from **upstream drift / maintenance-surface explosion** or from **real-world production brittleness** (framework quirks, silent semantic mismatches, and Day-2 operational friction). The following workstreams are integrated across Waves 2–4 and serve as explicit `v1.0.0` GA exit criteria:

### 3.1 Anti-Drift & Bounded Maintenance Surface
- **Azure Spec-Lock & Expanded Live Probes (Wave 2–3):** Extend `conformance/scripts/check_upstream_api_drift.py` beyond AWS `botocore` to track `Azure/azure-rest-api-specs` (TypeSpec/OpenAPI) for Cosmos DB, Service Bus, Event Grid, Event Hubs, Key Vault, and App Config, and expand `record_golden_vectors.py` live probes beyond Azure Storage.
- **Weekly Polyglot "Latest-SDK" Wire Canary (Wave 2–3):** Run a `$0`-cost weekly CI matrix using *unpinned* `latest` AWS/Azure SDKs across Go, Java, TypeScript/Node.js, C#/.NET, and Python against local Stage 1 bridges to catch independent SDK wire changes (`rpc-v2-cbor`, default CRC32 checksums, `aws-chunked` trailers, retry headers) the week they ship.
- **Data-Plane 80/20 Freeze & Category 0 Retirement Policy (Ongoing):** Freeze bridge scope to the stable core data-plane subset; mark newly added control-plane/niche APIs as `unsupported` in `manifests/*.manifest.json` rather than chasing 100% control-plane parity. Establish a formal Category 0 graduation path to deprecate/retire bridges as GCP ships native wire compatibility.
- **Stage 2 SDK Maintenance Sustainability (Wave 2–3 Review):** Before completing all 15 bridges × 5 languages (75 SDK packages), evaluate manifest-driven code generation for Stage 2 wrappers or scoping full 5-language Stage 2 parity to the highest-gravity services while steering lower-gravity bridges directly from Stage 1 → Stage 3 native GCP.

### 3.2 Real-World Fidelity, Operability & Exit-Ramp Enforcement
- **ORM/Framework Cohort Gate (Wave 3–4):** Require Layer 3 Cohort (`conformance/cohort/cohort-catalog.json`) validation against real frameworks/ORMs (`Spring Cloud AWS`, `DynamoDBMapper`, `PynamoDB`, `ElectroDB`, `EF Core Cosmos`, `MassTransit`, `NServiceBus`, `Celery`, `KCL`) as a hard Beta/GA gate per bridge—not just synthetic SDK CRUD tests.
- **Strict Semantic Fidelity by Default (Wave 3–4):** Audit all bridges to fail loudly with structured errors when requested semantics cannot be faithfully preserved (e.g., strong consistency on eventually consistent profiles, unsupported query functions, partial batch atomicity), requiring explicit opt-in downgrade flags (`BRIDGE_ALLOW_RELAXED_SEMANTICS`).
- **Traffic Record/Replay & Runtime Discovery Mode (Wave 4):** Add a passive/observe mode to Stage 1 bridges (and sanitized staging wire-trace record/replay) so teams can validate real production payloads pre-cutover and feed dynamic runtime operations/expressions back into `bridge-compass` readiness reports.
- **Day-2 Lifecycle, Diagnostics & Pre-Flight Checks (Wave 4):**
  - Embed GKE native sidecar startup ordering, Cloud Run startup probes, and graceful `preStop` drain delays into `terraform/modules/_shared` to prevent boot races and dropped in-flight acks.
  - Emit `X-Bridge-Error-Origin` (`gcp-iam`, `gcp-quota`, `bridge-unsupported`, `bridge-translation`) and structured error-origin logs on all non-2xx responses.
  - Ship `bridge-compass doctor` to verify WIF federation, IAM bindings, KMS access, and backing resource connectivity in one pre-cutover check.
- **Exit-Ramp Graduation Telemetry (Wave 4):** Export per-service/operation legacy call burn-down metrics from Stage 1 bridges and integrate them into `bridge-compass plan-evolution` to rank services by lowest effort to graduate to Stage 3 native GCP.

---

## 4. Open-Source Launch & Ecosystem Strategy

| Dimension | Decision & Rationale |
|---|---|
| **License** | **Apache License 2.0** — Enterprise-safe, explicit patent grant, aligned with Kubernetes, OpenTelemetry, Terraform modules, and Google Cloud OSS standards. |
| **Distribution Channels** | **Containers:** GitHub Container Registry (`ghcr.io/mdhedley/gcp-migration-bridges/<bridge>`) + Google Artifact Registry mirror.<br>**Terraform:** Direct Git subpath tags + Terraform/OpenTofu Registry.<br>**Stage 2 SDKs:** PyPI, npm, Maven Central, NuGet Gallery, and Go Module Proxy. |
| **Governance & RFC Process** | Spec-first workflow: any new operation, backend profile, or Tier-2 bridge begins as a PR updating `docs/specs/` and `manifests/*.manifest.json` + golden conformance vectors before code lands. |
| **Trademark & Clean-Room Hygiene** | Uses only publicly documented wire specifications and Apache-2.0/MIT official client SDKs in `conformance/` tests. Clearly disclaimed as an independent open-source interoperability project ("AWS", "Amazon DynamoDB", "Microsoft Azure", "Google Cloud" referenced strictly for nominative compatibility identification). |

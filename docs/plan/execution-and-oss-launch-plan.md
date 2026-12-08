# Architecture Certification & Open-Source Launch Plan

## 1. Strategic Delivery Approach

Building 15 wire-protocol bridges (12 Tier-1 + 3 Tier-2), **40** Stage 2 language SDK packages (`5` shared `core` packages embedding the Go `1.24` Sans-I/O Wasm kernel + `35` Tier-A stateful packages across the 7 stateful Tier-A bridges in 5 languages), composable Terraform modules, and the `bridge-compass` static analyzer is organized around **layered architectural phases** anchored on shared foundations so engineering effort compounds across bridges toward the **`v0.5.0` initial public release**.

```mermaid
flowchart LR
    P0["Phase 0: Shared Foundations\n(bridgecore, Terraform base,\nconformance harness, manifests)"]
    P1["Phase 1: Flagship NoSQL & Queues\n(DynamoDB, Cosmos NoSQL,\nSQS/SNS, Service Bus)"]
    P2["Phase 2: Object Storage & Secrets\n(Azure Blob, S3 Advanced,\nSecrets/SSM/KeyVault/KMS)"]
    P3["Phase 3: Eventing, Streaming & Shims\n(EventBridge, Event Grid, Kinesis,\nEvent Hubs, Lambda/Func Shims)"]
    P4["Phase 4: OSS v0.5.0 Launch & Tier-2\n(Security Audit, Benchmarks,\nGenAI/Workflows/Identity)"]

    P0 --> P1 --> P2 --> P3 --> P4
```

---

## 2. Core Engineering Architecture & Delivered Capabilities

### Phase 0: Core Framework, Emulator Harness & `bridge-compass` Foundation

**Goal:** Build the reusable runtime and conformance rails once so every bridge focuses on service-specific protocol parsing and codec translation.

- **`bridges/pkg/bridgecore` (Go `1.24`):**
  - Multi-protocol router supporting AWS JSON 1.0/1.1 (`X-Amz-Target` + automatic `x-amz-crc32` response calculation), Smithy RPC v2 CBOR, Query/XML, Azure versioned REST (`x-ms-version`), and AMQP 1.0 (`go-amqp` listener + WebSockets adapter + `/$cbs` authenticator).
  - **3-Mode Identity & 4-Layer Audit Engine (`bridges/pkg/bridgecore/auth`):** `FEDERATED_PRINCIPAL` (Entra/OIDC JWKS validator + GCP Workforce/Workload Identity STS exchange with `singleflight` encrypted cache + built-in AWS STS Broker & streaming `AWS4-HMAC-SHA256` SigV4 verifier), `VERIFIED_HMAC_MAPPING`, `WORKLOAD_PASSTHROUGH` loopback guard, and 4-layer Cloud Audit attribution (`principalSubject`, `X-Goog-Request-Reason`, `x-goog-custom-audit-*`, locked `bridge.audit.v1` sink).
  - Control-plane guard middleware (`AUTO_PROVISION_DEV`, idempotent existence checks).
  - OpenTelemetry (`otelhttp`, `otelgrpc`, X-Ray/Azure trace header propagation) + `/healthz/ready` and `/metrics`.
  - gRPC channel pool factory with DirectPath awareness and `PerRPCCredentials` principal multiplexing.
- **Multi-Language Stage 2 SDK Scaffold (`sdks/`):**
  - Workspace build/test/publish pipelines for **Python** (`uv`/`hatch`), **TypeScript** (`pnpm`/`tsup`/`vitest`), **Java 21+** (`Maven`), **C# / .NET 8** (`dotnet`), and **Go 1.24**.
  - Base `BridgeClient<TNative>` generic interface pattern standardizing `.native` / `.NativeClient` escape hatches, `with_audit_actor(...)` principal propagation, and `BILINGUAL_NATIVE` / `STRICT_ENVELOPE` configuration.
- **Composable Terraform Blueprints (`terraform/`):**
  - Reusable sidecar rendering helpers (`sidecar_cloud_run`, `sidecar_gke`), `cloud_run_internal` service template, Workforce/Workload Identity Pool + Locked Audit Bucket modules (`audit_profile`), and `tflint` + `terraform test` validation gates.
- **3-Layer Testing Harness, FinOps Train & `bridge-compass` (`conformance/`, `tools/bridge-compass/`):**
  - **Layer 1 & 2 Local/PR Harness (`$0` cloud cost):** Cross-language golden vector runner + Docker Compose stack (Spanner, Firestore, Bigtable, Pub/Sub, GCS emulators) + deterministic `mockgcp` gRPC contract & audit-header verifier for Cloud KMS, Secret Manager, Cloud Tasks, and GCP STS.
  - **Layer 3 Weekly Test Train & FinOps Guardrails (`conformance/cohort/cohort-catalog.json`):** GitHub Actions Weekly Test Train (`cron` + dirty-diff skip + `gcp-live-train` protected singleton environment), `kind`-in-runner K8s sidecar harness, 30-minute TTL Reaper Cloud Run Job, GCP Consumer Quota hard caps (`<=100` Spanner PUs, `<=1` Bigtable node), and `$25/month` Cloud Billing kill-switch.
  - `bridge-compass scan` CLI reading `manifests/*.manifest.json` to detect AWS/Azure imports and method calls across all 5 languages.

**Verification Gate:** Reference bridges pass Layer 1 & Layer 2 offline across all 5 SDK ecosystems, Terraform `test` mock validation, `bridge-compass` scanning, and a Weekly Test Train cycle (`<$0.25` spend) with verified TTL Reaper cleanup.

---

### Phase 1: High-Gravity NoSQL & Queue Bridges

**Why First:** Over 75% of cloud-native AWS and Azure microservices depend on **DynamoDB + SQS/SNS** (AWS) or **Cosmos DB + Service Bus** (Azure). Solving these four unlocks immediate real-world pilot migrations.

- **`aws-dynamodb`:** Expression AST compiler (`KeyCondition`, `Filter`, `Update`, `Condition`), Firestore Enterprise default + Spanner & Bigtable drivers, `TransactWriteItems`, DynamoDB Streams adapter, 5-language Stage 2 SDKs, Terraform module.
- **`azure-cosmos-nosql`:** Cosmos SQL AST compiler (`SELECT`, `JOIN IN`, `ARRAY_CONTAINS`), JSON Patch, `TransactionalBatch`, `_etag` preconditions, Table API OData profile, Change Feed, 5-language Stage 2 SDKs (with deep `.NET` `Microsoft.Azure.Cosmos` parity), Terraform module.
- **`aws-sqs-sns`:** Dual AWS JSON 1.0 + Query/XML support, `StreamingPull` long polling, >600s `VisibilityTimeout` lease heartbeating, FIFO `ordering_key`, SNS fanout + filter compilation, Cloud Tasks delay profile, 5-language Stage 2 SDKs, Terraform module.
- **`azure-servicebus-queues`:** AMQP 1.0 TCP + WebSockets listener, `$management` lock renewal & scheduled messages (Cloud Tasks), Firestore-backed Message Sessions, Queue Storage REST API, MassTransit/NServiceBus integration tests, 5-language Stage 2 SDKs, Terraform module.

**Verification Gate:** Unmodified sample microservices (e.g., AWS Order Processing in Python/TS/Java and Azure eShop in C#/.NET) deploy to Cloud Run & GKE via Terraform with zero code changes and pass cross-stage bilingual round-trip tests.

---

### Phase 2: Object Storage, Secrets, Config & KMS Bridges

- **`azure-blob-storage`:** Streaming `BlockBlob` (`PutBlock` + logarithmic 32-ary `Compose` tree for >32 blocks), `AppendBlob` write-coalescing + compose engine, `PageBlob` profile, Lease manager, Stage 2 SAS → GCS V4 Signed URL helper, 5-language Stage 2 SDKs, Terraform module.
- **`aws-s3-advanced`:** Zero-HMAC Workload Identity S3 proxy, `aws-chunked` trailing checksum decoder (`CRC32`/`CRC32C`/`SHA256`), `DeleteObjects` batch XML, Object Tagging → GCS metadata, Eventarc S3 notification bridge, 5-language Stage 2 SDKs, Terraform module.
- **`secrets-config-kms`:** Secrets Manager + SSM Parameter Store + KMS (`TrentService`) + Azure Key Vault (`7.6`) + App Configuration, built-in sidecar/SDK LRU+TTL cache with jitter, KMS keyless `CiphertextBlob` envelope & AAD canonicalization, 5-language Stage 2 SDKs, Terraform module.

**Verification Gate:** Zero-heap-growth 5 GiB streaming blob benchmark passes; Secrets cache reduces downstream Secret Manager calls by >99% under 5,000 RPS load test.

---

### Phase 3: Event Buses, Streaming & Serverless Runtime Shims

- **`aws-eventbridge` & `azure-eventgrid`:** `PutEvents` / EventGrid & CloudEvents ingestion, attribute promotion + Eventarc/PubSub filter compilation, Webhook validation handshake, Event Grid Namespaces pull/ack API.
- **`aws-kinesis` & `azure-eventhubs`:** JSON + CBOR Kinesis wire support, KPL de-aggregation, virtual shard/partition mapping over Pub/Sub `Seek` + `StreamingPull`, KCL (via `aws-dynamodb`) & `EventProcessorClient` (via `azure-blob-storage`) end-to-end validation.
- **`serverless-runtime-shims`:** AWS Lambda Runtime API shim (`2018-06-01` Runtime API + API GW v1/v2, SQS, SNS, S3, DDB Streams event translators, `concurrency=1` safe default) and Azure Functions Isolated Worker shim on Cloud Run.

**Verification Gate:** Existing AWS Lambda container images and Azure Functions `.NET 8` isolated workers deploy directly to Cloud Run via Terraform and process live HTTP + Eventarc triggers unmodified.

---

### Phase 4: Performance Certification, Supply Chain, Portal & Tier-2 Bridges (`v0.5.0`)

> **Release Readiness Status:** All 12 Tier-1 bridges, all 3 Tier-2 bridges, the Go `1.24` Sans-I/O Wasm kernel, 40 Stage 2 SDK packages, interactive compatibility portal, resilience hardening, adversarial chaos gauntlets, and live-GCP cohort certification are complete and versioned at **`0.5.0`**, awaiting final maintainer release sign-off before flipping visibility to `PUBLIC` and tagging **`v0.5.0`** (see §5).

- **Performance & Chaos Certification:** Publish reproducible `k6`/`ghz` load-test reports in `docs/benchmarks/` verifying `<1.2ms` p99 sidecar translation overhead and graceful `429`/`SlowDown` backpressure under simulated GCP quota exhaustion.
- **Supply-Chain & Security Hardening:**
  - SLSA Level 3 provenance attestations, Sigstore `cosign` keyless container signing, SBOM (`spdx-json`) generation on every release.
  - Distroless non-root containers (`UID 65532`), read-only root filesystem (`readOnlyRootFilesystem: true`), zero capabilities (`drop: ["ALL"]`).
- **Developer Documentation & Launch Assets:**
  - Interactive compatibility explorer (`docs/portal/`) generated 1:1 from all Tier-1 and Tier-2 `manifests/*.manifest.json` files.
  - Step-by-step migration playbooks (`docs/playbooks/`: AWS DynamoDB + SQS + Lambda → Cloud Run + Spanner + Pub/Sub; Azure .NET AKS + Cosmos DB + Service Bus + Blob → GKE Autopilot + Firestore + Pub/Sub + GCS; full Stage 1 → Stage 2 → Stage 3 `resources_only` evolution).
- **Tier-2 Bridges (`v0.5.0`):**
  - **GenAI Gateway (`genai-bedrock-aoai` `:8092`, [Spec](../specs/tier-2/01-genai-bedrock-aoai.md), [Manifest](../../manifests/genai-bedrock-aoai.manifest.json)):**
    - `bridges/cmd/genai-bedrock-aoai` + `bridges/internal/genai/`: Bedrock `/converse`, `/converse-stream` (RFC-compliant `application/vnd.amazon.eventstream` binary CRC32 framing), `/invoke`, `/invoke-with-response-stream`; Azure OpenAI `/chat/completions` (JSON + SSE `data: [DONE]`), `/responses`, and `/embeddings` (`outputDimensionality`); tool JSON Schema sanitizer + deterministic `toolUseId`; Google Cloud Model Armor `:sanitizeUserPrompt`/`:sanitizeModelResponse` integration (`stopReason: "guardrail_intervened"` on Bedrock; HTTP `400 content_filter` `ResponsibleAIPolicyViolation` on Azure OpenAI).
    - Composable `//terraform/modules/genai-bedrock-aoai` (`tests/module.tftest.hcl`) and shared `sdks/*/core` (`Stage2SDKConfig`/`Stage2Envelope`) helpers (Tier-2 services follow the `Stage 1 → Stage 3` direct path with shared `sdks/*/core` helpers rather than separate wrapper packages).
  - **Workflows & ASL Transpiler (`workflows-stepfunctions` `:8093` + `bridge-asl-transpiler`, [Spec](../specs/tier-2/02-workflows-stepfunctions.md), [Manifest](../../manifests/workflows-stepfunctions.manifest.json)):**
    - `bridges/cmd/bridge-asl-transpiler` + `bridges/internal/workflows/asl/`: Dual-mode CLI (`bridge-asl-transpiler <in.asl.json> [-o <out.yaml>]` and `transpile --input --output`) compiling ASL (`Task`, `.waitForTaskToken` → `events.create_callback_endpoint` + `events.await_callback`, `Choice` → `switch:`, `Parallel`, `Map`, `Wait` → `sys.sleep`, `Retry`/`Catch` → `try:`/`except:`, 5-stage I/O paths, 18 `States.*` intrinsics) to idiomatic Google Cloud Workflows YAML, rejecting malformed JSON or unsupported state types with non-zero exit codes and zero panics.
    - `bridges/cmd/workflows-stepfunctions` + `bridges/internal/workflows/`: Dual `X-Amz-Target` (`AWSStepFunctions.*` & `AmazonStatesService.*`), 90-day `(stateMachineArn, name)` idempotency (`400 ExecutionAlreadyExists` on mismatched input; `400 InvalidExecutionInput` on invalid JSON), `StartSyncExecution`, `DescribeExecution`, `GetExecutionHistory`, `SendTaskSuccess`/`Failure`/`Heartbeat`, `//terraform/modules/workflows-stepfunctions`, and shared `sdks/*/core` helpers.
  - **Identity & Token Federation (`identity-cognito-entra` `:8094`, [Spec](../specs/tier-2/03-identity-cognito-entra.md), [Manifest](../../manifests/identity-cognito-entra.manifest.json)):**
    - `bridges/cmd/identity-cognito-entra` + `bridges/internal/identity/`: `AWSCognitoIdentityProviderService.*` (`InitiateAuth`, `RespondToAuthChallenge`, `SignUp`, `ForgotPassword`, RS256-verified `GetUser`, `GlobalSignOut`, `AdminGetUser`, `AdminCreateUser`, group ops; `400 NotAuthorizedException` on invalid credentials or forged `AccessToken`), Cognito & Entra B2C OIDC discovery (`/.well-known/openid-configuration`, `/{poolId}/...`, `/{tenant}/{policy}/v2.0/...`), `/jwks.json`, `/oauth2/{token,userInfo}` (`401` on forged Bearer JWT), and `/_blocking/beforeSignIn` enforcing Identity Platform's `<= 1,000`-byte `customClaims` ceiling (`claims_overflow = true`), plus `//terraform/modules/identity-cognito-entra` and shared `sdks/*/core` helpers.

**Verification Gate:** Passes all opaque-box conformance tiers and full-stack scenarios for GenAI RAG + Model Armor, Workflow Saga + `SendTaskSuccess`, Multi-Tenant SaaS Identity + `claims_overflow`, and 3-Stage Evolution & SLSA Supply Chain.

---

## 3. Platform Drift & Real-World Resilience Hardening

Full architectural contracts, wire schemas, error-origin taxonomies, semantic guard matrices, and differential query oracle specifications are defined in **[`docs/architecture/08-platform-drift-and-production-resilience.md`](../architecture/08-platform-drift-and-production-resilience.md)**. Below are the resilience subsystems, repository paths, runtime interfaces, and CI verification gates integrated across the **`v0.5.0`** platform.

### 3.1 Multi-Cloud Spec Lock & Live Golden Wire Probes
- **Deliverables & Paths:**
  - **`conformance/scripts/check_upstream_api_drift.py` & `conformance/vectors/upstream-spec-lock.json`:**
    - Track AWS `botocore` Smithy models including Tier-2 services (`bedrock-runtime`, `states`, `cognito-idp`) plus `httpChecksum` traits (`requestChecksumRequired`).
    - Lock `$0`-cost `Azure/azure-rest-api-specs` (OpenAPI/TypeSpec) specifications across `cosmos-db`, `servicebus` (`2021-05` + `$management`), `eventgrid`, `eventhubs`, `storage`, `keyvault` (`7.4`–`7.6`+), and `azconfig` (`2023-11-01`+).
    - Enforce 100% manifest coverage: exit `2` if any upstream data-plane operation in `upstream-spec-lock.json` lacks an explicit classification (`supported`, `discovery_only`, `ddl_guarded`, or `unsupported`) in `manifests/*.manifest.json`.
  - **`conformance/scripts/record_golden_vectors.py`:**
    - Ephemeral live probes (`try ... finally:` cleanup within `$10/mo` cloud budgets) covering Azure Storage, **Azure Cosmos DB Serverless** (SQL query headers, `_etag` preconditions, `x-ms-substatus`), **Azure Service Bus** (AMQP `5671`, WS-AMQP `443`, REST `PeekLock`), **Azure Key Vault & App Configuration**, and **AWS Kinesis** (JSON 1.1 + CBOR framing).
- **Verification Gate:** `python3 conformance/scripts/check_upstream_api_drift.py --cloud both --manifests-dir manifests` exits `0` in `.github/workflows/weekly-golden-vectors.yml`, and `conformance/vectors/golden/{aws,azure}-live-wire.golden.json` covers all active Tier-1 service families.

### 3.2 Weekly Unpinned Polyglot "Latest-SDK" Wire Canary
- **Deliverables & Paths:**
  - **`conformance/canary/polyglot/{run_canary.py,python,typescript,java,dotnet,go}/`:**
    - `$0`-cloud-cost polyglot test suite installing *unpinned* `@latest` stable upstream packages (`aws-sdk-go-v2`, `software.amazon.awssdk:*`, `@aws-sdk/client-*`, `AWSSDK.*`, `boto3`, `Azure.*`, `com.azure:*`, `@azure/*`, `azure-sdk-for-go`, `azure-*`) against local Stage 1 Go bridges + `mockgcp` + local GCP emulators.
    - Routes all traffic through an in-process wire-tap recorder in `run_canary.py` that inspects and diffs outbound SDK framing (`Content-Type`, `smithy-protocol: rpc-v2-cbor`, `x-amz-checksum-*`, `aws-chunked` trailers, `x-amzn-query-mode`, `x-ms-version`).
  - **`.github/workflows/weekly-polyglot-sdk-canary.yml` & Root `Makefile` (`make test-sdk-canary`):**
    - Scheduled Saturday `02:30 UTC` workflow; automatically opens/updates a deduplicated GitHub Issue labeled `sdk-wire-drift` with sanitized raw HTTP/AMQP wire dumps whenever an upstream SDK release changes default wire behavior.
- **Verification Gate:** `make test-sdk-canary` passes green across all 5 language runners against Stage 1 bridges with zero external cloud credentials.

### 3.3 Data-Plane 80/20 Scope, Wasm-Backed Stage 2 SDKs & Category 0 Policy
- **Deliverables & Paths:**
  - **Tiered Stage 2 SDK Architecture & `Stage 1 → Stage 3` Default Policy (`sdks/`):**
    - **`Stage 1 → Stage 3` Default Migration Path (Stage 2 Optional):** For stateless, event-driven, or low-call-density workloads, **`Stage 1` (zero-code sidecar) → `Stage 3` (direct native GCP SDK cutover via `resources_only` Terraform)** is the default recommended migration path. **Stage 2 is positioned as an optional accelerator** focused on `sdks/*/core` (`BILINGUAL_NATIVE` key/schema codecs + `AuditActor` propagation, powered by `sdks/wasm/bridge-kernel.wasm` compiled from Go `1.24` `bridges/pkg/querycore/`) and **Tier-A Rich Idiomatic Stage 2 SDKs** for high-call-density stateful bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`, `azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`). Deep query, transaction, and protocol engines live in **Stage 1 Go bridges** and `bridges/pkg/querycore/` rather than being duplicated across 5 Stage 2 languages.
    - **Consolidated Event, Stream, Shim & Tier-2 Helpers:** Rather than shipping separate generated Stage 2 wrapper packages per event/stream/shim/Tier-2 bridge (all previously scaffolded wrapper packages and the legacy code generator were retired), `sdks/*/core` provides a single generic `Stage2SDKConfig` + `Stage2Envelope` helper (`40` published Stage 2 packages total: `5 core` + `35 Tier-A`), while Stage 1 Go Gateways remain active across all 15 bridges.
  - **`manifests/schema.json` & `GOVERNANCE.md`:**
    - `lifecycleStatus` (`"active" | "maintenance_category0_available" | "deprecated"`) and `category0Target` metadata in `manifests/schema.json` allow `bridge-compass scan` to steer new workloads to Category 0 native GCP endpoints once available, backed by a 12-month security/bug-fix support window.
- **Verification Gate:** Enforced in CI via `scripts/check_tier_a_parity.py`, `./scripts/build_wasm_kernel.sh --check`, and `scripts/generate_portal.py --check` (`40` packages: `5 core` + `35 Tier-A`).

### 3.4 Fail-Loudly Strict Semantic Guards & ORM/Framework Conformance Gate
- **Deliverables & Paths:**
  - **`bridges/pkg/bridgecore/semantics/`:**
    - Shared semantic guard evaluation enforcing `BRIDGE_SEMANTIC_MODE=strict` (default) and granular opt-in `BRIDGE_ALLOW_RELAXED_SEMANTICS=<guard_id_csv>` across all bridges (`ddb.gsi_consistent_read`, `ddb.transact_limit_exceeded`, `cosmos.unsupported_sql_builtin`, `cosmos.consistency_level_mismatch`, `sqs.visibility_exceeds_max_heartbeat`, `s3.non_uniform_acl_grant`, `azblob.pageblob_unaligned_or_unsupported`).
    - Rejects unpermitted approximations immediately with wire-accurate `400`/`501` status codes and `X-Bridge-Error-Origin: bridge-semantic-strict`; records `gcp_bridge_semantic_rejections_total{bridge, source_op, semantic_guard, mode}` (`strict_rejected` vs `relaxed_allowed`).
  - **`conformance/frameworks/{java,python,typescript,dotnet,go}/` & `make test-frameworks`:**
    - Local emulator + `mockgcp` integration suite exercising real unmodified ORMs and frameworks: `Spring Cloud AWS 3.x`, `DynamoDbEnhancedClient`, `Spring Cloud Azure 5.x`, `PynamoDB`, `boto3.resource`, `Celery` (`kombu` SQS), `ElectroDB`, `@aws-sdk/lib-dynamodb`, `@aws-sdk/lib-storage`, `EF Core Cosmos`, `DynamoDBContext`, `MassTransit` (SQS/SNS + Service Bus), `NServiceBus`, and `gocloud.dev`.
- **Verification Gate:** 100% of canonical semantic guards verified in unit/conformance tests (`strict` rejection + `relaxed` metric emission where permitted); `make test-frameworks` passes in CI as a mandatory release gate for `v0.5.0` and future releases.

### 3.5 Passive Runtime Observe, Sanitized Traffic Replay & Dynamic `bridge-compass`
- **Deliverables & Paths:**
  - **`bridges/pkg/bridgecore/observe/`:**
    - Zero-overhead-when-off (`BRIDGE_OBSERVE_MODE=off` default) observation middleware supporting:
      - `BRIDGE_OBSERVE_MODE=passive`: flushes zero-PII `bridge.observe.summary.v1` JSON records (`sourceOp`, value-stripped DynamoDB/Cosmos AST skeletons, header key sets, payload size buckets, triggered semantic guards) to `BRIDGE_OBSERVE_OUT`.
      - `BRIDGE_OBSERVE_MODE=record_sanitized`: samples (`BRIDGE_OBSERVE_SAMPLE_RATE`, default `0.1`) structure-preserving, scalar-redacted `bridge.capture.v1` NDJSON wire request/response pairs with mandatory cryptographic/secret scrubbing (`FuzzSanitizeCapture` verified).
  - **`tools/bridge-compass` (`scan --runtime-profile` & `replay` subcommand):**
    - `bridge-compass scan <path> --runtime-profile <observe.ndjson>` combines static AST call sites with runtime-discovered dynamic queries/expressions.
    - `bridge-compass replay --capture <capture.ndjson> --target <url> [--concurrency N] [--max-p99-regression-ms M] --report-out <md>` replays sanitized staging captures against candidate bridge builds and asserts status-code, wire-header, error-origin, and latency parity.
- **Verification Gate:** `go test -fuzz=FuzzSanitizeCapture` proves zero raw secret/token/literal leakage across randomized JSON/XML/CBOR/form inputs; `bridge-compass replay` passes end-to-end against Stage 1 bridges.

### 3.6 Lifecycle Drain, `X-Bridge-Error-Origin`, `doctor` CLI & Exit-Ramp Telemetry
- **Deliverables & Paths:**
  - **Container Startup & Graceful `SIGTERM` Drain (`terraform/modules/_shared` & `bridges/internal/bridgeboot`):**
    - `BRIDGE_SHUTDOWN_DRAIN_DELAY` (default `5s` for `sidecar_spec`, `3s` for `cloud_run_internal`) and `BRIDGE_SHUTDOWN_TIMEOUT` (default `25s`) in `bridgecore.ServerOptions.DrainDelay` flip `/healthz/ready` → `503` while keeping `127.0.0.1:<port>` alive until the main app finishes in-flight SQS/Service Bus acks and DB writes.
    - Exports `app_container_depends_on` for Cloud Run multi-container services and native sidecar (`initContainers` `restartPolicy: Always` + `terminationGracePeriodSeconds`) defaults in `terraform/modules/_shared`.
  - **Deterministic Fault Attribution (`bridges/pkg/bridgecore/errmap`):**
    - `Origin ErrorOrigin` (`bridge-auth`, `bridge-cpguard`, `bridge-unsupported`, `bridge-semantic-strict`, `bridge-validation`, `gcp-iam`, `gcp-quota`, `gcp-backend`, `bridge-internal`) on `errmap.DomainError`, emitting `X-Bridge-Error-Origin` on all HTTP `>= 400` responses (unless `BRIDGE_SUPPRESS_DIAGNOSTIC_HEADERS=true`), AMQP error `info` maps, structured Cloud Logging (`errorOrigin`), and `gcp_bridge_error_origins_total`.
  - **Pre-Cutover Verifier (`bridge-compass doctor`):**
    - `bridge-compass doctor --bridge <slug> --bridge-url <url> --config <stage2_sdk_config.json> [--format json|markdown] [--strict]` executes the 6-stage verification pipeline (sidecar health/metrics, ADC & WIF/JWKS reachability, KMS AEAD round-trip, `testIamPermissions` across `gcp_resource_ids`, resource profile/ordering settings, and `bridge.audit.v1` sink check).
  - **Exit-Ramp Graduation Telemetry (`bridges/pkg/bridgecore/telemetry` & `bridge-compass plan-evolution`):**
    - Exports `gcp_bridge_graduation_ops_total{bridge, source_op, complexity_class}` (`trivial_1to1`, `moderate_query_or_batch`, `stateful_or_complex`) and supports `--metrics-url` / `--metrics-snapshot` in `bridge-compass plan-evolution` to rank services by lowest Graduation Effort Score per QPS saved.
- **Verification Gate:** Hermetic `terraform test` verifies startup dependency and drain config in `terraform/modules/_shared`; all HTTP `>= 400` bridge responses assert `X-Bridge-Error-Origin`; `bridge-compass doctor` and metric-weighted `plan-evolution` pass Layer 1 & Layer 2 integration tests.

### 3.7 Differential Query, Expression & Filter Conformance Corpus
- **Deliverables & Paths:**
  - **Upstream `Apache-2.0`/`MIT` Corpus Importer (`conformance/queries/import_upstream_suites.py` & `THIRD_PARTY_NOTICES.md`):**
    - Imports and normalizes query/filter vectors from pinned commits of `partiql/partiql-tests` (`Apache-2.0`), `aws/event-ruler` (`Apache-2.0`), `architect/dynalite` (`MIT`), `getmoto/moto` (`Apache-2.0`), `vercel/cosmosdb-query` (`MIT`), and `Azure/azure-sdk-for-net` / `azure-cosmos-dotnet-v3` (`MIT`)—strictly excluding `AGPL-3.0`/`SSPL`/`BSL` repositories (such as `scylladb/scylla`).
  - **Torture Dataset & Combinatorial Synthetic Matrix (`conformance/queries/datasets/torture-seed.v1.json` & `generate_synthetic_matrix.py`):**
    - 50-record pathological fixture (`MISSING` vs `NULL` vs empty, 38-digit DynamoDB & `2^53+1` `elen.go` numeric boundaries, emoji/NFC-NFD Unicode, SQL/OData injection literals, reserved keywords, 16-level nested heterogeneous structures) and `>= 1,500` Function × Type and operator-precedence vectors across all 7 DSLs (`ddb-expr`, `ddb-partiql`, `cosmos-sql`, `cosmos-patch`, `table-odata`, `sns-eventbridge-pattern`, `servicebus-eventgrid-filter`).
  - **Differential Oracle Recorder & Committed Golden Vectors (`conformance/queries/record_query_oracle.py`, `docker-compose.oracles.yml`, `conformance/vectors/queries/*.golden.json`):**
    - Records ground-truth results and exact error/substatus codes against local `$0` upstream oracles (`amazon/dynamodb-local`, `azure-cosmos-emulator:vnext-preview`, `azurite`, `aws/event-ruler`) cross-checked via live OIDC cloud runs in `.github/workflows/weekly-golden-vectors.yml`.
  - **4-Way Backend Pushdown Equivalence & Filter Soundness Gate (`make test-queries`):**
    - Asserts `memory == firestore == spanner == bigtable == oracle` across all data-bridge query vectors in Layer 1/2 CI, and runs `go test -fuzz=FuzzFilterPushdownSoundness` proving zero false negatives in `<= 256B` GCP Pub/Sub filter compilation (`sqssns/filter.go` & `servicebus/sql_filter.go`).
  - **NoSQL Backend Query & Index Pushdown (`nosqlstore.QueryStore`, `ddb`, `cosmos` — [`08` §8.6](../architecture/08-platform-drift-and-production-resilience.md#86-mandatory-nosql-backend-query--index-pushdown-architecture-nosqlstore-ddb-cosmos)):**
    - Eliminates full-collection Go-side scans via `nosqlstore.QueryStore` (`FirestoreStore` `WherePath`/`OrderByPath`/`Limit` + missing-index fallback, `SpannerStore` parameterized `JSON_VALUE` SQL + `STARTS_WITH`, `BigtableStore` `RowRange`+`Limit`), pushes DynamoDB SK bounds (`BETWEEN`/`>=`/`begins_with`) & `Limit` into `KeyRange`, maintains atomic sparse GSI/LSI shadow index entries (`__idx__<table>__<index>`) inside `RunTx`, routes PartiQL `WHERE PK = ?` directly to key/index lookups, and enforces **`BRIDGE_MAX_RESIDUAL_SCAN_DOCS`** (default `10000`, `X-Bridge-Error-Origin: bridge-semantic-strict`) so unindexed scans fail loudly rather than OOMing containers.
- **Verification Gate:** `make test-queries` runs `>= 1,500` oracle-verified golden vectors green across `memory`, `firestore`, `spanner`, `bigtable`, and Stage 2 Tier-A SDKs in `.github/workflows/pr-layer1-layer2.yml` (`$0` cloud spend), passes 2,000-document spy read-count pushdown assertions & `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` guard tests, and has zero false negatives in `FuzzFilterPushdownSoundness`.

---

## 4. Adversarial Battle-Testing & Concurrency Chaos Gauntlets

Full mathematical invariants, fuzzing harnesses, upstream `Apache-2.0`/`MIT` test imports, and directory layouts are specified in **[`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md)**. Every gauntlet executes locally and in CI at **`$0.00` cloud spend**:

### 4.1 Cryptographic Canonicalization Vectors & Differential Signer Fuzzing
- **Deliverables & Paths:**
  - **`conformance/scripts/import_crypto_vectors.py` & `conformance/vectors/crypto/`:** Official AWS CRT SigV4 vectors (`awslabs/aws-c-auth`, `Apache-2.0`—covering S3 single-encoding vs DynamoDB/SQS RFC 3986 double-encoding, duplicate query sorting, folded/padded headers, presigned URLs) and `Azure/Azurite` (`MIT`) SAS/SharedKey vectors across `sv=2019-02-02`..`2024-11-04`+ (`ses` encryption scope, `UserDelegationKey` `HMACUDKDeriver` key rotation).
  - **`bridges/pkg/bridgecore/auth/crypto_golden_test.go` & `conformance/crypto-fuzz/fuzz_differential_test.go` (`make test-crypto-fuzz`):** `FuzzSigV4Differential`, `FuzzAWSChunkedSigV4Differential`, and `FuzzAzureSASAndSharedKeyDifferential` sign randomized pathological requests with official `aws-sdk-go-v2/aws/signer/v4` and `azure-sdk-for-go/sdk/storage/azblob`, asserting **100% valid acceptance** and **100% 1-bit tamper / AKID-token-swap / clock-skew rejection** (`X-Bridge-Error-Origin: bridge-auth`).
- **Verification Gate:** `make test-crypto-fuzz` passes 100% of golden vectors + corpus fuzzing in `.github/workflows/pr-layer1-layer2.yml` (`< 20s`).

### 4.2 "Mini-Jepsen" Linearizability & Lease-Expiry Nemesis Chaos
- **Deliverables & Paths:**
  - **`conformance/chaos/nosql_linearizability_test.go`:** 50 concurrent workers executing 1,000 contending DynamoDB `TransactWriteItems` / `ConditionExpression` and Cosmos `TransactionalBatch` / `If-Match` `_etag` bank-account transfers across `firestore` and `spanner` emulators while `nosqlstore/fault_wrapper.go` injects `10%` `codes.Aborted` and `5%` `codes.Unavailable`. Verifies `history/checker.go` invariants: exact conservation of mass ($\sum B_i == 20{,}000$), $\forall i\, B_i \ge 0$, strict version monotonicity, and 1:1 positional `CancellationReasons`.
  - **`conformance/chaos/messaging_nemesis_test.go`:** 8 producers × 16 consumers over compressed leases (`VisibilityTimeout = 1500ms`, `RenewInterval = 400ms`) on `aws-sqs-sns` and `azure-servicebus-queues` (HTTP + AMQP + `sb_sessions.go` + `lease/{manager,tombstone}.go`) while a Nemesis injects `ExpiresAt ± 5ms` boundary acks, mid-session TCP/AMQP socket kills, concurrent `ChangeMessageVisibility(0)` + `DeleteMessage` collisions, and `ModifyAckDeadline` RPC faults. Verifies zero lost messages, strict per-group/session FIFO monotonicity, exact-once DLQ routing, and `gcp_bridge_active_leases == 0` on drain.
- **Verification Gate:** `make test-chaos` passes under `go test -race` in `< 90s` in CI.

### 4.3 Object Storage Protocol Gauntlet & Ecosystem CLI Dogfooding
- **Deliverables & Paths:**
  - **`conformance/storage-gauntlet/s3_protocol_suite.py` (adapted from `ceph/s3-tests` [`MIT`] & `versity/versitygw` [`Apache-2.0`]):** Pathological UTF-8/URL-encoded keys, `ListObjectsV2` `Delimiter` + `StartAfter` + `EncodingType=url` byte-order pagination, out-of-order/overwritten `UploadPart` composite ETags, RFC 9110 conditional header precedence (`If-Match` → `If-Unmodified-Since` → `If-None-Match` → `If-Modified-Since`), and suffix/open/`416` byte ranges.
  - **`conformance/storage-gauntlet/azblob_compose_suite.py` (adapted from `Azure/Azurite` [`MIT`]):** Exercises `PutBlockList` across `1, 31, 32, 33, 64, 65, 150` blocks (crossing GCS's 32-object `Compose` boundary with mixed `<Committed>` + `<Uncommitted>` blocks), `AppendBlob` `appendpos`/`maxsize` preconditions, and full Blob Lease state transitions.
  - **`run_rclone_torture.sh` & `run_terraform_backend_dogfood.sh`:** Runs unmodified `rclone sync` / `rclone check --download` across `:8090` (S3) ↔ GCS ↔ `:8089` (Azure Blob), and runs real `terraform` (`backend "s3"` pointing at `:8090` + `:8081`) with two concurrent `terraform apply` processes to prove live DynamoDB `.tfstate` state-locking (`ConditionalCheckFailedException`) and MD5/ETag integrity.
- **Verification Gate:** `make test-storage-gauntlet` passes all 4 suites green against local emulators in PR CI and live GCS in the Weekly Layer 3 Train.

### 4.4 Binary Framing, Byte-Dribble & Aborted-Stream Leak Gauntlet
- **Deliverables & Paths:**
  - **`bridges/pkg/bridgecore/protocol/torture_fuzz_test.go`:** `FuzzCBORDualMode` (verifying `< 8 MiB` allocation cap against CBOR length-prefix bombs across `CBORModeSmithyRPCv2` & `CBORModeAWS11`), `FuzzEventStreamFraming` (prelude/message CRC32 tamper checks), and `FuzzAWSChunkedSplitReads` (`1..7`-byte split reads across chunk signatures, `\r\n`, and trailers).
  - **`bridges/internal/servicebus/amqp/torture_test.go` & `bridges/pkg/bridgecore/leak_torture_test.go`:** Multi-frame `TRANSFER` (`more=true` > 256 KiB), `FLOW` `link-credit=0` backpressure, mid-stream `/$cbs` JWT refresh, 1-byte fragmented WebSocket frames (`ws_conn.go`), Slowloris timeout checks, and 200 concurrent mid-upload hard TCP `RST` disconnects asserting **0 leaked goroutines (`goleak`)** and **`< 16 MiB` `HeapAlloc` delta**.
- **Verification Gate:** `make test-protocol-torture` passes in `.github/workflows/pr-layer1-layer2.yml` (`< 25s`).

### 4.5 Stateful Cross-Stage `BILINGUAL_NATIVE` Ping-Pong Fuzzer
- **Deliverables & Paths:**
  - **`conformance/bilingual-fuzz/{model_nosql_test.go,model_storage_test.go,model_messaging_test.go}` (`make test-bilingual-fuzz`):** Executes 100 deterministic PRNG seeds × 50 randomized steps interleaving `Stage 3` direct native GCP SDK writes/patches (including Stage-3-only native fields and zero bridge metadata) with `Stage 1` wire updates (`UpdateItem`, `PatchItem`, `PutObjectTagging`, `ReceiveMessage`) and `Stage 2` SDK calls across `firestore`, `spanner`, `fake-gcs-server`, and `pubsub` emulators.
  - Enforces 4 step-by-step invariants: zero clobbering of Stage-3-only native fields, 100% readability/updatability of native-born records, cross-stage stale `_etag` / `ConditionExpression` rejection (`412` / `ConditionalCheckFailedException`), and native GCS/PubSub metadata preservation.
- **Verification Gate:** `make test-bilingual-fuzz` passes 5,000+ stateful cross-stage transitions with zero invariant violations in Layer 2 CI.

### 4.6 Step Functions ASL & Serverless Event-Envelope Conformance Corpus
- **Deliverables & Paths:**
  - **`conformance/asl-and-events/events/`:** Imports canonical trigger payloads from `aws-powertools` (`MIT-0`) and `aws/aws-lambda-go` (`Apache-2.0`) verifying 100% deserialization parity across all 5 languages' official handler types (`aws-lambda-go/events`, `aws-lambda-java-events`, `@types/aws-lambda`, `Amazon.Lambda.*`, `Microsoft.Azure.Functions.Worker`) and partial `batchItemFailures` propagation in `serverless-runtime-shims`.
  - **`conformance/asl-and-events/asl/`:** Imports `.asl.json` state machines from `aws-samples/aws-stepfunctions-examples` (`MIT-0`/`Apache-2.0`) covering all `Choice` comparators, `Retry`/`Catch` backoff/merging, `Map`/`Parallel`, 5-stage I/O path processing (`InputPath` → `Parameters` → `ResultSelector` → `ResultPath` → `OutputPath`), and all 18 `States.*` intrinsics for `bridge-asl-transpiler` & `workflows-stepfunctions`.
- **Verification Gate:** `make test-asl-events` passes 100% of event-envelope and ASL state-transition conformance vectors in CI.

---

## 5. Release Readiness, Version Timeline & Post-Public Maintainer Checklist

Tagging **`v0.5.0`** (which triggers [`.github/workflows/release.yml`](../../.github/workflows/release.yml) for multi-arch Distroless OCI publishing, standalone CLI binary releases, SLSA L3 provenance, `cosign` signatures, and SPDX-JSON SBOMs) is gated on completing all certification pillars below and flipping repository settings to public.

### 5.1 Pre-Release Certification Summary (`v0.5.0`)

| Certification Area | Scope | Authoritative Spec / Harness | Status & Verification |
|---|---|---|---|
| **Opaque-Box E2E & Security Hardening** | Full multi-tier opaque-box E2E certification + white-box adversarial security, protocol, and concurrency hardening | [`conformance/e2e/run_e2e.py`](../../conformance/e2e/run_e2e.py) | **Certified:** All opaque-box E2E suites and adversarial security checks pass with zero open gaps. |
| **Platform Drift & Differential Query Pushdown** | Multi-cloud spec lock + live probes, weekly polyglot `@latest` canary, Category 0 policy, strict semantic guards + 5-lang ORM suite, passive observe/replay, drain/`X-Bridge-Error-Origin`/`doctor`, and `>= 1,500`-vector 4-way differential query conformance + `nosqlstore.QueryStore` pushdown | [`docs/architecture/08-platform-drift-and-production-resilience.md`](../architecture/08-platform-drift-and-production-resilience.md) (§3) | **Certified:** `make test-queries`, `make test-frameworks`, `make test-sdk-canary`, and upstream spec lock gates green. |
| **Adversarial Chaos, Storage & Crypto Gauntlets** | SigV4/Azurite crypto differential fuzzing, Mini-Jepsen linearizability & lease nemesis, S3/Azurite/`rclone`/`terraform` state-lock storage gauntlet, binary framing & zero-leak RST torture, Stage 1–3 `BILINGUAL_NATIVE` ping-pong fuzzer, and ASL/Lambda event corpus | [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) (§4) | **Certified:** `make test-crypto-fuzz`, `make test-chaos`, `make test-storage-gauntlet`, `make test-protocol-torture`, `make test-bilingual-fuzz`, and `make test-asl-events` pass at `$0` cloud spend. |
| **Live-GCP Layer 3 Application Cohort** | Ephemeral Terraform micro-stack (`100`-PU Spanner, Firestore, Pub/Sub, GCS, KMS, Cloud Run Distroless + `kind` sidecars), `Makefile` `cohort-*` targets, `.github/workflows/weekly-layer3-train.yml`, and pinned E2E cohort scenarios across all 15 bridges | [`docs/architecture/07-testing-strategy-and-cost-governance.md`](../architecture/07-testing-strategy-and-cost-governance.md) (§7) | **Certified:** Live-GCP Layer 3 cohort gates + Stage 3 readback, Cloud Audit Logs, and zero-orphan teardown verified. |
| **Go `1.24` Wasm Kernel & Stage 2 Consolidation** | `bridges/pkg/querycore/` → `sdks/wasm/bridge-kernel.wasm`, 8 production speedup mechanisms across 4 Wasm runtimes (`make bench-wasm`), consolidated `40`-package Stage 2 SDK layout (`5 core` + `35 Tier-A`) | [`docs/architecture/10-maintainer-automation-drift-and-triage-os.md`](../architecture/10-maintainer-automation-drift-and-triage-os.md) (§12) | **Certified:** `make bench-wasm` SLAs and `./scripts/build_wasm_kernel.sh --check` passing across all 4 runtimes. |
| **Maintainer CI OS, Quickstarts & Hero Demos** | Path-filtered `staging → main` CI + `base-branch-guard`, PR Decision Cards, upstream AST/grammar drift pinning, two-mode Tier-A parity, native loopback HTTPS Cosmos + `/_explorer/emulator.pem`, 60s 5-lang quickstarts, self-healing hints, sanitized repro bundler, and unmodified hero demos | [`docs/architecture/10-maintainer-automation-drift-and-triage-os.md`](../architecture/10-maintainer-automation-drift-and-triage-os.md) (§1–§11) | **Certified:** Fork-safe CI workflows, quickstarts, hero demos, and PR triage automation verified. |
| **GenAI Model Garden Routing & Wasm Portal** | 4-tier zero-forced-migration routing (Anthropic Claude 4.x/5.x `:rawPredict`, OpenAI GPT-6 `/publishers/openai/v1/responses`, Gemini 4 default tier, fail-closed `bridge-semantic-strict`) and interactive AWS/Azure → GCP API + live Wasm query portal (`docs/portal/`) | [`docs/architecture/11-genai-model-garden-routing-spec.md`](../architecture/11-genai-model-garden-routing-spec.md) | **Certified:** `TestPublishedModelCatalogDocSync` and `scripts/generate_portal.py --check` passing cleanly. |

### 5.2 Version & Release Timeline (`v0.5.0` → `v1.0.0`)

Consistent with [`CHANGELOG.md`](../../CHANGELOG.md) and [`ROADMAP.md`](../../ROADMAP.md):
- **`v0.5.0` – `v0.5.1` (Initial Public Releases — Tagged & Public):** The repository is `PUBLIC`. `v0.5.0` (tagged `2026-12-06`) shipped all 12 Tier-1 bridges, 3 Tier-2 bridges, `bridge-compass`, `bridge-asl-transpiler`, 40 Stage 2 SDK packages, 15 Terraform modules, and the interactive portal; `v0.5.1` (tagged `2026-12-08`) upgrades the runtime Go toolchain to `1.26` and lands security/CVE/CodeQL/Scorecard hardening.
- **`v0.6.0`–`v0.9.0` (Field Adoption & Ecosystem Stabilization):** Package-registry publishing milestones (PyPI, npm, Maven Central, NuGet, Go module tags), additional quickstarts, community-contributed `querycore` / data-plane operations, and real-world pilot feedback hardening.
- **`v1.0.0` GA (Long-Term SemVer Commitment):** Long-term Semantic Versioning 2.0 API stability guarantee following `v0.5.x`–`v0.9.x` field adoption.

### 5.3 Post-Public Maintainer Checklist

Immediately after flipping `mdhedley/cloud-migration-bridges` from `PRIVATE` to `PUBLIC`, complete all 6 repository settings documented in [`infra/ci-bootstrap/README.md`](../../infra/ci-bootstrap/README.md) and [`.github/ISSUE_TEMPLATE/config.yml`](../../.github/ISSUE_TEMPLATE/config.yml):

1. **Required Reviewer on GitHub Environment `gcp-live-train`:** Under **Settings -> Environments -> `gcp-live-train`**, configure `@mdhedley` as a Required Reviewer so `pull_request_target` canary runs (`live-gcp-canary`) require explicit maintainer approval before receiving GCP WIF credentials.
2. **Branch Rulesets on `main` and `staging`:** Enforce PR-only updates (`--base staging` for feature/fix PRs; `staging -> main` `--merge` promotion preserving `staging`) with required status checks including `layer3-live-certified` on `main`.
3. **Private Vulnerability Reporting:** Enable under **Settings -> Code security -> Private vulnerability reporting** (aligned with the Security Advisories contact link in `.github/ISSUE_TEMPLATE/config.yml`).
4. **Secret Scanning & Push Protection:** Enable both **Secret scanning** and **Push protection** under **Settings -> Code security**.
5. **Dependabot Alerts & Security Updates:** Enable **Dependabot alerts** and **Dependabot security updates** under **Settings -> Code security**.
6. **GitHub Discussions Enabled:** Enable **Discussions** under **Settings -> General -> Features** so the `Questions & General Discussion (Q&A)` contact link in [`.github/ISSUE_TEMPLATE/config.yml`](../../.github/ISSUE_TEMPLATE/config.yml) resolves cleanly.

---

## 6. Open-Source Launch & Ecosystem Strategy

| Dimension | Decision & Rationale |
|---|---|
| **License** | **Apache License 2.0** — Enterprise-safe, explicit patent grant, aligned with Kubernetes, OpenTelemetry, Terraform modules, and Google Cloud OSS standards. |
| **Distribution Channels** | **Containers:** GitHub Container Registry (`ghcr.io/mdhedley/cloud-migration-bridges/<bridge>`) + Google Artifact Registry mirror.<br>**Terraform:** Direct Git subpath tags + Terraform/OpenTofu Registry.<br>**Stage 2 SDKs:** PyPI, npm, Maven Central, NuGet Gallery, and Go Module Proxy. |
| **Governance & RFC Process** | Spec-first workflow: any new operation, backend profile, or Tier-2 bridge begins as a PR updating `docs/specs/` and `manifests/*.manifest.json` + golden conformance vectors before code lands. |
| **Trademark & Clean-Room Hygiene** | Uses only publicly documented wire specifications and Apache-2.0/MIT official client SDKs in `conformance/` tests. Clearly disclaimed as an independent open-source interoperability project ("AWS", "Amazon DynamoDB", "Microsoft Azure", "Google Cloud" referenced strictly for nominative compatibility identification). |

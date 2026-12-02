# Project Execution Plan & Open-Source Launch Roadmap

## 1. Strategic Delivery Approach

Building 15 wire-protocol bridges (12 Tier-1 + 3 Tier-2), **40** Stage 2 language SDK packages (`5` shared `core` packages embedding the Go `1.24` Sans-I/O Wasm kernel + `35` Tier-A stateful packages across `01`–`04`, `09`–`11`), composable Terraform modules, and the `bridge-compass` static analyzer requires **wave-based execution** anchored on shared foundations so engineering effort compounds across bridges.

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

### Wave 4: Core GA Bridges, Scale Benchmarks, Security Audit & Portal Assets (`M5`, Weeks 18–20)

> **Release-Gate Rule:** Wave 4 (`M5`, `F25`–`F28`) delivered the core binaries, containers, documentation, and Tier-2 bridges (**merged in PRs #28–#33 and #35**), while cutting the initial **`v0.5.0`** public release was gated on completing Milestones **`M6`–`M11`** and **`F48`** in §5 below *(all now complete across PRs `#34`–`#77`)*.

- **Performance & Chaos Certification:** Publish reproducible `k6`/`ghz` load-test reports in `docs/benchmarks/` verifying `<1.2ms` p99 sidecar translation overhead and graceful `429`/`SlowDown` backpressure under simulated GCP quota exhaustion.
- **Supply-Chain & Security Hardening:**
  - SLSA Level 3 provenance attestations, Sigstore `cosign` keyless container signing, SBOM (`spdx-json`) generation on every release.
  - Distroless non-root containers (`UID 65532`), read-only root filesystem (`readOnlyRootFilesystem: true`), zero capabilities (`drop: ["ALL"]`).
- **Developer Documentation & Launch Assets (`F27`):**
  - Interactive compatibility explorer (`docs/portal/`) generated 1:1 from all Tier-1 and Tier-2 `manifests/*.manifest.json` files.
  - Step-by-step migration playbooks (`docs/playbooks/`: AWS DynamoDB + SQS + Lambda → Cloud Run + Spanner + Pub/Sub; Azure .NET AKS + Cosmos DB + Service Bus + Blob → GKE Autopilot + Firestore + Pub/Sub + GCS; full Stage 1 → Stage 2 → Stage 3 `resources_only` evolution).
- **Tier-2 Bridge Implementation (`F28` — 3 Sequential Sub-Waves Delivering `v1.0.0` GA):**
  - **Sub-Wave `M5.4a` — Bridge `T2-01` (`genai-bedrock-aoai` `:8092`, [Spec](../specs/tier-2/01-genai-bedrock-aoai.md), [Manifest](../../manifests/genai-bedrock-aoai.manifest.json)):**
    - `bridges/cmd/genai-bedrock-aoai` + `bridges/internal/genai/`: Bedrock `/converse`, `/converse-stream` (RFC-compliant `application/vnd.amazon.eventstream` binary CRC32 framing), `/invoke`, `/invoke-with-response-stream`; Azure OpenAI `/chat/completions` (JSON + SSE `data: [DONE]`), `/responses`, and `/embeddings` (`outputDimensionality`); tool JSON Schema sanitizer + deterministic `toolUseId`; Google Cloud Model Armor `:sanitizeUserPrompt`/`:sanitizeModelResponse` integration (`stopReason: "guardrail_intervened"` on Bedrock; HTTP `400 content_filter` `ResponsibleAIPolicyViolation` on Azure OpenAI).
    - Composable `//terraform/modules/genai-bedrock-aoai` (`tests/module.tftest.hcl`) and shared `sdks/*/core` (`Stage2SDKConfig`/`Stage2Envelope`) helpers *(separate Tier-B Stage 2 wrapper packages originally scaffolded in `M5` were retired in `M10` `F47` in favor of Stage 1 → Stage 3 direct + `sdks/*/core`)*.
  - **Sub-Wave `M5.4b` — Bridge `T2-02` (`workflows-stepfunctions` `:8093` + `bridge-asl-transpiler`, [Spec](../specs/tier-2/02-workflows-stepfunctions.md), [Manifest](../../manifests/workflows-stepfunctions.manifest.json)):**
    - `bridges/cmd/bridge-asl-transpiler` + `bridges/internal/workflows/asl/`: Dual-mode CLI (`bridge-asl-transpiler <in.asl.json> [-o <out.yaml>]` and `transpile --input --output`) compiling ASL (`Task`, `.waitForTaskToken` → `events.create_callback_endpoint` + `events.await_callback`, `Choice` → `switch:`, `Parallel`, `Map`, `Wait` → `sys.sleep`, `Retry`/`Catch` → `try:`/`except:`, 5-stage I/O paths, 18 `States.*` intrinsics) to idiomatic Google Cloud Workflows YAML, rejecting malformed JSON or unsupported state types with non-zero exit codes and zero panics.
    - `bridges/cmd/workflows-stepfunctions` + `bridges/internal/workflows/`: Dual `X-Amz-Target` (`AWSStepFunctions.*` & `AmazonStatesService.*`), 90-day `(stateMachineArn, name)` idempotency (`400 ExecutionAlreadyExists` on mismatched input; `400 InvalidExecutionInput` on invalid JSON), `StartSyncExecution`, `DescribeExecution`, `GetExecutionHistory`, `SendTaskSuccess`/`Failure`/`Heartbeat`, `//terraform/modules/workflows-stepfunctions`, and shared `sdks/*/core` helpers *(Tier-B wrappers retired in `M10` `F47`)*.
  - **Sub-Wave `M5.4c` — Bridge `T2-03` (`identity-cognito-entra` `:8094`, [Spec](../specs/tier-2/03-identity-cognito-entra.md), [Manifest](../../manifests/identity-cognito-entra.manifest.json)):**
    - `bridges/cmd/identity-cognito-entra` + `bridges/internal/identity/`: `AWSCognitoIdentityProviderService.*` (`InitiateAuth`, `RespondToAuthChallenge`, `SignUp`, `ForgotPassword`, RS256-verified `GetUser`, `GlobalSignOut`, `AdminGetUser`, `AdminCreateUser`, group ops; `400 NotAuthorizedException` on invalid credentials or forged `AccessToken`), Cognito & Entra B2C OIDC discovery (`/.well-known/openid-configuration`, `/{poolId}/...`, `/{tenant}/{policy}/v2.0/...`), `/jwks.json`, `/oauth2/{token,userInfo}` (`401` on forged Bearer JWT), and `/_blocking/beforeSignIn` enforcing Identity Platform's `<= 1,000`-byte `customClaims` ceiling (`claims_overflow = true`), plus `//terraform/modules/identity-cognito-entra` and shared `sdks/*/core` helpers *(Tier-B wrappers retired in `M10` `F47`)*.

**Wave 4 (`M5`) Exit Criteria:** Passes all 40 Wave 4 opaque-box E2E tests (`E2E-T1-F25..F28` & `E2E-T2-F25..F28`) plus full-stack scenarios `E2E-T4-11` (GenAI RAG + Model Armor), `E2E-T4-12` (Workflow Saga + `SendTaskSuccess`), `E2E-T4-13` (Multi-Tenant SaaS Identity + `claims_overflow`), and `E2E-T4-14` (3-Stage Evolution & SLSA Supply Chain).

---

## 3. Cross-Wave Track: Platform Drift & Real-World Resilience Hardening (`F31`–`F37`)

Full architectural contracts, wire schemas, error-origin taxonomies, semantic guard matrices, and differential query oracle specifications are defined in **[`docs/architecture/08-platform-drift-and-production-resilience.md`](../architecture/08-platform-drift-and-production-resilience.md)**. Below are the concrete implementation workstreams, repository paths, runtime interfaces, and exit criteria integrated across **Waves 2–4** and gating **`v1.0.0` (GA)**.

### Workstream 3.1 (`F31`) — Multi-Cloud Spec Lock & Expanded Live Golden Wire Probes (Target: Wave 2–3)
- **Deliverables & Paths:**
  - **`conformance/scripts/check_upstream_api_drift.py` & `conformance/vectors/upstream-spec-lock.json`:**
    - Extend AWS `botocore` Smithy tracking to include Tier-2 services (`bedrock-runtime`, `states`, `cognito-idp`) plus `httpChecksum` traits (`requestChecksumRequired`).
    - Add `$0`-cost `Azure/azure-rest-api-specs` (OpenAPI/TypeSpec) specification locking across `cosmos-db`, `servicebus` (`2021-05` + `$management`), `eventgrid`, `eventhubs`, `storage`, `keyvault` (`7.4`–`7.6`+), and `azconfig` (`2023-11-01`+).
    - Enforce 100% manifest coverage: exit `2` if any upstream data-plane operation in `upstream-spec-lock.json` lacks an explicit classification (`supported`, `discovery_only`, `ddl_guarded`, or `unsupported`) in `manifests/*.manifest.json`.
  - **`conformance/scripts/record_golden_vectors.py`:**
    - Expand live ephemeral probes (`try ... finally:` cleanup within `$10/mo` cloud budgets) beyond Azure Storage to include **Azure Cosmos DB Serverless** (SQL query headers, `_etag` preconditions, `x-ms-substatus`), **Azure Service Bus** (AMQP `5671`, WS-AMQP `443`, REST `PeekLock`), **Azure Key Vault & App Configuration**, and **AWS Kinesis** (JSON 1.1 + CBOR framing).
- **Exit Criteria:** `python3 conformance/scripts/check_upstream_api_drift.py --cloud both --manifests-dir manifests` exits `0` in `.github/workflows/weekly-golden-vectors.yml`, and `conformance/vectors/golden/{aws,azure}-live-wire.golden.json` covers all active Tier-1 service families.

### Workstream 3.2 (`F32`) — Weekly Unpinned Polyglot "Latest-SDK" Wire Canary (Target: Wave 2–3)
- **Deliverables & Paths:**
  - **`conformance/canary/polyglot/{run_canary.py,python,typescript,java,dotnet,go}/`:**
    - Build a `$0`-cloud-cost polyglot test suite installing *unpinned* `@latest` stable upstream packages (`aws-sdk-go-v2`, `software.amazon.awssdk:*`, `@aws-sdk/client-*`, `AWSSDK.*`, `boto3`, `Azure.*`, `com.azure:*`, `@azure/*`, `azure-sdk-for-go`, `azure-*`) against local Stage 1 Go bridges + `mockgcp` + local GCP emulators.
    - Route all traffic through an in-process wire-tap recorder in `run_canary.py` that inspects and diffs outbound SDK framing (`Content-Type`, `smithy-protocol: rpc-v2-cbor`, `x-amz-checksum-*`, `aws-chunked` trailers, `x-amzn-query-mode`, `x-ms-version`).
  - **`.github/workflows/weekly-polyglot-sdk-canary.yml` & Root `Makefile` (`make test-sdk-canary`):**
    - Scheduled Saturday `02:30 UTC` workflow; automatically opens/updates a deduplicated GitHub Issue labeled `sdk-wire-drift` with sanitized raw HTTP/AMQP wire dumps whenever an upstream SDK release changes default wire behavior.
- **Exit Criteria:** `make test-sdk-canary` passes green across all 5 language runners against Wave 1–2 Stage 1 bridges with zero external cloud credentials.

### Workstream 3.3 (`F33`) — Data-Plane 80/20 Freeze, Manifest-Driven Stage 2 Codegen & Category 0 Policy (Target: Wave 3)
- **Deliverables & Paths:**
  - **Tiered Stage 2 SDK Architecture & `Stage 1 → Stage 3` Default Policy (`tools/sdkgen/` + `sdks/`):**
    - **`Stage 1 → Stage 3` Default Migration Path (Stage 2 Optional):** For stateless, event-driven, or low-call-density workloads, **`Stage 1` (zero-code sidecar) → `Stage 3` (direct native GCP SDK cutover via `resources_only` Terraform)** is the default recommended migration path. **Stage 2 is positioned as an optional accelerator** focused on `sdks/*/core` (`BILINGUAL_NATIVE` key/schema codecs + `AuditActor` propagation) and **Tier-A Rich Idiomatic Stage 2 SDKs** for high-call-density stateful bridges (`01-aws-dynamodb`, `02-azure-cosmos-nosql`, `03-aws-sqs-sns`, `04-azure-servicebus-queues`, `09-azure-blob-storage`, `10-aws-s3-advanced`, `11-secrets-config-kms`, plus serverless event shims). Workers implementing `M7`–`M8` conformance tracks MUST concentrate deep query, transaction, and protocol engines in **Stage 1 Go bridges** rather than duplicating complex parsers across 5 Stage 2 languages.
    - **Tier-B Manifest-Generated Stage 2 Envelopes** (`05-aws-eventbridge`, `06-azure-eventgrid`, `07-aws-kinesis`, `08-azure-eventhubs`, `12-serverless-runtime-shims`, and Tier-2 bridges): initially generated by `tools/sdkgen/cmd/sdkgen` during `M7`, and subsequently **superseded and retired in `M10` (`F47`)** by consolidating the single generic `Stage2SDKConfig` + `Stage2Envelope` helper into `sdks/*/core` (removing `tools/sdkgen/` and cutting published packages `80 → 40` while keeping Stage 1 Go Gateways for all 15 bridges).
  - **`manifests/schema.json` & `GOVERNANCE.md`:**
    - Add optional `lifecycleStatus` (`"active" | "maintenance_category0_available" | "deprecated"`) and `category0Target` metadata to `manifests/schema.json` so `bridge-compass scan` automatically steers new workloads to Category 0 native GCP endpoints once available, backed by a 12-month security/bug-fix support window.
- **Exit Criteria:** Enforced in CI via `scripts/check_tier_a_parity.py` (`tier-a-parity.yml`), `./scripts/build_wasm_kernel.sh --check`, and `scripts/generate_portal.py --check` (`40` packages: `5 core` + `35 Tier-A`, zero Tier-B wrapper directories).

### Workstream 3.4 (`F34`) — Fail-Loudly Strict Semantic Guards & ORM/Framework Conformance Gate (Target: Wave 3–4)
- **Deliverables & Paths:**
  - **`bridges/pkg/bridgecore/semantics/`:**
    - Implement shared semantic guard evaluation enforcing `BRIDGE_SEMANTIC_MODE=strict` (default) and granular opt-in `BRIDGE_ALLOW_RELAXED_SEMANTICS=<guard_id_csv>` across all bridges (`ddb.gsi_consistent_read`, `ddb.transact_limit_exceeded`, `cosmos.unsupported_sql_builtin`, `cosmos.consistency_level_mismatch`, `sqs.visibility_exceeds_max_heartbeat`, `s3.non_uniform_acl_grant`, `azblob.pageblob_unaligned_or_unsupported`).
    - Reject unpermitted approximations immediately with wire-accurate `400`/`501` status codes and `X-Bridge-Error-Origin: bridge-semantic-strict`; record `gcp_bridge_semantic_rejections_total{bridge, source_op, semantic_guard, mode}` (`strict_rejected` vs `relaxed_allowed`).
  - **`conformance/frameworks/{java,python,typescript,dotnet,go}/` & `make test-frameworks`:**
    - Local emulator + `mockgcp` integration suite exercising real unmodified ORMs and frameworks: `Spring Cloud AWS 3.x`, `DynamoDbEnhancedClient`, `Spring Cloud Azure 5.x`, `PynamoDB`, `boto3.resource`, `Celery` (`kombu` SQS), `ElectroDB`, `@aws-sdk/lib-dynamodb`, `@aws-sdk/lib-storage`, `EF Core Cosmos`, `DynamoDBContext`, `MassTransit` (SQS/SNS + Service Bus), `NServiceBus`, and `gocloud.dev`.
- **Exit Criteria:** 100% of canonical semantic guards verified in unit/E2E tests (`strict` rejection + `relaxed` metric emission where permitted); `make test-frameworks` passes in CI as a mandatory release gate for `v0.9.0` (RC) and `v1.0.0` (GA).

### Workstream 3.5 (`F35`) — Passive Runtime Observe, Sanitized Traffic Replay & Dynamic `bridge-compass` (Target: Wave 4)
- **Deliverables & Paths:**
  - **`bridges/pkg/bridgecore/observe/`:**
    - Implement zero-overhead-when-off (`BRIDGE_OBSERVE_MODE=off` default) observation middleware supporting:
      - `BRIDGE_OBSERVE_MODE=passive`: flushes zero-PII `bridge.observe.summary.v1` JSON records (`sourceOp`, value-stripped DynamoDB/Cosmos AST skeletons, header key sets, payload size buckets, triggered semantic guards) to `BRIDGE_OBSERVE_OUT`.
      - `BRIDGE_OBSERVE_MODE=record_sanitized`: samples (`BRIDGE_OBSERVE_SAMPLE_RATE`, default `0.1`) structure-preserving, scalar-redacted `bridge.capture.v1` NDJSON wire request/response pairs with mandatory cryptographic/secret scrubbing (`FuzzSanitizeCapture` verified).
  - **`tools/bridge-compass` (`scan --runtime-profile` & `replay` subcommand):**
    - Extend `bridge-compass scan <path> --runtime-profile <observe.ndjson>` to combine static AST call sites with runtime-discovered dynamic queries/expressions.
    - Add `bridge-compass replay --capture <capture.ndjson> --target <url> [--concurrency N] [--max-p99-regression-ms M] --report-out <md>` to replay sanitized staging captures against candidate bridge builds and assert status-code, wire-header, error-origin, and latency parity.
- **Exit Criteria:** `go test -fuzz=FuzzSanitizeCapture` proves zero raw secret/token/literal leakage across randomized JSON/XML/CBOR/form inputs; `bridge-compass replay` passes end-to-end against Stage 1 bridges.

### Workstream 3.6 (`F36`) — Day-2 Lifecycle Drain, `X-Bridge-Error-Origin`, `doctor` CLI & Exit-Ramp Telemetry (Target: Wave 4 / GA)
- **Deliverables & Paths:**
  - **Container Startup & Graceful `SIGTERM` Drain (`terraform/modules/_shared` & `bridges/internal/bridgeboot`):**
    - Wire `BRIDGE_SHUTDOWN_DRAIN_DELAY` (default `5s` for `sidecar_spec`, `3s` for `cloud_run_internal`) and `BRIDGE_SHUTDOWN_TIMEOUT` (default `25s`) into `bridgecore.ServerOptions.DrainDelay` so sidecars flip `/healthz/ready` → `503` while keeping `127.0.0.1:<port>` alive until the main app finishes in-flight SQS/Service Bus acks and DB writes.
    - Export `app_container_depends_on` for Cloud Run multi-container services and native sidecar (`initContainers` `restartPolicy: Always` + `terminationGracePeriodSeconds`) defaults in `terraform/modules/_shared`.
  - **Deterministic Fault Attribution (`bridges/pkg/bridgecore/errmap`):**
    - Add `Origin ErrorOrigin` (`bridge-auth`, `bridge-cpguard`, `bridge-unsupported`, `bridge-semantic-strict`, `bridge-validation`, `gcp-iam`, `gcp-quota`, `gcp-backend`, `bridge-internal`) to `errmap.DomainError`, emitting `X-Bridge-Error-Origin` on all HTTP `>= 400` responses (unless `BRIDGE_SUPPRESS_DIAGNOSTIC_HEADERS=true`), AMQP error `info` maps, structured Cloud Logging (`errorOrigin`), and `gcp_bridge_error_origins_total`.
  - **Pre-Cutover Verifier (`bridge-compass doctor`):**
    - Implement `bridge-compass doctor --bridge <slug> --bridge-url <url> --config <stage2_sdk_config.json> [--format json|markdown] [--strict]` executing the 6-stage verification pipeline (sidecar health/metrics, ADC & WIF/JWKS reachability, KMS AEAD round-trip, `testIamPermissions` across `gcp_resource_ids`, resource profile/ordering settings, and `bridge.audit.v1` sink check).
  - **Exit-Ramp Graduation Telemetry (`bridges/pkg/bridgecore/telemetry` & `bridge-compass plan-evolution`):**
    - Export `gcp_bridge_graduation_ops_total{bridge, source_op, complexity_class}` (`trivial_1to1`, `moderate_query_or_batch`, `stateful_or_complex`) and add `--metrics-url` / `--metrics-snapshot` to `bridge-compass plan-evolution` to rank services by lowest Graduation Effort Score per QPS saved.
- **Exit Criteria:** Hermetic `terraform test` verifies startup dependency and drain config in `terraform/modules/_shared`; all HTTP `>= 400` bridge responses assert `X-Bridge-Error-Origin`; `bridge-compass doctor` and metric-weighted `plan-evolution` pass Layer 1 & Layer 2 integration tests.

### Workstream 3.7 (`F37`) — Differential Query, Expression & Filter Conformance Corpus (Target: Wave 2–3)
- **Deliverables & Paths:**
  - **Upstream `Apache-2.0`/`MIT` Corpus Importer (`conformance/queries/import_upstream_suites.py` & `THIRD_PARTY_NOTICES.md`):**
    - Import and normalize query/filter vectors from pinned commits of `partiql/partiql-tests` (`Apache-2.0`), `aws/event-ruler` (`Apache-2.0`), `architect/dynalite` (`MIT`), `getmoto/moto` (`Apache-2.0`), `vercel/cosmosdb-query` (`MIT`), and `Azure/azure-sdk-for-net` / `azure-cosmos-dotnet-v3` (`MIT`)—strictly excluding `AGPL-3.0`/`SSPL`/`BSL` repositories (such as `scylladb/scylla`).
  - **Torture Dataset & Combinatorial Synthetic Matrix (`conformance/queries/datasets/torture-seed.v1.json` & `generate_synthetic_matrix.py`):**
    - Build the 50-record pathological fixture (`MISSING` vs `NULL` vs empty, 38-digit DynamoDB & `2^53+1` `elen.go` numeric boundaries, emoji/NFC-NFD Unicode, SQL/OData injection literals, reserved keywords, 16-level nested heterogeneous structures) and generate `>= 1,500` Function × Type and operator-precedence vectors across all 7 DSLs (`ddb-expr`, `ddb-partiql`, `cosmos-sql`, `cosmos-patch`, `table-odata`, `sns-eventbridge-pattern`, `servicebus-eventgrid-filter`).
  - **Differential Oracle Recorder & Committed Golden Vectors (`conformance/queries/record_query_oracle.py`, `docker-compose.oracles.yml`, `conformance/vectors/queries/*.golden.json`):**
    - Record ground-truth results and exact error/substatus codes against local `$0` upstream oracles (`amazon/dynamodb-local`, `azure-cosmos-emulator:vnext-preview`, `azurite`, `aws/event-ruler`) cross-checked via live OIDC cloud runs in `.github/workflows/weekly-golden-vectors.yml`.
  - **4-Way Backend Pushdown Equivalence & Filter Soundness Gate (`make test-queries`):**
    - Assert `memory == firestore == spanner == bigtable == oracle` across all data-bridge query vectors in Layer 1/2 CI, and run `go test -fuzz=FuzzFilterPushdownSoundness` proving zero false negatives in `<= 256B` GCP Pub/Sub filter compilation (`sqssns/filter.go` & `servicebus/sql_filter.go`).
  - **NoSQL Backend Query & Index Pushdown (`nosqlstore.QueryStore`, `ddb`, `cosmos` — [`08` §8.6](../architecture/08-platform-drift-and-production-resilience.md#86-mandatory-nosql-backend-query--index-pushdown-architecture-nosqlstore-ddb-cosmos)):**
    - Eliminate full-collection Go-side scans: add `nosqlstore.QueryStore` (`FirestoreStore` `WherePath`/`OrderByPath`/`Limit` + missing-index fallback, `SpannerStore` parameterized `JSON_VALUE` SQL + `STARTS_WITH`, `BigtableStore` `RowRange`+`Limit`), push DynamoDB SK bounds (`BETWEEN`/`>=`/`begins_with`) & `Limit` into `KeyRange`, maintain atomic sparse GSI/LSI shadow index entries (`__idx__<table>__<index>`) inside `RunTx`, route PartiQL `WHERE PK = ?` directly to key/index lookups, and enforce **`BRIDGE_MAX_RESIDUAL_SCAN_DOCS`** (default `10000`, `X-Bridge-Error-Origin: bridge-semantic-strict`) so unindexed scans fail loudly rather than OOMing containers.
- **Exit Criteria:** `make test-queries` runs `>= 1,500` oracle-verified golden vectors green across `memory`, `firestore`, `spanner`, `bigtable`, and Stage 2 Tier-A SDKs in `.github/workflows/pr-layer1-layer2.yml` (`$0` cloud spend), passes 2,000-document spy read-count pushdown assertions & `BRIDGE_MAX_RESIDUAL_SCAN_DOCS` guard tests, and has zero false negatives in `FuzzFilterPushdownSoundness`.

---

## 4. Cross-Wave Track: Adversarial Battle-Testing & Concurrency Chaos Gauntlets (`F38`–`F43`)

Full mathematical invariants, fuzzing harnesses, upstream `Apache-2.0`/`MIT` test imports, and directory layouts are specified in **[`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md)**. Every gauntlet executes locally and in CI at **`$0.00` cloud spend**:

### Workstream 4.1 (`F38`) — Cryptographic Canonicalization Vectors & Differential Signer Fuzzing (Target: Wave 2–3)
- **Deliverables & Paths:**
  - **`conformance/scripts/import_crypto_vectors.py` & `conformance/vectors/crypto/`:** Import official AWS CRT SigV4 vectors (`awslabs/aws-c-auth`, `Apache-2.0`—covering S3 single-encoding vs DynamoDB/SQS RFC 3986 double-encoding, duplicate query sorting, folded/padded headers, presigned URLs) and `Azure/Azurite` (`MIT`) SAS/SharedKey vectors across `sv=2019-02-02`..`2024-11-04`+ (`ses` encryption scope, `UserDelegationKey` `HMACUDKDeriver` key rotation).
  - **`bridges/pkg/bridgecore/auth/{crypto_golden_test.go,fuzz_differential_test.go}` (`make test-crypto-fuzz`):** Implement `FuzzSigV4Differential`, `FuzzAWSChunkedSigV4Differential`, and `FuzzAzureSASAndSharedKeyDifferential` signing randomized pathological requests with official `aws-sdk-go-v2/aws/signer/v4` and `azure-sdk-for-go/sdk/storage/azblob`, asserting **100% valid acceptance** and **100% 1-bit tamper / AKID-token-swap / clock-skew rejection** (`X-Bridge-Error-Origin: bridge-auth`).
- **Exit Criteria:** `make test-crypto-fuzz` passes 100% of golden vectors + corpus fuzzing in `.github/workflows/pr-layer1-layer2.yml` (`< 20s`).

### Workstream 4.2 (`F39`) — "Mini-Jepsen" Linearizability & Lease-Expiry Nemesis Chaos (Target: Wave 3)
- **Deliverables & Paths:**
  - **`conformance/chaos/nosql_linearizability_test.go`:** 50 concurrent workers executing 1,000 contending DynamoDB `TransactWriteItems` / `ConditionExpression` and Cosmos `TransactionalBatch` / `If-Match` `_etag` bank-account transfers across `firestore` and `spanner` emulators while `nosqlstore/fault_wrapper.go` injects `10%` `codes.Aborted` and `5%` `codes.Unavailable`. Verifies `history/checker.go` invariants: exact conservation of mass ($\sum B_i == 20{,}000$), $\forall i\, B_i \ge 0$, strict version monotonicity, and 1:1 positional `CancellationReasons`.
  - **`conformance/chaos/messaging_nemesis_test.go`:** 8 producers × 16 consumers over compressed leases (`VisibilityTimeout = 1500ms`, `RenewInterval = 400ms`) on `aws-sqs-sns` and `azure-servicebus-queues` (HTTP + AMQP + `sb_sessions.go` + `lease/{manager,tombstone}.go`) while a Nemesis injects `ExpiresAt ± 5ms` boundary acks, mid-session TCP/AMQP socket kills, concurrent `ChangeMessageVisibility(0)` + `DeleteMessage` collisions, and `ModifyAckDeadline` RPC faults. Verifies zero lost messages, strict per-group/session FIFO monotonicity, exact-once DLQ routing, and `gcp_bridge_active_leases == 0` on drain.
- **Exit Criteria:** `make test-chaos` passes under `go test -race` in `< 90s` gating `v0.9.0` (RC) and `v1.0.0` (GA).

### Workstream 4.3 (`F40`) — Object Storage Protocol Gauntlet & Ecosystem CLI Dogfooding (Target: Wave 2–3)
- **Deliverables & Paths:**
  - **`conformance/storage-gauntlet/s3_protocol_suite.py` (adapted from `ceph/s3-tests` [`MIT`] & `versity/versitygw` [`Apache-2.0`]):** Pathological UTF-8/URL-encoded keys, `ListObjectsV2` `Delimiter` + `StartAfter` + `EncodingType=url` byte-order pagination, out-of-order/overwritten `UploadPart` composite ETags, RFC 9110 conditional header precedence (`If-Match` → `If-Unmodified-Since` → `If-None-Match` → `If-Modified-Since`), and suffix/open/`416` byte ranges.
  - **`conformance/storage-gauntlet/azblob_compose_suite.py` (adapted from `Azure/Azurite` [`MIT`]):** Exercises `PutBlockList` across `1, 31, 32, 33, 64, 65, 150` blocks (crossing GCS's 32-object `Compose` boundary with mixed `<Committed>` + `<Uncommitted>` blocks), `AppendBlob` `appendpos`/`maxsize` preconditions, and full Blob Lease state transitions.
  - **`run_rclone_torture.sh` & `run_terraform_backend_dogfood.sh`:** Runs unmodified `rclone sync` / `rclone check --download` across `:8090` (S3) ↔ GCS ↔ `:8089` (Azure Blob), and runs real `terraform` (`backend "s3"` pointing at `:8090` + `:8081`) with two concurrent `terraform apply` processes to prove live DynamoDB `.tfstate` state-locking (`ConditionalCheckFailedException`) and MD5/ETag integrity.
- **Exit Criteria:** `make test-storage-gauntlet` passes all 4 suites green against local emulators in PR CI and live GCS in the Weekly Layer 3 Train.

### Workstream 4.4 (`F41`) — Binary Framing, Byte-Dribble & Aborted-Stream Leak Gauntlet (Target: Wave 3–4)
- **Deliverables & Paths:**
  - **`bridges/pkg/bridgecore/protocol/torture_fuzz_test.go`:** `FuzzCBORDualMode` (verifying `< 8 MiB` allocation cap against CBOR length-prefix bombs across `CBORModeSmithyRPCv2` & `CBORModeAWS11`), `FuzzEventStreamFraming` (prelude/message CRC32 tamper checks), and `FuzzAWSChunkedSplitReads` (`1..7`-byte split reads across chunk signatures, `\r\n`, and trailers).
  - **`bridges/internal/servicebus/amqp/torture_test.go` & `bridges/pkg/bridgecore/leak_torture_test.go`:** Multi-frame `TRANSFER` (`more=true` > 256 KiB), `FLOW` `link-credit=0` backpressure, mid-stream `/$cbs` JWT refresh, 1-byte fragmented WebSocket frames (`ws_conn.go`), Slowloris timeout checks, and 200 concurrent mid-upload hard TCP `RST` disconnects asserting **0 leaked goroutines (`goleak`)** and **`< 16 MiB` `HeapAlloc` delta**.
- **Exit Criteria:** `make test-protocol-torture` passes in `.github/workflows/pr-layer1-layer2.yml` (`< 25s`).

### Workstream 4.5 (`F42`) — Stateful Cross-Stage `BILINGUAL_NATIVE` Ping-Pong Fuzzer (Target: Wave 3–4)
- **Deliverables & Paths:**
  - **`conformance/bilingual-fuzz/{model_nosql_test.go,model_storage_test.go,model_messaging_test.go}` (`make test-bilingual-fuzz`):** Executes 100 deterministic PRNG seeds × 50 randomized steps interleaving `Stage 3` direct native GCP SDK writes/patches (including Stage-3-only native fields and zero bridge metadata) with `Stage 1` wire updates (`UpdateItem`, `PatchItem`, `PutObjectTagging`, `ReceiveMessage`) and `Stage 2` SDK calls across `firestore`, `spanner`, `fake-gcs-server`, and `pubsub` emulators.
  - Enforces 4 step-by-step invariants: zero clobbering of Stage-3-only native fields, 100% readability/updatability of native-born records, cross-stage stale `_etag` / `ConditionExpression` rejection (`412` / `ConditionalCheckFailedException`), and native GCS/PubSub metadata preservation.
- **Exit Criteria:** `make test-bilingual-fuzz` passes 5,000+ stateful cross-stage transitions with zero invariant violations in Layer 2 CI.

### Workstream 4.6 (`F43`) — Step Functions ASL & Serverless Event-Envelope Conformance Corpus (Target: Wave 3–4)
- **Deliverables & Paths:**
  - **`conformance/asl-and-events/events/`:** Imports canonical trigger payloads from `aws-powertools` (`MIT-0`) and `aws/aws-lambda-go` (`Apache-2.0`) verifying 100% deserialization parity across all 5 languages' official handler types (`aws-lambda-go/events`, `aws-lambda-java-events`, `@types/aws-lambda`, `Amazon.Lambda.*`, `Microsoft.Azure.Functions.Worker`) and partial `batchItemFailures` propagation in `12-serverless-runtime-shims`.
  - **`conformance/asl-and-events/asl/`:** Imports `.asl.json` state machines from `aws-samples/aws-stepfunctions-examples` (`MIT-0`/`Apache-2.0`) covering all `Choice` comparators, `Retry`/`Catch` backoff/merging, `Map`/`Parallel`, 5-stage I/O path processing (`InputPath` → `Parameters` → `ResultSelector` → `ResultPath` → `OutputPath`), and all 18 `States.*` intrinsics for `bridge-asl-transpiler` & `workflows-stepfunctions`.
- **Exit Criteria:** `make test-asl-events` passes 100% of event-envelope and ASL state-transition conformance vectors gating Wave 3 (`v0.9.0`) and Wave 4 (`v1.0.0`).

---

## 5. Mandatory Pre-`v0.5.0` Certification Milestones (`M6`–`M11`) & `F48`

Tagging the initial **`v0.5.0`** public release (which triggers [`.github/workflows/release.yml`](../../.github/workflows/release.yml) for multi-arch Distroless OCI publishing, SLSA L3 provenance, `cosign` signatures, and SPDX-JSON SBOMs) is gated on completing every conformance, hardening, battle-testing, live-GCP, Wasm kernel, Day-0 launch, and GenAI routing milestone below on `main`:

| Milestone | Scope | Authoritative Spec / Harness | Current Status & Exit Gate |
|---|---|---|---|
| **`M6` (`F30`)** | **Opaque-Box 328/328 E2E + Tier 5 Adversarial Hardening** | [`conformance/e2e/run_e2e.py`](../../conformance/e2e/run_e2e.py) | **DONE (`PRs #34, #40`):** `328/328` Tiers 1–4 pass + Tier 5 white-box adversarial security, protocol, and concurrency hardening closed with zero open gaps. |
| **`M7` (`F31`–`F37`)** | **Platform Drift, Production Resilience & Differential Query Conformance** | [`docs/architecture/08-platform-drift-and-production-resilience.md`](../architecture/08-platform-drift-and-production-resilience.md) (§3 Workstreams `3.1`–`3.7`) | **DONE (`PRs #41, #42, #44, #45`):** Multi-cloud spec lock + live probes (`F31`), weekly polyglot `@latest` canary (`F32`), Category 0 policy (`F33`), strict semantic guards + 5-lang ORM suite (`F34`), passive observe/replay (`F35`), drain/`X-Bridge-Error-Origin`/`doctor` (`F36`), and `>= 1,500`-vector 4-way differential query conformance + `nosqlstore.QueryStore` pushdown (`F37`). |
| **`M8` (`F38`–`F43`)** | **Adversarial Battle-Testing & Concurrency Chaos Gauntlets** | [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) (§4 Workstreams `4.1`–`4.6`) | **DONE (`PRs #46, #49`):** SigV4/Azurite crypto differential fuzzing (`F38`), Mini-Jepsen linearizability & lease nemesis (`F39`), S3/Azurite/`rclone`/`terraform` state-lock storage gauntlet (`F40`), binary framing & zero-leak RST torture (`F41`), Stage 1–3 `BILINGUAL_NATIVE` ping-pong fuzzer (`F42`), and ASL/Lambda event corpus (`F43`). |
| **`M9` (`F44`)** | **Live-GCP Layer 3 Full E2E Application Cohort Certification** | [`docs/architecture/07-testing-strategy-and-cost-governance.md`](../architecture/07-testing-strategy-and-cost-governance.md) (§7) | **DONE (`PRs #50`–`#63`):** Real `Makefile` `cohort-*` targets, `conformance/cohort/{terraform,runner}/`, fixed `weekly-layer3-train.yml`, pinned `C-01`..`C-14` (`15/15` bridges), and verified live-GCP Gate A/B/C + clean teardown in `gcp-migration-bridges-ci`. |
| **`M10` (`F47`)** | **Go `1.24` 4-Bridge Wasm Kernel, 8 Speedups & Tier-B Retirement (`80 → 40`)** | [`docs/architecture/10-maintainer-automation-drift-and-triage-os.md`](../architecture/10-maintainer-automation-drift-and-triage-os.md) (§12) | **DONE (`PRs #64`–`#67`):** `bridges/pkg/querycore/` → `sdks/wasm/bridge-kernel.wasm`, all 8 speedups (`make bench-wasm` SLAs passing across all 4 runtimes), Tier-B retirement (`80 → 40` packages, `tools/sdkgen/` deleted), compliance rename to `cloud-migration-bridges`, and git history email scrub. |
| **`M11` (`F45`–`F46`)** | **Maintainer Automation CI OS & Pre-Launch Day-0 Blockers** | [`docs/architecture/10-maintainer-automation-drift-and-triage-os.md`](../architecture/10-maintainer-automation-drift-and-triage-os.md) (§1–§11) | **DONE (`PRs #68`–`#73`):** Path-filtered `staging → main` `ci-gate` + `base-branch-guard`, PR Decision Cards, AWS Smithy/Cosmos/SQL-grammar AST drift pinning, 24/7 `tools/maintbot/`, two-mode Tier-A parity (`F45f`), native loopback HTTPS Cosmos + `/_explorer/emulator.pem` (`F46a`), 60s 5-lang quickstarts (`F46b`/`F46d`), self-healing hints (`F46c`), repro bundler (`F46e`), unmodified hero demos (`F46f`), Scorecard `v2.6.0`. |
| **`F48` + Portal** | **Strict GenAI Model Garden Routing & Interactive Wasm Portal** | [`docs/architecture/11-genai-model-garden-routing-spec.md`](../architecture/11-genai-model-garden-routing-spec.md) | **DONE (`PRs #74`–`#77`):** 4-tier zero-forced-migration routing (Anthropic Claude 4.x/5.x `:rawPredict`, OpenAI GPT-6 `/publishers/openai/v1/responses`, Gemini 4 default tier, fail-closed `bridge-semantic-strict`), `observe_test.go:874` flake fix, full docs refresh, and interactive AWS/Azure → GCP API + live Wasm query portal (`docs/portal/`). |

**Cutover Policy:** `M1`–`M11` and `F48` are complete, certified on `main`, and versioned at **`0.5.0`**; `git tag v0.5.0` awaits manual maintainer sign-off (`v1.0.0` GA will follow real-world `v0.5.x` field adoption).

---

## 6. Open-Source Launch & Ecosystem Strategy

| Dimension | Decision & Rationale |
|---|---|
| **License** | **Apache License 2.0** — Enterprise-safe, explicit patent grant, aligned with Kubernetes, OpenTelemetry, Terraform modules, and Google Cloud OSS standards. |
| **Distribution Channels** | **Containers:** GitHub Container Registry (`ghcr.io/mdhedley/cloud-migration-bridges/<bridge>`) + Google Artifact Registry mirror.<br>**Terraform:** Direct Git subpath tags + Terraform/OpenTofu Registry.<br>**Stage 2 SDKs:** PyPI, npm, Maven Central, NuGet Gallery, and Go Module Proxy. |
| **Governance & RFC Process** | Spec-first workflow: any new operation, backend profile, or Tier-2 bridge begins as a PR updating `docs/specs/` and `manifests/*.manifest.json` + golden conformance vectors before code lands. |
| **Trademark & Clean-Room Hygiene** | Uses only publicly documented wire specifications and Apache-2.0/MIT official client SDKs in `conformance/` tests. Clearly disclaimed as an independent open-source interoperability project ("AWS", "Amazon DynamoDB", "Microsoft Azure", "Google Cloud" referenced strictly for nominative compatibility identification). |

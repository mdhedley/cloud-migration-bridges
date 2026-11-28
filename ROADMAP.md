# Project Roadmap

For full engineering workstreams, staffing breakdown, and milestone exit criteria, see [`docs/plan/execution-and-oss-launch-plan.md`](docs/plan/execution-and-oss-launch-plan.md).

## Current Phase: Architecture, Specifications & Open-Source Foundation (`v0.1.0-spec`) — Complete

- [x] Review of AWS migration bridge archetypes & architectural lessons
- [x] Full AWS & Azure → GCP capability gap analysis (filtering Category 0 native GCP services)
- [x] Exhaustive API surface, wire protocol, user contract & scaling specs for all **12 Tier-1 Bridges**
- [x] Tier-2 architectural & API roadmap specs (GenAI, Workflows, Identity)
- [x] Machine-readable `bridge-compass` compatibility manifests (`manifests/*.manifest.json`)
- [x] 3-Stage Evolution (`Stage 1 Go Wire Bridge` → `Stage 2 5-Language SDKs` → `Stage 3 Native GCP`) & `BILINGUAL_NATIVE` contract

---

## Upcoming Implementation Waves

| Wave | Target Release | Scope |
|---|---|---|
| **Wave 0** | `v0.1.0` | Shared Go `bridgecore` (JSON/CBOR/XML/REST/AMQP router, `cpguard`, OpenTelemetry), 5-language SDK workspace build pipelines, Terraform sidecar/internal templates, GCP Emulator CI harness, and `bridge-compass scan` CLI MVP. |
| **Wave 1** | `v0.2.0` (Alpha) | **NoSQL & Queues Flagships:** `01-aws-dynamodb`, `02-azure-cosmos-nosql`, `03-aws-sqs-sns`, `04-azure-servicebus-queues` (Go bridges + Python/TS/Java/C#/Go Stage 2 SDKs + Terraform). |
| **Wave 2** | `v0.5.0` (Beta) | **Storage, Secrets & KMS:** `09-azure-blob-storage`, `10-aws-s3-advanced`, `11-secrets-config-kms` (including streaming zero-copy compose trees & LRU+TTL secret caching). |
| **Wave 3** | `v0.9.0` (RC) | **Event Buses, Streaming & Serverless Shims:** `05-aws-eventbridge`, `06-azure-eventgrid`, `07-aws-kinesis`, `08-azure-eventhubs`, `12-serverless-runtime-shims`. |
| **Wave 4** | `v1.0.0` (GA) | Scale benchmark certification (`<1.2ms` p99 sidecar overhead), SLSA L3 + `cosign` supply-chain signing, interactive compatibility portal, **Platform Drift & Production Resilience GA gates**, and **Tier-2 Bridges** (`genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`). |

---

## Cross-Wave Track: Platform Drift & Real-World Resilience (`F31`–`F37`)

Authoritative engineering specifications, CLI/env contracts, wire schemas, error taxonomies, and differential query oracle gates live in **[`docs/architecture/08-platform-drift-and-production-resilience.md`](docs/architecture/08-platform-drift-and-production-resilience.md)** and **[`docs/plan/execution-and-oss-launch-plan.md` (§3)](docs/plan/execution-and-oss-launch-plan.md)**.

| Feature ID | Target Wave | Subsystem & Repository Paths | Concrete Engineering Deliverables & Verification Gate |
|---|---|---|---|
| **`F31`** | **Wave 2–3** | **Multi-Cloud Spec Lock & Live Probes**<br>`conformance/scripts/check_upstream_api_drift.py`<br>`conformance/scripts/record_golden_vectors.py`<br>`conformance/vectors/upstream-spec-lock.json` | Lock `Azure/azure-rest-api-specs` (Cosmos DB, Service Bus, Event Grid, Event Hubs, Storage, Key Vault, App Config) + AWS Tier-1/Tier-2 `botocore` Smithy models (`httpChecksum` traits); require 100% operation classification in `manifests/*.manifest.json`; add live ephemeral Serverless/Basic probes for Cosmos DB, Service Bus (AMQP/WS/REST), Key Vault, App Config & Kinesis. |
| **`F32`** | **Wave 2–3** | **Unpinned Polyglot SDK Wire Canary**<br>`conformance/canary/polyglot/{py,ts,java,dotnet,go}/`<br>`.github/workflows/weekly-polyglot-sdk-canary.yml` | `$0`-cost weekly CI (`make test-sdk-canary`) running floating `@latest` AWS & Azure SDKs across all 5 languages through a wire-tap recorder into local Stage 1 bridges + `mockgcp`/emulators; catches `rpc-v2-cbor`, default CRC32 checksums, `aws-chunked` trailers & `x-ms-version` shifts on release week (`sdk-wire-drift` auto-issue). |
| **`F33`** | **Wave 3** | **Data-Plane 80/20 Freeze & Stage 2 Codegen**<br>`tools/sdkgen/cmd/sdkgen`<br>`manifests/schema.json` · `GOVERNANCE.md` | Split Stage 2 into **Tier-A Rich Idiomatic SDKs** (7 high-call-density stateful bridges) and **Tier-B Manifest-Generated Thin Envelopes** (`tools/sdkgen --check` in PR CI for event/stream/shim bridges, avoiding ~40 bespoke hand-maintained packages); add `lifecycleStatus` & `category0Target` to `manifests/schema.json` with a 12-month Category 0 graduation SLA. |
| **`F37`** | **Wave 2–3** | **Differential Query & Filter Corpus**<br>`conformance/queries/`<br>`conformance/vectors/queries/*.golden.json` | Harvest `Apache-2.0`/`MIT` suites (`partiql-tests`, `aws/event-ruler`, `dynalite`, `moto`, `cosmosdb-query`, `azure-sdk-for-net`) + 50-record `torture-seed.v1.json` + Function × Type generator (`>= 1,500` oracle-verified vectors across all 7 query/filter DSLs); enforce `make test-queries` 4-way `memory == firestore == spanner == bigtable` equivalence + `FuzzFilterPushdownSoundness`. |
| **`F34`** | **Wave 3–4** | **Strict Semantic Guards & ORM Suite**<br>`bridges/pkg/bridgecore/semantics/`<br>`conformance/frameworks/{java,py,ts,dotnet,go}/` | Enforce fail-loudly `BRIDGE_SEMANTIC_MODE=strict` (default) with granular `BRIDGE_ALLOW_RELAXED_SEMANTICS=<guard_csv>` opt-ins and `gcp_bridge_semantic_rejections_total` metrics; gate RC/GA on `make test-frameworks` (`Spring Cloud AWS/Azure`, `DynamoDbEnhancedClient`, `PynamoDB`, `Celery`, `ElectroDB`, `EF Core Cosmos`, `MassTransit`, `NServiceBus`). |
| **`F35`** | **Wave 4** | **Runtime Observe & Traffic Replay**<br>`bridges/pkg/bridgecore/observe/`<br>`tools/bridge-compass` (`--runtime-profile`, `replay`) | Add zero-PII `BRIDGE_OBSERVE_MODE=passive` (`bridge.observe.summary.v1` AST skeletons) and scalar-redacted `record_sanitized` (`bridge.capture.v1` NDJSON, fuzz-verified); add `bridge-compass scan --runtime-profile` and `bridge-compass replay --capture` pre-cutover regression diffing. |
| **`F36`** | **Wave 4 (GA)** | **Day-2 Lifecycle, `X-Bridge-Error-Origin`, `doctor` & Exit-Ramp Metrics**<br>`bridges/pkg/bridgecore/{errmap,telemetry}/`<br>`terraform/modules/_shared/` · `tools/bridge-compass` | Wire `BRIDGE_SHUTDOWN_DRAIN_DELAY=5s` + Cloud Run `depends_on` + GKE native sidecar ordering; emit `X-Bridge-Error-Origin` (`gcp-iam`, `gcp-quota`, `bridge-cpguard`, `bridge-semantic-strict`, etc.) on all HTTP `>= 400` responses; ship `bridge-compass doctor` 6-stage pre-flight verifier and `gcp_bridge_graduation_ops_total` burn-down scoring in `plan-evolution`. |

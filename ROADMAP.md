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

## Cross-Wave Track: Platform Drift, Production Resilience & Adversarial Battle-Testing (`F31`–`F43`)

Authoritative engineering specifications, CLI/env contracts, wire schemas, error taxonomies, differential query oracles, and chaos/fuzzing invariants live in **[`docs/architecture/08-platform-drift-and-production-resilience.md`](docs/architecture/08-platform-drift-and-production-resilience.md)**, **[`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md)**, and **[`docs/plan/execution-and-oss-launch-plan.md` (§3–§4)](docs/plan/execution-and-oss-launch-plan.md)**.

| Feature ID | Target Wave | Subsystem & Repository Paths | Concrete Engineering Deliverables & Verification Gate |
|---|---|---|---|
| **`F31`** | **Wave 2–3** | **Multi-Cloud Spec Lock & Live Probes**<br>`conformance/scripts/check_upstream_api_drift.py`<br>`conformance/scripts/record_golden_vectors.py`<br>`conformance/vectors/upstream-spec-lock.json` | Lock `Azure/azure-rest-api-specs` (Cosmos DB, Service Bus, Event Grid, Event Hubs, Storage, Key Vault, App Config) + AWS Tier-1/Tier-2 `botocore` Smithy models (`httpChecksum` traits); require 100% operation classification in `manifests/*.manifest.json`; add live ephemeral Serverless/Basic probes for Cosmos DB, Service Bus (AMQP/WS/REST), Key Vault, App Config & Kinesis. |
| **`F32`** | **Wave 2–3** | **Unpinned Polyglot SDK Wire Canary**<br>`conformance/canary/polyglot/{py,ts,java,dotnet,go}/`<br>`.github/workflows/weekly-polyglot-sdk-canary.yml` | `$0`-cost weekly CI (`make test-sdk-canary`) running floating `@latest` AWS & Azure SDKs across all 5 languages through a wire-tap recorder into local Stage 1 bridges + `mockgcp`/emulators; catches `rpc-v2-cbor`, default CRC32 checksums, `aws-chunked` trailers & `x-ms-version` shifts on release week (`sdk-wire-drift` auto-issue). |
| **`F33`** | **Wave 3** | **Data-Plane 80/20 Freeze & Stage 2 Codegen**<br>`tools/sdkgen/cmd/sdkgen`<br>`manifests/schema.json` · `GOVERNANCE.md` | Split Stage 2 into **Tier-A Rich Idiomatic SDKs** (7 high-call-density stateful bridges) and **Tier-B Manifest-Generated Thin Envelopes** (`tools/sdkgen --check` in PR CI for event/stream/shim bridges, avoiding ~40 bespoke hand-maintained packages); add `lifecycleStatus` & `category0Target` to `manifests/schema.json` with a 12-month Category 0 graduation SLA. |
| **`F37`** | **Wave 2–3** | **Differential Query & Filter Corpus**<br>`conformance/queries/`<br>`conformance/vectors/queries/*.golden.json` | Harvest `Apache-2.0`/`MIT` suites (`partiql-tests`, `aws/event-ruler`, `dynalite`, `moto`, `cosmosdb-query`, `azure-sdk-for-net`) + 50-record `torture-seed.v1.json` + Function × Type generator (`>= 1,500` oracle-verified vectors across all 7 query/filter DSLs); enforce `make test-queries` 4-way `memory == firestore == spanner == bigtable` equivalence + `FuzzFilterPushdownSoundness`. |
| **`F34`** | **Wave 3–4** | **Strict Semantic Guards & ORM Suite**<br>`bridges/pkg/bridgecore/semantics/`<br>`conformance/frameworks/{java,py,ts,dotnet,go}/` | Enforce fail-loudly `BRIDGE_SEMANTIC_MODE=strict` (default) with granular `BRIDGE_ALLOW_RELAXED_SEMANTICS=<guard_csv>` opt-ins and `gcp_bridge_semantic_rejections_total` metrics; gate RC/GA on `make test-frameworks` (`Spring Cloud AWS/Azure`, `DynamoDbEnhancedClient`, `PynamoDB`, `Celery`, `ElectroDB`, `EF Core Cosmos`, `MassTransit`, `NServiceBus`). |
| **`F35`** | **Wave 4** | **Runtime Observe & Traffic Replay**<br>`bridges/pkg/bridgecore/observe/`<br>`tools/bridge-compass` (`--runtime-profile`, `replay`) | Add zero-PII `BRIDGE_OBSERVE_MODE=passive` (`bridge.observe.summary.v1` AST skeletons) and scalar-redacted `record_sanitized` (`bridge.capture.v1` NDJSON, fuzz-verified); add `bridge-compass scan --runtime-profile` and `bridge-compass replay --capture` pre-cutover regression diffing. |
| **`F36`** | **Wave 4 (GA)** | **Day-2 Lifecycle, `X-Bridge-Error-Origin`, `doctor` & Exit-Ramp Metrics**<br>`bridges/pkg/bridgecore/{errmap,telemetry}/`<br>`terraform/modules/_shared/` · `tools/bridge-compass` | Wire `BRIDGE_SHUTDOWN_DRAIN_DELAY=5s` + Cloud Run `depends_on` + GKE native sidecar ordering; emit `X-Bridge-Error-Origin` (`gcp-iam`, `gcp-quota`, `bridge-cpguard`, `bridge-semantic-strict`, etc.) on all HTTP `>= 400` responses; ship `bridge-compass doctor` 6-stage pre-flight verifier and `gcp_bridge_graduation_ops_total` burn-down scoring in `plan-evolution`. |
| **`F38`** | **Wave 2–3** | **Crypto Canonicalization & Differential Signer Fuzzing**<br>`conformance/vectors/crypto/`<br>`bridges/pkg/bridgecore/auth/fuzz_differential_test.go` | Import `awslabs/aws-c-auth` (`Apache-2.0`) SigV4 & `Azure/Azurite` (`MIT`) multi-`sv` SAS/SharedKey vectors; run `make test-crypto-fuzz` signing random pathological requests with official AWS/Azure SDK signers to prove 100% valid acceptance and 100% 1-bit tamper rejection. |
| **`F39`** | **Wave 3** | **"Mini-Jepsen" Linearizability & Lease Nemesis Chaos**<br>`conformance/chaos/{nosql_linearizability_test.go,messaging_nemesis_test.go}` | `make test-chaos` (`go test -race`, `$0`): 50-worker contending multi-key bank transfers under injected `Aborted` faults ($\sum B_i == 20{,}000$), plus `ExpiresAt ± 5ms` ack races, mid-session worker socket kills, and FIFO/session monotonicity verification. |
| **`F40`** | **Wave 2–3** | **Object Storage Gauntlet & CLI Dogfooding**<br>`conformance/storage-gauntlet/` | `make test-storage-gauntlet`: curated `ceph/s3-tests` (`MIT`) + `versitygw` (`Apache-2.0`) S3 edge cases, `1..150`-block Azure Blob GCS `Compose` tree & Lease checks, unmodified `rclone` sync/check, and concurrent `terraform` S3 + DynamoDB `.tfstate` state-locking dogfooding. |
| **`F41`** | **Wave 3–4** | **Binary Framing & Aborted-Stream Leak Gauntlet**<br>`bridges/pkg/bridgecore/{protocol/torture_fuzz_test.go,leak_torture_test.go}`<br>`bridges/internal/servicebus/amqp/torture_test.go` | `make test-protocol-torture`: CBOR OOM-bomb guards, EventStream CRC tamper checks, `1..7`-byte split `aws-chunked` & WS-AMQP frames, mid-stream `/$cbs` refresh, and 200 mid-upload TCP `RST` disconnects asserting `0` leaked goroutines (`goleak`) and `< 16 MiB` heap delta. |
| **`F42`** | **Wave 3–4** | **Stateful `BILINGUAL_NATIVE` Ping-Pong Fuzzer**<br>`conformance/bilingual-fuzz/` | `make test-bilingual-fuzz`: 50-step stateful PRNG sequences interleaving Stage 3 direct native GCP SDK writes/patches with Stage 1/2 partial updates across Firestore, Spanner, GCS & Pub/Sub—proving zero clobbering of Stage-3-only fields and cross-stage `_etag` integrity. |
| **`F43`** | **Wave 3–4** | **ASL State-Machine & Event-Envelope Corpus**<br>`conformance/asl-and-events/{events,asl}/` | `make test-asl-events`: `aws-powertools` (`MIT-0`) & `aws-lambda-go` (`Apache-2.0`) trigger deserialization across all 5 languages + `aws-stepfunctions-examples` `.asl.json` `Choice`/`Retry`/`Map`/`States.*` conformance for `bridge-asl-transpiler`. |

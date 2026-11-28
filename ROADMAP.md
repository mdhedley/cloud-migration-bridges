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

## Cross-Wave Track: Platform Drift & Real-World Resilience

To prevent maintenance-surface explosion and production brittleness, the following hardening workstreams run across Waves 2–4 and gate `v1.0.0` (GA):

- **Expanded Drift Detection (`Wave 2–3`):**
  - Add **Azure REST API / TypeSpec (`azure-rest-api-specs`)** spec-lock drift detection alongside AWS `botocore` in `conformance/scripts/check_upstream_api_drift.py`, and expand live golden wire probes beyond Azure Storage to Cosmos DB, Service Bus, and Key Vault.
  - Add a **weekly unpinned polyglot SDK wire canary** (latest Go v2, Java v2, JS v3, .NET, Python SDKs against local Stage 1 bridges at `$0` cloud cost) to catch wire-protocol shifts (`rpc-v2-cbor`, default checksums, `aws-chunked` trailers) on release week.
- **Bounded Maintenance Surface (`Wave 2–4`):**
  - Enforce a **Data-Plane 80/20 Freeze Policy**: keep bridges scoped to stable core data-plane operations; explicitly mark niche/new control-plane operations `unsupported` in `manifests/*.manifest.json`.
  - Evaluate **Stage 2 SDK code generation or tiering** before scaling across all 15 bridges × 5 languages, and treat **Category 0 graduation** (retiring a bridge once GCP ships native parity) as an explicit lifecycle milestone.
- **Real-World Fidelity & Strict Semantics (`Wave 3–4`):**
  - Gate Beta/GA per bridge on **ORM & framework integration tests** in the Layer 3 Cohort (`Spring Cloud AWS`, `DynamoDBMapper`, `PynamoDB`, `ElectroDB`, `EF Core Cosmos`, `MassTransit`, `Celery`, `KCL`).
  - Enforce **fail-loudly strict semantic fidelity** by default on untranslatable behaviors (consistency, atomicity, throttling) with explicit opt-in downgrade flags (`BRIDGE_ALLOW_RELAXED_SEMANTICS`).
  - Add **Traffic Record & Replay / Passive Observe Mode** so teams can capture sanitized staging traffic to validate real payloads and feed runtime telemetry back into `bridge-compass`.
- **Day-2 Operability & Exit-Ramp Telemetry (`Wave 4 / GA`):**
  - Bake sidecar startup ordering and graceful `preStop` request-drain hooks into `terraform/modules/_shared`.
  - Emit **`X-Bridge-Error-Origin`** (`gcp-iam`, `gcp-quota`, `bridge-unsupported`, `bridge-translation`) on all non-2xx responses and ship **`bridge-compass doctor`** for pre-cutover WIF/IAM/connectivity verification.
  - Export **legacy-usage burn-down metrics** and `bridge-compass plan-evolution` rankings so workloads actively graduate off Stage 1 to native GCP.

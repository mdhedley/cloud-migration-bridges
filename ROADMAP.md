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
| **Wave 4** | `v1.0.0` (GA) | Scale benchmark certification (`<1.2ms` p99 sidecar overhead), SLSA L3 + `cosign` supply-chain signing, interactive compatibility portal, and **Tier-2 Bridges** (`genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`). |

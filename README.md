# `cloud-migration-bridges`

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Release: v0.5.0 Ready](https://img.shields.io/badge/Release-v0.5.0_Ready-success.svg)](ROADMAP.md)

**Open-source wire-protocol migration bridges, 5-language progressive compatibility SDKs, composable Terraform modules, and pre-flight assessment tooling for migrating AWS and Microsoft Azure workloads to Google Cloud Platform—fast, safely, and without dead ends.**

> **Independent Personal Project:** `cloud-migration-bridges` is an independent personal open-source project and is **not** a Google or Google Cloud project.
>
> Disclaimer: This is a personal project, the views, code and opinions expressed here are my own and do not represent those of my current or past employer.

---

## 60-Second Local Quickstart

Run unmodified AWS DynamoDB or Azure Cosmos DB NoSQL SDKs against a local **Firestore emulator + Stage 1 Go bridge** with zero cloud credentials (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `AUTO_PROVISION_DEV=true`):

- **DynamoDB -> Firestore:** [`examples/quickstart-dynamodb/`](examples/quickstart-dynamodb/README.md) (`docker compose up -d --build`, endpoint `http://127.0.0.1:8081`)
- **Cosmos DB NoSQL -> Firestore:** [`examples/quickstart-cosmos/`](examples/quickstart-cosmos/README.md) (`docker compose up -d --build`, native HTTPS `https://127.0.0.1:8082/` + `emulator.pem` via `GET /_explorer/emulator.pem`; always configure **Gateway mode**)
- **Unmodified Official-Repo Hero Demos:** [`examples/hero-demos/`](examples/hero-demos/README.md) (`awsdocs/aws-doc-sdk-examples` `dynamodb_item_tracker` and `Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app`)

```bash
# 1. Start DynamoDB bridge + Firestore emulator (or use examples/quickstart-cosmos/)
cd examples/quickstart-dynamodb && docker compose up -d --build
# Run all 5 languages end-to-end: ./smoke.sh
```

<details>
<summary><strong>5-Language Quickstart Snippets (Python, TypeScript, Java, .NET, Go)</strong> — Stage 1 Stock SDKs (+ optional Stage 2 <code>cloud-migration-bridges</code> packages)</summary>

**Python** (`boto3` / `azure-cosmos`; Stage 2: `cloud-migration-bridges-aws-dynamodb`, `cloud-migration-bridges-azure-cosmos-nosql`)
```python
import boto3
ddb = boto3.client("dynamodb", endpoint_url="http://127.0.0.1:8081", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
ddb.put_item(TableName="Orders", Item={"PK": {"S": "qs-1"}, "SK": {"S": "v1"}, "msg": {"S": "ok"}})
print(ddb.get_item(TableName="Orders", Key={"PK": {"S": "qs-1"}, "SK": {"S": "v1"}})["Item"])

from azure.cosmos import CosmosClient  # curl -fsSk https://127.0.0.1:8082/_explorer/emulator.pem -o emulator.pem
cosmos = CosmosClient("https://127.0.0.1:8082/", credential="<emulator-key>", connection_mode="Gateway", connection_verify="emulator.pem")
c = cosmos.get_database_client("shop").get_container_client("orders")
c.upsert_item({"id": "qs-1", "pk": "qs-1", "msg": "ok"})
print(list(c.query_items(query="SELECT * FROM c WHERE c.pk = @pk", parameters=[{"name": "@pk", "value": "qs-1"}])))
```

**TypeScript** (`@aws-sdk/client-dynamodb` / `@azure/cosmos`; Stage 2: `@cloud-migration-bridges/aws-dynamodb`, `@cloud-migration-bridges/azure-cosmos-nosql`)
```ts
import { DynamoDBClient, PutItemCommand, GetItemCommand } from "@aws-sdk/client-dynamodb";
const ddb = new DynamoDBClient({ region: "us-east-1", endpoint: "http://127.0.0.1:8081", credentials: { accessKeyId: "test", secretAccessKey: "test" } });
await ddb.send(new PutItemCommand({ TableName: "Orders", Item: { PK: { S: "qs-1" }, SK: { S: "v1" } } }));
console.log((await ddb.send(new GetItemCommand({ TableName: "Orders", Key: { PK: { S: "qs-1" }, SK: { S: "v1" } } }))).Item);

import { CosmosClient } from "@azure/cosmos"; // Run with NODE_EXTRA_CA_CERTS=emulator.pem
const cosmos = new CosmosClient({ endpoint: "https://127.0.0.1:8082/", key: "<emulator-key>", connectionPolicy: { enableEndpointDiscovery: false } });
await cosmos.database("shop").container("orders").items.upsert({ id: "qs-1", pk: "qs-1", msg: "ok" });
```

**Java** (`software.amazon.awssdk:dynamodb` / `com.azure:azure-cosmos`; Stage 2: `io.github.mdhedley:aws-dynamodb`, `io.github.mdhedley:azure-cosmos-nosql`)
```java
var ddb = DynamoDbClient.builder().endpointOverride(URI.create("http://127.0.0.1:8081"))
    .region(Region.US_EAST_1).credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"))).build();
ddb.putItem(PutItemRequest.builder().tableName("Orders").item(Map.of("PK", AttributeValue.fromS("qs-1"), "SK", AttributeValue.fromS("v1"))).build());

// Import emulator.pem into truststore.p12 via keytool (-Djavax.net.ssl.trustStore=truststore.p12)
try (var cosmos = new CosmosClientBuilder().endpoint("https://127.0.0.1:8082/").key("<emulator-key>")
        .gatewayMode().endpointDiscoveryEnabled(false).buildClient()) {
    cosmos.getDatabase("shop").getContainer("orders").upsertItem(Map.of("id", "qs-1", "pk", "qs-1"), new PartitionKey("qs-1"), null);
}
```

**.NET** (`AWSSDK.DynamoDBv2` / `Microsoft.Azure.Cosmos`; Stage 2: `CloudMigrationBridges.Aws.DynamoDb`, `CloudMigrationBridges.Azure.Cosmos`)
```csharp
using var ddb = new AmazonDynamoDBClient(new BasicAWSCredentials("test", "test"), new AmazonDynamoDBConfig { ServiceURL = "http://127.0.0.1:8081" });
await ddb.PutItemAsync("Orders", new() { ["PK"] = new("qs-1"), ["SK"] = new("v1") });

// Validate emulator.pem via HttpClientFactory (cross-platform) or SSL_CERT_FILE=emulator.pem
using var cosmos = new CosmosClient("https://127.0.0.1:8082/", "<emulator-key>", new CosmosClientOptions { ConnectionMode = ConnectionMode.Gateway });
await cosmos.GetContainer("shop", "orders").UpsertItemAsync(new { id = "qs-1", pk = "qs-1" }, new PartitionKey("qs-1"));
```

**Go** (`aws-sdk-go-v2/service/dynamodb` / `azcosmos`; Stage 2: `github.com/mdhedley/cloud-migration-bridges/sdks/go/...`)
```go
ddb := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String("http://127.0.0.1:8081") })
_, _ = ddb.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("Orders"), Item: map[string]types.AttributeValue{"PK": &types.AttributeValueMemberS{Value: "qs-1"}, "SK": &types.AttributeValueMemberS{Value: "v1"}}})

cred, _ := azcosmos.NewKeyCredential("<emulator-key>") // Load emulator.pem into tls.Config.RootCAs via azcore.ClientOptions.Transport
client, _ := azcosmos.NewClientWithKey("https://127.0.0.1:8082/", cred, clientOpts)
cont, _ := client.NewContainer("shop", "orders")
_, _ = cont.UpsertItem(ctx, azcosmos.NewPartitionKeyString("qs-1"), []byte(`{"id":"qs-1","pk":"qs-1"}`), nil)
```

</details>

---

## Why `cloud-migration-bridges`?

Moving compute containers or VMs from AWS and Azure to GCP is straightforward; rewriting thousands of call sites coupled to proprietary data planes (`DynamoDB`, `Cosmos DB`, `SQS/SNS`, `Service Bus`, `Kinesis`, `Event Hubs`, `Azure Blob Storage`, `Secrets Manager`, `Key Vault`, `Lambda`, `Azure Functions`) is what stalls cloud migrations for quarters.

Inspired by proven cloud migration bridge archetypes—**bilingual wire-protocol + native storage coexistence** (such as dual-protocol relational database bridges), **offline static readiness scanning**, and **AWS Lambda Web Adapter** (localhost protocol shims)—`cloud-migration-bridges` decouples **Day-1 cloud cutover** from **application code modernization**:

```mermaid
flowchart LR
    S1["Stage 1: Drop-In Go Wire Bridge\n• Zero code changes\n• Env-var endpoint override\n• 127.0.0.1 sidecar + Workload Identity"]
    S2["Stage 2 (Optional): Source-Compatible SDKs\n• core (Stage2SDKConfig/Envelope) + Tier-A (01-04, 09-11)\n• Tier-B uses Stage 1 -> Stage 3 direct + core\n• .native client escape hatch"]
    S3["Stage 3 (Default Target): Native Google Cloud\n• Idiomatic GCP SDKs + resources_only\n• Unlock Spanner SQL, Firestore,\n  Eventarc, BigQuery zero-ETL"]

    Store[("Shared Live GCP Resources\n(BILINGUAL_NATIVE Schema Contract — Zero Re-Migration!)")]

    S1 --> Store
    S2 --> Store
    S3 --> Store
    S1 ==>|"Default Recommended Path (resources_only)"| S3
    S1 -.->|"Optional Stage 2 Accelerator"| S2 -.->|"Method-by-Method Refactor"| S3
```

---

## Key Architectural Pillars

1. **Non-Repudiable User Identity & 4-Layer Cloud Audit Attribution (Zero Static Secrets):**
   Route unmodified SDKs via standard `AWS_ENDPOINT_URL_<SERVICE>` or Azure env vars without brittle DNS hijacking. Supports **`FEDERATED_PRINCIPAL`** (validating Entra/OIDC JWTs and AWS STS `AssumeRole*` + `AWS4-HMAC-SHA256` signatures into **GCP Workforce/Workload Identity Federation** `principalSubject` audit logs, `X-Goog-Request-Reason`, GCS `x-goog-custom-audit-*`, and locked audit sinks), **`VERIFIED_HMAC_MAPPING`** (Secret Manager-backed SA impersonation), and **`WORKLOAD_PASSTHROUGH`** (`127.0.0.1` headless background workers).
2. **Bilingual Wire + Native Storage (`BILINGUAL_NATIVE`) Coexistence:**
   By default, Stage 1 wire bridges and Stage 2 wrapper libraries write clean, idiomatic GCP schemas, objects, and Pub/Sub messages (with an opt-in `STRICT_ENVELOPE` mode for exotic edge-case types). Legacy Stage 1 services and newly refactored Stage 3 native GCP services operate on the **exact same live tables, buckets, and topics concurrently**.
3. **Composable GCP Terraform Templates (`Stage 1 → Stage 3` `resources_only` Default):**
   Every bridge ships with a direct Git-subpath Terraform module (`//terraform/modules/<bridge>`) provisioning backing GCP resources, least-privilege IAM, and **Cloud Run / GKE localhost sidecars** (`127.0.0.1` default) or **VPC-internal standalone Cloud Run** gateways—with a 1-line `deployment_topology = "resources_only"` switch when graduating directly from Stage 1 to Stage 3 (or via optional Stage 2).
4. **Tiered 5-Language Stage 2 Ecosystem (`40` Packages: `5` Core + `35` Tier-A) & Shared Go `1.24` Wasm Kernel:**
   Supports **Python, TypeScript/Node.js, Java, C#/.NET, and Go** across `40` packages (`5` shared `sdks/*/core` packages with generic `Stage2SDKConfig` + `Stage2Envelope` helpers, plus `35` rich **Tier-A** stateful bridge packages across `01`–`04`, `09`–`11`), each exposing a `.native` / `.NativeClient` escape hatch and `with_audit_actor(...)` principal attribution. The 4 query/filter bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`) execute one canonical Go `1.24` Sans-I/O engine (`bridges/pkg/querycore/`)—imported directly in Go (`0 µs` overhead) and embedded as `sdks/wasm/bridge-kernel.wasm` across Python, TypeScript, Java, and .NET—while **Tier-B** services (`05`–`08`, `12`, Tier-2) graduate directly from **Stage 1 Go Gateways to Stage 3 native GCP**.
5. **Explicit Scaling & Quota Engineering:**
   Every bridge documents and mitigates cloud-to-cloud physics mismatches (Pub/Sub `1 MB/s` ordering keys, `>600s` visibility-timeout heartbeats, GCS `1 write/sec/object` & 32-ary `Compose` trees, Cloud Run `cpu_idle` throttling, STS token exchange `singleflight` caching, and Secret Manager/KMS TTL caching).
6. **`bridge-compass` Static Readiness Scanner, Interactive API/Wasm Compatibility Portal & Category 0 Graduation:**
   Machine-readable compatibility manifests (`manifests/*.manifest.json`, including `lifecycleStatus` and `category0Target`) power pre-migration repository scanning, readiness scoring, starter Terraform generation, the interactive compatibility portal ([`docs/portal/`](docs/portal/index.html) — featuring an AWS/Azure → GCP component & API comparator with explicit supported/unsupported highlighting plus a live in-browser `bridge-kernel.wasm` query, pushdown, and filter translator for DynamoDB, Cosmos DB, Azure Table OData, SNS, and Service Bus; launch locally with `python3 -m http.server --directory docs/portal 8000`), and `bridge-compass plan-evolution --to-category0` native GCP graduation checklists.

---

## Documentation & Specification Index

- [**Documentation Hub (`docs/README.md`)**](docs/README.md) &middot; [**Interactive Docs & Live Wasm Portal (`docs/portal/`)**](docs/portal/index.html) — Multi-section documentation landing page (Overview, 5-Minute Hero Demo Quickstart, 3-Path Auth Guide, 15-Bridge Component Specs, Terraform Module & Entry Point Explorer, Live API & Wasm Lab, and Day-2 Operations). Launch locally with `python3 -m http.server --directory docs/portal 8000` or visit `https://mdhedley.github.io/cloud-migration-bridges/`.

### 1. Research & Gap Analysis
- [**Review of Migration Bridges at AWS & Lessons for GCP**](docs/research/01-aws-migration-bridges-analysis.md) — Analysis of bilingual wire-protocol engines, DocumentDB/Keyspaces, Lambda Web Adapter, and offline static readiness scanners.
- [**AWS & Azure → GCP Platform Gap Analysis & Master Catalog**](docs/research/02-platform-gap-analysis-and-catalog.md) — Separates **Category 0** (services already natively compatible on GCP like Firestore MongoDB compatibility, Bigtable Cassandra proxy, Managed Kafka, Memorystore) from **Tier-1** and **Tier-2** bridge gaps.

### 2. Core Architecture & Engineering Guides
- [**01 — System Architecture**](docs/architecture/01-system-architecture.md) — Multi-protocol Go router (JSON, Smithy CBOR, XML, REST, AMQP 1.0), Identity & Audit engine, Control-Plane Guard (`AUTO_PROVISION_DEV`), and OpenTelemetry observability.
- [**02 — The 3-Stage Evolution Model & Bilingual Contract**](docs/architecture/02-three-stage-evolution-model.md) — Stage 1 → Stage 2 (5 languages + `.native`) → Stage 3 progression and `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE` codecs.
- [**03 — Terraform Modules & Deployment Topologies**](docs/architecture/03-terraform-and-deployment-topologies.md) — Cloud Run multi-container sidecar, GKE native sidecar, and VPC-internal Cloud Run patterns.
- [**04 — Scaling Concerns, Quotas & Performance Guide**](docs/architecture/04-scaling-and-performance-guide.md) — Bottleneck analysis, GCP service limits, performance budgets (`<1.2ms` p99 sidecar overhead), and mitigations.
- [**05 — `bridge-compass` CLI & Conformance Testing**](docs/architecture/05-bridge-compass-and-conformance.md) — Static compatibility scanner design and cross-stage bilingual round-trip gates.
- [**06 — Identity, Principal Attribution & Cloud Audit Architecture**](docs/architecture/06-identity-and-audit-architecture.md) — `FEDERATED_PRINCIPAL` (GCP Workforce/Workload Identity Federation + Built-in AWS STS & SigV4 verifier), `VERIFIED_HMAC_MAPPING`, `WORKLOAD_PASSTHROUGH`, and 4-layer Cloud Audit Logs attribution.
  - [**Identity Federation Setup Guide (GCP, AWS & Azure)**](docs/playbooks/identity-federation-setup.md) — Step-by-step Terraform and CLI setup across Google Cloud, Microsoft Entra ID, and AWS (runtime OIDC/STS, hybrid EKS/IAM, KMS session sealing, and Cloud Audit Log verification).
- [**07 — 3-Layer Testing Strategy, Reference App Cohort & CI FinOps**](docs/architecture/07-testing-strategy-and-cost-governance.md) — Layer 1/2 local Unit, Emulator/`mockgcp`, and `F34` unmodified 5-language ORM/framework conformance (`$0` PR CI), plus Layer 3 (`F44`) live-GCP cohort across **14 cohort apps / 15 bridges** (`Apache-2.0`/`MIT`/`MIT-0`) and real CLI interoperability (`rclone`, `terraform`, `duckdb`) via the **Weekly Test Train** (`<$5/mo`, anti-PR-storm singleton lock, 30m TTL Reaper, and `$25/mo` billing kill-switch) alongside the `F46d` cold-user local & live Cloud Run 5-language quickstart smoke gate.
- [**08 — Platform Drift Defense, Semantic Fidelity & Day-2 Production Resilience**](docs/architecture/08-platform-drift-and-production-resilience.md) — Multi-cloud spec locks & live wire probes (`F31`), weekly unpinned polyglot SDK wire canaries (`F32`), Stage 2 Tier-A/core tiering & Category 0 graduation (`F33`), fail-loudly `BRIDGE_SEMANTIC_MODE=strict` guards & `F34` Layer 2 ORM/framework conformance gates, sanitized staging traffic replay (`F35`), sidecar `SIGTERM` drain, `X-Bridge-Error-Origin`, `bridge-compass doctor`, and exit-ramp burn-down telemetry (`F36`), and the `>= 1,500`-vector differential query/filter conformance corpus & 4-way backend pushdown equivalence gate (`F37`).
- [**09 — Adversarial Battle-Testing, Concurrency Chaos & Conformance Gauntlets**](docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) — Differential SigV4/SAS crypto fuzzing (`F38`), Mini-Jepsen multi-worker linearizability & millisecond lease-expiry chaos (`F39`), `ceph/s3-tests` + `>32`-block GCS Compose + `rclone` + `terraform` S3/DDB dogfooding (`F40`), CBOR/EventStream/AMQP split-frame & TCP `RST` leak torture (`F41`), stateful Stage 1 ↔ Stage 3 `BILINGUAL_NATIVE` ping-pong fuzzing (`F42`), and Step Functions ASL & serverless event-envelope conformance (`F43`).
- [**10 — Maintainer Automation, Upstream Drift Repair, Two-Mode Tier-A Parity & Go 1.24 Wasm Kernel OS**](docs/architecture/10-maintainer-automation-drift-and-triage-os.md) — Post-`M9` execution sequence (`M10` `F47` Go `1.24` 4-bridge Sans-I/O Wasm kernel + 8 high-scale speedups → `M11` `F45a`–`F45f` CI OS with streamlined two-mode Tier-A parity & AWS Smithy 2.0 AST drift pinning → `F46a`–`F46f` Day-0 launch blockers including the `F46d` cold-user local & live Cloud Run 5-language quickstart smoke gate and `F46f` unmodified hero demos) for `v0.5.0`.
- [**11 — Strict GenAI Model Garden Routing, Published Translation Table & Zero-Forced-Migration (`F48`)**](docs/architecture/11-genai-model-garden-routing-spec.md) — 4-tier zero-forced-migration routing for `genai-bedrock-aoai` (Anthropic Claude 4.x/5.x `:rawPredict`, OpenAI GPT-6 & prior-gen `/publishers/openai/v1/responses`, OpenAI MaaS, direct Gemini 4 pass-through, and fail-closed `bridge-semantic-strict` rejections).
- [**Execution Plan & Open-Source Launch Roadmap**](docs/plan/execution-and-oss-launch-plan.md) — Wave 0–4 engineering plan, `F31`–`F48` resilience, query oracle, Wasm kernel, CI OS, and GenAI routing workstreams, release channels, SLSA security, and OSS launch checklist.

### 3. Tier-1 Service Bridge Requirement Specifications (`docs/specs/tier-1/`)

| # | Bridge | Source Service(s) | GCP Backing Target (Default + Pluggable Profiles) | Specification |
|---|---|---|---|---|
| **01** | `aws-dynamodb` | AWS DynamoDB + Streams | **Firestore Enterprise** *(+ Spanner, Bigtable)* | [Spec](docs/specs/tier-1/01-aws-dynamodb.md) |
| **02** | `azure-cosmos-nosql` | Azure Cosmos DB (NoSQL SQL, Table & Change Feed) | **Firestore Enterprise** *(+ Spanner, Bigtable)* | [Spec](docs/specs/tier-1/02-azure-cosmos-nosql.md) |
| **03** | `aws-sqs-sns` | AWS SQS (Standard & FIFO) + SNS | **Cloud Pub/Sub** *(+ Cloud Tasks, Firestore)* | [Spec](docs/specs/tier-1/03-aws-sqs-sns.md) |
| **04** | `azure-servicebus-queues` | Azure Service Bus (AMQP 1.0 & REST) + Queue Storage | **Cloud Pub/Sub** *(+ Firestore Sessions, Cloud Tasks)* | [Spec](docs/specs/tier-1/04-azure-servicebus-queues.md) |
| **05** | `aws-eventbridge` | AWS EventBridge | **Eventarc + Cloud Pub/Sub** | [Spec](docs/specs/tier-1/05-aws-eventbridge.md) |
| **06** | `azure-eventgrid` | Azure Event Grid (Topics, Domains & Namespaces) | **Eventarc + Cloud Pub/Sub** | [Spec](docs/specs/tier-1/06-azure-eventgrid.md) |
| **07** | `aws-kinesis` | AWS Kinesis Data Streams (+ KCL v2/v3) | **Cloud Pub/Sub** *(Alt: Managed Kafka)* | [Spec](docs/specs/tier-1/07-aws-kinesis.md) |
| **08** | `azure-eventhubs` | Azure Event Hubs (Native AMQP 1.0 & REST) | **Cloud Pub/Sub** *(Alt: Managed Kafka)* | [Spec](docs/specs/tier-1/08-azure-eventhubs.md) |
| **09** | `azure-blob-storage` | Azure Blob Storage (Block, Append & Page Blobs) | **Cloud Storage (GCS)** | [Spec](docs/specs/tier-1/09-azure-blob-storage.md) |
| **10** | `aws-s3-advanced` | AWS S3 (Workload Identity, `aws-chunked`, Tagging, Batch) | **Cloud Storage (GCS)** | [Spec](docs/specs/tier-1/10-aws-s3-advanced.md) |
| **11** | `secrets-config-kms` | AWS Secrets Mgr / SSM / KMS + Azure Key Vault / App Config | **Secret Manager + Parameter Manager + Cloud KMS** | [Spec](docs/specs/tier-1/11-secrets-config-kms.md) |
| **12** | `serverless-runtime-shims` | AWS Lambda Runtime/Event Shim + Azure Functions Shim | **Cloud Run + Cloud Run Functions + Eventarc** | [Spec](docs/specs/tier-1/12-serverless-runtime-shims.md) |

### 4. Tier-2 Service Bridge Requirement Specifications (`docs/specs/tier-2/`)

| # | Bridge | Source Service(s) | GCP Backing Target (Default + Pluggable Profiles) | Specification |
|---|---|---|---|---|
| **T2-01** | `genai-bedrock-aoai` | AWS Bedrock Runtime + Azure OpenAI Service | **Vertex AI Model Garden + Model Armor** *(Anthropic Claude 4.x/5.x, OpenAI GPT-6 `/v1/responses` & Gemini 4)* | [Spec](docs/specs/tier-2/01-genai-bedrock-aoai.md) |
| **T2-02** | `workflows-stepfunctions` | AWS Step Functions (`ASL`) + Azure Logic Apps | **Google Cloud Workflows** *(+ Cloud Tasks, `bridge-asl-transpiler`)* | [Spec](docs/specs/tier-2/02-workflows-stepfunctions.md) |
| **T2-03** | `identity-cognito-entra` | AWS Cognito User Pools + Microsoft Entra External ID / B2C | **Cloud Identity Platform** *(+ Cloud Run Blocking Functions, Firestore)* | [Spec](docs/specs/tier-2/03-identity-cognito-entra.md) |

- [**Tier-2 Master Architectural Overview & Cross-Bridge Index**](docs/specs/tier-2/roadmap-genai-workflows-identity.md)

### 5. Machine-Readable Compatibility Manifests & Workspaces
- [`manifests/`](manifests/) — JSON Schema ([`schema.json`](manifests/schema.json)) + per-bridge compatibility manifests consumed by `bridge-compass`.
- [`bridges/`](bridges/) — Stage 1 Go `1.24` wire-protocol bridge workspace, including shared `bridgecore` and the Sans-I/O `bridges/pkg/querycore/` engine.
- [`sdks/`](sdks/) — Optional Stage 2 source-compatible wrapper SDK workspace (Python, TypeScript, Java, C#/.NET, Go) with **40 packages** (`5` `core` packages embedding `sdks/wasm/bridge-kernel.wasm` + `Stage2SDKConfig`/`Stage2Envelope` and `35` Tier-A stateful bridge packages across `01`–`04`, `09`–`11`; Tier-B services use Stage 1 Go Gateways → Stage 3 native GCP + optional `core`).
- [`docs/portal/`](docs/portal/index.html) — Manifest-synchronized Interactive Compatibility Portal (generated by `scripts/generate_portal.py`).
- [`terraform/`](terraform/) — Composable GCP Terraform module catalog.
- [`tools/bridge-compass/`](tools/bridge-compass/) — Pre-migration compatibility assessment, Category 0 graduation & evolution CLI workspace.
- [`examples/`](examples/) — 60-second local quickstarts ([`quickstart-dynamodb/`](examples/quickstart-dynamodb/README.md), [`quickstart-cosmos/`](examples/quickstart-cosmos/README.md)) and unmodified official-repo hero demos ([`hero-demos/`](examples/hero-demos/README.md)).
- [`conformance/`](conformance/) — 3-Layer test suite: Layer 1/2 Golden vectors, weekly live AWS/Azure drift recorder, Local GCP Emulators + `mockgcp`, and `F34` unmodified 5-language ORM/framework conformance; plus Layer 3 (`F44`) [`cohort-catalog.json`](conformance/cohort/cohort-catalog.json) (**14 live-GCP cohort apps / 15 bridges**, real `rclone`/`terraform`/`duckdb`) and `F46d` cold-user local & live Cloud Run 5-language quickstart smoke gate.
- [`infra/ci-bootstrap/`](infra/ci-bootstrap/) — One-command keyless OIDC, TTL Reaper, and budget-guardrail Terraform bootstrap across GCP (`$25` kill-switch), AWS (`$10`), Azure (`$10`), and GitHub Actions.

---

## Community & Governance

- **License:** [Apache License 2.0](LICENSE)
- **Contributing:** [CONTRIBUTING.md](CONTRIBUTING.md)
- **Governance:** [GOVERNANCE.md](GOVERNANCE.md)
- **Security & Threat Model:** [SECURITY.md](SECURITY.md)
- **Roadmap:** [ROADMAP.md](ROADMAP.md)

*Disclaimer: `cloud-migration-bridges` is an independent open-source interoperability project. Amazon Web Services (AWS), Microsoft Azure, Google Cloud Platform (GCP), and related service names are trademarks of their respective owners, referenced strictly to describe protocol and API compatibility.*
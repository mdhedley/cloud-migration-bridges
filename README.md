# `cloud-migration-bridges`

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/mdhedley/cloud-migration-bridges?label=Release&color=blue)](https://github.com/mdhedley/cloud-migration-bridges/releases)
[![CI](https://github.com/mdhedley/cloud-migration-bridges/actions/workflows/pr-layer1-layer2.yml/badge.svg?branch=main)](https://github.com/mdhedley/cloud-migration-bridges/actions/workflows/pr-layer1-layer2.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/mdhedley/cloud-migration-bridges/badge)](https://scorecard.dev/viewer/?uri=github.com/mdhedley/cloud-migration-bridges)
[![Docs & Wasm Portal](https://img.shields.io/badge/Docs_%26_Wasm_Portal-Live-brightgreen.svg)](https://mdhedley.github.io/cloud-migration-bridges/)

**Open-source wire-protocol migration bridges, 5-language progressive compatibility SDKs, composable Terraform modules, and pre-flight assessment tooling for migrating AWS and Microsoft Azure workloads to Google Cloud Platform—fast, safely, and without dead ends.**

> **Latest Release:** [`v0.5.1`](https://github.com/mdhedley/cloud-migration-bridges/releases) — signed multi-arch distroless Go `1.26` bridge images on [GHCR](https://github.com/mdhedley?tab=packages&repo_name=cloud-migration-bridges), standalone `bridge-compass` and `bridge-asl-transpiler` binaries, and the live [Interactive Docs & Wasm Query Portal](https://mdhedley.github.io/cloud-migration-bridges/) (see [`CHANGELOG.md`](CHANGELOG.md)).
>
> **Independent Personal Project:** `cloud-migration-bridges` is an independent personal open-source project and is **not** a Google or Google Cloud project.
>
> Disclaimer: This is a personal project, the views, code and opinions expressed here are my own and do not represent those of my current or past employer.

[![cloud-migration-bridges 30-second walkthrough: scan, run 9 MB distroless bridge, call with unmodified AWS SDK](docs/assets/demo.svg)](https://mdhedley.github.io/cloud-migration-bridges/)

---

## 30-Second Zero-Clone Quickstart (Docker Only)

Try an unmodified AWS DynamoDB wire endpoint on your laptop with **no repository clone, no cloud credentials, and no emulator download** (`aws-dynamodb:v0.5.1` is an 8.98 MB distroless image running in-memory via `BRIDGE_STORE_DRIVER=memory`):

```bash
# 1. Start the 9 MB distroless DynamoDB bridge in-memory (no git clone, no GCP creds)
docker run --rm -d --name ddb-bridge -p 127.0.0.1:8081:8081 \
  -e BRIDGE_LISTEN_ADDR=0.0.0.0:8081 \
  -e AUTH_MODE=WORKLOAD_PASSTHROUGH \
  -e BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH=true \
  -e BRIDGE_STORE_DRIVER=memory \
  -e AUTO_PROVISION_DEV=true \
  ghcr.io/mdhedley/cloud-migration-bridges/aws-dynamodb:v0.5.1

# 2. Send standard DynamoDB PutItem + GetItem wire requests (or point boto3 / AWS CLI at http://127.0.0.1:8081)
curl -fsS http://127.0.0.1:8081/ -H "Content-Type: application/x-amz-json-1.0" -H "X-Amz-Target: DynamoDB_20120810.PutItem" \
  -d '{"TableName":"Orders","Item":{"PK":{"S":"order-1"},"SK":{"S":"v1"},"status":{"S":"SHIPPED"}}}'
curl -fsS http://127.0.0.1:8081/ -H "Content-Type: application/x-amz-json-1.0" -H "X-Amz-Target: DynamoDB_20120810.GetItem" \
  -d '{"TableName":"Orders","Key":{"PK":{"S":"order-1"},"SK":{"S":"v1"}}}'

# 3. Clean up
docker stop ddb-bridge
```

## 60-Second Full-Emulator Quickstarts (Repo Clone)

Run unmodified AWS or Azure SDKs against local GCP emulators and **Stage 1 Go `1.26` bridges** with zero cloud credentials (`AUTH_MODE=WORKLOAD_PASSTHROUGH`, `AUTO_PROVISION_DEV=true`):

- **DynamoDB -> Firestore:** [`examples/quickstart-dynamodb/`](examples/quickstart-dynamodb/README.md) (`http://127.0.0.1:8081`, 5 languages via `./smoke.sh --lang python|typescript|java|dotnet|go`)
- **Cosmos DB NoSQL -> Firestore:** [`examples/quickstart-cosmos/`](examples/quickstart-cosmos/README.md) (native HTTPS `https://127.0.0.1:8082/` + `GET /_explorer/emulator.pem`; always configure **Gateway mode**)
- **SQS & SNS -> Pub/Sub:** [`examples/quickstart-sqs-sns/`](examples/quickstart-sqs-sns/README.md) (`http://127.0.0.1:8083`, standard/FIFO queues, DLQs, SNS filter policies)
- **S3 Advanced -> Cloud Storage:** [`examples/quickstart-s3-advanced/`](examples/quickstart-s3-advanced/README.md) (`http://127.0.0.1:8090`, path-style objects, CRC32 checksums, tagging)
- **Secrets, Config & KMS -> Secret Manager / KMS:** [`examples/quickstart-secrets-kms/`](examples/quickstart-secrets-kms/README.md) (`http://127.0.0.1:8091`, Secrets Manager, SSM, KMS, Key Vault, App Config)
- **GenAI (Bedrock / Azure OpenAI) -> Vertex AI & Model Armor:** [`examples/quickstart-genai/`](examples/quickstart-genai/README.md) (`http://127.0.0.1:8092`, Bedrock Converse, OpenAI Chat/Responses, Model Armor)
- **Unmodified Official-Repo Hero Demos:** [`examples/hero-demos/`](examples/hero-demos/README.md) (`awsdocs/aws-doc-sdk-examples` `dynamodb_item_tracker` and `Azure-Samples/azure-cosmos-db-sql-api-nodejs-todo-app`)

```bash
# Start DynamoDB bridge + Firestore emulator (use --lang <lang> for a single toolchain)
cd examples/quickstart-dynamodb && ./smoke.sh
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

## Pre-Flight Readiness Check (`bridge-compass`)

Scan an existing AWS or Azure repository offline before writing Terraform or deploying a bridge:

```bash
# Option 1: Homebrew (macOS / Linux)
brew install mdhedley/tap/bridge-compass

# Option 2: One-line installer (macOS / Linux, SHA-256 verified)
curl -fsSL https://raw.githubusercontent.com/mdhedley/cloud-migration-bridges/main/scripts/install.sh | sh

# Option 3: Go 1.26+ (or run `make build-compass` in a local checkout -> bin/bridge-compass)
go install github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/cmd/bridge-compass@v0.5.1

# Scan an app repo for API compatibility, scale advisories, and Category 0 native GCP matches
bridge-compass scan /path/to/your-app --format markdown -o readiness.md
```

Additional [`bridge-compass`](tools/bridge-compass/README.md) subcommands support the full migration lifecycle:
- `init-terraform` — scaffolds starter HCL targeting `//terraform/modules/<bridge>`
- `doctor` — runs 6-stage live readiness diagnostics against a deployed sidecar
- `replay` — replays sanitized `bridge.capture.v1` traffic and exports filtered error repros
- `plan-evolution --to-category0` — generates Stage 1 -> Stage 2 -> Stage 3 and Category 0 native GCP graduation checklists

---

## Why `cloud-migration-bridges`?

Rewriting thousands of call sites coupled to proprietary cloud data planes stalls AWS and Azure migrations to Google Cloud for quarters. `cloud-migration-bridges` decouples **cutover day** from **code modernization** using bilingual wire-protocol bridges, offline static readiness scanning, and localhost protocol shims.

### Request Flow & 3-Stage Evolution

```mermaid
flowchart LR
    subgraph App["Application Workload"]
        SDK["Stock AWS / Azure SDK\n(env-var endpoint override)"]
        S2["Optional Stage 2 SDK\n(Wasm querycore + .native)"]
        S3["Stage 3 Native GCP SDK\n(Idiomatic Google Cloud)"]
    end

    subgraph Bridge["Stage 1 Sidecar (127.0.0.1:<port>)"]
        MW["Auth / STS / CPGuard\nSemantics & Bilingual Codec"]
    end

    Store[("Shared Live GCP Resources\n(BILINGUAL_NATIVE Contract — Zero Re-Migration)")]

    SDK -->|"HTTP / HTTPS / AMQP / h2c"| MW
    MW --> Store
    S2 --> Store
    S3 --> Store
    SDK ==>|"Default Path (resources_only)"| S3
    SDK -.->|"Optional Stage 2"| S2 -.->|"Incremental Refactor"| S3
```

---

## Key Architectural Pillars

1. **Zero-Secret Identity & 4-Layer Audit:** Routes stock SDKs via `AWS_ENDPOINT_URL_*` or Azure endpoints across `FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, and `WORKLOAD_PASSTHROUGH` with Cloud Audit attribution.
2. **Bilingual Wire + Native Storage (`BILINGUAL_NATIVE`):** Stage 1 bridges and Stage 2 SDKs read and write idiomatic GCP schemas concurrently with Stage 3 native clients, eliminating data re-migration.
3. **Composable Terraform (`resources_only` Graduation):** Each bridge ships a Git-subpath Terraform module deploying Cloud Run/GKE sidecars or VPC-internal gateways, switching to `resources_only` when retiring bridges.
4. **Tiered Stage 2 SDKs & Go `1.24` Wasm Kernel:** Ships 40 packages (`5` `core` + `35` Tier-A) across 5 languages powered by one canonical Go `1.24` Sans-I/O Wasm kernel. *(Per-language client operation coverage varies by package — partial wrappers such as `.NET` S3/SecretsKms/Blob/DynamoDB and `Go` DynamoDB/S3/SecretsKms/Blob are marked **Preview**; see [`sdks/README.md`](sdks/README.md#per-language-stage-2-maturity--implemented-operation-coverage).)*
5. **Quota & Scaling Mitigations Built In:** Handles Pub/Sub ordering limits, >600s lease heartbeats, recursive 32-ary GCS `Compose` trees, Cloud Run `cpu_idle`, and `singleflight` STS/KMS caching.
6. **Manifest-Driven Tooling & Interactive Portal:** Machine-readable manifests (`manifests/*.manifest.json`) drive `bridge-compass`, Category 0 native GCP steering, and the browser Wasm Query Lab ([`docs/portal/`](docs/portal/index.html)).

---

## Unified 15-Bridge Catalog

All 15 Go `1.26` runtime bridges (plus `bridge-asl-transpiler`), authoritative default ports, GCP targets, migration paths, Terraform modules, specifications, and quickstarts:

| # | Bridge | Port(s) | GCP Target(s) | Migration Path | Terraform Module | Spec | Quickstart / Example |
|---|---|---|---|---|---|---|---|
| 01 | `aws-dynamodb` | `:8081` | **Firestore Enterprise** *(+ Spanner, Bigtable)* | Stage 1 -> Stage 2 Tier-A (`querycore` Wasm) -> Stage 3 | [`aws-dynamodb`](terraform/modules/aws-dynamodb/README.md) | [`01-aws-dynamodb`](docs/specs/tier-1/01-aws-dynamodb.md) | [`quickstart-dynamodb`](examples/quickstart-dynamodb/README.md) · [`hero-demos`](examples/hero-demos/README.md) |
| 02 | `azure-cosmos-nosql` | `:8082` (HTTPS + `emulator.pem`) | **Firestore Enterprise** *(+ Spanner, Bigtable)* | Stage 1 -> Stage 2 Tier-A (`querycore` Wasm) -> Stage 3 | [`azure-cosmos-nosql`](terraform/modules/azure-cosmos-nosql/README.md) | [`02-azure-cosmos-nosql`](docs/specs/tier-1/02-azure-cosmos-nosql.md) | [`quickstart-cosmos`](examples/quickstart-cosmos/README.md) · [`hero-demos`](examples/hero-demos/README.md) |
| 03 | `aws-sqs-sns` | `:8083` | **Cloud Pub/Sub** *(+ Cloud Tasks, Firestore)* | Stage 1 -> Stage 2 Tier-A (`querycore` Wasm) -> Stage 3 | [`aws-sqs-sns`](terraform/modules/aws-sqs-sns/README.md) | [`03-aws-sqs-sns`](docs/specs/tier-1/03-aws-sqs-sns.md) | [`quickstart-sqs-sns`](examples/quickstart-sqs-sns/README.md) |
| 04 | `azure-servicebus-queues` | `:8084`, AMQP `:5672` | **Cloud Pub/Sub** *(+ Cloud Tasks, Firestore Sessions)* | Stage 1 -> Stage 2 Tier-A (`querycore` Wasm) -> Stage 3 | [`azure-servicebus-queues`](terraform/modules/azure-servicebus-queues/README.md) | [`04-azure-servicebus-queues`](docs/specs/tier-1/04-azure-servicebus-queues.md) | — |
| 05 | `aws-eventbridge` | `:8085` | **Eventarc Advanced + Cloud Pub/Sub** | Stage 1 -> Stage 3 (`resources_only`, optional `core`) | [`aws-eventbridge`](terraform/modules/aws-eventbridge/README.md) | [`05-aws-eventbridge`](docs/specs/tier-1/05-aws-eventbridge.md) | — |
| 06 | `azure-eventgrid` | `:8086` | **Eventarc Advanced + Cloud Pub/Sub** | Stage 1 -> Stage 3 (`resources_only`, optional `core`) | [`azure-eventgrid`](terraform/modules/azure-eventgrid/README.md) | [`06-azure-eventgrid`](docs/specs/tier-1/06-azure-eventgrid.md) | — |
| 07 | `aws-kinesis` | `:8087` (`h2c`) | **Cloud Pub/Sub** *(Alt: Managed Kafka)* | Stage 1 -> Stage 3 (`resources_only`, optional `core`) | [`aws-kinesis`](terraform/modules/aws-kinesis/README.md) | [`07-aws-kinesis`](docs/specs/tier-1/07-aws-kinesis.md) | — |
| 08 | `azure-eventhubs` | `:8088`, AMQP `:5673` | **Cloud Pub/Sub** *(Alt: Managed Kafka, GCS/BQ Capture)* | Stage 1 -> Stage 3 (`resources_only`, optional `core`) | [`azure-eventhubs`](terraform/modules/azure-eventhubs/README.md) | [`08-azure-eventhubs`](docs/specs/tier-1/08-azure-eventhubs.md) | — |
| 09 | `azure-blob-storage` | `:8089` | **Cloud Storage (GCS)** | Stage 1 -> Stage 2 Tier-A (6-way sync) -> Stage 3 | [`azure-blob-storage`](terraform/modules/azure-blob-storage/README.md) | [`09-azure-blob-storage`](docs/specs/tier-1/09-azure-blob-storage.md) | — |
| 10 | `aws-s3-advanced` | `:8090` | **Cloud Storage (GCS)** | Stage 1 -> Stage 2 Tier-A (6-way sync) -> Stage 3 | [`aws-s3-advanced`](terraform/modules/aws-s3-advanced/README.md) | [`10-aws-s3-advanced`](docs/specs/tier-1/10-aws-s3-advanced.md) | [`quickstart-s3-advanced`](examples/quickstart-s3-advanced/README.md) |
| 11 | `secrets-config-kms` | `:8091` | **Secret Manager + Parameter Manager + Cloud KMS** | Stage 1 -> Stage 2 Tier-A (6-way sync) -> Stage 3 | [`secrets-config-kms`](terraform/modules/secrets-config-kms/README.md) | [`11-secrets-config-kms`](docs/specs/tier-1/11-secrets-config-kms.md) | [`quickstart-secrets-kms`](examples/quickstart-secrets-kms/README.md) |
| 12 | `serverless-runtime-shims` | `:8080`, Lambda `:9001` | **Cloud Run + Cloud Run Functions + Eventarc** | Stage 1 shim -> Stage 3 (`resources_only`, optional `core`) | [`serverless-runtime-shims`](terraform/modules/serverless-runtime-shims/README.md) | [`12-serverless-runtime-shims`](docs/specs/tier-1/12-serverless-runtime-shims.md) | — |
| T2-01 | `genai-bedrock-aoai` | `:8092` | **Vertex AI Model Garden + Model Armor** | Stage 1 -> Stage 3 (`resources_only`, optional `core`) | [`genai-bedrock-aoai`](terraform/modules/genai-bedrock-aoai/README.md) | [`01-genai-bedrock-aoai`](docs/specs/tier-2/01-genai-bedrock-aoai.md) | [`quickstart-genai`](examples/quickstart-genai/README.md) |
| T2-02 | `workflows-stepfunctions` | `:8093` (+ `bridge-asl-transpiler`) | **Cloud Workflows** *(+ Cloud Tasks)* | Stage 1 + ASL transpiler -> Stage 3 (`resources_only`) | [`workflows-stepfunctions`](terraform/modules/workflows-stepfunctions/README.md) | [`02-workflows-stepfunctions`](docs/specs/tier-2/02-workflows-stepfunctions.md) | — |
| T2-03 | `identity-cognito-entra` | `:8094` | **Cloud Identity Platform** *(+ Blocking Functions, Firestore)* | Stage 1 -> Stage 3 (`resources_only`, optional `core`) | [`identity-cognito-entra`](terraform/modules/identity-cognito-entra/README.md) | [`03-identity-cognito-entra`](docs/specs/tier-2/03-identity-cognito-entra.md) | — |

See also the [Tier-2 Master Architectural Overview](docs/specs/tier-2/roadmap-genai-workflows-identity.md) and [`bridges/README.md`](bridges/README.md).

---

## Repository Layout

```text
.
├── bridges/                 # Go 1.26 Stage 1 wire bridges (15 bridges + bridge-asl-transpiler, bridgecore, querycore)
├── tools/bridge-compass/    # Go 1.26 pre-flight scanner, init-terraform, doctor, replay & evolution CLI
├── sdks/                    # Stage 2 SDKs (Python, TS, Java, .NET, Go — 40 packages) + bridge-kernel.wasm
├── terraform/modules/       # 15 composable GCP bridge Terraform modules + _shared core
├── examples/                # 60-second local quickstarts (6 bridges) + unmodified hero-demos
├── manifests/               # Compatibility manifests (schema.json, tier-a-parity.json, *.manifest.json)
├── docs/                    # Architecture guides, Tier-1/2 specs, playbooks, portal/ & AGENT_ADOPTION.md
├── conformance/             # Golden vectors, mockgcp, query/crypto/chaos/storage/framework/cohort test suites
├── scripts/                 # Portal generator, Wasm kernel build script, Tier-A parity & PR checks
└── infra/                   # Optional keyless OIDC, TTL Reaper, and budget-guardrail CI bootstrap
```

---

## Documentation & Specification Index

- [**Documentation Hub (`docs/README.md`)**](docs/README.md) &middot; [**Interactive Docs & Live Wasm Portal (`docs/portal/`)**](docs/portal/index.html) — Multi-section docs portal with an API comparator and in-browser `bridge-kernel.wasm` query translator (`python3 -m http.server --directory docs/portal 8000` or `https://mdhedley.github.io/cloud-migration-bridges/`).

### 1. Research & Gap Analysis
- [**Review of Migration Bridges at AWS & Lessons for GCP**](docs/research/01-aws-migration-bridges-analysis.md) — Lessons from bilingual wire-protocol engines, DocumentDB/Keyspaces, Lambda Web Adapter, and static readiness scanners.
- [**AWS & Azure -> GCP Platform Gap Analysis & Master Catalog**](docs/research/02-platform-gap-analysis-and-catalog.md) — Separates **Category 0** native GCP services (Firestore MongoDB compatibility, Bigtable Cassandra proxy, Managed Kafka, Memorystore) from **Tier-1** and **Tier-2** bridges.

### 2. Core Architecture & Engineering Guides
- [**01 — System Architecture**](docs/architecture/01-system-architecture.md) — Multi-protocol Go router (JSON, Smithy CBOR, XML, REST, AMQP 1.0), Identity & Audit engine, Control-Plane Guard, and OpenTelemetry.
- [**02 — The 3-Stage Evolution Model & Bilingual Contract**](docs/architecture/02-three-stage-evolution-model.md) — Stage 1 -> Stage 2 (5 languages + `.native`) -> Stage 3 progression and `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE` codecs.
- [**03 — Terraform Modules & Deployment Topologies**](docs/architecture/03-terraform-and-deployment-topologies.md) — Cloud Run multi-container sidecar, GKE native sidecar, and VPC-internal Cloud Run patterns.
- [**04 — Scaling Concerns, Quotas & Performance Guide**](docs/architecture/04-scaling-and-performance-guide.md) — Bottleneck analysis, GCP service limits, performance budgets (`<1.2ms` p99 sidecar overhead), and mitigations.
- [**05 — `bridge-compass` CLI & Conformance Testing**](docs/architecture/05-bridge-compass-and-conformance.md) — Static compatibility scanner design, `doctor`/`replay`, and cross-stage bilingual round-trip gates.
- [**06 — Identity, Principal Attribution & Cloud Audit Architecture**](docs/architecture/06-identity-and-audit-architecture.md) — `FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, `WORKLOAD_PASSTHROUGH`, and 4-layer Cloud Audit Logs attribution.
  - [**Identity Federation Setup Guide (GCP, AWS & Azure)**](docs/playbooks/identity-federation-setup.md) — Terraform and CLI setup across Google Cloud, Microsoft Entra ID, and AWS.
- [**07 — 3-Layer Testing Strategy, Reference App Cohort & CI FinOps**](docs/architecture/07-testing-strategy-and-cost-governance.md) — Layer 1/2 local unit, emulator/`mockgcp`, and unmodified ORM conformance, plus Layer 3 live-GCP cohort testing (`<$5/mo`, TTL Reaper, `$25/mo` billing kill-switch).
- [**08 — Platform Drift Defense, Semantic Fidelity & Day-2 Production Resilience**](docs/architecture/08-platform-drift-and-production-resilience.md) — Spec locks, weekly polyglot SDK wire canaries, `BRIDGE_SEMANTIC_MODE=strict`, `X-Bridge-Error-Origin`, `SIGTERM` drain, and differential query pushdown verification.
- [**09 — Adversarial Battle-Testing, Concurrency Chaos & Conformance Gauntlets**](docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) — SigV4/SAS crypto differential fuzzing, linearizability/lease chaos, S3/GCS storage gauntlets, protocol split-frame torture, and `BILINGUAL_NATIVE` round-trip fuzzing.
- [**10 — Maintainer Automation, Upstream Drift Repair, Two-Mode Tier-A Parity & Go 1.24 Wasm Kernel OS**](docs/architecture/10-maintainer-automation-drift-and-triage-os.md) — Path-filtered CI gates, PR decision cards, upstream AST/grammar drift pinning, Go `1.24` Sans-I/O Wasm kernel architecture, and two-mode Tier-A parity verification.
- [**11 — Strict GenAI Model Garden Routing, Published Translation Table & Zero-Forced-Migration**](docs/architecture/11-genai-model-garden-routing-spec.md) — 4-tier routing for `genai-bedrock-aoai` (Claude `:rawPredict`, OpenAI `/publishers/openai/v1/responses`, direct Gemini pass-through, and fail-closed strict rejections).
- [**Execution Plan & Open-Source Launch Roadmap**](docs/plan/execution-and-oss-launch-plan.md) — Engineering architecture alignment, release channels, SLSA supply-chain security, and OSS launch readiness checklist.

### 3. Workspaces & Operational Suites
- [`manifests/`](manifests/) — JSON Schema ([`schema.json`](manifests/schema.json)) + per-bridge compatibility manifests consumed by `bridge-compass`.
- [`bridges/`](bridges/README.md) — Stage 1 Go `1.26` wire-protocol bridge workspace, `bridgecore`, and Sans-I/O `bridges/pkg/querycore/`.
- [`sdks/`](sdks/README.md) — Optional Stage 2 SDK workspace (Python, TypeScript, Java, .NET, Go; `40` packages: `5` `core` + `35` Tier-A).
- [`terraform/`](terraform/README.md) — Composable GCP Terraform module catalog.
- [`tools/bridge-compass/`](tools/bridge-compass/README.md) — Pre-migration compatibility assessment, diagnostics, replay, and Category 0 evolution CLI.
- [`examples/`](examples/hero-demos/README.md) — Six 60-second local quickstarts and unmodified official-repo hero demos.
- [`conformance/`](conformance/README.md) — 3-layer test harness covering golden vectors, emulators/`mockgcp`, 5-language frameworks, chaos/crypto gauntlets, and live-GCP cohort apps.
- [`infra/ci-bootstrap/`](infra/ci-bootstrap/README.md) — Optional keyless OIDC, TTL Reaper, and budget-guardrail Terraform bootstrap across GCP, AWS, Azure, and GitHub Actions.

---

## Community & Governance

- **License:** [Apache License 2.0](LICENSE) ([`NOTICE`](NOTICE) · [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md))
- **Changelog:** [CHANGELOG.md](CHANGELOG.md)
- **Contributing:** [CONTRIBUTING.md](CONTRIBUTING.md)
- **Governance:** [GOVERNANCE.md](GOVERNANCE.md)
- **Code of Conduct:** [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)
- **Support:** [SUPPORT.md](SUPPORT.md)
- **Security & Threat Model:** [SECURITY.md](SECURITY.md)
- **Roadmap:** [ROADMAP.md](ROADMAP.md)

*Disclaimer: `cloud-migration-bridges` is an independent open-source interoperability project. Amazon Web Services (AWS), Microsoft Azure, Google Cloud Platform (GCP), and related service names are trademarks of their respective owners, referenced strictly to describe protocol and API compatibility.*

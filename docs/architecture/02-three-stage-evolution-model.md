# The 3-Stage Evolution Model & Bilingual Storage Contract

## 1. Philosophy: Migration Without Dead Ends

Traditional compatibility proxies trap engineering teams in a painful dilemma:
- Either stay on the proxy forever (paying perpetual translation CPU/memory overhead and missing out on target-cloud native features), **or**
- Perform a second "mini-migration" later because the proxy stored data inside an opaque compatibility blob that native GCP SDKs cannot read cleanly.

`cloud-migration-bridges` eliminates that dead end by coupling a **Stage 1 &rarr; Stage 3 (`resources_only`) Default Evolution Path** (with **Stage 2** as an optional accelerator) and a **bilingual wire-plus-native `BILINGUAL_NATIVE` Data & Message Contract**.

> **Default Path & Tiered Stage 2 Strategy:** For stateless, event-driven, and low-call-density workloads (**Tier-B**: `aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`, plus **Tier-2**: `genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`), **`Stage 1` (`sidecar_spec`) &rarr; `Stage 3` (`resources_only`)** is the default recommended path (with shared `Stage2SDKConfig` + `Stage2Envelope` helpers folded into `sdks/*/core` when typed `stage2_sdk_config` binding and `.native` / `with_audit_actor(...)` are desired—zero separate Tier-B/Tier-2 Stage 2 wrapper packages). Rich hand-crafted **Tier-A** Stage 2 wrapper SDKs cover the **7 stateful Tier-A bridges** (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`, `azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`) across 5 languages (`35` Tier-A packages + `5` shared `core` packages = **40 published packages total**). Whenever Google Cloud ships GA native compatibility (**Category 0**), manifests set `lifecycleStatus: "maintenance_category0_available"` + `category0Target`, and `bridge-compass plan-evolution --to-category0` generates the native graduation checklist backed by a 12-month / 2-minor-release SLA.

```mermaid
flowchart TD
    subgraph Stage1["Stage 1: Drop-In Wire Bridge (Zero-Code Cutover)"]
        S1App["Unmodified App Code\n(boto3 / @aws-sdk / Azure.*)"]
        S1Proxy["Go Wire-Protocol Sidecar\n(127.0.0.1)"]
        S1App -->|"HTTP / AMQP"| S1Proxy
    end

    subgraph Stage2["Stage 2: Source-Compatible Wrapper SDK (Retire Sidecar)"]
        S2App["Drop-In Stage 2 Client\n(Python, TS, Java, C#, Go)\n+ .native Escape Hatch"]
    end

    subgraph Stage3["Stage 3: Full Native GCP Implementation"]
        S3App["Idiomatic Google Cloud SDK\n(Spanner SQL, Firestore Pipelines,\nPub/Sub Streaming, GCS gRPC)"]
    end

    subgraph LiveGCP["Shared Live GCP Backing Resource (Zero ETL Between Stages!)"]
        Store[("Bilingual Native Schema / Topic / Bucket\n(Firestore | Spanner | Bigtable | Pub/Sub | GCS)")]
    end

    S1Proxy -->|"gRPC (BILINGUAL_NATIVE)"| Store
    S2App -->|"Direct In-Process gRPC"| Store
    S3App -->|"Direct Native gRPC"| Store

    Stage1 -.->|"Rolling Deploy:\nSwap Import & Drop Sidecar"| Stage2
    Stage2 -.->|"Method-by-Method Refactor\nvia client.native"| Stage3
```

---

## 2. Detailed Breakdown of the Three Stages

### 2.1 Stage 1: Zero-Code Wire-Protocol Bridge (Initial Cutover)

- **Code Changes Required:** **Zero lines of application code.**
- **Configuration:** Inject `AWS_ENDPOINT_URL_<SERVICE>` or Azure connection-string environment variables via Terraform and attach the Go bridge sidecar container (`127.0.0.1:<port>`).
- **When to Use:**
  - Immediate datacenter/cloud exit deadlines;
  - Third-party COTS binaries, closed-source agents, or legacy services where modifying source code is risky or slow;
  - Complex framework ecosystems (e.g., KCL, MassTransit, Spring Cloud AWS) during initial GCP stabilization.
- **Trade-offs:** Adds ~0.4–1.5ms localhost serialization overhead and ~32–64 MB sidecar memory per pod; restricts application to the source cloud's API semantics.

### 2.2 Stage 2: Source-Compatible Wrapper Libraries (5 Languages + `.native` Escape Hatch)

Once workloads are running stably on GCP, teams can eliminate the sidecar container and HTTP/AMQP serialization hop for supported operations by adopting the Stage 2 library in any of our **5 supported languages** *(see [`sdks/README.md`](../../sdks/README.md#per-language-stage-2-maturity--implemented-operation-coverage) and `manifests/*.manifest.json` for exact per-language GA vs. Preview client operation coverage; partial `.NET` and `Go` wrappers are marked **Preview** and pair with `.native` or Stage 1 sidecars for uncovered operations)*:

- **Python** (`cloud-migration-bridges-core`, `cloud-migration-bridges-aws-dynamodb`, `cloud-migration-bridges-azure-cosmos-nosql`, `cloud-migration-bridges-aws-sqs-sns`, `cloud-migration-bridges-azure-servicebus`, ...)
- **TypeScript / Node.js** (`@cloud-migration-bridges/core`, `@cloud-migration-bridges/aws-dynamodb`, `@cloud-migration-bridges/azure-cosmos-nosql`, `@cloud-migration-bridges/aws-sqs-sns`, `@cloud-migration-bridges/azure-servicebus`, ...)
- **Java** (`io.github.mdhedley:core`, `io.github.mdhedley:aws-dynamodb`, `io.github.mdhedley:azure-cosmos-nosql`, `io.github.mdhedley:aws-sqs-sns`, `io.github.mdhedley:azure-servicebus`, ...)
- **C# / .NET** (`CloudMigrationBridges.Core`, `CloudMigrationBridges.Aws.DynamoDb`, `CloudMigrationBridges.Azure.Cosmos`, `CloudMigrationBridges.Aws.SqsSns`, `CloudMigrationBridges.Azure.ServiceBus`, ...)
- **Go** (`github.com/mdhedley/cloud-migration-bridges/sdks/go/...` — directly importing the exact same `bridges/pkg/querycore` and `bridgecore` translation packages in-process at `0 µs` overhead!)

#### Key Capabilities of Stage 2 Libraries

1. **Drop-In Method & Type Signatures:**
   Matches the idiomatic client classes, request/response builders, pagination iterators, and exception hierarchies of the official AWS/Azure SDKs (`boto3` Table/Client, AWS SDK v3 `SendCommand`, Java v2 `DynamoDbClient`, .NET `ServiceBusClient` / `CosmosClient` / `BlobServiceClient`).
2. **Direct In-Process gRPC to GCP:**
   Uses official native Google Cloud SDKs (`google-cloud-*`, `@google-cloud/*`, `Google.Cloud.*`) directly inside the application process—removing loopback HTTP/XML/AMQP marshaling, cutting CPU/memory overhead, and simplifying container deployments back to a single container.
3. **The `.native` Progressive Escape Hatch:**
   Every Stage 2 client exposes the underlying initialized, authenticated native GCP client via a typed `.native` property (`client.native` / `client.getNativeClient()` / `client.NativeClient`). Developers can keep 95% of legacy CRUD/queue operations untouched while writing *new* features (e.g., a Spanner SQL join, Firestore vector search, or GCS gRPC direct read) on the exact same connection pool!
4. **In-Process Federated Identity & Non-Repudiable User Audit (`with_audit_actor`):**
   Preserves end-user Cloud Audit Logs attribution after retiring the Stage 1 sidecar—supporting both per-call GCP Workforce/Workload Identity Federation token exchange (`sts.googleapis.com` cached in-process) and verified OIDC actor propagation (`X-Goog-Request-Reason`, GCS `x-goog-custom-audit-actor`, Spanner `RequestTag`). See [`06-identity-and-audit-architecture.md`](06-identity-and-audit-architecture.md).

#### Concrete Cross-Language Progression Example (DynamoDB → Firestore / Spanner)

```python
# STAGE 1 (Python - Zero Code Change):
# Uses unmodified boto3 + AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081
import boto3
ddb = boto3.resource("dynamodb").Table("Orders")
item = ddb.get_item(Key={"pk": "ORD#1001", "sk": "META"})["Item"]

# STAGE 2 (Python - Drop-In Stage 2 Client + .native Escape Hatch, No Sidecar!):
from cloud_migration_bridges.aws import dynamodb
ddb = dynamodb.Table("Orders", backend="spanner", instance="prod", database="commerce")
# Legacy code continues working unchanged:
item = ddb.get_item(Key={"pk": "ORD#1001", "sk": "META"})["Item"]
# New feature uses native Cloud Spanner SQL on the EXACT SAME live table:
with ddb.native.snapshot() as snap:
    rows = snap.execute_sql("SELECT pk, total_cents FROM Orders WHERE status = @s", params={"s": "OPEN"})

# STAGE 3 (Python - Pure Native Google Cloud SDK):
from google.cloud import spanner
db = spanner.Client().instance("prod").database("commerce")
```

```csharp
// STAGE 2 (C# / .NET - Azure Service Bus Wrapper + .NativeClient Escape Hatch):
// Replaces: using Azure.Messaging.ServiceBus;
using CloudMigrationBridges.Azure.ServiceBus;

await using var client = new ServiceBusClient(
    new GcpServiceBusOptions { ProjectId = "my-gcp-prod", Mode = SchemaMode.BilingualNative });

ServiceBusSender sender = client.CreateSender("orders-topic");
await sender.SendMessageAsync(new ServiceBusMessage(BinaryData.FromObjectAsJson(order)) {
    SessionId = order.CustomerId,
    Subject = "OrderCreated"
});

// Incremental Stage 3 access to underlying Google.Cloud.PubSub.V1.PublisherClient:
PublisherClient nativePublisher = sender.NativeClient;
```

### 2.3 Stage 3: Full Native GCP Implementation

When a team is ready to retire AWS/Azure idioms completely in a microservice (or builds net-new greenfield consumers), they use standard `@google-cloud/*` / `Google.Cloud.*` SDKs directly against the existing tables, topics, and buckets—unlocking capabilities that have no AWS/Azure 1:1 equivalent (Spanner Graph & distributed SQL joins, Firestore real-time listeners & vector search, BigQuery federated zero-ETL external tables, Pub/Sub BigQuery/GCS direct subscriptions).

---

## 3. Data & Message Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

To guarantee seamless **concurrent interoperability** across Stage 1, Stage 2, and Stage 3 microservices, every bridge implements a dual-mode codec controlled per resource/table/topic via configuration (`SCHEMA_MODE=BILINGUAL_NATIVE` by default, or `SCHEMA_MODE=STRICT_ENVELOPE`).

### 3.1 Mode A: `BILINGUAL_NATIVE` (Default Recommended)

Payloads are stored as **first-class, idiomatic GCP records, objects, and messages**. Source-specific metadata that has no direct native field is stored in a non-intrusive reserved companion attribute/column (`_bridge_meta` or `x-bridge-*` attributes) which native Stage 3 clients can safely ignore:

| Bridge Pillar | `BILINGUAL_NATIVE` Representation in GCP | How Stage 3 Native GCP Clients Use It Directly |
|---|---|---|
| **NoSQL (`aws-dynamodb`, `azure-cosmos-nosql`)** | **Firestore:** Native top-level document fields (`string`, `int64`, `double`, `bool`, `bytes`, `map`, `array`, `timestamp` for TTL) + optional `_bridge_types` map *only* for non-JSON types (e.g., distinguishing DynamoDB String Set `SS` from List `L`).<br>**Spanner:** Native typed key/GSI columns + `JSON` body column (or explicit typed columns) + native `TIMESTAMP` TTL row deletion policy. | Native Firestore queries, BigQuery Firestore/Spanner federated queries, and Spanner SQL (`JSON_VALUE(doc, '$.status')` or typed columns) work out-of-the-box with zero deserialization! |
| **Messaging (`aws-sqs-sns`, `azure-servicebus`, `eventbridge`, `eventgrid`, `kinesis`, `eventhubs`)** | **Pub/Sub:** Raw application message body placed directly in `PubsubMessage.data` (no wrapper JSON envelope!). Source message attributes, correlation IDs, `Subject`/`DetailType`, and content types mapped to standard `PubsubMessage.attributes` (`ce-type`, `ce-source`, `sqs.attr.<name>`, `sb.correlation_id`). Ordering keys mapped to `PubsubMessage.ordering_key`. | Native GCP Cloud Run Eventarc triggers, Dataflow streaming pipelines, and Pub/Sub BigQuery/Cloud Storage subscriptions ingest raw `data` payloads directly without unwrapping proxy envelopes! |
| **Object Storage (`azure-blob-storage`, `aws-s3-advanced`)** | **Cloud Storage:** Raw object bytes stored directly at `<container-or-bucket>/<blob-key>`. S3 Object Tags and Azure `x-ms-meta-*` / Blob Tags mapped to native GCS `Object.metadata` (`s3-tag-<k>`, `<meta-k>`). | Native GCS gRPC readers, BigLake/BigQuery Object Tables, Vertex AI training jobs, and Cloud CDN serve the exact objects directly. |
| **Secrets & Config (`secrets-config-kms`)** | **Secret Manager:** Raw UTF-8 `SecretString` or raw binary `SecretBinary` stored directly as the GCP `SecretVersion` payload; staging labels mapped to Secret Manager Version Aliases. | Native GCP Cloud Run secret volume/env mounts (`value_from.secret_key_ref`) inject the secret directly into Stage 3 containers! |

### 3.2 Mode B: `STRICT_ENVELOPE` (Opt-In High-Fidelity Escape Hatch)

In rare workloads where 100% lossless round-tripping of exotic source types outweighs native GCP readability, operators can set `SCHEMA_MODE=STRICT_ENVELOPE` on specific tables, queues, or keys:

| Edge Case | Why `BILINGUAL_NATIVE` Approximates | What `STRICT_ENVELOPE` Does Instead |
|---|---|---|
| **DynamoDB 38-digit `Number` (`N`) on Firestore** | Firestore native numbers are 64-bit `int64` / IEEE-754 `float64` (~15–17 decimal digits); Spanner `NUMERIC` supports 38 digits natively, but Firestore does not. | Stores exact DynamoDB `AttributeValue` tagged AST (`{"N": "123456789012345678901234567890.12345678"}`) alongside indexed sortable byte-encoded key fields. |
| **AWS KMS Keyless `Decrypt(CiphertextBlob)`** | Cloud KMS `Decrypt` requires knowing which `CryptoKey` encrypted the blob, whereas AWS KMS embeds key metadata inside `CiphertextBlob`. | Prepends a compact versioned binary envelope header (`GCPKMS\x01<key-id-len><key-alias><raw-kms-ciphertext>`) so keyless `Decrypt` works across multi-key estates. *(In `BILINGUAL_NATIVE`, single-key workloads can pass raw Cloud KMS ciphertext using a configured default key).* |
| **Azure Service Bus Complex AMQP Typed Annotations** | Pub/Sub `attributes` are `map<string, string>` (max 256 keys, 1 KB value). | Encodes a UTF-8 JSON envelope (`{"body_b64": "...", "properties": {...}, "app_props": {...}}`) with Pub/Sub attribute `_bridge_envelope=strict` so typed `application-properties`, broker properties, binary bodies, and `>1 KB` header values round-trip losslessly across Stage 1 and Stage 2. |

> **Migration Guidance:** Even when `STRICT_ENVELOPE` is enabled for a single high-precision table, all other tables and topics in the same application can remain `BILINGUAL_NATIVE`. Stage 2 wrapper SDKs support reading and writing both modes transparently.

---

## 4. SDK Architecture Across All 5 Supported Languages

Supporting **Python, TypeScript/Node.js, Java, C#/.NET, and Go** uniformly without 5x maintenance drift requires disciplined architecture:

1. **Shared Specification & Golden Test Vectors (`conformance/vectors/`):**
   Every expression grammar (DynamoDB Expressions, Cosmos SQL subset), error mapping, key encoding, and `BILINGUAL_NATIVE` / `STRICT_ENVELOPE` payload transformation is defined via language-neutral YAML/JSON golden test vectors run across `pytest`, `vitest`, `JUnit 5`, `xUnit`, and `go test`.
2. **Native Idiomatic gRPC Transport + Shared Go `1.24` Sans-I/O Wasm Kernel:**
   Each Stage 2 SDK uses that language's **official first-party Google Cloud gRPC SDK** for network transport, while eliminating 5× query/filter parser drift via a two-mode Tier-A parity model:
   - **4 Query & Filter Bridges (`aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`):** All expression, PartiQL, Cosmos SQL, OData, JSON Patch, SNS Filter, and Service Bus SQL compilers/evaluators live once in pure Go `1.24` (`bridges/pkg/querycore/`). Stage 1 Go bridges and Stage 2 Go SDKs import `querycore` natively (`0 µs` overhead); Python (`wasmtime`), TypeScript (`node:wasi` + `WebAssembly`), Java (`wasmtime-java` + Chicory AOT fallback), and .NET (`Wasmtime`) embed one deterministic `sdks/wasm/bridge-kernel.wasm` in `sdks/*/core` with scratch-buffer ABI, `batchcodec`, AST LRU cache, and `KernelPool` (`make bench-wasm`).
   - **3 Streaming & Crypto Bridges (`azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms`):** Thin native wrappers verified by 6-way golden parity (`scripts/check_tier_a_parity.py`).
   - **Tier-B & Tier-2 Services (`aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`, `genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`):** Graduate directly from Stage 1 Go Gateways to Stage 3 native GCP (using `Stage2SDKConfig` / `Stage2Envelope` in `sdks/*/core` when needed). Together, the 7 stateful Tier-A bridges across 5 languages (`35` packages) plus `5` `core` packages yield **40 published packages total**.
3. **Drop-In Package Naming & Dependency Isolation:**
   Each bridge is published as an independent micro-package (e.g., `@cloud-migration-bridges/aws-sqs` only pulls `@google-cloud/pubsub`, never `@google-cloud/spanner`), keeping serverless bundle sizes minimal.

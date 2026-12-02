# AWS & Azure to GCP Platform Gap Analysis & Service Bridge Catalog

## 1. Methodology: Filtering True Lock-In Gaps from Native GCP Capabilities

Not every AWS or Azure service requires a custom migration bridge. Building a custom wire proxy where Google Cloud already provides a first-party, wire-compatible managed interface introduces unnecessary operational overhead and latency.

We classify every major AWS and Azure workload dependency into three categories:

- **Category 0 — Native / First-Party GCP Compatibility (No Custom Bridge Needed):** GCP already speaks the exact wire protocol natively or provides an official supported proxy/interface. Teams should migrate directly via Terraform.
- **Tier 1 — Core Proprietary Lock-In Bridges (12 Full Specifications):** High-adoption AWS and Azure services with proprietary wire protocols (`X-Amz-Target`, Smithy CBOR, Query/XML, Azure REST `x-ms-version`, Microsoft AMQP 1.0 extensions, or serverless runtime APIs) that block lift-and-shift migrations to GCP.
- **Tier 2 — Extended Ecosystem Bridges (3 Full Specifications, Implemented):** High-value GenAI inference/Model Garden routing, state-machine workflows, and customer identity bridges (`genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`).

---

## 2. Category 0: Services Already Covered by Native GCP Compatibility

Before deploying a `cloud-migration-bridges` artifact, verify whether the source workload falls into Category 0:

| Domain | AWS Source | Azure Source | Native GCP Target & Wire Compatibility | Remaining Gap? |
|---|---|---|---|---|
| **Relational PostgreSQL / MySQL** | RDS / Aurora (PG, MySQL) | Azure Database for PG / MySQL | **AlloyDB for PostgreSQL**, **Cloud SQL**, **Spanner PostgreSQL Interface** | None (standard PG/MySQL wire protocols; migrate data via DMS). |
| **SQL Server** | RDS for SQL Server (TDS) / T-SQL-on-PG Bridges | Azure SQL Database / Managed Instance | **Cloud SQL for SQL Server** | None for lift-and-shift TDS; T-SQL → PG requires schema refactoring. |
| **MongoDB Wire Protocol** | Amazon DocumentDB | Azure Cosmos DB for MongoDB (RU & vCore) | **Firestore with MongoDB Compatibility** (GA) | None — native MongoDB wire protocol (`mongosh` / standard drivers) with up to 16 MiB docs, text/geo search, and TTL. |
| **Apache Cassandra CQL** | Amazon Keyspaces | Azure Cosmos DB for Apache Cassandra | **Cloud Bigtable** + official `cassandra-bigtable-proxy` / Java CQL client | Minimal (UDTs/tuples require schema mapping; proxy + ZDM already maintained by Google). |
| **In-Memory Cache** | ElastiCache / MemoryDB (Redis/Valkey/Memcached) | Azure Cache for Redis / Managed Redis | **Memorystore for Valkey**, **Memorystore for Redis Cluster**, **Memorystore for Memcached** | None (native RESP2/RESP3 & Memcached wire protocols). |
| **Apache Kafka** | Amazon MSK | Azure Event Hubs (*Kafka Endpoint*) | **Google Cloud Managed Service for Apache Kafka** | None when apps already use standard Kafka clients (`librdkafka`, Kafka Java/Go/Python). *Note: Native Event Hubs AMQP/SDK apps require Tier-1 Bridge 08.* |
| **Containers & Kubernetes** | EKS, ECS, Fargate, App Runner | AKS, Azure Container Apps, App Service Containers | **GKE (Autopilot/Standard)**, **Cloud Run** | Compute container contract is standard OCI; *service integrations* inside containers use Tier-1 bridges below. |
| **Basic S3 XML CRUD (Static HMAC)** | Amazon S3 (simple `GET`/`PUT` with static keys) | *N/A (Azure Blob has NO native GCS interop)* | **Cloud Storage XML API** (`storage.googleapis.com` + HMAC keys) | **Yes for Enterprise AWS:** Breaks on IAM/Workload Identity (no static HMAC), `aws-chunked` trailing checksums, `DeleteObjects` batch XML, Object Tagging, and S3 Notifications → covered by **Bridge 10**. |

---

## 3. Cross-Platform Capability & Wire-Protocol Gap Analysis

The matrix below details the exact architectural and semantic mismatches between AWS, Azure, and GCP across the six core proprietary lock-in domains:

### 3.1 NoSQL Key-Value, Wide-Column & Document Stores

| Capability / Contract | AWS DynamoDB | Azure Cosmos DB (NoSQL & Table) | GCP Native Surface (Firestore / Spanner / Bigtable) | Key Bridge Translation Challenge |
|---|---|---|---|---|
| **Wire Protocol** | HTTP POST `X-Amz-Target: DynamoDB_20120810.*` (`application/x-amz-json-1.0` & Smithy CBOR) + `x-amz-crc32` header | HTTPS REST `dbs/{db}/colls/{coll}/docs` (`x-ms-version`) & OData Table REST | gRPC + Protobuf (`google.firestore.v1`, `google.spanner.v1`, `google.bigtable.v2`) | Must parse proprietary JSON/SQL/expression ASTs and synthesize exact response headers (`x-amz-crc32`, `x-ms-request-charge`, `_etag`). |
| **Query & Mutation Dialect** | `KeyConditionExpression`, `FilterExpression`, `UpdateExpression` (`SET`, `ADD`, `DELETE`), PartiQL | Cosmos SQL (`SELECT * FROM c WHERE ARRAY_CONTAINS(...)`), JSON Patch, OData `$filter` | Firestore structured queries / pipelines, Spanner GoogleSQL, Bigtable RowFilters/SQL | Requires deterministic AST compilers translating DynamoDB Expressions & Cosmos SQL into native Firestore/Spanner queries. |
| **Numeric & Set Types** | 38-digit decimal `N`, `SS` (String Set), `NS` (Number Set), `BS` (Binary Set) | IEEE-754 JSON numbers, arrays, arbitrary nested JSON | Firestore `int64`/`float64`/`array`/`map`/`bytes`; Spanner `NUMERIC` (38 digits)/`FLOAT64`/`JSON` | `BILINGUAL_NATIVE` maps clean types natively; `STRICT_ENVELOPE` preserves 38-digit precision on Firestore when required. |
| **Concurrency & Conditional Writes** | `ConditionExpression` (`attribute_not_exists(...)`, comparisons) → `ConditionalCheckFailedException` | Optimistic concurrency via `_etag` + `If-Match` → `412 PreconditionFailed` | Firestore document preconditions (`updateTime` / transactions); Spanner read-write ACID transactions | Must enforce atomic read-evaluate-write conditions and return exact per-item `CancellationReasons` in `TransactWriteItems` / `TransactionalBatch`. |
| **Change Data Capture (CDC)** | DynamoDB Streams (`ShardIterator`, `NEW_AND_OLD_IMAGES`, 24h retention) | Cosmos DB Change Feed (`A-IM: Incremental feed`, ETag/LSN continuation) | Firestore Eventarc / Change Streams, Spanner Change Streams, Bigtable Change Streams | Bridges must expose pollable stream/feed endpoints or Eventarc push shims for downstream consumers. |

### 3.2 Messaging Queues, Pub/Sub & Event Buses

| Capability / Contract | AWS (SQS, SNS, EventBridge) | Azure (Service Bus, Queue Storage, Event Grid) | GCP Native Surface (Pub/Sub, Cloud Tasks, Eventarc) | Key Bridge Translation Challenge |
|---|---|---|---|---|
| **Wire Protocol** | SQS JSON 1.0 (`AmazonSQS.*`) + Legacy Query/XML; SNS Query/XML; EventBridge JSON 1.1 (`AWSEvents.*`) | Service Bus **AMQP 1.0** (TCP 5671/5672 & WebSockets + `$cbs`/`$management`) + REST; Queue Storage XML REST; Event Grid REST/CloudEvents | Pub/Sub gRPC/REST, Eventarc CloudEvents v1.0, Cloud Tasks gRPC/REST | Supporting both SQS JSON + XML, and terminating stateful **AMQP 1.0** links/sessions for Azure `.NET`/Java SDKs (`Azure.Messaging.ServiceBus`, MassTransit). |
| **Visibility Timeout / Peek-Lock** | SQS `VisibilityTimeout` up to **12 hours**; mutable via `ChangeMessageVisibility(0..43200)` | Service Bus `PeekLock` + `RenewLock` (`$management`); Queue Storage `popreceipt` up to **7 days** | Pub/Sub `ackDeadlineSeconds` capped at **10 minutes (600s)** per extension | Bridge must maintain lightweight `ReceiptHandle`/`LockToken` → `ack_id` mapping and auto-heartbeat/extend Pub/Sub ack deadlines for >10m locks. |
| **Scheduled / Delayed Delivery** | SQS `DelaySeconds` (`0..900s` per message or queue) | Service Bus `ScheduledEnqueueTimeUtc` (arbitrary future timestamp + cancel by sequence number) | Pub/Sub has **no native delayed publish**; **Cloud Tasks** schedules up to **30 days** | Bridge routes immediate messages directly to Pub/Sub and delegates delayed/scheduled messages (>0s) to an optional **Cloud Tasks → Pub/Sub** dispatcher. |
| **Ordering & Sessions** | SQS FIFO `MessageGroupId` + `MessageDeduplicationId` (5-min window) | Service Bus **Message Sessions** (`SessionId` + exclusive consumer lock + `GetSessionState`/`SetSessionState`) | Pub/Sub `ordering_key` (**1 MB/s per key** limit; ordered delivery per subscription) | Direct mapping to `ordering_key`, augmented by a lightweight Firestore lease/state record when Azure `SessionState` or exclusive session locking is used. |
| **Event Routing & Filtering** | SNS Filter Policies & EventBridge `EventPattern` (`prefix`, `anything-but`, `numeric`, `$or`) | Service Bus SQL/Correlation Filters & Event Grid Subject/Advanced Filters | Pub/Sub Subscription Filters & Eventarc CEL (`message.attributes...`) | Compile source filter policies into Terraform-provisioned Pub/Sub/Eventarc filter expressions (with bridge-side evaluation fallback for complex nested body rules). |

### 3.3 Real-Time Data Streaming

| Capability / Contract | AWS Kinesis Data Streams | Azure Event Hubs (Native SDK) | GCP Native Surface (Pub/Sub) | Key Bridge Translation Challenge |
|---|---|---|---|---|
| **Wire Protocol** | HTTP POST `X-Amz-Target: Kinesis_20131202.*` (**JSON 1.1 & CBOR 1.1**) + HTTP/2 EventStream (`SubscribeToShard`) + KPL Protobuf aggregation | **AMQP 1.0** (`<hub>/Partitions/<id>`, `$management` metadata) + Blob Storage checkpointing | Pub/Sub `Publish` (`ordering_key`) & `StreamingPull` + `Seek` (timestamp/snapshot) | KCL/KPL use **CBOR** and DynamoDB lease tables; EventProcessorClient expects explicit partition IDs (`"0".."N-1"`) and Blob checkpoints. Bridge projects virtual shards/partitions onto partitioned Pub/Sub subscriptions. |

### 3.4 Object Storage

| Capability / Contract | AWS S3 (Enterprise / SDK v3) | Azure Blob Storage | GCP Cloud Storage (GCS) | Key Bridge Translation Challenge |
|---|---|---|---|---|
| **Wire Protocol** | REST XML + `aws-chunked` `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` | REST XML/Headers `/{account}/{container}/{blob}?comp=...` (`x-ms-version`) | JSON API, gRPC API (direct high-throughput), and S3-subset XML API | GCS has **zero** Azure Blob REST support, and GCS XML API rejects Workload Identity without static HMAC or modern S3 APIs (`DeleteObjects`, Object Tagging). |
| **Blob Semantics** | Multipart Upload (`1..10,000` parts), Object Tags (10 KV pairs), Presigned URLs | **BlockBlob** (`Put Block` + `Put Block List` up to 50,000 blocks), **AppendBlob** (`Append Block`), **PageBlob** (512B random-write pages), Leases | Immutable objects up to 5 TiB, Resumable Uploads, `Compose` (up to **32 source objects per call**), `1 write/sec` per object name | Bridge stages uncommitted Azure blocks as temporary GCS objects and executes hierarchical 32-ary `Compose` trees on `PutBlockList`, plus write-coalescing/compose strategies for `AppendBlob`. |

### 3.5 Secrets, Application Config & KMS + Serverless Compute Shims

| Capability / Contract | AWS (Secrets Mgr, SSM, KMS, Lambda) | Azure (Key Vault, App Config, Functions) | GCP Native Surface | Key Bridge Translation Challenge |
|---|---|---|---|---|
| **Secrets & Parameters** | `secretsmanager.*` (`AWSCURRENT` staging labels, `/` in names), `AmazonSSM.*` (`/path/hierarchy`) | Key Vault REST (`api-version=7.6`), App Configuration (`/kv?key=&label=`, feature flags) | **Secret Manager** (`[a-zA-Z0-9_-]` IDs, 64 KiB max), **Parameter Manager** | Normalize `/` paths to safe GCP IDs + labels, map staging labels to aliases, and add **in-memory TTL caching** to avoid Secret Manager QPS/cost spikes. |
| **Cryptographic KMS** | `TrentService.*` (`Encrypt`, `Decrypt` with **keyless** self-describing `CiphertextBlob`, `GenerateDataKey`, `EncryptionContext`) | Key Vault Keys (`encrypt`, `decrypt`, `wrapkey`, `unwrapkey`, `sign`, `verify`) | **Cloud KMS** (`Encrypt`/`Decrypt` require explicit `CryptoKey` resource name; `additional_authenticated_data`) | AWS `Decrypt` does NOT pass `KeyId`! Bridge embeds key-resource metadata envelope (or configures default key mapping) and canonicalizes `EncryptionContext` JSON → deterministic AAD bytes. |
| **Serverless Runtimes** | Lambda Runtime API (`2018-06-01`) + API GW / S3 / SQS / DDB event JSON | Azure Functions Isolated Worker gRPC/HTTP host + Trigger/Input/Output bindings | **Cloud Run** / **Cloud Run Functions** + **Eventarc** CloudEvents | Translate Cloud Run HTTP & Eventarc CloudEvents into exact AWS Lambda `event`/`context` or Azure Functions binding envelopes while enforcing concurrency safety. |

---

## 4. Master Catalog of `cloud-migration-bridges`

### 4.1 Tier 1 Bridges (Full Specifications in [`docs/specs/tier-1/`](../specs/tier-1/))

| ID | Bridge Slug | Source Cloud & Service(s) | Default GCP Target | Pluggable GCP Profiles | Spec Document |
|---|---|---|---|---|---|
| **01** | `aws-dynamodb` | AWS DynamoDB + DynamoDB Streams | Firestore Enterprise | Cloud Spanner, Cloud Bigtable | [01-aws-dynamodb.md](../specs/tier-1/01-aws-dynamodb.md) |
| **02** | `azure-cosmos-nosql` | Azure Cosmos DB (NoSQL SQL API, Table API & Change Feed) | Firestore Enterprise | Cloud Spanner, Cloud Bigtable | [02-azure-cosmos-nosql.md](../specs/tier-1/02-azure-cosmos-nosql.md) |
| **03** | `aws-sqs-sns` | AWS SQS (Standard & FIFO) + AWS SNS | Cloud Pub/Sub | + Cloud Tasks (delays), Firestore (dedup) | [03-aws-sqs-sns.md](../specs/tier-1/03-aws-sqs-sns.md) |
| **04** | `azure-servicebus-queues` | Azure Service Bus (AMQP 1.0 & REST) + Azure Queue Storage | Cloud Pub/Sub | + Firestore (sessions), Cloud Tasks (schedule) | [04-azure-servicebus-queues.md](../specs/tier-1/04-azure-servicebus-queues.md) |
| **05** | `aws-eventbridge` | AWS EventBridge | Eventarc + Cloud Pub/Sub | Cloud Pub/Sub standalone | [05-aws-eventbridge.md](../specs/tier-1/05-aws-eventbridge.md) |
| **06** | `azure-eventgrid` | Azure Event Grid (Topics, Domains & Namespaces) | Eventarc + Cloud Pub/Sub | Cloud Pub/Sub standalone | [06-azure-eventgrid.md](../specs/tier-1/06-azure-eventgrid.md) |
| **07** | `aws-kinesis` | AWS Kinesis Data Streams (+ KCL v2/v3) | Cloud Pub/Sub | *(Native Alt: Managed Kafka)* | [07-aws-kinesis.md](../specs/tier-1/07-aws-kinesis.md) |
| **08** | `azure-eventhubs` | Azure Event Hubs (Native AMQP 1.0 & REST) | Cloud Pub/Sub | *(Native Alt: Managed Kafka)* | [08-azure-eventhubs.md](../specs/tier-1/08-azure-eventhubs.md) |
| **09** | `azure-blob-storage` | Azure Blob Storage (Block, Append & Page Blobs) | Cloud Storage (GCS) | + Firestore (high-freq lease/page index) | [09-azure-blob-storage.md](../specs/tier-1/09-azure-blob-storage.md) |
| **10** | `aws-s3-advanced` | AWS S3 (Workload Identity, `aws-chunked`, Tagging, Batch Delete) | Cloud Storage (GCS) | Direct GCS gRPC / JSON / XML backend | [10-aws-s3-advanced.md](../specs/tier-1/10-aws-s3-advanced.md) |
| **11** | `secrets-config-kms` | AWS Secrets Mgr, SSM, KMS + Azure Key Vault, App Config | Secret Manager + Cloud KMS | + Parameter Manager / Runtime Config | [11-secrets-config-kms.md](../specs/tier-1/11-secrets-config-kms.md) |
| **12** | `serverless-runtime-shims` | AWS Lambda Runtime/Event Shim + Azure Functions Binding Shim | Cloud Run + Eventarc | Cloud Run Functions, GKE Knative | [12-serverless-runtime-shims.md](../specs/tier-1/12-serverless-runtime-shims.md) |

### 4.2 Tier 2 Bridges (Full Specifications in [`docs/specs/tier-2/`](../specs/tier-2/))

| ID | Bridge Slug | Source Cloud & Service(s) | Target GCP Service(s) | Spec Document |
|---|---|---|---|---|
| **T2-01** | `genai-bedrock-aoai` | AWS Bedrock Runtime (`Converse` / `InvokeModel*`) & Azure OpenAI | Vertex AI (`GenerateContent` / OpenAI-compatible endpoint / Model Armor) | [01-genai-bedrock-aoai.md](../specs/tier-2/01-genai-bedrock-aoai.md) |
| **T2-02** | `workflows-stepfunctions` | AWS Step Functions (ASL transpiler + API) & Azure Logic Apps | Cloud Workflows + Cloud Tasks | [02-workflows-stepfunctions.md](../specs/tier-2/02-workflows-stepfunctions.md) |
| **T2-03** | `identity-cognito-entra` | AWS Cognito User Pools & Microsoft Entra External ID / B2C | Google Cloud Identity Platform (Firebase Auth) + Firestore | [03-identity-cognito-entra.md](../specs/tier-2/03-identity-cognito-entra.md) |

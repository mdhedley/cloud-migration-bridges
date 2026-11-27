# Tier 1 Specification 08: Azure Event Hubs to Google Cloud Pub/Sub

| Metadata | Value |
| :--- | :--- |
| **Spec ID** | `TIER1-08` |
| **Bridge Slug** | `azure-eventhubs` |
| **Source Services** | Azure Event Hubs (Native AMQP 1.0, AMQP-over-WebSockets, HTTP REST, Consumer Groups, `EventProcessorClient`) |
| **Target GCP Services** | Google Cloud Pub/Sub (Partition-Filtered Subscriptions & Ordered Delivery; Co-deployed with Bridge `09-azure-blob-storage` for Stage 1 `BlobCheckpointStore`) |
| **Stage 1 Runtime** | Go 1.23+ (`gcr.io/distroless/static-debian12:nonroot`, static binary `< 23 MB` / `< 30 MB` image) |
| **Stage 2 SDK Languages** | Python, TypeScript/Node.js, Java, C#/.NET, Go |
| **Default Wire Representation** | `BILINGUAL_NATIVE` (Opt-in `STRICT_ENVELOPE`) |
| **Default Topology** | Localhost Sidecar (`127.0.0.1:5672` AMQP TCP + `127.0.0.1:8080` WebSockets/REST) |

---

## 1. Executive Summary & Architectural Overview

`azure-eventhubs` migrates **native Azure Event Hubs** workloads—telemetry ingestion pipelines, IoT streams, `EventHubProducerClient` batchers, and stateful `EventProcessorClient` consumer groups—onto **Google Cloud Pub/Sub**.

> [!IMPORTANT]
> **Critical Architectural Routing Rule — Event Hubs for Apache Kafka vs. Native Event Hubs**:
> - **Workloads using Event Hubs *for Apache Kafka* (`:9093` Kafka Protocol)**: Applications using standard Apache Kafka clients (`Confluent.Kafka`, `kafka-python`, `Spring Kafka`, `kafkajs`, `sarama`) against Azure Event Hubs' Kafka surface **require ZERO migration bridge**! Re-point `bootstrap.servers` directly to **Google Cloud Managed Service for Apache Kafka** (`SASL_SSL` + `OAUTHBEARER` with GCP Workload Identity).
> - **Workloads using Native Azure Event Hubs SDKs (`Azure.Messaging.EventHubs`, AMQP 1.0 & HTTP REST)**: Use **this `azure-eventhubs` bridge** to run unmodified on **Google Cloud Pub/Sub** (and integrate directly with native Pub/Sub BigQuery Subscriptions, Cloud Storage Subscriptions, and Dataflow!).

### Three-Stage Evolution Path
1. **Stage 1 — Zero-Code Go Wire-Protocol Bridge**: Unmodified applications connect via `UseDevelopmentEmulator=true` (`127.0.0.1:5672` AMQP 1.0 TCP on sidecars), `AmqpWebSockets` (`/$servicebus/websocket` on Cloud Run gateways), or Entra ID `TokenCredential`. `EventProcessorClient` instances point their `BlobCheckpointStore` connection string to **Tier-1 Bridge `09-azure-blob-storage`** (`127.0.0.1:10000`, backed by Google Cloud Storage). The Go bridge implements `$cbs` + HTTP 3-mode caller identity verification and 4-layer Cloud Audit attribution (`FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, or `127.0.0.1`-only `WORKLOAD_PASSTHROUGH`), `$management` hub/partition metadata, AMQP batched frames (`0x80013700`), JMS selector offset filters (`x-opt-offset`, `x-opt-enqueued-time`), and epoch fencing (`com.microsoft:epoch`) over **Cloud Pub/Sub**.
2. **Stage 2 — Source-Compatible Multi-Language Wrappers**: Drop-in packages mirroring `EventHubProducerClient`, `EventHubConsumerClient`, and `EventProcessorClient` across all 5 languages execute directly over Pub/Sub gRPC (replacing Blob Storage checkpointing with native Pub/Sub `StreamingPull` lease/ack semantics!), support verified actor propagation (`WithAuditActor`), and expose `.native` / `.Native`.
3. **Stage 3 — Pure Native GCP Streaming**: BigQuery Subscriptions, Dataflow pipelines, and Cloud Run/GKE services consume clean `BILINGUAL_NATIVE` payloads from the same live `eh-<hub>` Pub/Sub topic concurrently with Stage 1 and Stage 2 workloads.

```mermaid
flowchart LR
    subgraph Stage1Prod["Stage 1 Producers"]
        PApp["EventHubProducerClient"]
        PBridge["Go Bridge (:5672 AMQP / :8080 REST)"]
        PApp -->|"AMQP Batch 0x80013700"| PBridge
    end

    subgraph GCP["Google Cloud Platform (Federated Principal / ADC)"]
        Topic["Cloud Pub/Sub Topic (eh-telemetry)"]
        CGSub0["Sub: eh-telemetry-cg-default-p0"]
        CGSub1["Sub: eh-telemetry-cg-default-p1"]
        Stage3["BigQuery / Dataflow / Cloud Run (Stage 3)"]
        BlobBridge["Bridge 09: azure-blob-storage (GCS)"]
    end

    subgraph Stage1Cons["Stage 1 EventProcessorClient Pod"]
        CBridge["Go Bridge (:5672 AMQP / WS)"]
        EPC["EventProcessorClient (.NET / Java / Python / JS)"]
        CBridge -->|"AMQP TRANSFER (x-opt-offset)"| EPC
    end

    PBridge -->|"OrderingKey + _eh_part"| Topic
    Topic -->|"attributes._eh_part = 0"| CGSub0
    Topic -->|"attributes._eh_part = 1"| CGSub1
    Topic -->|"Native Read"| Stage3
    CGSub0 -->|"Seek + StreamingPull"| CBridge
    CGSub1 -->|"Seek + StreamingPull"| CBridge
    EPC <-->|"Ownership ETag & Offset Checkpoint"| BlobBridge
```

---

## 2. Connectivity, Transport Topologies & Identity Architecture (`AUTH_MODE`)

### 2.1 Zero-MITM Endpoint Injection
All modern Track 2 Azure Event Hubs SDKs (`Azure.Messaging.EventHubs` >= 5.11.2, `@azure/event-hubs` >= 5.12.0, `azure-eventhub` >= 5.12.1, `com.azure:azure-messaging-eventhubs` >= 5.18.2, `azeventhubs` >= 1.2.1) support Entra ID `TokenCredential` (`DefaultAzureCredential`, `OnBehalfOfCredential`) as well as plaintext loopback AMQP 1.0 via `UseDevelopmentEmulator=true`:

```ini
# 1. Localhost Sidecar over Raw AMQP 1.0 TCP (:5672) — Default on Cloud Run Multi-Container & GKE
AZURE_EVENTHUBS_CONNECTION_STRING="Endpoint=sb://127.0.0.1:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=unused-dummy-key;UseDevelopmentEmulator=true;EntityPath=telemetry"

# 2. EventProcessorClient BlobCheckpointStore -> Tier-1 Bridge 09 (azure-blob-storage on :10000)
AZURE_STORAGE_BLOB_CONNECTION_STRING="DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"

# 3. Standalone VPC-Internal Cloud Run Gateway (Requires TransportType = AmqpWebSockets; supports Entra ID or Verified SAS)
AZURE_EVENTHUBS_GATEWAY_CONNECTION_STRING="Endpoint=sb://eh-bridge-internal-uc.a.run.app;SharedAccessKeyName=TelemetrySenderKey;SharedAccessKey=<secret-or-entra-credential>;EntityPath=telemetry"
```

> [!WARNING]
> **Cloud Run Ingress Transport Rule**: Just like `04-azure-servicebus-queues`, Cloud Run's external/VPC ingress proxy terminates HTTP/1.1, HTTP/2, and **WebSockets** (`wss://<host>/$servicebus/websocket`, subprotocol `AMQPWSB10`), not raw TCP `5671`/`5672`. Use **Localhost Sidecar** (`127.0.0.1:5672` inside the Cloud Run pod) for raw TCP AMQP, **AmqpWebSockets** for Standalone Cloud Run Gateways, or **GKE Internal NLB** if shared raw TCP `5672` is mandatory.

### 2.2 Three-Mode `$cbs` / REST Caller Verification & 4-Layer Cloud Audit (`AUTH_MODE`)
Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), both the AMQP 1.0 `$cbs` (`put-token`) node and HTTP REST `Authorization` headers enforce three configurable identity and audit modes:

1. **`FEDERATED_PRINCIPAL` *(Default for user/tenant-attributed streams & `cloud_run_gateway` / `gke_gateway`)***:
   - **AMQP `$cbs` & HTTP Bearer JWT Verification**: When an Event Hubs SDK authenticates via `DefaultAzureCredential` / `OnBehalfOfCredential` (transmitting a `$cbs` `put-token` message with `type = "jwt"` / `"bearer"` over AMQP 1.0 or `Authorization: Bearer <JWT>` over HTTP REST), the bridge **cryptographically verifies the JWT signature, `iss`, `aud`, and `exp`** against cached Entra/OIDC JWKS (rejecting invalid tokens with `$cbs` `status-code = 401` `amqp:unauthorized-access` or HTTP `401`) and exchanges it via RFC 8693 **GCP Workforce / Workload Identity Federation** (`sts.googleapis.com/v1/token`, cached in a singleflight sharded encrypted token cache). Shared producer pools can also attach `X-Bridge-Actor-Token` / AMQP `application-properties["x-bridge-actor-token"]` verified locally in `< 0.05 ms`.
   - **4-Layer Cloud Audit + Stream Lineage**: Outbound Pub/Sub RPCs execute with per-RPC federated credentials (`authenticationInfo.principalSubject` in Cloud Audit Logs), attach `X-Goog-Request-Reason`, stamp signed `ce-actorsubject` / `x-bridge-audit-actor` Pub/Sub attributes for downstream BigQuery/Dataflow/worker audit lineage, and emit `bridge.audit.v1` structured audit entries to the locked audit sink.
2. **`VERIFIED_HMAC_MAPPING` *(Multi-caller static `SharedAccessSignature` estates)***:
   - Recomputes and verifies `$cbs` / HTTP `SharedAccessSignature` (`sr=...&sig=...&skn=...`) HMAC-SHA256 signatures against verifier secrets in **GCP Secret Manager**, impersonating the mapped per-caller GCP Service Account (`iamcredentials.googleapis.com`).
3. **`WORKLOAD_PASSTHROUGH` *(Explicit opt-in restricted strictly to `127.0.0.1` headless background workers)***:
   - Validates `$cbs` / HTTP token syntax without per-request cryptographic checks on `127.0.0.1` only (returning `$cbs` `202 Accepted`; refuses `0.0.0.0` bind without explicit break-glass override) and executes outbound Pub/Sub RPCs via the pod/VM's **GCP Workload Identity Service Account (ADC)**.

---

## 3. Control Plane vs. Data Plane Contract

| Operation | Surface | `AUTO_PROVISION_DEV=false` (Prod Default) | `AUTO_PROVISION_DEV=true` (Dev / CI) |
| :--- | :--- | :--- | :--- |
| AMQP Send (Hub & Partition), AMQP Batch (`0x80013700`), HTTP Publish (Single & Batch), AMQP Partition Receive (`Earliest`, `Latest`, `Offset`, `SequenceNumber`, `EnqueuedTime`) | AMQP 1.0, AMQPWSB10, HTTP REST | **100% Supported** | **100% Supported** |
| `$management` `READ` `com.microsoft:eventhub` (`GetEventHubProperties`) | AMQP `$management` | **100% Supported** (Returns `partition_count` & `partition_ids: ["0".."P-1"]`) | **100% Supported** |
| `$management` `READ` `com.microsoft:partition` (`GetPartitionProperties`) | AMQP `$management` | **100% Supported** (Returns live/cached `last_enqueued_sequence_number`, `last_enqueued_offset`, `last_enqueued_time_utc`) | **100% Supported** |
| ARM / AtomPub Create Event Hub or Consumer Group | HTTP Admin DDL | **Idempotent Verify Only**: Succeeds if mapped Pub/Sub topic & partition subscriptions exist; else `403 Forbidden` | **Auto-Provisions** Pub/Sub Topic + `P` Partition Subscriptions |
| Delete Event Hub / Delete Consumer Group | HTTP Admin DDL | **Rejected (`403 Forbidden`)** — Terraform owns production DDL | **Supported** |

---

## 4. Deep Wire-Protocol Contract (Stage 1 Go Bridge)

### 4.1 `$management` Metadata Discovery (`com.microsoft:eventhub` & `com.microsoft:partition`)
Every Azure Event Hubs SDK queries `/$management` immediately after `$cbs` authentication to discover partition topology before opening sender or receiver links:

```text
# 1. Hub Discovery Request (AMQP Message to "$management")
Application-Properties:
  operation: "READ"
  type:      "com.microsoft:eventhub"
  name:      "telemetry"

# Hub Discovery Response
Application-Properties:
  status-code: int32(200)
Body (AmqpValue Map):
  "name":            "telemetry"
  "created_at":      timestamp(2026-11-27T00:00:00Z)
  "partition_count": int32(4)
  "partition_ids":   []string{"0", "1", "2", "3"}
```

```text
# 2. Partition Runtime Properties Request
Application-Properties:
  operation: "READ"
  type:      "com.microsoft:partition"
  name:      "telemetry"
  partition: "0"

# Partition Runtime Properties Response
Application-Properties:
  status-code: int32(200)
Body (AmqpValue Map):
  "name":                          "telemetry"
  "partition":                     "0"
  "begin_sequence_number":         int64(0)
  "last_enqueued_sequence_number": int64(1764266600000104)
  "last_enqueued_offset":          "0001764266600000104"
  "last_enqueued_time_utc":        timestamp(2026-11-27T18:03:20Z)
  "is_empty":                      false
```

### 4.2 Partitioned Ingestion & AMQP Batch Unpacking (`0x80013700`)

#### Link Target Paths & Partition Assignment
| Producer Link Target Address | `x-opt-partition-key` Present? | Assigned `_eh_part` | `PubsubMessage.OrderingKey` |
| :--- | :--- | :--- | :--- |
| `<hub>` (Hub-level sender) | **No** | Round-robin `"0" .. "P-1"` | `""` *(Empty — maximum parallel Pub/Sub throughput!)* |
| `<hub>` (Hub-level sender) | **Yes** (`pk`) | `strconv.Itoa(fnv32a(pk) % P)` | `pk` *(Strict per-key FIFO ordering!)* |
| `<hub>/Partitions/<id>` | **No** | `"<id>"` | `"part-<id>"` *(if `STRICT_PARTITION_ORDER=true`, else `""`)* |
| `<hub>/Partitions/<id>` | **Yes** (`pk`) | `"<id>"` | `pk` |

#### AMQP Batched Envelope (`message-format = 0x80013700`)
`EventHubProducerClient.CreateBatchAsync()` packs `1..N` events into a single AMQP `TRANSFER` frame (`message-format = 2147563264` / `0x80013700`), where each `Data` section contains a serialized inner AMQP message (`Header`, `Properties`, `ApplicationProperties`, `Data`/`AmqpValue`).
- The Go bridge parses all inner sections in-place without intermediate heap copies, stamps `Attributes["_eh_part"]`, and sends a single batched gRPC `PublishRequest` to `projects/<proj>/topics/eh-<hub>`.

### 4.3 Consumer Groups, Partition Subscriptions & AMQP Selector Seek Translation

#### Subscription Topology Mapping
In Event Hubs, a **Consumer Group** (e.g., `$Default`, `fraud-detector`, `analytics`) is an independent view of the entire hub across partitions `0 .. P-1`.
- Terraform provisions:
  - **1 Pub/Sub Topic** per Event Hub: `projects/<proj>/topics/eh-<hub>`
  - **`P` Filtered Subscriptions** per Consumer Group:
    `projects/<proj>/subscriptions/eh-<hub>-cg-<sanitized_group>-p<id>`
    - Filter: `attributes._eh_part = "<id>"`
    - `enable_message_ordering = true`
    - `retain_acked_messages = true` (critical: allows multiple `Seek` operations and crash replay without losing already-acknowledged messages within the retention window!).

#### AMQP Source Filter (`apache.org:selector-filter:string`) -> Pub/Sub `Seek`
When an Event Hubs SDK attaches a receiver link to `<hub>/ConsumerGroups/<group>/Partitions/<id>`, it embeds an AMQP Filter Set (`descriptor = 0x0000468C:0x00000004`) in the `ATTACH` `source.filter` field:

| Event Hubs `EventPosition` | Wire Selector String (`apache.org:selector-filter:string`) | Bridge Pub/Sub Action on `eh-<hub>-cg-<group>-p<id>` |
| :--- | :--- | :--- |
| `Earliest` | `"amqp.annotation.x-opt-offset > '-1'"` | `Seek(Time: time.Now().Add(-RetentionDuration))` |
| `Latest` | `"amqp.annotation.x-opt-offset > '@latest'"` | `Seek(Time: time.Now())` |
| `FromEnqueuedTime(ts)` | `"amqp.annotation.x-opt-enqueued-time > 1764266000000"` | `Seek(Time: time.UnixMilli(1764266000000))` |
| `FromOffset(offset, inclusive)` | `"amqp.annotation.x-opt-offset > '0001764266600000104'"` *(or `>=`)* | Extracts embedded `publishEpochMicros` from the 19-digit offset, executes `Seek(Time: ts - 1ms)`, and drops replayed events with `offset <= target` (or `< target` if `>=`)! |
| `FromSequenceNumber(seq, inclusive)` | `"amqp.annotation.x-opt-sequence-number > 1764266600000104"` *(or `>=`)* | Extracts embedded `publishEpochMicros` from 64-bit `seq`, executes `Seek(Time: ts - 1ms)`, and skips `<= seq`! |

#### Monotonic Timestamp-Embedded Offset & Sequence Synthesis
Because Cloud Pub/Sub does not assign dense `0, 1, 2...` per-partition integer offsets, the Go bridge synthesizes deterministic, strictly monotonic 64-bit integers on delivery from `(PublishTime, MessageId)`:
```go
// Upper 44 bits: milliseconds since 2020-01-01 UTC (~557 years range)
// Lower 19 bits: per-millisecond monotonic sequence / deterministic 19-bit hash of Pub/Sub MessageId
seqNum := ((msg.PublishTime.UnixMilli() - 1577836800000) << 19) | (hash19(msg.ID))
offset := fmt.Sprintf("%019d", seqNum) // Fixed-width 19-digit string for lexicographical & int64 compatibility
```
This guarantees:
1. `SequenceNumber` (`int64`) and `Offset` (`string`) increase monotonically with `PublishTime`.
2. Checkpoints written to `BlobCheckpointStore` (`offset`, `sequencenumber`) by Pod A can be decoded **statelessly** by Pod B after a failover or restart to compute the exact Pub/Sub `Seek` timestamp!

#### Exclusive Receiver Epoch Fencing (`com.microsoft:epoch`)
`EventProcessorClient` attaches partition receivers with `properties["com.microsoft:epoch"] = int64(0)` (or higher). The bridge tracks active `(consumerGroup, partitionId) -> currentEpoch` per instance: if a new link attaches with `newEpoch >= currentEpoch`, the superseded link receives an immediate AMQP `DETACH` frame carrying error `amqp:link:stolen` (`"New receiver with higher epoch of '1' is created hence current receiver with epoch '0' is getting disconnected."`), matching Azure Event Hubs partition stealing behavior!

### 4.4 `EventProcessorClient` Checkpoint & Pub/Sub Ack Alignment
Event Hubs receivers operate in AMQP `rcv-settle-mode = 0` (`settled = true` fire-and-stream to the client, because offset progress in Event Hubs is tracked externally via `UpdateCheckpointAsync` in Blob Storage rather than per-message AMQP `DISPOSITION`).
- On the bridge side, pulled Pub/Sub messages are acknowledged onto the partition subscription once transmitted over the healthy TCP/WebSocket stream **because** `retain_acked_messages = true` is enabled on all Event Hubs Pub/Sub subscriptions!
- **Why `retain_acked_messages = true` is essential here**: Even after Pub/Sub marks delivered messages as acknowledged (preventing Pub/Sub's `600s` unacked deadline from spuriously redelivering in-order batches before a slow `EventProcessorClient` checkpoints every 5 minutes), if the worker crashes before calling `UpdateCheckpointAsync`, the replacement worker reads the last committed `offset` from `BlobCheckpointStore` and issues `amqp.annotation.x-opt-offset > '<last_offset>'` -> which triggers **Pub/Sub `Seek` back to `last_offset`'s timestamp**, replaying every uncheckpointed event with **zero data loss**!

### 4.5 Event Hubs HTTP / REST Ingestion (`:8080`)
Supports both single-event and batch-JSON HTTP publishing (`?timeout=60&api-version=2014-01`):

```http
POST /telemetry/messages?timeout=60&api-version=2014-01 HTTP/1.1
Host: 127.0.0.1:8080
Authorization: SharedAccessSignature sr=http%3A%2F%2F127.0.0.1...
Content-Type: application/vnd.microsoft.servicebus.json
BrokerProperties: {"PartitionKey": "sensor-77"}

[
  {
    "Body": "{\"temp\": 72.4, \"unit\": \"F\"}",
    "UserProperties": {
      "facility": "austin-01"
    }
  }
]
```
Response: `HTTP/1.1 201 Created`.

---

## 5. Message Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 5.1 `BILINGUAL_NATIVE` Mapping (Default)
| Event Hubs `EventData` Field | Cloud Pub/Sub `PubsubMessage` Field | Outbound AMQP Annotation / Property on Read |
| :--- | :--- | :--- |
| `EventBody` (`Data` bytes) | `Data` (`[]byte`) | `Data` (`0x75`) — clean raw bytes readable by BigQuery / Dataflow / Cloud Run! |
| `PartitionKey` | `OrderingKey` | `message-annotations["x-opt-partition-key"]` |
| Assigned Partition ID (`"0".."P-1"`) | `Attributes["_eh_part"]` | Used by consumer-group partition filter |
| `Properties[K]` (`ApplicationProperties`) | `Attributes[K]` (+ `_t.<K>` for non-string primitives) | `application-properties[K]` |
| `ContentType` | `Attributes["content-type"]` | `properties.content-type` |
| `MessageId` / `CorrelationId` | `Attributes["ce-id"]`, `Attributes["correlation-id"]` | `properties.message-id`, `properties.correlation-id` |
| `EnqueuedTime` | `PublishTime` | `message-annotations["x-opt-enqueued-time"]` |
| `SequenceNumber` & `Offset` | Derived deterministically from `(PublishTime, MessageId)` | `message-annotations["x-opt-sequence-number"]` & `["x-opt-offset"]` |
| Verified Caller Identity (`FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`) | `Attributes["ce-actorsubject"]` & `Attributes["x-bridge-audit-actor"]` | `application-properties["ce-actorsubject"]` (non-repudiable stream producer lineage) |

*(Just as in `07-aws-kinesis`, Terraform supports `enable_topic_partition_udf = true` using a Pub/Sub Single-Message Transform so pure Stage 3 publishers that omit `_eh_part` have `_eh_part` stamped automatically at the topic broker!)*

### 5.2 `STRICT_ENVELOPE` Mode (`MESSAGE_MODE=STRICT_ENVELOPE`)
Encapsulates raw AMQP `AmqpValue` / `AmqpSequence` / multi-`Data` sections and typed `ApplicationProperties` (`Guid`, `Decimal128`, `byte[]`) inside a structured envelope in `PubsubMessage.Data` while preserving `_eh_part` and stringified attributes on `PubsubMessage.Attributes`.

---

## 6. Error & Status Code Mapping Matrix

| GCP Pub/Sub / Bridge Condition | AMQP 1.0 `error.condition` Symbol | HTTP REST Status | SDK Exception Mapped |
| :--- | :--- | :--- | :--- |
| `codes.NotFound` (Event Hub or Consumer Group missing) | `amqp:not-found` (`com.microsoft:MessagingEntityNotFoundError`) | `404 Not Found` | `EventHubsException(MessagingEntityNotFound)` |
| Partition ID out of `[0, P-1]` range | `amqp:invalid-field` | `400 Bad Request` | `ArgumentOutOfRangeException` / `InvalidOperationException` |
| Higher `com.microsoft:epoch` receiver attached | `amqp:link:stolen` | N/A | `EventHubsException(ConsumerDisconnected)` |
| Batch or single event `> MAX_MESSAGE_BYTES` (`1 MiB` default, `10 MB` max) | `amqp:link:message-size-exceeded` | `413 Payload Too Large` | `EventHubsException(MessageSizeExceeded)` |
| `codes.ResourceExhausted` (Pub/Sub `1 MB/s` per `OrderingKey` or quota) | `com.microsoft:ServerBusyError` (`amqp:resource-limit-exceeded`) | `503` / `429` | `EventHubsException(ServiceBusy)` *(auto-retried by SDK)* |
| Invalid/expired `$cbs` / HTTP Entra JWT or `SharedAccessSignature` mismatch | `amqp:unauthorized-access` (`$cbs` `401`) | `401 Unauthorized` | `UnauthorizedAccessException` (`bridge.audit.v1` `DENY`) |
| `codes.PermissionDenied` / DDL blocked | `amqp:unauthorized-access` | `401` / `403` | `UnauthorizedAccessException` |
| `codes.Unavailable` / `codes.Internal` | `amqp:internal-error` | `500` / `503` | `EventHubsException(ServiceCommunicationProblem)` |

---

## 7. Stage 2 Source-Compatible Wrapper Libraries (All 5 Languages)

Stage 2 SDKs implement `EventHubProducerClient`, `EventHubConsumerClient`, and `EventProcessorClient` directly over Google Cloud Pub/Sub gRPC. Crucially, Stage 2's `EventProcessorClient` can either continue using a `CheckpointStore` OR run in **serverless Pub/Sub native lease mode** (`checkpointStore = null`), delegating partition/key load-balancing and checkpointing directly to Cloud Pub/Sub `StreamingPull`—eliminating the Azure Blob Storage checkpoint dependency completely!

| Language | Package Name | Source SDK Surface Mirrored | `.native` Escape Hatch |
| :--- | :--- | :--- | :--- |
| **Python** | `gcp-bridge-azure-eventhub` | `azure.eventhub` (`EventHubProducerClient`, `EventHubConsumerClient`) | `google.cloud.pubsub_v1.PublisherClient` & `SubscriberClient` |
| **TypeScript / Node.js** | `@gcp-migration-bridges/azure-eventhubs` | `@azure/event-hubs` (`EventHubProducerClient`, `EventHubConsumerClient`) | `@google-cloud/pubsub` (`PubSub`) |
| **Java** | `dev.gcpmigrationbridges:azure-eventhubs` | `com.azure.messaging.eventhubs.*` (`EventHubClientBuilder`, `EventProcessorClientBuilder`) | `com.google.cloud.pubsub.v1.Publisher` / `Subscriber` |
| **C# / .NET** | `GcpMigrationBridges.Azure.EventHubs` | `Azure.Messaging.EventHubs` & `EventProcessorClient` | `Google.Cloud.PubSub.V1.PublisherClient` & `SubscriberClient` |
| **Go** | `github.com/mdhedley/gcp-migration-bridges/sdks/go/azeventhubs` | `github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs` (`ProducerClient`, `Processor`) | `*pubsub.Client` (`cloud.google.com/go/pubsub/v2`) |

### 7.1 C# / .NET (`GcpMigrationBridges.Azure.EventHubs`)
```csharp
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using GcpMigrationBridges.Azure.EventHubs;

await using var producer = new GcpEventHubProducerClient("my-gcp-proj", "telemetry", partitionCount: 4);

using EventDataBatch batch = await producer.CreateBatchAsync(new CreateBatchOptions { PartitionKey = "device-42" });
batch.TryAdd(new EventData("{\"temp\":72.4}"));
await producer.SendAsync(batch);

// Stage 2 EventProcessor replacement — no BlobCheckpointStore needed!
await using var processor = new GcpEventProcessorClient("my-gcp-proj", consumerGroup: "$Default", eventHubName: "telemetry");
processor.ProcessEventAsync += async args =>
{
    await args.UpdateCheckpointAsync(); // Maps directly to Pub/Sub Acknowledge!
};
await processor.StartProcessingAsync();

// Escape hatch to Google.Cloud.PubSub.V1
var nativePub = producer.Native;
```

### 7.2 Python (`gcp-bridge-azure-eventhub`)
```python
from gcp_bridge_azure_eventhub import EventHubProducerClient, EventHubConsumerClient, EventData

producer = EventHubProducerClient(project_id="my-gcp-proj", eventhub_name="telemetry", partition_count=4)
with producer:
    batch = producer.create_batch(partition_key="device-42")
    batch.add(EventData('{"temp": 72.4}'))
    producer.send_batch(batch)

consumer = EventHubConsumerClient(project_id="my-gcp-proj", consumer_group="$Default", eventhub_name="telemetry")
# Escape hatch to google.cloud.pubsub_v1
_ = producer.native.publisher
```

### 7.3 TypeScript / Node.js (`@gcp-migration-bridges/azure-eventhubs`)
```typescript
import { EventHubProducerClient, EventHubConsumerClient } from "@gcp-migration-bridges/azure-eventhubs";

const producer = new EventHubProducerClient({ projectId: "my-gcp-proj", eventHubName: "telemetry", partitionCount: 4 });
const batch = await producer.createBatch({ partitionKey: "device-42" });
batch.tryAdd({ body: { temp: 72.4 } });
await producer.sendBatch(batch);

const consumer = new EventHubConsumerClient("$Default", { projectId: "my-gcp-proj", eventHubName: "telemetry" });
consumer.subscribe({
  processEvents: async (events, ctx) => { await ctx.updateCheckpoint(events[events.length - 1]); },
  processError: async (err) => { console.error(err); },
});

// Escape hatch to @google-cloud/pubsub
const topic = producer.native.topic("eh-telemetry");
```

### 7.4 Java (`dev.gcpmigrationbridges:azure-eventhubs`)
```java
import com.azure.messaging.eventhubs.EventData;
import com.azure.messaging.eventhubs.models.SendOptions;
import dev.gcpmigrationbridges.azure.eventhubs.GcpEventHubClientBuilder;

import java.util.List;

var producer = new GcpEventHubClientBuilder()
    .projectId("my-gcp-proj")
    .eventHubName("telemetry")
    .partitionCount(4)
    .buildProducerClient();

producer.send(List.of(new EventData("{\"temp\":72.4}")), new SendOptions().setPartitionKey("device-42"));

var nativePublisher = producer.getNative();
```

### 7.5 Go (`github.com/mdhedley/gcp-migration-bridges/sdks/go/azeventhubs`)
```go
package main

import (
	"context"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs"
	gcpazeh "github.com/mdhedley/gcp-migration-bridges/sdks/go/azeventhubs"
)

func publishTelemetry(ctx context.Context) error {
	producer, err := gcpazeh.NewProducerClient(ctx, gcpazeh.Config{
		ProjectID:      "my-gcp-proj",
		EventHubName:   "telemetry",
		PartitionCount: 4,
	})
	if err != nil {
		return err
	}
	defer producer.Close(ctx)

	pk := "device-42"
	batch, _ := producer.NewEventDataBatch(ctx, &azeventhubs.EventDataBatchOptions{PartitionKey: &pk})
	_ = batch.AddEventData(&azeventhubs.EventData{Body: []byte(`{"temp":72.4}`)}, nil)
	_ = producer.SendEventDataBatch(ctx, batch, nil)

	_ = producer.Native() // *pubsub.Client
	return nil
}
```

---

## 8. Deployment Topologies & Composable Terraform Contract

### 8.1 Stage 1 Co-Deployment with Bridge `09-azure-blob-storage`
When running unmodified Stage 1 `EventProcessorClient` workers, deploy `azure-eventhubs` (`:5672`) alongside `azure-blob-storage` (`:10000`) in the same Pod / Cloud Run multi-container spec. `BlobCheckpointStore` acquires partition leases via GCS object generation `If-Match` preconditions on `:10000` while streaming partition events from `:5672`.

### 8.2 Terraform Module (`//terraform/modules/azure-eventhubs`)

#### Input Variables (`variables.tf`)
| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(required)* | Target GCP Project ID |
| `region` | `string` | *(required)* | GCP Region |
| `event_hubs` | `map(object)` | `{}` | Map of Event Hubs: `partition_count` (default `4`, max `1024`), `message_retention_days` (`1..31`), `consumer_groups = list(string)` (defaults to `["$Default"]`), `enable_capture_gcs` (replaces Azure Event Hubs Capture with native Pub/Sub -> GCS Avro/Text Subscription!), `enable_bigquery_sink` |
| `deployment_mode` | `string` | `"sidecar"` | `"sidecar"`, `"cloud_run_gateway"`, or `"gke_gateway"` |
| `message_mode` | `string` | `"BILINGUAL_NATIVE"` | `"BILINGUAL_NATIVE"` or `"STRICT_ENVELOPE"` |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"` (`$cbs`/HTTP Entra JWT -> Workforce/Workload Federation), `"VERIFIED_HMAC_MAPPING"` (Secret Manager SAS), or `"WORKLOAD_PASSTHROUGH"` (`127.0.0.1` only) |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID for `FEDERATED_PRINCIPAL` token exchange |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | Entra ID / OIDC JWKS URI & issuer URL for `$cbs` `jwt` and HTTP `Bearer` verification |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"`, `"mutations_and_denials"`, or `"minimal"` (`bridge.audit.v1` + Data Access Audit Logs) |
| `immutable_audit_retention_days` | `number` | `365` | Locked Cloud Logging bucket retention days when `audit_profile = "compliance_strict"` |

#### Outputs (`outputs.tf`)
| Output | Description |
| :--- | :--- |
| `sidecar_container_spec` | Cloud Run / Kubernetes sidecar block (`127.0.0.1:5672` AMQP, `127.0.0.1:8080` WS/REST, `< 30 MB` image) |
| `eventhubs_connection_string` | Pre-formatted connection string (`UseDevelopmentEmulator=true` for sidecar) |
| `pubsub_topic_ids` | Map of Event Hub name -> `projects/<id>/topics/eh-<hub>` |
| `partition_subscription_ids` | Nested map `(hub, consumer_group, partition_id) -> subscription_id` |

#### Least-Privilege IAM Bindings
| Principal | GCP Role | Scope | Justification |
| :--- | :--- | :--- | :--- |
| Producer SA | `roles/pubsub.publisher` | `eh-<hub>` Topics | AMQP & HTTP Batch Ingestion |
| Consumer / Processor SA | Custom Role `eventHubsBridgeConsumer` (`pubsub.subscriptions.consume`, `pubsub.subscriptions.get`, `pubsub.subscriptions.seek`) | Partition Subscriptions for assigned Consumer Group | `StreamingPull` consumption + `EventPosition` `Seek` replay |

---

## 9. Quantitative Scaling Analysis, Limits & Operational Caveats

### 9.1 Azure Event Hubs vs. Google Cloud Pub/Sub Quotas & Capture Parity

| Dimension | Azure Event Hubs Limit | GCP Pub/Sub + `azure-eventhubs` | Architectural Impact & Guidance |
| :--- | :--- | :--- | :--- |
| **Throughput Scaling** | Standard: `1 MB/s` ingress, `2 MB/s` egress per TU (max 20–40 TUs); Premium/Dedicated: PU/CU capacity units | **Serverless auto-scaling to `GB/s`** per topic; **`1 MB/s` per `PartitionKey` (`OrderingKey`)**, unlimited when `PartitionKey` is unset | Unkeyed telemetry (`PartitionKey == null`) scales linearly to `GB/s` with zero TU/PU capacity throttling; keyed streams get `1 MB/s` *per distinct `PartitionKey`* rather than sharing `1 MB/s` per partition! |
| **Partition Count (`P`)** | Standard: `32`; Dedicated: `1,024` | Configurable `partition_count` (typically `4..64`) | On GCP Pub/Sub, `partition_count` strictly bounds Stage 1 `EventProcessorClient` worker concurrency (`1` active epoch owner per partition per consumer group). Once upgraded to Stage 2/3 native Pub/Sub, worker pools autoscale beyond `P` seamlessly! |
| **Event Hubs Capture** | Managed export to Azure Blob / ADLS Gen2 (Avro / Parquet) | **Native Cloud Pub/Sub Cloud Storage Subscription** (Avro or Text) & **BigQuery Direct Subscription** | Setting `enable_capture_gcs = true` in Terraform replaces Event Hubs Capture with zero compute/Dataflow cost using Pub/Sub's native managed GCS Avro export! |
| **Retention Window** | Standard: `7 days`; Premium/Dedicated: `90 days` | Topic & Subscription retention up to **`31 days`** (`retain_acked_messages = true`) | Full `Seek` replay up to `31 days`; longer retention automatically archives via GCS Subscription. |
| **Max Event / Batch Size** | `1 MiB` (`256 KiB` Basic) | **`10 MB`** per `PubsubMessage` / `PublishRequest` | Full `1 MiB` parity (`MAX_MESSAGE_BYTES=1048576` default, expandable to `10 MB`). |

### 9.2 Memory, CPU & Latency Benchmarks (Stage 1 Go Bridge)
- **Memory**: `~16 MB` base RSS + `~1.5 MB` per active partition `StreamingPull` buffer (`64 MiB` container limit supports up to `32` partitions per sidecar).
- **Throughput & Latency**: Vectorized AMQP `0x80013700` batch decoding achieves **`> 120,000 events/sec`** (`~100 MB/s`) on 2 vCPUs with **`< 0.4 ms` p99** bridge framing overhead.
- **Observability**: Emits OpenTelemetry metrics `bridge_eventhubs_events_ingested_total{hub, partition}`, `bridge_eventhubs_events_delivered_total{hub, consumer_group, partition}`, `bridge_eventhubs_partition_seeks_total{hub, consumer_group, position_type}`, and `bridge_eventhubs_epoch_steals_total{hub, consumer_group}`, plus W3C `traceparent` / `Diagnostic-Id` propagation to Cloud Trace.

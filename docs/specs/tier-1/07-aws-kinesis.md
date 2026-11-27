# Tier 1 Specification 07: AWS Kinesis Data Streams to Google Cloud Pub/Sub

| Metadata | Value |
| :--- | :--- |
| **Spec ID** | `TIER1-07` |
| **Bridge Slug** | `aws-kinesis` |
| **Source Services** | Amazon Kinesis Data Streams (Standard & Enhanced Fan-Out, KPL Aggregation, KCL v1/v2/v3 Consumers) |
| **Target GCP Services** | Google Cloud Pub/Sub (Ordered Topics & Shard-Filtered Subscriptions; Co-deployed with Bridge `01-aws-dynamodb` for KCL Lease Coordination) |
| **Stage 1 Runtime** | Go 1.23+ (`gcr.io/distroless/static-debian12:nonroot`, static binary `< 23 MB` / `< 30 MB` image) |
| **Stage 2 SDK Languages** | Python, TypeScript/Node.js, Java, C#/.NET, Go |
| **Default Wire Representation** | `BILINGUAL_NATIVE` (Automatic KPL De-Aggregation; Opt-in `STRICT_ENVELOPE`) |
| **Default Topology** | Localhost Sidecar (`127.0.0.1:4569`), Optional VPC-Internal Cloud Run / GKE Gateway |

---

## 1. Executive Summary & Architectural Overview

`aws-kinesis` translates **Amazon Kinesis Data Streams**—including high-throughput `PutRecord`/`PutRecords`, **Kinesis Producer Library (KPL)** protobuf aggregation, **CBOR 1.1** and **JSON 1.1** wire encodings, `GetShardIterator`/`GetRecords` polling, **Enhanced Fan-Out (`SubscribeToShard`)** over HTTP/2 `aws.eventstream`, and **Kinesis Client Library (KCL v2/v3)** worker fleets—onto **Google Cloud Pub/Sub**.

> [!IMPORTANT]
> **Architectural Target Guidance — Cloud Pub/Sub vs. Managed Service for Apache Kafka**:
> - **Default (`aws-kinesis` -> Cloud Pub/Sub)**: Optimal for 90%+ of Kinesis workloads—event-driven microservices, KPL/KCL worker pools, serverless stream processors, and analytics ingestion (via native **Pub/Sub BigQuery Subscriptions**, **Cloud Storage Subscriptions**, and **Dataflow**). Eliminates shard capacity planning, hot-shard resharding, and broker management while preserving `PartitionKey` ordering (`ordering_key`) and time-based replay (`Seek` up to 31 days).
> - **When to Choose Google Cloud Managed Service for Apache Kafka Directly**: If your workload requires arbitrary, repeatable per-offset random seeks (`AT_SEQUENCE_NUMBER` across dozens of ad-hoc historical readers without pre-created subscriptions), compacted key-value changelogs, or existing Kafka/Flink KafkaSource topologies, migrate directly to **Google Cloud Managed Service for Apache Kafka** at Stage 3 instead of Cloud Pub/Sub.

### Three-Stage Evolution Path
1. **Stage 1 — Zero-Code Go Wire-Protocol Bridge**: Unmodified KPL/SDK producers and KCL/SDK consumers set `AWS_ENDPOINT_URL_KINESIS=http://127.0.0.1:4569` (plus `AWS_ENDPOINT_URL_STS=http://127.0.0.1:4569` for STS federation, while KCL workers point `AWS_ENDPOINT_URL_DYNAMODB` at Bridge `01-aws-dynamodb` + `AWS_ENDPOINT_URL_CLOUDWATCH` at `:4569`'s built-in OTel metrics sink). The Go bridge decodes **both `application/x-amz-cbor-1.1` and `application/x-amz-json-1.1`**, enforces configurable 3-mode caller identity verification and 4-layer Cloud Audit attribution (`FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, or `127.0.0.1`-only `WORKLOAD_PASSTHROUGH`), unpacks KPL aggregated records into clean `BILINGUAL_NATIVE` `PubsubMessage` items, and maps Kinesis Virtual Shards onto filtered, ordered Pub/Sub Subscriptions.
2. **Stage 2 — Source-Compatible Multi-Language Wrappers**: Drop-in client libraries across all 5 languages implement `PutRecord`, `PutRecords`, `ListShards`, `GetRecords`, and `SubscribeToShard` directly over Pub/Sub gRPC, support verified actor propagation (`.with_audit_actor(...)`), and expose `.native` (`*pubsub.Client`).
3. **Stage 3 — Pure Native GCP Streaming**: Dataflow jobs, BigQuery Direct Subscriptions, and Cloud Run services consume directly from the single `kin-<stream>` Pub/Sub topic concurrently with Stage 1 KCL consumers.

```mermaid
flowchart LR
    subgraph Stage1Prod["Stage 1 Producers"]
        KPL["KPL / AWS SDK Producer"]
        PBridge["Go Bridge (:4569 CBOR/JSON)"]
        KPL -->|"PutRecords (CBOR + 0xF3899AC2)"| PBridge
    end

    subgraph GCP["Google Cloud Platform (Federated Principal / ADC)"]
        Topic["Cloud Pub/Sub Topic (kin-clickstream)"]
        Sub0["Filtered Ordered Sub (shardId-0000)"]
        Sub1["Filtered Ordered Sub (shardId-0001)"]
        BQ["Native BigQuery / Dataflow (Stage 3)"]
        DDBBridge["Bridge 01: aws-dynamodb (Firestore)"]
    end

    subgraph Stage1Cons["Stage 1 KCL v2/v3 Worker Pod"]
        CBridge["Go Bridge (:4569 HTTP/2 EventStream)"]
        KCL["KCL Worker (Java / Python / .NET)"]
        CBridge -->|"SubscribeToShard / GetRecords"| KCL
    end

    PBridge -->|"De-aggregate + OrderingKey + _kin_shard"| Topic
    Topic -->|"attributes._kin_shard = shardId-0000"| Sub0
    Topic -->|"attributes._kin_shard = shardId-0001"| Sub1
    Topic -->|"Zero-ETL Stage 3 Read"| BQ
    Sub0 -->|"StreamingPull"| CBridge
    Sub1 -->|"StreamingPull"| CBridge
    KCL <-->|"Lease & Checkpoint Table"| DDBBridge
```

---

## 2. Connectivity, KCL Ecosystem Wiring & Identity Architecture (`AUTH_MODE`)

### 2.1 Environment Variables (SDKs, KPL & KCL v2/v3)
```bash
# 1. Kinesis Data Streams & Built-in STS Broker Endpoints
export AWS_ENDPOINT_URL_KINESIS="http://127.0.0.1:4569"
export AWS_ENDPOINT_URL_STS="http://127.0.0.1:4569"

# 2. KCL Lease/Checkpoint Coordination (handled seamlessly by Tier-1 Bridge 01: aws-dynamodb)
export AWS_ENDPOINT_URL_DYNAMODB="http://127.0.0.1:8000"

# 3. KCL Worker Telemetry Sink (built into aws-kinesis :4569 to prevent KCL CloudWatch errors!)
export AWS_ENDPOINT_URL_CLOUDWATCH="http://127.0.0.1:4569"

export AWS_DEFAULT_REGION="us-east-1"
# Mode A/B (FEDERATED_PRINCIPAL): SDK uses AWS_WEB_IDENTITY_TOKEN_FILE or AssumeRoleWithWebIdentity
# Mode C (WORKLOAD_PASSTHROUGH on 127.0.0.1 headless workers only): syntactic placeholders
export AWS_ACCESS_KEY_ID="gcp-workload-identity"
export AWS_SECRET_ACCESS_KEY="unused-syntactic-placeholder"
```

> [!TIP]
> **KPL C++ Daemon Note**: If legacy applications use the classic Java `KinesisProducer` wrapper around the native `kinesis_producer` C++ binary (rather than AWS SDK v2 `KinesisAsyncClient` batching), configure `KinesisProducerConfiguration.setKinesisEndpoint("127.0.0.1").setKinesisPort(4569).setVerifyCertificate(false)` (note: `aws-kinesis` supports an optional self-contained loopback-only listener or plaintext HTTP depending on KPL version; AWS SDK v2 + KCL v3 pure-Java clients speak plaintext HTTP natively via `AWS_ENDPOINT_URL_KINESIS`).
>
> **KCL CloudWatch Sink**: By default, KCL v2/v3 instantiates a `CloudWatchAsyncClient` and periodically calls `PutMetricData` (`MillisBehindLatest`, `LeaseRenewals`); if CloudWatch fails, KCL logs noisy errors or stalls shutdown. `aws-kinesis` exposes a built-in `PutMetricData` handler (both Query/XML and `GraniteServiceVersion20100801.PutMetricData` CBOR/JSON) on `:4569` that translates KCL metrics into OpenTelemetry gauges and returns `200 OK`.

### 2.2 Three-Mode Caller Verification & 4-Layer Cloud Audit (`AUTH_MODE`)
Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), `aws-kinesis` supports three configurable identity and audit modes:

1. **`FEDERATED_PRINCIPAL` *(Default for user-attributed streams & `gateway` deployments)***:
   - **Built-in STS Broker + SigV4 Verification**: Callers authenticate via `AssumeRoleWithWebIdentity` / `AssumeRole` on `AWS_ENDPOINT_URL_STS`, exchanging an OIDC/Entra JWT via **GCP Workforce / Workload Identity Federation** (`sts.googleapis.com/v1/token`, cached in a singleflight sharded encrypted token cache) for ephemeral `ASIA...` credentials + a Cloud KMS AES-256-GCM AEAD-sealed `X-Amz-Security-Token`. Every JSON 1.1, CBOR 1.1, and `SubscribeToShard` request **cryptographically verifies `AWS4-HMAC-SHA256`** (`x-amz-content-sha256` / payload digest), rejecting tampered requests with `400 IncompleteSignature` / `403 InvalidSignatureException`. High-QPS shared producer pools may also pass `X-Bridge-Actor-Token: <OIDC JWT>` verified locally via JWKS in `< 0.05 ms`.
   - **4-Layer Cloud Audit + Stream Lineage**: Outbound Pub/Sub RPCs attach per-RPC federated tokens (`authenticationInfo.principalSubject`), `X-Goog-Request-Reason`, signed `ce-actorsubject` / `x-bridge-audit-actor` Pub/Sub attributes on published records for downstream consumer lineage, and write `bridge.audit.v1` structured audit entries to the locked audit sink.
2. **`VERIFIED_HMAC_MAPPING` *(Multi-caller static IAM estates)***:
   - Verifies SigV4 `AWS4-HMAC-SHA256` against Secret Manager verifier keys and impersonates mapped per-caller GCP Service Accounts (`iamcredentials.googleapis.com`).
3. **`WORKLOAD_PASSTHROUGH` *(Explicit opt-in restricted strictly to `127.0.0.1` headless KPL/KCL workers)***:
   - Skips per-request SigV4 cryptographic verification on `127.0.0.1` only (refusing `0.0.0.0` bind without explicit break-glass override) and executes outbound Pub/Sub RPCs using the pod/VM's **GCP Workload Identity Service Account (ADC)**.

---

## 3. Control Plane vs. Data Plane Contract

| Operation | Category | `AUTO_PROVISION_DEV=false` (Prod Default) | `AUTO_PROVISION_DEV=true` (Dev / CI) |
| :--- | :--- | :--- | :--- |
| `PutRecord`, `PutRecords`, `GetShardIterator`, `GetRecords`, `SubscribeToShard` | Data Plane | **100% Supported** | **100% Supported** |
| `DescribeStream`, `DescribeStreamSummary`, `ListShards`, `ListStreams`, `DescribeLimits`, `ListTagsForStream`, `DescribeStreamConsumer`, `ListStreamConsumers` | Discovery Control Plane | **100% Supported** (Synthesizes `ACTIVE` stream & deterministic Virtual Shard ring from Pub/Sub topic/subscription metadata) | **100% Supported** |
| `RegisterStreamConsumer` (Enhanced Fan-Out) | Consumer Registration | **Idempotent Match**: Returns `ACTIVE` `ConsumerARN` if pre-provisioned EFO subscription set exists in Terraform; otherwise returns `AccessDeniedException` | **Auto-Provisions** `N` filtered EFO Pub/Sub Subscriptions on the fly |
| `CreateStream`, `UpdateShardCount`, `SplitShard`, `MergeShards`, `IncreaseStreamRetentionPeriod` | Mutating DDL | **Idempotent Verify (`CreateStream`) / Rejected (`AccessDeniedException`)** — Terraform manages virtual shard topology | **Supported** |
| `DeleteStream`, `DeregisterStreamConsumer` | Destructive DDL | **Rejected (`AccessDeniedException`)** | **Supported** |

---

## 4. Deep Wire-Protocol Contract (Stage 1 Go Bridge)

### 4.1 Dual Protocol Codec: `x-amz-json-1.1` AND `x-amz-cbor-1.1`
> [!WARNING]
> **Critical Wire Requirement**: AWS SDK for Java (used underneath KCL v1/v2/v3), KPL, and `aws-sdk-go` enable **AWS CBOR 1.1 (`application/x-amz-cbor-1.1`)** by default for Kinesis (`X-Amz-Target: Kinesis_20131202.<Op>`), whereas Python `boto3`, JS v3, and .NET send `application/x-amz-json-1.1` (or Smithy `rpc-v2-cbor`). A Kinesis bridge that only parses JSON will immediately fail (`400 UnknownOperationException` / deserialization crash) when connected to KCL or Java producers!

The Go bridge inspects `Content-Type` on every `POST /` request and mirrors the exact request media type in the response:

| Wire Feature | `application/x-amz-json-1.1` | `application/x-amz-cbor-1.1` (RFC 8949) |
| :--- | :--- | :--- |
| `Data` Payload | Base64-encoded UTF-8 JSON string (`"SGVsbG8="`) | Raw CBOR Major Type 2 byte string (`h'48656C6C6F'`) — zero Base64 overhead! |
| Timestamps (`ApproximateArrivalTimestamp`, `Timestamp`) | JSON float64 epoch seconds (`1764266500.412`) | CBOR Tag `1` (`0xC1`) wrapping epoch milliseconds (`int64`) or float64 seconds |
| Error Responses | JSON `{"__type": "ResourceNotFoundException", "message": "..."}` | CBOR Map `{"__type": "ResourceNotFoundException", "message": "..."}` |

### 4.2 KPL Protobuf Record De-Aggregation (`0xF3 0x89 0x9A C2`)
KPL aggregates multiple logical records into a single Kinesis `Data` blob:
```text
+---------------------------+----------------------------------------+----------------------+
| Magic Bytes (4B)          | Protobuf: kpl.AggregatedRecord         | Trailing MD5 (16B)   |
| 0xF3 0x89 0x9A 0xC2       | - string partition_key_table[]         | MD5(Protobuf bytes)  |
|                           | - string explicit_hash_key_table[]     |                      |
|                           | - Record records[] (pk_idx, data, tags)|                      |
+---------------------------+----------------------------------------+----------------------+
```
- **Ingest Detection**: On `PutRecord` and `PutRecords`, if `len(Data) > 20`, `Data[0:4] == []byte{0xF3, 0x89, 0x9A, 0xC2}`, and `md5.Sum(Data[4 : len(Data)-16]) == Data[len(Data)-16:]`:
  - In **`BILINGUAL_NATIVE` (Default)**: The bridge unpacks `kpl.AggregatedRecord` and publishes each inner `Record` as an individual `PubsubMessage` using `partition_key_table[rec.PartitionKeyIndex]` as `OrderingKey`. Stage 3 BigQuery, Dataflow, and Cloud Run consumers receive clean, unwrapped JSON/Avro events! KCL consumers also process individual records natively without modification.
  - In **`STRICT_ENVELOPE` (or `KPL_DEAGGREGATE=false`)**: The outer aggregated binary blob is stored intact in `PubsubMessage.Data` so only KCL's client-side `AggregatorUtil` unpacks it.

### 4.3 Deterministic Virtual Shard Architecture over Cloud Pub/Sub
To give `ListShards`, `GetShardIterator`, `GetRecords`, `SubscribeToShard`, and KCL's DynamoDB lease table 100% shard-level fidelity atop shard-less Cloud Pub/Sub:

1. **128-Bit MD5 Hash Ring Partitioning**:
   Each stream configures `VIRTUAL_SHARD_COUNT = N` (default `4`, e.g., `shardId-000000000000` .. `shardId-000000000003`), partitioning `[0, 2^{128}-1]` evenly:
   $$\text{ShardStart}(k) = k \cdot \left\lfloor \frac{2^{128}}{N} \right\rfloor, \quad \text{ShardEnd}(k) = \begin{cases} (k+1)\left\lfloor \frac{2^{128}}{N} \right\rfloor - 1 & k < N-1 \\ 2^{128} - 1 & k = N-1 \end{cases}$$
2. **Producer Shard Stamp (`PutRecord` / `PutRecords`)**:
   - Computes 128-bit `hashKey = ExplicitHashKey != "" ? parseUint128(ExplicitHashKey) : uint128BE(md5(PartitionKey))`.
   - Resolves `ShardId` from the hash ring.
   - Publishes to `projects/<proj>/topics/kin-<stream>` with:
     - `OrderingKey = PartitionKey` (strict per-`PartitionKey` ordering, identical to Kinesis!)
     - `Attributes["_kin_shard"] = ShardId`
   - Synthesizes a 56-digit monotonic decimal `SequenceNumber` (`fmt.Sprintf("496582%014d%012d%024d", shardIdx, publishEpochMs, atomicSeq)`).
   - **Partial Batch Failures (`PutRecords`)**: Up to `500` records or `5 MiB` per call. Returns HTTP `200 OK` with `FailedRecordCount` and per-index `Records[i]` (`{ShardId, SequenceNumber}` on success, `{ErrorCode: "ProvisionedThroughputExceededException" | "InternalFailure", ErrorMessage}` on transient Pub/Sub error) so KPL/SDK retry loops replay *only* failed records.
3. **Consumer Per-Shard Filtered Subscriptions**:
   - Terraform creates one topic `kin-<stream>` and `N` ordered subscriptions per consumer group:
     - Subscription ID: `kin-<stream>-<consumer>-shard-000000000000`
     - Subscription Filter: `attributes._kin_shard = "shardId-000000000000"`
     - `enable_message_ordering = true`, `retain_acked_messages = true` (enables repeatable `Seek`!).

### 4.4 `GetShardIterator`, `Seek` Semantics & `GetRecords` Cursor Lifecycle

| `ShardIteratorType` | Pub/Sub Translation on Shard Subscription `kin-<stream>-<consumer>-<shard>` |
| :--- | :--- |
| `LATEST` | Calls `Seek(Time: time.Now())` on initial iterator creation (or opens live tail stream). |
| `TRIM_HORIZON` | Calls `Seek(Time: time.Now().Add(-RetentionPeriod))` to replay from earliest retained message. |
| `AT_TIMESTAMP` | Calls `Seek(Time: req.Timestamp)` — exact native Pub/Sub timestamp replay! |
| `AT_SEQUENCE_NUMBER` / `AFTER_SEQUENCE_NUMBER` | Extracts embedded `publishEpochMs` from our 56-digit `SequenceNumber`, calls `Seek(Time: epochMs)`, and skips records `<= SequenceNumber` (`AFTER`) or `< SequenceNumber` (`AT`) on the initial `GetRecords` batch! |

#### Ack-on-Advance Cursor Semantics (Preventing Premature Ack Before KCL Checkpoint!)
Kinesis `GetRecords` does not have an explicit `DeleteMessage` RPC—instead, advancing to `NextShardIterator` in the *next* `GetRecords` call implicitly confirms receipt of the previous batch:
- When `GetRecords(ShardIterator_k)` pulls `M` messages from the shard's Pub/Sub subscription, the bridge holds their `ack_id`s in a short-lived iterator session (`ModifyAckDeadline = 60s`) and embeds `batch_token_k` inside the HMAC-signed `NextShardIterator` (`ShardIterator_{k+1}`).
- When the consumer calls `GetRecords(ShardIterator_{k+1})`, the bridge **acknowledges `batch_token_k`** on Pub/Sub and pulls batch `k+1`! If the KCL worker crashes *before* processing batch `k`, `batch_token_k` is never acknowledged and redelivers cleanly in order to the next KCL lease holder!

#### `PutRecords` Wire Example (JSON 1.1)
```http
POST / HTTP/1.1
Host: 127.0.0.1:4569
Content-Type: application/x-amz-json-1.1
X-Amz-Target: Kinesis_20131202.PutRecords

{
  "StreamName": "clickstream",
  "Records": [
    {
      "Data": "eyJ1c2VySWQiOiJ1LTQyIiwiZXZlbnQiOiJ2aWV3In0=",
      "PartitionKey": "u-42"
    }
  ]
}
```

```http
HTTP/1.1 200 OK
Content-Type: application/x-amz-json-1.1

{
  "EncryptionType": "KMS",
  "FailedRecordCount": 0,
  "Records": [
    {
      "SequenceNumber": "496582000000000000010017642665000000000000000000000001",
      "ShardId": "shardId-000000000001"
    }
  ]
}
```

### 4.5 Enhanced Fan-Out: `SubscribeToShard` over HTTP/2 `aws.eventstream`
KCL v2/v3 defaults to **Enhanced Fan-Out (EFO)** using `RegisterStreamConsumer` + `SubscribeToShard` over HTTP/2 streaming (`Content-Type: application/vnd.amazon.eventstream`):

1. Each registered EFO `ConsumerARN` maps to its own isolated set of `N` shard-filtered Pub/Sub subscriptions (`kin-<stream>-efo-<consumerName>-shard-<k>`), guaranteeing dedicated `2 MB/s+` fan-out throughput with zero contention against standard `GetRecords` consumers.
2. On `SubscribeToShard`, the Go bridge attaches a Pub/Sub `StreamingPull` client to that EFO shard subscription and writes binary **AWS EventStream** frames over HTTP/2:
   - Framing layout: `[total_len: uint32][headers_len: uint32][prelude_crc32: uint32][headers (:message-type="event", :event-type="SubscribeToShardEvent", :content-type="application/x-amz-cbor-1.1"|json)][payload][msg_crc32: uint32]`.
   - Emits keepalive `SubscribeToShardEvent` frames (`Records: []`, `MillisBehindLatest: 0`, `ContinuationSequenceNumber`) every **5 seconds** during quiet periods so AWS SDK Netty HTTP/2 read timers remain healthy.
   - Cleanly closes the 5-minute subscription window at `295s` with a non-null `ContinuationSequenceNumber`, prompting KCL to seamlessly re-subscribe.

---

## 5. Message Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 5.1 `BILINGUAL_NATIVE` Mapping (Default)
| Kinesis Record Field | Cloud Pub/Sub `PubsubMessage` Field | Stage 3 Native GCP Consumer View |
| :--- | :--- | :--- |
| `Data` *(de-aggregated user bytes)* | `Data` (`[]byte`) | Clean raw JSON / Protobuf / Avro bytes directly usable by **BigQuery Subscriptions**, **Dataflow**, and **Cloud Run**! |
| `PartitionKey` | `OrderingKey` | `msg.OrderingKey` (`u-42`) |
| Computed Virtual `ShardId` | `Attributes["_kin_shard"]` | Used by Stage 1/2 shard-filtered subscriptions; ignored harmlessly by Stage 3 topic subscribers |
| `ExplicitHashKey` *(if supplied)* | `Attributes["_kin_ehk"]` | Preserved only when explicitly set |
| `ApproximateArrivalTimestamp` | `PublishTime` | Native Pub/Sub broker `PublishTime` |
| `SequenceNumber` | Synthesized deterministically from `(shardIdx, PublishTime, MessageId)` | Monotonic 56-digit string for KCL checkpointing |
| Verified Caller Identity (`FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`) | `Attributes["ce-actorsubject"]` & `Attributes["x-bridge-audit-actor"]` | Non-repudiable stream producer lineage for BigQuery/Dataflow/KCL audit consumers |

> [!NOTE]
> **Stage 3 Producer -> Stage 1 KCL Consumer Interoperability**: What if a Stage 3 native GCP microservice publishes directly to `kin-<stream>` without setting `Attributes["_kin_shard"]`?
> - Stage 2 SDKs always stamp `_kin_shard = hashRing(OrderingKey)`.
> - For pure Stage 3 native producers, either include the 5-line helper setting `_kin_shard` OR enable Terraform option `enable_unsharded_catchall = true`, which routes messages missing `_kin_shard` (`NOT attributes:_kin_shard`) onto `shardId-000000000000` (or re-stamps via SMT / Single-Message Transform in Pub/Sub!). In fact, **Google Cloud Pub/Sub Single-Message Transforms (SMTs / JavaScript UDFs)** on the Topic can compute `attributes["_kin_shard"]` automatically at ingest on the Pub/Sub broker for *every* publisher—Stage 1, Stage 2, and Stage 3 alike! Terraform module enables a topic-level Pub/Sub UDF (`enable_topic_shard_udf = true`) when hybrid Stage 3 publishing into Stage 1 KCL consumers is active.

### 5.2 `STRICT_ENVELOPE` Mode (`MESSAGE_MODE=STRICT_ENVELOPE`)
Preserves KPL `0xF3899AC2` aggregated frames without unpacking and wraps record metadata (`explicitHashKey`, `encryptionType`, `kplAggregated`) in a JSON/Protobuf envelope inside `PubsubMessage.Data`.

---

## 6. Error & Status Code Mapping Matrix

Responses match the caller's negotiated encoding (`application/x-amz-cbor-1.1` or `application/x-amz-json-1.1`).

| GCP Pub/Sub / Bridge Condition | HTTP Status | Kinesis `__type` / Error Code | KPL / KCL Client Reaction |
| :--- | :--- | :--- | :--- |
| `codes.NotFound` (Stream or Consumer missing) | `400 Bad Request` | `ResourceNotFoundException` | Halts or triggers dev auto-create |
| Expired or tampered `ShardIterator` HMAC | `400 Bad Request` | `ExpiredIteratorException` | KCL automatically calls `GetShardIterator(AFTER_SEQUENCE_NUMBER)` to recover! |
| Invalid `PartitionKey` (`len == 0` or `> 256` UTF-8 chars) or `Data > 1 MiB` (`10 MB` configurable) | `400 Bad Request` | `ValidationException` / `InvalidArgumentException` | Immediate fast-fail |
| `PutRecords` batch `> 500` records or `> 5 MiB` (`10 MB` configurable) | `400 Bad Request` | `InvalidArgumentException` | SDK splits batch |
| `codes.ResourceExhausted` (Pub/Sub `1 MB/s` per `ordering_key` or quota) | `400` *(or per-record in `PutRecords`)* | `ProvisionedThroughputExceededException` | Triggers native KPL/KCL exponential backoff & jitter! |
| `Seek` / `RegisterStreamConsumer` concurrent mutation | `400 Bad Request` | `ResourceInUseException` / `LimitExceededException` | Retries after backoff |
| SigV4 HMAC mismatch / expired STS `SessionToken` / invalid OIDC JWT | `403 Forbidden` | `InvalidSignatureException` / `ExpiredTokenException` | Refreshes STS credentials (`bridge.audit.v1` `DENY`) |
| `codes.PermissionDenied` / DDL blocked (`AUTO_PROVISION_DEV=false`) | `400 Bad Request` | `AccessDeniedException` | Fails DDL cleanly |
| `codes.Unavailable` / `codes.Internal` | `500 Internal Server Error` | `InternalFailure` | Retried automatically by AWS SDK |

---

## 7. Stage 2 Source-Compatible Wrapper Libraries (All 5 Languages)

Stage 2 SDKs expose Kinesis-compatible producer and shard/stream consumer interfaces directly over `cloud.google.com/go/pubsub` (and equivalents in Python, TS, Java, .NET), eliminating CBOR/HTTP serialization while exposing `.native`.

| Language | Package Name | Source SDK Surface Mirrored | `.native` Escape Hatch |
| :--- | :--- | :--- | :--- |
| **Python** | `gcp-bridge-aws-kinesis` | `boto3.client("kinesis")` | `google.cloud.pubsub_v1.PublisherClient` & `SubscriberClient` |
| **TypeScript / Node.js** | `@gcp-migration-bridges/aws-kinesis` | `@aws-sdk/client-kinesis` (`KinesisClient`, `PutRecordsCommand`, `SubscribeToShardCommand`) | `@google-cloud/pubsub` (`PubSub`) |
| **Java** | `dev.gcpmigrationbridges:aws-kinesis` | `KinesisClient` & `KinesisAsyncClient` (Plug-in compatible with **KCL v2.x / v3.x `KinesisAsyncClient`**!) | `com.google.cloud.pubsub.v1.Publisher` / `Subscriber` |
| **C# / .NET** | `GcpMigrationBridges.Aws.Kinesis` | `Amazon.Kinesis.IAmazonKinesis` | `Google.Cloud.PubSub.V1` |
| **Go** | `github.com/mdhedley/gcp-migration-bridges/sdks/go/awskinesis` | `*kinesis.Client` (`PutRecord`, `PutRecords`, `GetRecords`, `SubscribeToShard`) | `*pubsub.Client` (`cloud.google.com/go/pubsub/v2`) |

### 7.1 Java (`dev.gcpmigrationbridges:aws-kinesis` — Direct KCL v2/v3 Injection!)
```java
import dev.gcpmigrationbridges.aws.kinesis.GcpKinesisAsyncClient;
import software.amazon.awssdk.services.kinesis.KinesisAsyncClient;
import software.amazon.awssdk.services.kinesis.model.*;

// Implements KinesisAsyncClient directly — pass straight into KCL ConfigsBuilder!
GcpKinesisAsyncClient kinesis = GcpKinesisAsyncClient.builder()
    .projectId("my-gcp-proj")
    .virtualShardCount(8)
    .build();
KinesisAsyncClient asyncClient = kinesis;

asyncClient.putRecord(PutRecordRequest.builder()
    .streamName("clickstream")
    .partitionKey("u-42")
    .data(SdkBytes.fromUtf8String("{\"event\":\"view\"}"))
    .build()).join();

// Escape hatch to com.google.cloud.pubsub.v1.Publisher
var nativePub = kinesis.getNative().publisherForStream("clickstream");
```

### 7.2 Python (`gcp-bridge-aws-kinesis`)
```python
from gcp_bridge_aws_kinesis import KinesisClient

kinesis = KinesisClient(project_id="my-gcp-proj", virtual_shard_count=4)

kinesis.put_records(
    StreamName="clickstream",
    Records=[
        {"Data": b'{"userId": "u-42", "event": "view"}', "PartitionKey": "u-42"},
        {"Data": b'{"userId": "u-99", "event": "buy"}', "PartitionKey": "u-99"},
    ],
)

shards = kinesis.list_shards(StreamName="clickstream")["Shards"]
it = kinesis.get_shard_iterator(
    StreamName="clickstream", ShardId=shards[0]["ShardId"], ShardIteratorType="LATEST"
)["ShardIterator"]
records = kinesis.get_records(ShardIterator=it, Limit=100)["Records"]

# Escape hatch to google.cloud.pubsub_v1
_ = kinesis.native.publisher
```

### 7.3 TypeScript / Node.js (`@gcp-migration-bridges/aws-kinesis`)
```typescript
import { KinesisClient, PutRecordsCommand, SubscribeToShardCommand } from "@gcp-migration-bridges/aws-kinesis";

const kinesis = new KinesisClient({ projectId: "my-gcp-proj", virtualShardCount: 4 });

await kinesis.send(new PutRecordsCommand({
  StreamName: "clickstream",
  Records: [{ Data: Buffer.from('{"event":"view"}'), PartitionKey: "u-42" }],
}));

// Escape hatch to @google-cloud/pubsub
const topic = kinesis.native.topic("kin-clickstream");
```

### 7.4 C# / .NET (`GcpMigrationBridges.Aws.Kinesis`)
```csharp
using System.Text;
using Amazon.Kinesis;
using Amazon.Kinesis.Model;
using GcpMigrationBridges.Aws.Kinesis;

GcpAmazonKinesisClient kinesis = new(new GcpKinesisOptions { ProjectId = "my-gcp-proj", VirtualShardCount = 4 });
IAmazonKinesis client = kinesis;

await client.PutRecordAsync(new PutRecordRequest
{
    StreamName = "clickstream",
    PartitionKey = "u-42",
    Data = new MemoryStream(Encoding.UTF8.GetBytes("{\"event\":\"view\"}"))
});

var nativeClient = kinesis.Native;
```

### 7.5 Go (`github.com/mdhedley/gcp-migration-bridges/sdks/go/awskinesis`)
```go
package main

import (
	"context"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/awskinesis"
)

func send(ctx context.Context) error {
	client, err := awskinesis.NewClient(ctx, awskinesis.Config{ProjectID: "my-gcp-proj", VirtualShardCount: 4})
	if err != nil {
		return err
	}
	defer client.Close()

	_, err = client.PutRecord(ctx, &kinesis.PutRecordInput{
		StreamName:   aws.String("clickstream"),
		PartitionKey: aws.String("u-42"),
		Data:         []byte(`{"event":"view"}`),
	})

	_ = client.Native() // *pubsub.Client
	return err
}
```

---

## 8. Deployment Topologies & Composable Terraform Contract

### 8.1 KCL Co-Deployment Pattern (Combining Bridge `07-aws-kinesis` + Bridge `01-aws-dynamodb`)
For KCL v2/v3 applications in Stage 1, the Pod / Cloud Run service runs:
1. Application container (unmodified KCL Java/Python/.NET binary).
2. `aws-kinesis` sidecar (`127.0.0.1:4569` — handles Kinesis CBOR/JSON/HTTP2 EventStream + KCL CloudWatch metric sink).
3. `aws-dynamodb` sidecar (`127.0.0.1:8000` — handles KCL's `<appName>` shard lease, owner heartbeat, and sequence checkpoint table in Cloud Firestore!).

### 8.2 Terraform Module (`//terraform/modules/aws-kinesis`)

#### Input Variables (`variables.tf`)
| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(required)* | Target GCP Project ID |
| `region` | `string` | *(required)* | GCP Region |
| `streams` | `map(object)` | `{}` | Map of Kinesis streams: `virtual_shard_count` (default `4`), `retention_hours` (`24..8760`, up to `31d` in Pub/Sub), `efo_consumers = list(string)`, `enable_bigquery_sink`, `enable_topic_shard_udf` |
| `deployment_mode` | `string` | `"sidecar"` | `"sidecar"` (`127.0.0.1:4569`, HTTP/1.1 + HTTP/2 `h2c`) or `"gateway"` (VPC-internal Cloud Run with HTTP/2 enabled) |
| `message_mode` | `string` | `"BILINGUAL_NATIVE"` | `"BILINGUAL_NATIVE"` (with KPL de-aggregation) or `"STRICT_ENVELOPE"` |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"` (STS + SigV4 + Workforce/Workload Federation), `"VERIFIED_HMAC_MAPPING"`, or `"WORKLOAD_PASSTHROUGH"` (`127.0.0.1` only) |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID for `FEDERATED_PRINCIPAL` token exchange |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | Upstream OIDC JWKS URI & issuer URL for `AssumeRoleWithWebIdentity` / `X-Bridge-Actor-Token` |
| `sts_session_kms_key_id` | `string` | `null` | Cloud KMS CryptoKey ID sealing stateless `X-Amz-Security-Token` AEAD session envelopes |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"`, `"mutations_and_denials"`, or `"minimal"` (`bridge.audit.v1` + Data Access Audit Logs) |
| `immutable_audit_retention_days` | `number` | `365` | Locked Cloud Logging bucket retention days when `audit_profile = "compliance_strict"` |

#### Outputs (`outputs.tf`)
| Output | Description |
| :--- | :--- |
| `sidecar_container_spec` | Container definition (`127.0.0.1:4569`, `h2c` enabled for `SubscribeToShard`, `< 30 MB` image) |
| `client_env_vars` | `{ AWS_ENDPOINT_URL_KINESIS = "http://127.0.0.1:4569", AWS_ENDPOINT_URL_CLOUDWATCH = "http://127.0.0.1:4569" }` |
| `pubsub_topic_ids` | Map of stream name -> `projects/<id>/topics/kin-<stream>` (connect Stage 3 BigQuery / Dataflow directly here!) |
| `shard_subscription_ids` | Nested map `(stream, consumer, shard_id) -> subscription_id` |

#### Least-Privilege IAM Bindings
| Principal | GCP Role | Scope | Justification |
| :--- | :--- | :--- | :--- |
| Producer SA | `roles/pubsub.publisher` | `kin-<stream>` Topics | `PutRecord` & `PutRecords` |
| Consumer / KCL SA | `roles/pubsub.subscriber` + `roles/pubsub.viewer` | Stream's Shard Subscriptions | `GetRecords`, `SubscribeToShard`, `GetShardIterator` (`Seek` requires `pubsub.subscriptions.consume` + `seek` included in `roles/pubsub.subscriber` or custom role with `pubsub.subscriptions.seek` / `roles/pubsub.editor` on sub!) |

*(Note: In GCP IAM, `pubsub.subscriptions.seek` is included in `roles/pubsub.editor` rather than base `roles/pubsub.subscriber`; the Terraform module creates a minimal custom role `kinesisBridgeConsumer` containing `pubsub.subscriptions.consume`, `pubsub.subscriptions.get`, and `pubsub.subscriptions.seek` scoped strictly to the stream's subscriptions!)*

---

## 9. Quantitative Scaling Analysis, Limits & Operational Caveats

### 9.1 AWS Kinesis vs. Google Cloud Pub/Sub Scaling Comparison

| Dimension | AWS Kinesis Data Streams | GCP Pub/Sub + `aws-kinesis` | Engineering Analysis & Guidance |
| :--- | :--- | :--- | :--- |
| **Write Throughput Limit** | **`1 MB/s` or `1,000 records/s` per Shard** (exceeding triggers `ProvisionedThroughputExceededException` even if only 2 keys collide on 1 shard!) | **`1 MB/s` per `OrderingKey` (`PartitionKey`)**; **NO per-shard write ceiling** (`GB/s` per topic across distinct keys!) | **Massive Scaling Upgrade**: On Kinesis, 500 keys mapped to `shard-0` share a single `1 MB/s` cap. On Pub/Sub, *each individual `PartitionKey`* gets up to `1 MB/s`, so `shard-0` can sustain `50+ MB/s` of writes across distinct `PartitionKey`s! Only a single hot key (`PartitionKey="constant"`) is capped at `1 MB/s`. |
| **Read Throughput per Virtual Shard** | `2 MB/s` shared (`GetRecords`) or `2 MB/s` per EFO consumer | **`10–20+ MB/s`** per `StreamingPull` stream (`SubscribeToShard`), bounded only by worker CPU | Virtual shard count `N` now governs **KCL consumer parallelism** (number of KCL worker threads/pods) rather than write throttling! Set `virtual_shard_count` equal to desired max KCL worker concurrency (e.g., `8`, `16`, `32`). |
| **Max Record Size** | `1 MiB` (extended `10 MiB` opt-in) | **`10 MB`** native | Full parity up to `10 MB`. |
| **Stream Retention** | `24 hours` default, up to `365 days` | `10m` to **`31 days`** (`744 hours`) on Topic & Subscription | Workloads needing `<= 31 days` replay use `Seek` natively; for `> 31 days` archival, Terraform enables `enable_gcs_archive` (managed Pub/Sub -> Cloud Storage Avro subscription). |
| **Subscriptions Quota** | `20` EFO consumers per stream | `10,000` subscriptions per topic (`virtual_shard_count * (1 + num_efo_consumers)`) | Even `64` virtual shards × `10` EFO consumers = `640` subscriptions—well under Pub/Sub's `10,000` subscriptions/topic limit. |

### 9.2 Memory, CPU & HTTP/2 Footprint (Stage 1 Go Bridge)
- **Zero-Copy CBOR & KPL Unpacking**: Streaming CBOR decoder (`fxamacker/cbor/v2`) + pooled protobuf buffers keep allocations minimal (`< 0.45 ms` p99 `PutRecords` overhead for 100-record KPL batches).
- **Memory**: `~15 MB` base RSS + `~1.5 MB` per active `SubscribeToShard` `StreamingPull` buffer (`64 MiB` sidecar limit easily supports 16 active shards per pod).
- **Observability**: Exports `bridge_kinesis_records_ingested_total{stream, shard, kpl_deaggregated="true|false"}`, `bridge_kinesis_records_delivered_total{stream, shard, mode="poll|efo"}`, `bridge_kinesis_iterator_seeks_total{stream, type}`, and bridged KCL `bridge_kinesis_kcl_millis_behind_latest{app, shard}`.

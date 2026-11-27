# Scaling Concerns, Quotas & Performance Engineering Guide

## 1. Why Migration Bridges Fail at Scale Without Explicit Engineering

A migration bridge that passes functional unit tests at 10 requests/sec can fail catastrophically at 50,000 requests/sec due to **impedance mismatches** across two distinct layers:

1. **Bridge Runtime Layer Bottlenecks:** Loopback serialization overhead, Cloud Run request-scoped CPU throttling killing background heartbeats, unbounded memory growth in `ReceiptHandle`/`ack_id` maps, HTTP/1.1 head-of-line blocking, or gRPC single-channel saturation.
2. **Cloud-to-Cloud Platform Physics Mismatches:** AWS and Azure partition, throttle, and buffer workloads differently than GCP. For example, SQS FIFO scales per message group differently than Pub/Sub's **1 MB/s per `ordering_key`** ceiling; Azure `AppendBlob` permits high-rate appends whereas GCS enforces **1 mutation/sec per object name** and **32-source `Compose`** limits; AWS Secrets Manager / SSM workloads polling on every Lambda invocation will exhaust GCP Secret Manager quotas and incur steep per-10k-access charges without sidecar TTL caching.

This guide documents all cross-cutting and service-specific scaling constraints and mandates concrete engineering mitigations in every bridge artifact and Terraform template.

---

## 2. Cross-Cutting Bridge Layer Scaling Concerns

### 2.1 gRPC Channel Pool Saturation (`cloud.google.com/go`)

- **The Bottleneck:** HTTP/2 multiplexes up to `100` concurrent streams per TCP/TLS connection on Google Cloud APIs (`spanner.googleapis.com`, `bigtable.googleapis.com`, `pubsub.googleapis.com`, `firestore.googleapis.com`). A high-concurrency Go sidecar driving >200 concurrent RPCs over a single gRPC channel queues streams client-side, spiking p99 latency from 3ms to >80ms.
- **Mandatory Mitigation:**
  - Configure `option.WithGRPCConnectionPool(N)` scaled automatically to `max(4, 2 * GOMAXPROCS)` (and Spanner's native `SessionPoolConfig` / multiplexed sessions).
  - Enable **DirectPath gRPC** (`GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS=true` where supported for Spanner, Bigtable, and GCS) inside GKE/Compute Engine to bypass GFE proxies and cut tail latency by 30–50%.

### 2.2 Cloud Run CPU Throttling vs. Background Bridge Loops

- **The Bottleneck:** By default on Cloud Run (`cpu_idle = true`), Google throttles container vCPUs to near-zero milliseconds the moment an inbound HTTP response completes. For stateless request/response bridges (`aws-dynamodb`, `secrets-config-kms`), this is ideal. However, for stateful messaging/streaming bridges (`aws-sqs-sns`, `azure-servicebus-queues`, `aws-kinesis`, `azure-eventhubs`) that run background goroutines to extend Pub/Sub `ModifyAckDeadline` leases or maintain AMQP 1.0 / `StreamingPull` pipes, CPU throttling freezes heartbeats—causing spurious message redeliveries and duplicate processing!
- **Mandatory Mitigation:**
  - Terraform modules for messaging/streaming bridges automatically enforce `cpu_idle = false` (instance-based billing) or **Cloud Run Worker Pools** whenever background lease/pull loops are enabled.

### 2.3 Sidecar Memory Bounds & Streaming Zero-Copy (`O(1)` Buffers)

- **The Bottleneck:** In `sidecar_spec` mode, every pod pays for sidecar memory. If an object storage bridge (`azure-blob-storage` or `aws-s3-advanced`) buffers an entire `PutBlob` / `UploadPart` body (up to 4 GiB / 5 GiB) in Go heap memory before forwarding to GCS, a single concurrent upload will `OOMKill` the pod!
- **Mandatory Mitigation:**
  - Enforce streaming `io.Reader` → `storage.Writer` pipelines using pooled `sync.Pool` 64 KiB / 256 KiB ring buffers (`ChunkSize` configurable, defaulting to `8 MiB` only when resumable retry buffering is needed, or `0` zero-buffer single-shot streaming via GCS gRPC `BidiWriteObject`).
  - Note **Cloud Run HTTP/1.1 32 MiB Request Limit:** Standalone `cloud_run_internal` services over HTTP/1.1 reject non-streaming bodies >32 MiB (`413 Payload Too Large`). Large blob workloads MUST either use **Localhost Sidecar Mode** (no 32 MiB Cloud Run ingress limit!), **HTTP/2 streaming**, or **Presigned/Signed URL Direct-to-GCS Bypass**.

### 2.4 Stateful Lease Maps in Standalone Gateway vs. Sidecar Topology

- **The Bottleneck:** SQS (`DeleteMessage(ReceiptHandle)`) and Azure Queue Storage (`popreceipt`) allow a worker to receive a message on HTTP connection 1 and delete/extend it minutes later on HTTP connection 2. In a multi-replica **Standalone Cloud Run Gateway** (`cloud_run_internal`), replica A may hold the active Pub/Sub `StreamingPull` stream while `DeleteMessage` lands on replica B!
- **Mandatory Mitigation:**
  - **Sidecar Topology (Recommended):** Because the sidecar is `1:1` local (`127.0.0.1`) with the worker process, `ReceiveMessage` and `DeleteMessage` **always** hit the exact same sidecar memory space!
  - **Standalone Gateway Topology:** Uses Pub/Sub **Unary `Pull` + stateless `ack_id` encoding** inside `ReceiptHandle` (valid up to 600s ack deadline without sticky routing!). Only if `VisibilityTimeout > 600s` is required on a multi-replica standalone gateway does the bridge enable a shared Redis/Firestore lease coordinator.

### 2.5 Identity Federation, STS Token Caching & Cloud Audit Log Volume

- **The Bottleneck:** In `FEDERATED_PRINCIPAL` and `VERIFIED_HMAC_MAPPING` modes (see [`06-identity-and-audit-architecture.md`](06-identity-and-audit-architecture.md)), calling `sts.googleapis.com/v1/token` or `iamcredentials.googleapis.com` `GenerateAccessToken` on every RPC adds `15–40 ms` latency and exhausts GCP STS/IAM token-minting QPS limits (~6,000 QPS). Conversely, enabling raw `DATA_READ` Cloud Audit Logs on a 200,000 QPS NoSQL cache table generates terabytes of daily logging cost.
- **Mandatory Mitigation:**
  - **Sharded Encrypted STS Cache + `singleflight`:** Cache exchanged federated/impersonated GCP tokens keyed by `HMAC-SHA256(boot_key, incoming_token)` with proactive refresh at 80% TTL (`< 0.05 ms` memory hit) and multiplex per-user OAuth tokens via `credentials.PerRPCCredentials` over the shared gRPC channel pool.
  - **`O(1)` Streaming SigV4 Verification:** Verify `aws-chunked` per-64KiB chunk signatures incrementally in flight without heap-buffering multi-GB S3 uploads.
  - **Tiered Terraform `audit_profile`:** Default high-QPS data planes to `"mutations_and_denials"` (`100%` of writes, admin reads, token exchanges, and denials + configurable read sampling), reserving `"compliance_strict"` (`100% DATA_READ + DATA_WRITE` + locked retention sink) for KMS, Secrets, PHI/PCI buckets, and regulated datasets.

---

## 3. Service-by-Service Platform Quota & Physics Matrix

| Bridge | Source Cloud Scaling Expectation | GCP Backing Quota / Physics Limit | Failure Mode at Scale | Architectural & Terraform Mitigation |
|---|---|---|---|---|
| **01 `aws-dynamodb` & 02 `azure-cosmos-nosql`** | Linear horizontal partition scaling on arbitrary hash keys; 400 KB (DDB) / 2 MB (Cosmos) max item; 100-item ACID transactions. | **Firestore:** Lexicographic key prefix hotspotting (**500/50/5** rule on Standard; higher on Enterprise, up to **16 MiB** docs).<br>**Spanner:** Auto-splits by load, ~2–5 min split warm-up; **10 MiB** row limit; **80,000 mutations** per commit.<br>**Bigtable:** ~10k QPS/node read/write; **no multi-row ACID**. | Monotonically increasing Partition Keys (`2026-11-27T...`, auto-increment IDs) hotspot a single storage tablet! | **1.** Select **Firestore Enterprise** for elastic serverless, **Spanner** for strict multi-item ACID & heavy GSI joins, **Bigtable** for >100k QPS pure KV.<br>**2.** Optional deterministic key-prefix hash salting in `STRICT_ENVELOPE` mode or Spanner bit-reversed/UUID key guidance.<br>**3.** Pre-split Spanner tables in Terraform (`SPLIT POINTS`) before bulk cutover. |
| **03 `aws-sqs-sns` & 04 `azure-servicebus-queues`** | SQS unlimited standard QPS; SQS FIFO up to 3,000–70,000 msg/s across message groups; Visibility Timeout up to **12h**. | **Pub/Sub:** Millions of msg/s regionally, **10 MB** max message, **600s (10m)** max single `ackDeadline`, **1 MB/s publish ceiling per individual `ordering_key`**, regional endpoint required for global ordering. | **1.** Coarse `MessageGroupId`/`SessionId` (e.g., `tenant="global"`) hits **1 MB/s** ordering key cap.<br>**2.** >10m batch jobs expire ack deadlines. | **1.** Bridge pins Pub/Sub publisher to a deterministic regional endpoint (`us-central1-pubsub.googleapis.com`).<br>**2.** Sidecar auto-heartbeats `ModifyAckDeadline` up to configured `VisibilityTimeout` (12h) while lease is active.<br>**3.** `bridge-compass` flags low-cardinality `MessageGroupId` patterns. |
| **05 `aws-eventbridge` & 06 `azure-eventgrid`** | Tens of thousands of `PutEvents`/sec; hundreds of complex JSON body rules per bus. | **Eventarc / Pub/Sub:** Up to **1,000–10,000 subscriptions** per topic; Pub/Sub filter checks **attributes only** (not JSON payload body); Eventarc Advanced supports CEL over CloudEvents. | Mapping 500 deep-JSON EventBridge rules to bridge-side fanout CPU-saturates the publisher sidecar. | Compile top-level `source`, `detail-type`, and extracted promotion fields into `PubsubMessage.attributes` at publish time so GCP's server-side Pub/Sub / Eventarc filters drop non-matching events at line rate! |
| **07 `aws-kinesis` & 08 `azure-eventhubs`** | `1 MB/s` or `1,000 records/s` ingress / `2 MB/s` egress per Shard / Throughput Unit; replay by sequence/offset for 1–365 days. | **Pub/Sub:** Up to **31 days** topic retention; `Seek` supports **timestamp** or **Snapshots** (not arbitrary per-message byte offsets); **1 MB/s** per `ordering_key`. | High-volume producer writing `10 MB/s` to a *single* `PartitionKey` throttles on Pub/Sub ordering key; consumer expecting >31d offset replay fails. | **1.** Map `PartitionKey` → `ordering_key` (or hash across virtual shard subscriptions when ordering is per-partition).<br>**2.** Document clear architectural fork: if workload requires >31-day retention or exact Kafka offset-seek semantics, route to **GCP Managed Service for Apache Kafka**. |
| **09 `azure-blob-storage` & 10 `aws-s3-advanced`** | High-frequency `AppendBlock` logging to a single blob; 50,000-block `BlockBlob` uploads; 5,500 GET / 3,500 PUT per prefix/sec (S3). | **GCS:** Auto-scales prefixes smoothly (initial ~5,000 read / 1,000 write ops/sec ramping automatically), **5 TiB** max object, **MAX 1 mutation/sec to the SAME object name**, **MAX 32 source components per `Compose` call**. | Calling `AppendBlock` 50 times/sec on `app.log` hits GCS `429 TooManyRequests` (`1 write/sec/object`), and `PutBlockList` with 1,000 blocks exceeds single `Compose(32)`! | **1. `PutBlockList (>32 blocks)`:** Bridge executes parallel logarithmic 32-ary `Compose` tree ($32^2 = 1,024$, $32^3 = 32,768$ blocks in 2–3 fast metadata-only rounds!) and cleans staging prefix via async delete + 1-day GCS Lifecycle rule.<br>**2. `AppendBlob`:** Micro-batch coalescing window (configurable `250ms–1s`) or segment-append + periodic tree-compose. |
| **11 `secrets-config-kms`** | Apps frequently call `GetSecretValue` / `GetParameter` per request; KMS `Decrypt` up to 10,000–100,000 QPS per region. | **Secret Manager:** `64 KiB` max secret size; regional/global access quotas (~1,500–10,000 QPS default) + billed per 10,000 access ops.<br>**Cloud KMS:** Software keys high QPS, **Cloud HSM** keys strictly rate-limited (hundreds to low thousands QPS). | Uncached per-request `GetSecretValue` in high-QPS services causes `429 ResourceExhausted` and surprise Secret Manager API bills. | **1.** Built-in **opt-in in-memory LRU + TTL cache** (default `60s` TTL with jitter + `AWSCURRENT` ETag invalidation) in both Stage 1 sidecar and Stage 2 SDKs—cutting backend calls by >99%!<br>**2.** Promote `GenerateDataKey` local envelope encryption over raw KMS `Encrypt`/`Decrypt` on hot paths. |
| **12 `serverless-runtime-shims`** | **AWS Lambda:** Strict `concurrency = 1` per execution environment (single-threaded global variable safety!).<br>**Azure Functions:** Multi-concurrent per worker host. | **Cloud Run:** Defaults to `maxInstanceRequestConcurrency = 80` per container instance! | Deploying a Python/Node/Java Lambda handler that mutates global/module-scope request state onto Cloud Run with `concurrency = 80` causes **data corruption / race conditions across concurrent requests**! | **1.** `aws-lambda-shim` Terraform module defaults `max_instance_request_concurrency = 1` for strict Day-1 Lambda safety, with an explicit opt-in `concurrency > 1` toggle once `bridge-compass` verifies statelessness!<br>**2.** Enable **Cloud Run Startup CPU Boost** + min-instances options for JVM/.NET cold starts. |

---

## 4. Latency Overhead & Sizing Benchmarks (Design Targets)

Every Stage 1 Go wire bridge is engineered and load-tested against strict performance budgets before release:

| Metric | Stage 1 Sidecar (`127.0.0.1`) Budget | Stage 1 Internal Cloud Run Gateway Budget | Stage 2 In-Process Wrapper SDK Budget |
|---|---|---|---|
| **Added p50 Translation Latency** | `< 0.35 ms` | `< 1.8 ms` (includes intra-region VPC hop) | `< 0.05 ms` (in-memory struct mapping) |
| **Added p99 Translation Latency** | `< 1.20 ms` | `< 4.5 ms` | `< 0.20 ms` |
| **Idle Memory Footprint (RSS)** | `< 28 MiB` | `< 45 MiB` | `< 5 MiB` (library heap) |
| **Memory Under 1,000 RPS Load** | `< 96 MiB` (streaming bounded) | `< 256 MiB` | Proportional to native GCP SDK |
| **Container Cold Start Time** | `< 35 ms` (static Go binary) | `< 60 ms` | `0 ms` (linked in app) |

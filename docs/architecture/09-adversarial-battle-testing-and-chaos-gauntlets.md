# Adversarial Battle-Testing, Concurrency Chaos & Conformance Gauntlets (`F38`–`F43`)

## 1. Purpose & Architectural Scope

Functional unit tests (`Layer 1`), happy-path emulator tests (`Layer 2`), and query/filter golden corpora ([`F37` in `08-platform-drift-and-production-resilience.md`](08-platform-drift-and-production-resilience.md)) verify deterministic request/response translation. However, production infrastructure bridges face **adversarial runtime conditions** that sequential functional tests never exercise:

1. **Cryptographic Canonicalization Corner Cases:** Pathological URI escaping, duplicate query parameters, folded headers, and SAS version skew in custom SigV4/SAS verifiers.
2. **Distributed Concurrency & Lease-Expiry Races:** Contending multi-key ACID transactions under `codes.Aborted` retries, and message visibility/peek-lock expirations colliding at the exact millisecond with `DeleteMessage`/`Complete` or abrupt worker `SIGKILL`s.
3. **Ecosystem Storage Client & CLI Quirks:** Multipart/block-compose boundary trees (`>32` GCS objects), RFC 9110 conditional header precedence, UTF-8/URL-encoded listings, and real DevOps state-locking CLIs (`terraform`, `rclone`, `aws-cli`).
4. **Low-Level Binary Framing & Aborted-Stream Leaks:** Fragmented 1-byte TCP/WebSocket/AMQP frames, CBOR allocation bombs, split `aws-chunked` CRLF boundaries, and goroutine/memory leaks when clients abruptly `RST` mid-upload.
5. **Cross-Stage `BILINGUAL_NATIVE` Mutation Interference:** Legacy Stage 1 SDKs partially mutating records created or extended directly by Stage 3 native GCP services.
6. **Workflow State-Machine & Event-Envelope Edge Cases:** Complex Amazon States Language (ASL) `Choice`/`Retry`/`Catch`/`States.*` intrinsics and real Lambda/Functions trigger payloads.

This specification defines **six self-contained battle-testing gauntlets (`F38`–`F43`)**—all executable locally and in CI at **`$0.00` cloud spend** against local emulators and `mockgcp`—with unambiguous implementation blueprints, file paths, mathematical invariants, and permissively licensed (`Apache-2.0` / `MIT`) upstream test sources.

```mermaid
flowchart TB
    subgraph CryptoProto["Wire & Crypto Torture (Layer 1 — < 30s, $0)"]
        F38["F38: Crypto Canonicalization &\nDifferential Signer Fuzzing\n(aws-c-auth + Azurite + 1-Bit Tamper)"]
        F41["F41: Binary Framing, Byte-Dribble\n& Aborted-Stream Leak Gauntlet\n(CBOR / EventStream / Chunked / AMQP)"]
    end

    subgraph StatefulChaos["Concurrency, Storage & Coexistence Gauntlets (Layer 2 — < 3m, $0)"]
        F39["F39: Mini-Jepsen Linearizability\n& Lease/FIFO Nemesis Chaos\n(50-Worker Txns + Millisecond Expiry)"]
        F40["F40: Object Storage Gauntlet &\nCLI Dogfooding (ceph/s3-tests,\nrclone, Terraform S3+DDB Backend)"]
        F42["F42: Stateful Stage 1 <-> Stage 3\nBILINGUAL_NATIVE Ping-Pong Fuzzer\n(Non-Clobber & ETag Integrity)"]
    end

    subgraph ServerlessWorkflows["Workflows & Event Envelopes (Wave 4 — < 45s, $0)"]
        F43["F43: ASL State-Machine & Lambda/Func\nEvent-Envelope Conformance Corpus\n(stepfunctions-examples + powertools)"]
    end

    CryptoProto --> StatefulChaos --> ServerlessWorkflows
```

---

## 2. `F38` — Cryptographic Canonicalization Vectors & Differential Signer Fuzzing

### 2.1 Codebase Targets Under Test
- `bridges/pkg/bridgecore/auth/sigv4.go` (`CompositeSigV4Resolver`, `SigV4Credential`, canonical URI/query/header builder, presigned URL verifier)
- `bridges/pkg/bridgecore/auth/sigv4_streaming.go` (`AWS4-HMAC-SHA256-PAYLOAD` & `AWS4-HMAC-SHA256-PAYLOAD-TRAILER` chunk signature chain)
- `bridges/pkg/bridgecore/auth/azure_sas.go` (`UserDelegationKey`, `HMACUDKDeriver` primary + `previousKeys` rotation, Service SAS, Account SAS, and `SharedKey` / `SharedKeyLite`)

### 2.2 Workspace Layout & Permissive Upstream Test Corpora

```text
conformance/
├── scripts/
│   └── import_crypto_vectors.py                # Imports pinned Apache-2.0 / MIT upstream auth vectors
└── vectors/
    └── crypto/
        ├── THIRD_PARTY_NOTICES.md              # SPDX license notices & pinned upstream commit SHAs
        ├── aws-sigv4-official.golden.json      # Imported from awslabs/aws-c-auth (Apache-2.0)
        └── azure-sas-sharedkey.golden.json     # Imported from Azure/Azurite (MIT) + sv=2019..2026 matrix
bridges/pkg/bridgecore/auth/
├── crypto_golden_test.go                       # Executes all committed golden crypto vectors
└── fuzz_differential_test.go                   # Differential signer fuzzing against official AWS & Azure SDKs
```

1. **Official AWS CRT SigV4 Test Suite (`awslabs/aws-c-auth`, `Apache-2.0`, `tests/aws-sig-v4-test-suite/`):**
   - `import_crypto_vectors.py` imports every test case (raw HTTP request `.req`, canonical request `.creq`, string-to-sign `.sts`, signed header `.sreq`) covering:
     - **S3 vs. Non-S3 Path Normalization Divergence:** S3 *disables* path segment normalization and double-URL-encoding (`/a//b/../c%20d` signed literally in S3 vs normalized and double-encoded in DynamoDB, SQS, SNS, Kinesis, Secrets Manager, and KMS!).
     - **Query String Multimaps:** Duplicate parameter keys sorted lexicographically by key *and* value (`?Param1=z&Param1=a`), bare keys without `=` (`?acl` → `acl=`), and RFC 3986 tilde/space/plus encoding (`~` unescaped, `+` → `%20` vs `%2B`).
     - **Header Canonicalization:** Leading/trailing/interior sequential whitespace collapsing, mixed-case duplicate header names, multiline headers, and `Host` with explicit non-standard ports (`127.0.0.1:8081`).
2. **Azure SharedKey & Multi-Version SAS Matrix (`Azure/Azurite`, `MIT`):**
   - Covers `SharedKey`, `SharedKeyLite` (Table/Blob), Account SAS, Service SAS (`sr=b|c|bs|q`), and User-Delegation SAS (`skoid`/`sktid`/`skt`/`ske`/`sks`/`skv`) across **`sv=2019-02-02`, `2020-04-08`, `2020-12-06` (adds `ses` encryption scope line!), `2022-11-02`, and `2024-11-04`+**—verifying exact newline (`\n`) counts in the canonical string-to-sign per `sv` version and canonicalized resource ordering.

### 2.3 Differential Signer Fuzzing Specification (`fuzz_differential_test.go`)

Workers MUST implement three Go native fuzz targets (`go test -fuzz` in `bridges/pkg/bridgecore/auth`, adding official signers exclusively as `_test.go` test dependencies or a dedicated `conformance/crypto-fuzz/` module so `bridgecore` production dependencies stay minimal):

1. **`FuzzSigV4Differential`:**
   - **Generator:** Builds arbitrary `http.Request` instances from fuzz bytes: service mode (`s3` single-encode vs `dynamodb`/`sqs` RFC 3986 normalize), HTTP method, multi-segment UTF-8/percent-encoded paths, 0–10 query params (including duplicates), 0–8 custom `X-Amz-Meta-*` headers with whitespace padding, header vs presigned-query auth mode, and both `AKIA...` static keys and `ASIA...` AEAD-sealed `STSSession` tokens.
   - **Oracle Signing:** Signs the request using official `github.com/aws/aws-sdk-go-v2/aws/signer/v4` (`v4.NewSigner()`).
   - **Invariant 1 — Zero False Rejections (Completeness):** `bridgecore/auth` MUST accept 100% of `v4.Signer`-signed requests within `defaultSigV4ClockSkew` (`5m`).
   - **Invariant 2 — Zero False Accepts (1-Bit Tamper Soundness):** For every accepted request, the test deterministically mutates (a) 1 byte in `URL.RawPath`, (b) 1 byte in a signed query param, (c) 1 byte in a signed header, (d) 1 byte in the body, (e) swaps `AccessKeyID` against an unmatching `X-Amz-Security-Token` (`CompositeSigV4Resolver` constant-time binding check), and (f) shifts clock by `+6m` (`> defaultSigV4ClockSkew`). **100% of tampered variants MUST be rejected** with `ErrSignatureDoesNotMatch`, `ErrInvalidClientTokenId`, or `ErrExpiredToken` and `X-Bridge-Error-Origin: bridge-auth`.
2. **`FuzzAWSChunkedSigV4Differential`:**
   - Generates multi-chunk `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` streams (`CRC32`, `CRC32C`, `SHA256`), verifies 100% acceptance on valid chunk-signature chains, and asserts deterministic rejection (`ErrChunkSignatureRequired` / `ErrChecksumMismatch`) on chunk reordering, chunk truncation, dropped final `0`-byte chunk, or 1-bit trailer mutation.
3. **`FuzzAzureSASAndSharedKeyDifferential`:**
   - Signs random Blob/Queue/Table requests via official `github.com/Azure/azure-sdk-for-go/sdk/storage/azblob` (`SharedKeyCredential` and `sas.BlobSignatureValues`), verifies 100% acceptance (including `HMACUDKDeriver` `previousKeys` key-rotation fallback!), and asserts 100% rejection on permission (`sp=r` used for `PUT`), IP/protocol, expiry (`se`), or canonical resource tampering.

- **Makefile & CI Gate:** `make test-crypto-fuzz` runs golden vector tests + a 10-second deterministic corpus seed pass in `.github/workflows/pr-layer1-layer2.yml`, plus a 5-minute deep fuzz pass in weekly CI.

---

## 3. `F39` — Distributed Concurrency, Linearizability & Lease-Expiry Chaos ("Mini-Jepsen")

### 3.1 Codebase Targets Under Test
- `bridges/internal/ddb/` (`TransactWriteItems`, `PutItem`/`UpdateItem`/`DeleteItem` `ConditionExpression`)
- `bridges/internal/cosmos/` (`TransactionalBatch`, `If-Match` `_etag` optimistic concurrency, `PatchItem`)
- `bridges/internal/nosqlstore/{firestore,spanner,bigtable,fault_wrapper}.go`
- `bridges/pkg/bridgecore/lease/{manager,tombstone}.go`
- `bridges/internal/sqssns/{fifo,receipt,service}.go` & `bridges/internal/servicebus/{locks,sb_sessions,service}.go`

### 3.2 Workspace Layout (`conformance/chaos/`)

```text
conformance/chaos/
├── README.md
├── go.mod                                  # Pure Go 1.24 chaos & invariant checker module
├── history/
│   └── checker.go                          # Conservation, monotonicity, and serializability verifiers
├── nosql_linearizability_test.go           # Bank-transfer & optimistic-lock contention harness
└── messaging_nemesis_test.go               # Millisecond lease-expiry, consumer crash & FIFO/session harness
```

### 3.3 Harness A: NoSQL Contention, Transient Faults & Serializability (`nosql_linearizability_test.go`)

Executed with `go test -race` against **both** local `firestore` and `spanner` emulators via the Stage 1 `aws-dynamodb` (`:8081`) and `azure-cosmos-nosql` (`:8082`) bridges:

1. **Workload Setup:**
   - Seeds $K = 20$ account items (`acct-00`..`acct-19`) in a single partition and across partitions, each initialized with `balance = 1000` and `version = 1` ($\sum_{i=0}^{19} \text{balance}_i = 20{,}000$).
   - Enables `nosqlstore/fault_wrapper.go` injecting **`10%` `codes.Aborted`** and **`5%` `codes.Unavailable`** on backend commits to force retry/abort interleavings.
2. **Concurrent Contending Operations ($W = 50$ worker goroutines, $1{,}000$ total operations):**
   - **Atomic Multi-Key Transfer (60%):** Picks distinct $i \neq j$ and amount $\Delta \in [1, 50]$; executes DynamoDB `TransactWriteItems` (or Cosmos single-partition `TransactionalBatch`) debiting `acct-i` (`ConditionExpression: balance >= :delta`) and crediting `acct-j`, incrementing `version` on both.
   - **Optimistic-Lock Conditional CAS (30%):** Reads `acct-i` (`version = v` / `_etag = e`), computes `balance + 0` with `version = v + 1` guarded by `ConditionExpression: version = :v` (DynamoDB) or `If-Match: e` (Cosmos).
   - **Consistent Snapshot Audit (10%):** Executes `TransactGetItems` across all 20 accounts.
3. **Mandatory Mathematical Invariants (`history/checker.go`):**
   - **I-1 (Conservation of Mass):** Every `TransactGetItems` snapshot and the final database state MUST satisfy $\sum_{i=0}^{19} \text{balance}_i == 20{,}000$ (zero lost updates, zero half-applied transactions!).
   - **I-2 (Constraint Integrity):** $\forall i,\; \text{balance}_i \ge 0$ at every snapshot.
   - **I-3 (Strict Version Monotonicity):** Every committed mutation increments `version` by exactly `+1`; two concurrent CAS attempts referencing the same `version = v` / `_etag = e` NEVER both return `200 OK` (exactly one succeeds; the loser receives `ConditionalCheckFailedException` / `412 PreconditionFailed`).
   - **I-4 (`CancellationReasons` Positional Fidelity):** On every `TransactionCanceledException`, `len(CancellationReasons) == len(TransactItems)`, and index `0` holds `Code: "ConditionalCheckFailed"` if and only if `acct-i` had insufficient balance at evaluation time.

### 3.4 Harness B: Messaging Visibility, Millisecond Lease-Expiry & FIFO/Session Nemesis (`messaging_nemesis_test.go`)

Executed with `go test -race` against the local `pubsub` + `firestore` emulators via Stage 1 `aws-sqs-sns` (`:8083`) and `azure-servicebus-queues` (`:8084` HTTP + `:5672` AMQP):

1. **Accelerated Lease Configuration:**
   - Configures bridges with compressed timing (`VisibilityTimeout` / `LockDuration = 1500ms`, `lease.Config.RenewInterval = 400ms`, tombstone TTL `10s`) so hundreds of lease renewals and expirations occur inside a 30-second test run.
   - Spawns $P = 8$ producers publishing $M = 400$ uniquely numbered messages across $G = 8$ `MessageGroupId`s / `SessionId`s (`seq = 1..50` per group), plus $10$ tagged "poison" messages (`maxReceiveCount = 3`), consumed by $C = 16$ concurrent workers.
2. **Active Nemesis Fault Schedule (runs every `150ms`):**
   - **Nemesis-1 (Expiry-Edge Ack Race):** Holds 15% of received messages for `1495ms..1505ms` (`ExpiresAt ± 5ms`) and fires `DeleteMessage` / `Complete` concurrently while idle workers poll `ReceiveMessage`—directly stressing mutex/atomic state transitions between `StopReasonReleased`, `StopReasonExpired`, and `lease/tombstone.go`.
   - **Nemesis-2 (Abrupt Worker `SIGKILL` / Socket Drop):** Tears down a random consumer's TCP/AMQP connection while holding an active `SessionId` lock and 3 unsettled messages.
   - **Nemesis-3 (Concurrent Nack + Ack Collision):** Fires `ChangeMessageVisibility(0)` / `Abandon` concurrently with `DeleteMessage` / `Complete` on the same `ReceiptHandle` / `LockToken`.
   - **Nemesis-4 (Backend Heartbeat Fault):** Injects 2 consecutive `ModifyAckDeadline` gRPC errors (`< DefaultMaxConsecutiveErrors = 3`, verifying lease survival) vs 3 consecutive errors (`== DefaultMaxConsecutiveErrors`, verifying clean eviction with `StopReasonRenewalFailed`).
3. **Mandatory Messaging Invariants (`history/checker.go`):**
   - **M-1 (Zero Silent Message Loss):** 100% of the $400$ normal messages reach committed consumer state within the test timeout; 100% of the $10$ poison messages arrive in the configured DLQ exactly once.
   - **M-2 (Per-Group / Per-Session FIFO Ordering Under Crash):** When consumers use an idempotent compare-and-record log keyed by `(GroupId, Seq)`, no message $(g, s+1)$ is ever delivered to a consumer while $(g, s)$ is still uncommitted, even across Nemesis-2 socket kills.
   - **M-3 (Zero Zombie Leases):** Within `3s` after all messages drain, `/metrics` reports `gcp_bridge_active_leases == 0`.

- **Makefile & CI Gate:** `make test-chaos` runs both harnesses under `-race` in `< 90s` as a mandatory check before `v0.5.0` (Beta) and `v1.0.0` (GA).

---

## 4. `F40` — Object Storage Protocol Gauntlet & Ecosystem CLI Dogfooding

### 4.1 Codebase Targets Under Test
- `bridges/internal/azblob/` (`PutBlock`, `PutBlockList` logarithmic 32-ary `Compose` tree, `AppendBlock`, `PageBlob`, Blob Leases, conditional headers)
- `bridges/internal/s3adv/` (`PutObject`, `aws-chunked`, `CreateMultipartUpload`/`UploadPart`/`CompleteMultipartUpload`, `ListObjectsV2`, `DeleteObjects`, `CopyObject`, Object Tagging)
- `bridges/internal/gcsstore/` (`fake-gcs-server` & live GCS backends)

### 4.2 Workspace Layout (`conformance/storage-gauntlet/`)

```text
conformance/storage-gauntlet/
├── README.md
├── THIRD_PARTY_NOTICES.md                      # MIT / Apache-2.0 attributions (ceph/s3-tests, Azurite, rclone)
├── s3_protocol_suite.py                        # Curated ceph/s3-tests + versitygw S3 conformance checks
├── azblob_compose_suite.py                     # >32-block GCS Compose tree, AppendBlob & Lease checks
├── run_rclone_torture.sh                       # Unmodified rclone sync/check/test against :8089 and :8090
└── run_terraform_backend_dogfood.sh            # Real Terraform S3 + DynamoDB state-locking dogfood test
```

### 4.3 Detailed Sub-Suite Specifications

1. **S3 Protocol Edge-Case Suite (`s3_protocol_suite.py` — adapted from `ceph/s3-tests` [`MIT`] & `versity/versitygw` [`Apache-2.0`]):**
   - **Key Torture:** Keys containing spaces, `+`, `%20`, `%2F`, consecutive slashes `a//b/`, leading/trailing dots, non-BMP UTF-8 (`📦/résumé.parquet`), and 1,024-byte maximum key length.
   - **Pagination & `EncodingType=url`:** Seeds 75 keys across nested prefixes; asserts `ListObjectsV2` with `MaxKeys=7`, `Delimiter="/"`, `StartAfter`, and `EncodingType="url"` returns exact UTF-8 unsigned-byte lexicographical order, deduplicated `CommonPrefixes`, URL-encoded XML values, and lossless `NextContinuationToken` traversal.
   - **Multipart Edge Cases:** Out-of-order `UploadPart` (`partNumber = 3, 1, 2`), duplicate `partNumber` overwrite (last write wins), sparse part numbers (`partNumber = 10, 20, 1000`), `CompleteMultipartUpload` part-list ETag verification (`400 InvalidPart` on wrong part ETag or non-ascending part list!) and composite ETag format (`"<hex(md5(raw_md5_1 || ... || raw_md5_N))>-<N>"`), plus `AbortMultipartUpload` orphan staging cleanup.
   - **RFC 9110 Conditional Header Precedence:** Verifies exact evaluation order (`If-Match` `412` → `If-Unmodified-Since` `412` → `If-None-Match` `304`/`412` → `If-Modified-Since` `304`) on `GetObject`, `HeadObject`, and `CopyObject`.
   - **Byte-Range Semantics:** `Range: bytes=0-0` (first byte, `206`, `Content-Range: bytes 0-0/<total>`), suffix range `Range: bytes=-256` (last 256 bytes), open range `Range: bytes=128-`, and unsatisfiable `Range: bytes=999999-1000000` (`416 InvalidRange` with `Content-Range: bytes */<total>`).

2. **Azure Blob `>32`-Block GCS Compose Tree & Lease Suite (`azblob_compose_suite.py` — adapted from `Azure/Azurite` [`MIT`]):**
   - **Logarithmic 32-Ary Compose Boundary Matrix:** Executes `PutBlock` + `PutBlockList` with exactly **`1`, `31`, `32`, `33`, `64`, `65`, and `150` blocks** (directly crossing GCS's native 32-object `Compose` limit at $32^1$ and $32^2$ levels!), including **mixed `<Latest>`, `<Uncommitted>`, and `<Committed>` block lists** that reorder and duplicate existing blocks, verifying SHA-256 byte-for-byte readback and zero leftover temporary staging objects in the GCS bucket.
   - **AppendBlob Conditional Preconditions:** Concurrent `AppendBlock` calls with `x-ms-blob-condition-appendpos` and `x-ms-blob-condition-maxsize`, asserting `412 AppendPositionConditionNotMet` / `MaxBlobSizeConditionNotMet` and atomic `x-ms-blob-append-offset` headers.
   - **Blob Lease State Machine:** Tests all transitions (`Available` → `Leased` → `Renewed` → `Changed` → `Breaking` → `Broken` / `Expired`) and verifies mutating calls without matching `x-ms-lease-id` fail with `412 LeaseIdMissing` / `LeaseIdMismatchWithBlobOperation`.

3. **Unmodified `rclone` Dual-Bridge Suite (`run_rclone_torture.sh`):**
   - Uses stock `rclone` (`MIT`) configured via env vars (`RCLONE_CONFIG_S3BRIDGE_*` → `http://127.0.0.1:8090` and `RCLONE_CONFIG_AZBRIDGE_*` → `http://127.0.0.1:8089`) to sync a 200-file directory tree (0-byte files, symlinks/special names, 25 MiB multi-part files, custom metadata), run `rclone check --download` across **S3 → GCS → Azure Blob** (cross-bridge interoperability!), and assert `0 differences found`.

4. **Real `terraform` S3 + DynamoDB Remote State & Lock Dogfood Test (`run_terraform_backend_dogfood.sh`):**
   - Creates a temporary HCL workspace with:
     ```hcl
     terraform {
       backend "s3" {
         bucket                      = "tf-state-dogfood"
         key                         = "prod/terraform.tfstate"
         region                      = "us-east-1"
         dynamodb_table              = "tf-locks-dogfood"
         endpoints                   = { s3 = "http://127.0.0.1:8090", dynamodb = "http://127.0.0.1:8081" }
         skip_credentials_validation = true
         skip_metadata_api_check     = true
         use_path_style              = true
       }
     }
     ```
   - Runs `terraform init`, triggers **two simultaneous `terraform apply` processes** (using a short `local_file` / sleep provisioner) to prove process #2 fails fast with Terraform's native DynamoDB `ConditionalCheckFailedException` lock error containing process #1's Lock Info JSON, verifies process #1 completes and writes valid `.tfstate` + `.tflock` digest to S3/DynamoDB, and runs `terraform destroy`.

- **Makefile & CI Gate:** `make test-storage-gauntlet` runs all 4 suites locally and in CI (`pr-layer1-layer2.yml`) gating Wave 2 (`v0.5.0`) and GA (`v1.0.0`).

---

## 5. `F41` — Binary Protocol Framing, Byte-Dribble & Aborted-Stream Leak Gauntlet

### 5.1 Codebase Targets Under Test
- `bridges/pkg/bridgecore/protocol/{cbor,eventstream,awschunked}.go`
- `bridges/pkg/bridgecore/gcpclient/bufpool.go` & `bridges/pkg/bridgecore/server.go`
- `bridges/internal/servicebus/amqp/{conn,ws_conn}.go` (and `08-azure-eventhubs` AMQP listener)

### 5.2 Implementation Blueprint (`torture_test.go` Suites)

1. **Binary Decoder Fuzzing & Allocation-Bomb Guards (`bridges/pkg/bridgecore/protocol/torture_fuzz_test.go`):**
   - **`FuzzCBORDualMode`:** Feeds arbitrary bytes into `UnmarshalCBOR(CBORModeSmithyRPCv2, ...)` and `UnmarshalCBOR(CBORModeAWS11, ...)` (`rewriteCBORTag1`). Asserts: (a) zero panics; (b) inputs declaring `> 1<<20` array/map elements or `> 64` nesting levels are rejected in `< 5ms` allocating `< 8 MiB` (preventing 9-byte CBOR header OOM bombs!); (c) valid decoded values round-trip idempotently through `MarshalCBOR`.
   - **`FuzzEventStreamFraming`:** Feeds mutated binary frames (`application/vnd.amazon.eventstream`) verifying strict prelude-CRC32 and message-CRC32 rejection, `total_length` bounds enforcement (`<= 16 MiB`), and header length bounds.
   - **`FuzzAWSChunkedSplitReads`:** Wraps valid and corrupted `aws-chunked` streams in a deterministic `chunkSplittingReader` that yields `1, 2, 3, 5, 7` bytes per `Read()` call—splitting hex chunk lengths, `;chunk-signature=`, `\r\n` delimiters, and trailing `x-amz-checksum-*` headers across read boundaries—asserting byte-identical output on valid inputs and typed errors (`ErrInvalidAWSChunked`, `ErrDecodedLengthMismatch`, `ErrChecksumMismatch`, `ErrMissingExpectedTrailer`) on invalid inputs.
2. **AMQP 1.0 & WebSocket Fragmentation Torture (`bridges/internal/servicebus/amqp/torture_test.go`):**
   - **Multi-Frame Large Transfers:** Sends a `512 KiB` Service Bus/Event Hubs payload split across 32 `TRANSFER` frames (`more=true` on frames `0..30`, `more=false` on frame `31` with `max-frame-size = 16384`), verifying lossless reassembly.
   - **Credit Starvation & Mid-Flight CBS Token Refresh:** Sets receiver `FLOW` `link-credit = 0` while 50 messages are queued (asserting zero frames pushed while credit is `0`), rotates the `/$cbs` JWT token via `put-token` while 5 deliveries remain unsettled, then grants `link-credit = 50` and settles all 55 deliveries.
   - **1-Byte WebSocket Frame Fragmentation:** Streams AMQP handshake + SASL/CBS + `TRANSFER` frames over `/$servicebus/websocket` (`ws_conn.go`) split into 1-byte WebSocket continuation frames.
3. **Aborted-Stream Goroutine & Memory Leak Harness (`bridges/pkg/bridgecore/leak_torture_test.go`):**
   - Snapshots baseline `runtime.NumGoroutine()` and `runtime.MemStats.HeapAlloc`.
   - Launches **200 concurrent HTTP/1.1, `h2c`, and AMQP connections** streaming multi-megabyte bodies through a `net.Conn` fault wrapper that triggers hard TCP `RST` (`SetLinger(0)` + `Close()`) at random byte offsets (`1 Byte`, `4 KiB`, `50%`), plus 20 Slowloris connections sending 1 header byte every `2s`.
   - **Mandatory Invariants:**
     1. Slowloris connections are terminated cleanly by `ReadHeaderTimeout` (`<= 10s` / configurable in test to `200ms`);
     2. Within `2s` after fault completion + `runtime.GC()`, **active goroutine delta is `0`** (enforced via `goleak.VerifyNone(t)` or exact goroutine stack diff) and **`HeapAlloc` delta is `< 16 MiB`** (proving `gcpclient/bufpool` buffers and downstream gRPC stream contexts are always cancelled and reclaimed).

- **Makefile & CI Gate:** `make test-protocol-torture` runs in Layer 1 PR CI (`< 25s`).

---

## 6. `F42` — Stateful Cross-Stage `BILINGUAL_NATIVE` Coexistence Ping-Pong Fuzzer

### 6.1 Problem Solved
`BILINGUAL_NATIVE` mode allows legacy Stage 1 services (`boto3` / `Azure.*` → Go Bridge), Stage 2 wrapper SDKs, and modernized Stage 3 native GCP services (`cloud.google.com/go/*`, `@google-cloud/*`) to read and write **the exact same live Firestore documents, Spanner rows, GCS objects, and Pub/Sub topics simultaneously**. Simple two-step round-trip tests miss multi-step state-evolution bugs (such as a Stage 1 `UpdateItem` accidentally overwriting native fields added by a Stage 3 microservice!).

### 6.2 Architecture & Workspace Layout (`conformance/bilingual-fuzz/`)

```text
conformance/bilingual-fuzz/
├── README.md
├── go.mod
├── model_nosql_test.go                     # 50-step random Stage 1 <-> Stage 2 <-> Stage 3 document state machine
├── model_storage_test.go                   # Cross-stage GCS native vs S3/AzBlob metadata & ETag state machine
└── model_messaging_test.go                 # Cross-stage Pub/Sub native publish/consume <-> SQS/SNS/ServiceBus
```

### 6.3 Stateful Property-Based Execution Model
Using deterministic PRNG seeds (reproducible via `-seed=<int>` on failure) against local `firestore`, `spanner`, `fake-gcs-server`, and `pubsub` emulators:

1. **NoSQL Coexistence State Machine (`model_nosql_test.go` — 100 seeds × 50 steps/seed):**
   - Maintains an in-memory reference map `ShadowDoc` tracking **both** bridged attributes (`pk`, `sk`, `qty`, `tags`, `nested`) and **Stage-3-only native attributes** (`native_vector_score`, `native_audit_ts`, `native_extra_map`).
   - At each step, randomly selects one actor and action:
     - `Stage3_InsertNative`: Writes a pure native Firestore/Spanner record directly via `cloud.google.com/go/firestore` or `spanner` (**with zero bridge metadata fields**).
     - `Stage1_GetAndQuery`: Reads the record via unmodified DynamoDB (`GetItem`/`Query`) and Cosmos (`ReadItem`/`QueryItems`) wire calls.
     - `Stage1_PartialMutate`: Executes DynamoDB `UpdateItem` (`SET qty = qty + :d, nested.#k = :v REMOVE old_flag`) or Cosmos `PatchItem` (`incr /qty`, `set /nested/k`).
     - `Stage3_NativeFieldPatch`: Uses native Firestore `Update` (`firestore.Update{Path: "native_vector_score", Value: 0.98}`) or Spanner DML to add/modify a native-only column/field.
     - `Stage2_ReadAndMutate`: Reads and updates via Stage 2 Go/Python SDKs (`BILINGUAL_NATIVE` mode).
     - `StaleConcurrencyCheck`: Captures `_etag` / `version` in Stage 1, mutates the document via Stage 3 native SDK, and replays the stale Stage 1 conditional write.
2. **Mandatory Coexistence Invariants (Checked After Every Single Step):**
   - **B-1 (Zero Native Field Clobbering):** `Stage1_PartialMutate` and `Stage2_ReadAndMutate` NEVER delete, null out, or alter `native_vector_score`, `native_audit_ts`, or `native_extra_map` written by Stage 3!
   - **B-2 (Native-Born Compatibility):** Records created directly by `Stage3_InsertNative` (lacking any bridge-specific envelope attributes) succeed on 100% of subsequent Stage 1/2 reads, projections, secondary index queries, and partial updates.
   - **B-3 (Cross-Stage Optimistic Concurrency):** Every `StaleConcurrencyCheck` (where Stage 3 mutated the underlying Firestore/Spanner/GCS resource after Stage 1 read it) MUST reject the stale Stage 1 conditional write with `ConditionalCheckFailedException` / `412 PreconditionFailed`.
   - **B-4 (Storage & Messaging Native Metadata Preservation):** Updating S3 Object Tags (`PutObjectTagging`) or Azure Blob Metadata (`comp=metadata`) preserves custom native GCS `Metadata` keys outside the reserved bridge tag prefix, and native `pubsub.Message` payloads published without SQS/Service Bus attributes are consumable via `ReceiveMessage` with deterministic synthesized `MessageId` and `MD5OfBody`.

- **Makefile & CI Gate:** `make test-bilingual-fuzz` runs in Layer 2 PR CI (`< 45s`).

---

## 7. `F43` — Step Functions ASL & Serverless Event-Envelope Conformance Corpus

### 7.1 Codebase Targets Under Test (Wave 3 & Wave 4)
- `bridges/cmd/serverless-runtime-shims` (`12-serverless-runtime-shims`: AWS Lambda `2018-06-01` Runtime API + Eventarc event translators; Azure Functions Isolated Worker shim)
- `bridges/cmd/workflows-stepfunctions` & `tools/bridge-asl-transpiler` (Tier-2 `T2-02`: Amazon States Language JSON → Google Cloud Workflows YAML transpiler & runtime bridge)

### 7.2 Workspace Layout & Permissive Upstream Fixtures (`conformance/asl-and-events/`)

```text
conformance/asl-and-events/
├── README.md
├── THIRD_PARTY_NOTICES.md                  # Apache-2.0 / MIT-0 attributions
├── events/                                 # Imported from aws-powertools (MIT-0) & aws/aws-lambda-go (Apache-2.0)
│   ├── apigw_v1_proxy.json
│   ├── apigw_v2_http.json
│   ├── sqs_batch.json
│   ├── sns_envelope.json
│   ├── s3_object_created.json
│   ├── dynamodb_stream_record.json
│   ├── eventbridge_cloudwatch.json
│   └── azure_functions_triggers.json
└── asl/                                    # Imported from aws-samples/aws-stepfunctions-examples (MIT-0/Apache-2.0)
    ├── choice_all_comparators.asl.json     # StringMatches, NumericEqualsPath, TimestampLessThan, IsPresent, And/Or/Not
    ├── intrinsic_functions.asl.json        # States.Format, StringToJson, JsonToString, Array*, Math*, UUID, Hash
    ├── retry_catch_backoff.asl.json        # States.ALL, States.Timeout, ResultPath error merging, MaxAttempts/Jitter
    ├── map_and_parallel.asl.json           # Inline Map ItemSelector/ItemsPath + Parallel branch aggregation
    └── io_path_processing.asl.json         # InputPath -> Parameters -> Task -> ResultSelector -> ResultPath -> OutputPath
```

### 7.3 Mandatory Conformance Gates
1. **Event-Envelope Deserialization Parity (`12-serverless-runtime-shims`):**
   - Feeds live GCP Cloud Run HTTP requests and Eventarc CloudEvents (`google.cloud.storage.object.v1.finalized`, `google.cloud.pubsub.topic.v1.messagePublished`, `google.cloud.firestore.document.v1.written`) into `serverless-runtime-shims` and unmarshals the translated payload inside **unmodified official handler types** across all 5 languages (`aws-lambda-go/events`, `aws-lambda-java-events`, `aws_lambda_powertools.utilities.data_classes`, `@types/aws-lambda`, `Amazon.Lambda.SQSEvents`/`S3Events` + `Microsoft.Azure.Functions.Worker`), asserting 0 deserialization errors and exact partial-batch failure (`batchItemFailures`) propagation.
2. **ASL State-Machine Input/Output & Intrinsic Equivalence (`workflows-stepfunctions`):**
   - Executes every `.asl.json` state machine in `conformance/asl-and-events/asl/` through `bridge-asl-transpiler` (validating output YAML against Google Cloud Workflows syntax schema) AND runs the state-transition evaluator in `mockgcp` Workflows engine against `(input_json, mock_task_responses) -> expected_output_json` vectors—verifying exact 5-stage ASL I/O pipeline ordering (`InputPath` → `Parameters` → `ResultSelector` → `ResultPath` → `OutputPath`) and all 18 `States.*` intrinsic functions.

- **Makefile & CI Gate:** `make test-asl-events` gates Wave 3 (`12-serverless-runtime-shims`) and Wave 4 (`workflows-stepfunctions`).

---

## 8. Master Execution & Milestone Summary (`F38`–`F43`)

| Feature ID | Makefile Target | Target Wave | Execution Layer & Budget | Primary Bug Class Eliminated |
|---|---|---|---|---|
| **`F38`** | `make test-crypto-fuzz` | **Wave 2–3** | Layer 1 (`< 20s`, `$0`) | SigV4 URI single-vs-double encoding, SAS `sv=` version skew, 1-bit auth bypasses. |
| **`F39`** | `make test-chaos` | **Wave 3** | Layer 2 (`< 90s`, `$0`) | Contending transaction lost updates, millisecond lease-expiry races, FIFO/session crash reordering. |
| **`F40`** | `make test-storage-gauntlet` | **Wave 2–3** | Layer 2 (`< 60s`, `$0`) | `>32`-block GCS Compose trees, multipart ETags, RFC 9110 conditionals, `rclone` & `terraform` S3+DDB locking. |
| **`F41`** | `make test-protocol-torture` | **Wave 3–4** | Layer 1 (`< 25s`, `$0`) | CBOR OOM bombs, split `aws-chunked`/AMQP/WS frames, goroutine & buffer leaks on TCP `RST`. |
| **`F42`** | `make test-bilingual-fuzz` | **Wave 3–4** | Layer 2 (`< 45s`, `$0`) | Stage 1 updates clobbering Stage 3 native GCP fields or breaking cross-stage `_etag` preconditions. |
| **`F43`** | `make test-asl-events` | **Wave 3–4** | Layer 1/2 (`< 30s`, `$0`) | Lambda/Functions event deserialization mismatches and ASL `Choice`/`Retry`/`States.*` transpilation bugs. |

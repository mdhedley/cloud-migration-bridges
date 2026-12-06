# Specification 01: AWS DynamoDB & DynamoDB Streams Bridge

| Metadata | Value |
| :--- | :--- |
| **Specification ID** | `SPEC-T1-01` |
| **Bridge Slug** | `aws-dynamodb` |
| **Tier** | Tier 1 (Core Data & Storage) |
| **Source Services** | Amazon DynamoDB (`DynamoDB_20120810`), Amazon DynamoDB Streams (`DynamoDBStreams_20120810`) |
| **Target GCP Services** | **Default:** Firestore Enterprise Edition (Native Mode + Pipeline Operations)<br>**Pluggable Profile A:** Cloud Spanner (Multi-item ACID, Global Scale, Relational/SQL Convergence)<br>**Pluggable Profile B:** Cloud Bigtable (Ultra-Low-Latency Multi-Million QPS Wide-Column KV) |
| **Stage 1 Runtime** | Go 1.24 (`CGO_ENABLED=0`), `gcr.io/distroless/static-debian12:nonroot` (`< 25 MB` compressed/uncompressed image) |
| **Stage 2 SDK Languages** | Python, TypeScript/Node.js, Java, C#/.NET, Go |
| **Terraform Module** | `//terraform/modules/aws-dynamodb` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (opt-in `STRICT_ENVELOPE`) |

---

## 1. Executive Summary & Architectural Positioning

Amazon DynamoDB is deeply embedded in AWS microservices via proprietary JSON-RPC/CBOR wire protocols, single-table design patterns, expression grammars (`KeyConditionExpression`, `UpdateExpression`, `ConditionExpression`), and change-data-capture consumers (`DynamoDBStreams`). Unlike MongoDB or Cassandra workloads, DynamoDB exposes no open wire protocol natively supported by Google Cloud databases.

The `aws-dynamodb` bridge provides an authoritative, production-grade 3-stage migration path onto Google Cloud without DNS hijacking, Private CA MITM proxies, or static credentials:

1. **Stage 1 (Zero-Code Go Wire-Protocol Bridge):** Applications keep unmodified AWS SDKs (`boto3`, `@aws-sdk/client-dynamodb`, AWS SDK for Java v2, `AWSSDK.DynamoDBv2`, `aws-sdk-go-v2`) and redirect traffic via `AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081` (and `AWS_ENDPOINT_URL_STS=http://127.0.0.1:8081` for STS federation) or an internal Cloud Run URL. Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), caller identity is governed by `AUTH_MODE` (`FEDERATED_PRINCIPAL` default with full STS + SigV4 cryptographic verification and end-user Cloud Audit attribution, `VERIFIED_HMAC_MAPPING` for Secret Manager static keys, or explicit opt-in `WORKLOAD_PASSTHROUGH` restricted to `127.0.0.1` headless workers).
2. **Stage 2 (Source-Compatible Multi-Language Wrappers):** Libraries across **Python, TypeScript/Node.js, Java, C#/.NET, and Go** translate directly to Cloud Firestore gRPC SDKs in-process (Python and TypeScript provide drop-in client/document-client interfaces; Java, Go, and .NET provide idiomatic `BridgeClient` wrappers without requiring upstream AWS SDK dependencies), supporting `.with_audit_actor(...)` / `WithAuditActor(...)` user attribution on shared pools and exposing `.native` / `.nativeClient(...)` / `.NativeClient` / `.NativeFirestore()` escape hatches for incremental modernization. See [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for pre-registry `v0.5.0` local/Git install instructions and [`examples/quickstart-dynamodb/README.md`](../../../examples/quickstart-dynamodb/README.md) for a runnable quickstart.
3. **Stage 3 (Pure Native GCP SDKs):** Services read and write the exact same live Firestore Enterprise collections, Cloud Spanner tables, or Cloud Bigtable column families concurrently with Stage 1 and Stage 2 workloads using `BILINGUAL_NATIVE` storage—requiring zero bulk ETL or downtime between stages.

### 1.1 Pluggable Storage Engine Profiles

Because DynamoDB workloads span serverless document CRUD, multi-table financial ledgers, and multi-million QPS telemetry ingestion, a single backend cannot optimize every axis. The bridge defines a unified frontend AST/protocol layer over three pluggable Go storage drivers (`BACKEND_PROFILE`):

| Capability / Axis | `FIRESTORE_ENTERPRISE` (Default) | `SPANNER` (ACID / Global SQL) | `BIGTABLE` (Extreme QPS KV) |
| :--- | :--- | :--- | :--- |
| **Ideal Workload** | General microservices, serverless CRUD, document/single-table designs, variable traffic | Strict multi-item/multi-table ACID, 38-digit financial math, global active-active, SQL analytics | Sub-5ms p99 latency at >1M QPS, time-series, ad-tech user profiles, append-heavy KV |
| **Max Item / Row Size** | `1 MiB` (Native mode) / `16 MiB` (MongoDB mode overflow) vs `400 KB` DynamoDB | `10 MiB` per row (`JSON` / typed columns) | `100 MiB` per row (`10 MiB` per cell recommended) |
| **Transactions** | Full ACID (`google.firestore.v1.Commit` / read-write transactions up to 500 docs) | External-consistency TrueTime read-write transactions across arbitrary splits | Single-row atomic (`CheckAndMutateRow`, `ReadModifyWriteRow`); multi-row rejected with explicit capability error |
| **GSI / LSI Indexing** | Enterprise customizable composite, sparse, and unique indexes (no default single-field write amplification) | Strongly consistent secondary `INDEX ... STORING (...)` + `INTERLEAVE IN PARENT` for LSIs | Co-maintained index tables or Continuous Materialized Views (eventual consistency, matching DynamoDB GSI) |
| **Expression Engine** | Firestore Core + **Enterprise Pipeline Operations** (>180 expression/DML stages) | Parameterized GoogleSQL (`SELECT`, `INSERT`, `UPDATE`, `DELETE`, `JSON` functions) | `RowFilter` chain (`Chain`, `Interleave`, `ValueRegexFilter`) + bridge post-filter |
| **Streams Backing** | Eventarc / Firestore Change Streams (or Pub/Sub CDC) | Cloud Spanner Change Streams (`READ_json_<stream>`) | Cloud Bigtable Change Streams (`ReadChangeStream`) |

### 1.2 Architecture & Co-Existence Topology

```mermaid
flowchart LR
    subgraph Pod["GKE Pod / Cloud Run Revision"]
        S1["Stage 1 App (Unmodified AWS SDK)"]
        Sidecar["Go DynamoDB + STS Bridge (127.0.0.1:8081, <25MB)"]
        S1 -->|"HTTP POST / (Verified STS SigV4 or 127.0.0.1 Passthrough)"| Sidecar
    end

    S2["Stage 2 App (Wrapper SDK + .with_audit_actor + .native)"]
    S3["Stage 3 App (Native GCP SDK)"]

    subgraph GCP["GCP Target Backend (BILINGUAL_NATIVE + 4-Layer Audit)"]
        FS["Firestore Enterprise (Default)"]
        SP["Cloud Spanner (Profile: SPANNER + RequestTag)"]
        BT["Cloud Bigtable (Profile: BIGTABLE)"]
    end

    Sidecar -->|"gRPC + Federated Principal / Impersonated SA / ADC"| FS
    Sidecar -.->|"gRPC + RequestTag + X-Goog-Request-Reason"| SP
    Sidecar -.->|"gRPC + X-Goog-Request-Reason"| BT

    S2 -->|"Direct gRPC + Verified Actor Audit"| FS
    S3 -->|"Direct gRPC + ADC"| FS
```

---

## 2. Wire Protocol & Transport Specification (Stage 1)

### 2.1 Endpoint Overrides, 3-Mode Identity (`AUTH_MODE`) & 4-Layer Cloud Audit

All identity verification and non-repudiable audit behaviors follow [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md):

- **Endpoint Environment Variables:**
  - `AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081` and `AWS_ENDPOINT_URL_DYNAMODB_STREAMS=http://127.0.0.1:8081` (derived from Smithy `serviceId: "DynamoDB Streams"`).
  - `AWS_ENDPOINT_URL_STS=http://127.0.0.1:8081` routes `AssumeRoleWithWebIdentity` / `AssumeRole` to the bridge's built-in **AWS STS Identity Broker**.
- **Configurable `AUTH_MODE` Enforcement:**
  1. **`FEDERATED_PRINCIPAL` *(Recommended Default for User-Attributed Workloads & `CLOUD_RUN_INTERNAL` Gateways)*:**
     - **STS + Full SigV4 Verification:** Applications call `AssumeRoleWithWebIdentity` (passing an OIDC user/workload JWT) or `AssumeRole` (`RoleSessionName` + `Tags`). The bridge verifies the OIDC JWT against cached IdP JWKS, exchanges it via **GCP Workforce/Workload Identity Federation (`sts.googleapis.com`)** (sharded singleflight encrypted token cache), and mints short-lived `ASIA...` credentials + a Cloud KMS AES-256-GCM AEAD-sealed `X-Amz-Security-Token`. On every subsequent DynamoDB call, the bridge unseals `X-Amz-Security-Token` and **cryptographically recomputes and verifies the full `AWS4-HMAC-SHA256` signature** (canonical headers, `X-Amz-Target`, `X-Amz-Date` ±5m replay window, and payload SHA-256), rejecting tampered requests with `InvalidSignatureException`!
     - **3-Tier Shared-Pool Actor Propagation (`X-Bridge-Actor-Token`):** High-QPS web apps sharing a single DynamoDB client pool can attach `X-Bridge-Actor-Token: <User OIDC JWT>` via SDK middleware; the bridge verifies the JWT signature against cached JWKS in `< 0.05 ms` and attributes the call to the verified human user without opening per-user gRPC channels.
  2. **`VERIFIED_HMAC_MAPPING` *(Legacy Static IAM Keys)*:** Recomputes SigV4 `AWS4-HMAC-SHA256` against verifier secrets in **GCP Secret Manager** (`AKIA...`) and impersonates the mapped per-caller GCP Service Account (`iamcredentials.googleapis.com`).
  3. **`WORKLOAD_PASSTHROUGH` *(Explicit Opt-In Restricted Strictly to `127.0.0.1` Headless Workers)*:** Skips per-request SigV4 cryptographic verification (accepting dummy client credentials such as `AWS_ACCESS_KEY_ID=loopback` to satisfy SDK validators) and executes as the pod/VM **GCP Workload Identity (ADC)** Service Account. Refuses to boot on non-loopback `0.0.0.0` listeners without an explicit break-glass override.
- **4-Layer Native GCP Cloud Audit Attribution:**
  - **Layer 1 (GCP Principal):** Per-RPC `credentials.PerRPCCredentials` attaches the federated/impersonated token so `protoPayload.authenticationInfo.principalSubject` (e.g., `principal://.../subject/alice@corp.com`) and `serviceAccountDelegationInfo` are recorded natively.
  - **Layer 2 (Universal Reason):** Stamps `X-Goog-Request-Reason: actor=<principal>;src=dynamodb.<Op>;trace=<otel-trace-id>` into gRPC metadata (`requestMetadata.requestAttributes.reason`).
  - **Layer 3 (DB/Stream Native Metadata):** On `SPANNER`, populates **`RequestOptions.RequestTag`** (`actor=<principal>;op=dynamodb.<Op>;table=<TableName>`) for Spanner Query Insights & Audit Logs; on Streams/Eventarc, stamps signed `ce-actorsubject`.
  - **Layer 4 (Immutable `bridge.audit.v1` Sink):** Emits structured audit records (including auth denials and salted SHA-256 `keyHash` of `PK`/`SK`) to the locked Cloud Logging audit bucket.
- **Endpoint Discovery Neutralization (`DescribeEndpoints`):**
  - When invoked by Java/.NET SDKs with endpoint discovery enabled, the bridge echoes the incoming `Host` (`BRIDGE_ADVERTISED_ENDPOINT`) with `CachePeriodInMinutes: 1440` so clients never pivot toward `dynamodb.<region>.amazonaws.com`.

### 2.2 Framing Protocols (`awsJson1_0` & Smithy `rpc-v2-cbor`) and `x-amz-crc32`

AWS SDKs communicate with DynamoDB using two wire codecs. Both MUST be supported natively by the Stage 1 Go HTTP/1.1 & HTTP/2 listener:

| Codec | Routing Mechanism | Request Headers | Response Headers | Notes |
| :--- | :--- | :--- | :--- | :--- |
| **AWS JSON 1.0** (Classic & Default) | `POST /` with `X-Amz-Target: DynamoDB_20120810.<Op>` or `DynamoDBStreams_20120810.<Op>` | `Content-Type: application/x-amz-json-1.0`<br>`Accept-Encoding: identity, gzip` | `Content-Type: application/x-amz-json-1.0`<br>`x-amzn-RequestId: <uuid>`<br>`x-amz-crc32: <uint32-decimal>` | Numbers in `AttributeValue.N` are JSON strings; binary `B` is RFC 4648 standard Base64 string. |
| **Smithy RPC v2 CBOR** (Modern SDKs 2025+) | `POST /service/DynamoDB_20120810/operation/<Op>` | `Content-Type: application/cbor`<br>`Accept: application/cbor`<br>`Smithy-Protocol: rpc-v2-cbor` | `Content-Type: application/cbor`<br>`Smithy-Protocol: rpc-v2-cbor`<br>`x-amzn-RequestId: <uuid>`<br>`x-amz-crc32: <uint32-decimal>` | RFC 8949 CBOR framing; binary `B` is major type 2 raw byte string (`bstr`), avoiding Base64 CPU/size overhead. |

> [!IMPORTANT]
> **`x-amz-crc32` Integrity Header Requirement:** Official AWS SDKs (notably Java v2, Python `botocore`, and Go v2) compute an IEEE 802.3 CRC-32 (`crc32.ChecksumIEEE` in Go) over the **raw wire response body bytes** (post-compression if `Content-Encoding: gzip` is negotiated, otherwise uncompressed UTF-8/CBOR bytes) and compare it against `strconv.FormatUint(uint64(sum), 10)` in the `x-amz-crc32` response header. Omitting or miscalculating this header triggers client-side retry storms (`CRC32CheckFailed`). Every `200 OK` and `4xx/5xx` error response emitted by the Go bridge MUST include an exact `x-amz-crc32` decimal value.

### 2.3 Concrete Wire Payload Example (`UpdateItem` with Conditional Expression)

**Request:**
```http
POST / HTTP/1.1
Host: 127.0.0.1:8081
Content-Type: application/x-amz-json-1.0
X-Amz-Target: DynamoDB_20120810.UpdateItem
X-Amz-Security-Token: v1.aead.kms.<sealed-sts-session-for-alice@corp.com>
Authorization: AWS4-HMAC-SHA256 Credential=ASIABRIDGE7X9/20261127/us-east-1/dynamodb/aws4_request, SignedHeaders=content-type;host;x-amz-date;x-amz-security-token;x-amz-target, Signature=8f3c91a2...

{
  "TableName": "Orders",
  "Key": {
    "PK": {"S": "CUST#9841"},
    "SK": {"S": "ORDER#2026-11-27T10:00:00Z"}
  },
  "UpdateExpression": "SET #st = :new_status, #ver = #ver + :inc ADD #tags :new_tags",
  "ConditionExpression": "#st = :expected_status AND attribute_exists(PK)",
  "ExpressionAttributeNames": {
    "#st": "status",
    "#ver": "version",
    "#tags": "auditTags"
  },
  "ExpressionAttributeValues": {
    ":new_status": {"S": "SHIPPED"},
    ":expected_status": {"S": "PAID"},
    ":inc": {"N": "1"},
    ":new_tags": {"SS": ["DISPATCHED_EU", "PRIORITY"]}
  },
  "ReturnValues": "ALL_NEW",
  "ReturnValuesOnConditionCheckFailure": "ALL_OLD",
  "ReturnConsumedCapacity": "TOTAL"
}
```

**Response (`200 OK`):**
```http
HTTP/1.1 200 OK
Content-Type: application/x-amz-json-1.0
x-amzn-RequestId: 7f9c2b10-53e4-4a12-9a6b-08d1e5b43210
x-amz-crc32: 3194827104
Content-Length: 312

{
  "Attributes": {
    "PK": {"S": "CUST#9841"},
    "SK": {"S": "ORDER#2026-11-27T10:00:00Z"},
    "status": {"S": "SHIPPED"},
    "version": {"N": "4"},
    "auditTags": {"SS": ["CREATED", "DISPATCHED_EU", "PRIORITY"]}
  },
  "ConsumedCapacity": {
    "TableName": "Orders",
    "CapacityUnits": 1.0
  }
}
```

### 2.4 Conditional Write Sequence Diagram

```mermaid
sequenceDiagram
    participant App as "Stage 1 App (AWS SDK)"
    participant Bridge as "Go DynamoDB Bridge"
    participant AST as "Expression AST Compiler"
    participant FS as "Firestore Enterprise (gRPC)"

    App->>Bridge: POST / (X-Amz-Target: DynamoDB_20120810.UpdateItem)
    Bridge->>AST: Parse UpdateExpression + ConditionExpression
    AST-->>Bridge: Compiled Read-Modify-Write Plan
    Bridge->>FS: BeginTransaction / RunPipeline (ADC Bearer Token)
    FS-->>Bridge: Current Document Snapshot (status="PAID", version=3)
    Bridge->>Bridge: Evaluate ConditionExpression (status == "PAID" -> true)
    Bridge->>Bridge: Apply SET & ADD mutations in BILINGUAL_NATIVE format
    Bridge->>FS: Commit(Mutated Document, Precondition: updateTime)
    FS-->>Bridge: CommitResult (writeTime)
    Bridge->>Bridge: Serialize JSON + Compute IEEE x-amz-crc32
    Bridge-->>App: 200 OK (Attributes: ALL_NEW, x-amz-crc32)
```

---

## 3. Complete API Operation Matrix & Translation Semantics

### 3.1 Control Plane vs. Data Plane Contract

Per repository governance, **100% of Data Plane** and **Read/Discovery Control Plane** operations are enabled in production (`AUTO_PROVISION_DEV=false`). Mutating DDL operations return `AccessDeniedException` with an actionable Terraform remediation message unless `AUTO_PROVISION_DEV=true` is explicitly enabled for local/CI integration suites.

| Category | DynamoDB Operation | Prod (`AUTO_PROVISION_DEV=false`) | Dev (`AUTO_PROVISION_DEV=true`) |Firestore Enterprise Mapping | Cloud Spanner Mapping | Cloud Bigtable Mapping |
| :--- | :--- | :---: | :---: | :--- | :--- | :--- |
| **Item CRUD** | `GetItem` | Supported | Supported | `BatchGetDocuments` / `GetDocument` | `Read` (KeySet) | `ReadRows` (RowKey + Family filter) |
| **Item CRUD** | `PutItem` | Supported | Supported | `Commit` (or Txn if conditional/`ALL_OLD`) | `ReadWriteTransaction` / `InsertOrUpdate` | `MutateRow` / `CheckAndMutateRow` |
| **Item CRUD** | `UpdateItem` | Supported | Supported | Txn Read + AST Apply + `Commit` (or Pipeline `update`) | `ReadWriteTransaction` (SQL `UPDATE ... THEN RETURN`) | `ReadModifyWriteRow` (atomic inc/append) or conditional RMW |
| **Item CRUD** | `DeleteItem` | Supported | Supported | `Delete` (or Txn if conditional/`ALL_OLD`) | `Delete` / SQL `DELETE ... THEN RETURN` | `MutateRow(DeleteFromRow)` |
| **Query/Scan** | `Query` | Supported | Supported | Core `RunQuery` or Enterprise `ExecutePipeline` | Parameterized SQL `SELECT` (Base or `FORCE_INDEX`) | `ReadRows` prefix/range scan + `RowFilter` |
| **Query/Scan** | `Scan` (Serial & Parallel) | Supported | Supported | Collection scan partitioned by `__name__` key ranges | Partitioned `BatchReadOnlyTransaction` / key-range SQL | Tablet-aligned `SampleRowKeys` range split `ReadRows` |
| **Batch** | `BatchGetItem` (<=100) | Supported | Supported | `BatchGetDocuments` streaming gRPC | `SingleUse.Read` with multi-key `KeySet` | `ReadRows` with `RowSet.RowKeys` |
| **Batch** | `BatchWriteItem` (<=25) | Supported | Supported | Non-transactional `BatchWrite` (per-item status -> `UnprocessedItems`) | Batched `Commit` / `BatchDML` | `MutateRows` (per-entry gRPC status -> `UnprocessedItems`) |
| **Transactions** | `TransactWriteItems` (<=100) | Supported | Supported | `BeginTransaction` -> `BatchGet` -> `Commit` + `_ddb_idempotency` doc | `ReadWriteTransaction` + `ddb_tx_tokens` table | Single-row only; multi-row returns `ValidationException` |
| **Transactions** | `TransactGetItems` (<=100) | Supported | Supported | Read-only snapshot transaction (`readTime`) | `ReadOnlyTransaction` (`Strong` timestamp bound) | Multi-key `ReadRows` (eventual row-level snapshot) |
| **PartiQL** | `ExecuteStatement` / `BatchExecuteStatement` / `ExecuteTransaction` | Supported | Supported | PartiQL AST -> Firestore Pipeline / Txn | PartiQL AST -> GoogleSQL DML/Query | Supported for PK/SK point/range predicates |
| **Discovery CP** | `DescribeTable`, `ListTables`, `DescribeTimeToLive`, `DescribeLimits`, `DescribeEndpoints`, `ListTagsOfResource` | Supported | Supported | Synthesized from `_bridge_catalog` + Firestore Admin metadata | Synthesized from `INFORMATION_SCHEMA.TABLES` / `INDEXES` | Synthesized from Bigtable Admin `ListTables` + catalog |
| **Mutating CP** | `CreateTable`, `UpdateTable`, `DeleteTable`, `UpdateTimeToLive`, `TagResource` | Blocked (`AccessDeniedException`) | Idempotent Provisioning | Creates collection metadata + Enterprise composite/TTL indexes | Runs idempotent `CREATE TABLE` / `CREATE INDEX` DDL | Creates Bigtable table + column families (`d`, `m`, `s`) |
| **Streams** | `ListStreams`, `DescribeStream`, `GetShardIterator`, `GetRecords` | Supported | Supported | Backed by Change Stream buffer / Eventarc sink collection | Backed by Spanner Change Stream (`READ_json_*`) | Backed by Bigtable `ReadChangeStream` |

### 3.2 Document/Row Key Construction & Sort Order Preservation

DynamoDB tables have either a simple Primary Key (`PK`) or a composite Primary Key (`PK` + `SK`), where `PK` and `SK` may be `S` (UTF-8 string), `N` (38-digit decimal), or `B` (raw bytes up to 2048 bytes for PK / 1024 bytes for SK), and `SK` maintains strict byte-lexicographic / numeric ascending order within each `PK`:

1. **Firestore Enterprise (`FIRESTORE_ENTERPRISE`):**
   - Document ID format:
     - Simple key (`PK` only): URL-safe deterministic encoding of `PK` (plain string when matching `^[A-Za-z0-9_#-]{1,512}$` without leading/trailing `__`, otherwise `~b64u~<base64url>`).
     - Composite key (`PK` + `SK`): `<encoded_PK>#~#<order_preserving_SK>`, while **also storing native top-level fields** `PK` and `SK` inside the document!
   - Why store native `PK` and `SK` fields? Stage 2/3 Firestore queries (`WHERE PK == "CUST#9841" ORDER BY SK ASC`) and Enterprise composite indexes operate directly on clean native fields, while point operations (`GetItem`, `PutItem`, `DeleteItem`) compute the exact Firestore Document ID in $O(1)$ without executing a query first!
   - **Lexicographic Numeric Sort (`N` as Sort Key):** When a table's `SK` (or GSI sort key) is type `N`, `BILINGUAL_NATIVE` stores the human-readable numeric value in `SK` (native `int64`/`float64` in Firestore, which Firestore natively orders numerically across int64 and double!) and, if precision exceeds IEEE 754 `float64` (53-bit mantissa / 15–17 digits) and is not `int64`, writes a companion sortable BCD string `__ddb_sk_ord` using **ELEN (Efficient Lexicographical Encoding of Numbers)** so 38-digit decimals sort identically to DynamoDB.
2. **Cloud Spanner (`SPANNER`):**
   - Native primary key columns: `PK STRING(MAX)` (or `NUMERIC` / `BYTES(2048)` matching table key schema) and `SK STRING(MAX)` (or `NUMERIC` / `BYTES(1024)`), plus `attrs JSON` (for schema-less attributes) and promoted typed columns for indexed GSI/LSI attributes.
   - Local Secondary Indexes (LSIs) map to Spanner `INDEX <lsi_name> (<PK>, <LSI_SK>) STORING (...)` (or `INTERLEAVE` patterns), guaranteeing strong read consistency (`ConsistentRead=true`) within the partition.
3. **Cloud Bigtable (`BIGTABLE`):**
   - Row key format: `<sha256_prefix_4hex>#<escaped_PK>\x00<order_preserving_SK>` (salt prefix disabled when single-PK prefix scans across tables are unnecessary; for composite `PK` + `SK`, `<escaped_PK>\x00<order_preserving_SK>` keeps all items of a `PK` contiguous in a single tablet while preserving exact `SK` byte order!).

### 3.3 `AttributeValue` Type Translation Specification

DynamoDB defines 10 `AttributeValue` types. Empty strings `{"S": ""}` and empty binary `{"B": ""}` are valid in DynamoDB (since 2020), whereas empty sets (`SS`, `NS`, `BS` with `[]`) are invalid (`ValidationException`).

| DynamoDB Type | Wire JSON Example | `BILINGUAL_NATIVE` (Firestore Enterprise) | `BILINGUAL_NATIVE` (Spanner `JSON` + Columns) | `BILINGUAL_NATIVE` (Bigtable `d` CF) | Precision / Edge-Case Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `S` (String) | `{"S": "hello"}` | `stringValue: "hello"` | JSON string `"hello"` / `STRING(MAX)` | Raw UTF-8 bytes | Preserves `""` (empty string) identically. |
| `N` (Number, <=38 digits) | `{"N": "123.45"}` | Exact `integerValue` if fits `int64` without leading/trailing fraction loss; else `doubleValue` if lossless round-trip (`strconv.FormatFloat` == input); else `Decimal128` (Mongo mode) or `{"__ddb_n": "123.450000000000000001"}` | `NUMERIC` column (38 digits, scale 9) or JSON number; overflow scale stored as string in `STRICT_ENVELOPE` | 8-byte big-endian `int64` if integer, else UTF-8 string + type byte in `m` CF | **38-digit guard:** Bridge checks `decimal.NewFromString(s)` round-trip before choosing `float64`; zero silent precision truncation! |
| `B` (Binary) | `{"B": "dGVzdA=="}` | `bytesValue` (raw decoded bytes) | `BYTES(MAX)` column or Base64 in `JSON` | Raw decoded bytes | CBOR wire path passes raw `[]byte` zero-copy. |
| `BOOL` | `{"BOOL": true}` | `booleanValue: true` | JSON `true`/`false` / `BOOL` | 1-byte `\x01` / `\x00` | Lossless. |
| `NULL` | `{"NULL": true}` | `nullValue: NULL_VALUE` | JSON `null` | `\x00` marker in `m:<col>` | `{"NULL": false}` rejected with `ValidationException`. |
| `L` (List) | `{"L": [{"S": "a"}, {"N": "1"}]}` | `arrayValue` (heterogeneous supported natively) | JSON array `["a", 1]` | MessagePack/JSON encoded cell | Nested up to 32 levels in DynamoDB (Firestore Enterprise Native supports 20 map/array levels; >20 levels auto-serialized or Mongo 16 MiB mode). |
| `M` (Map) | `{"M": {"k": {"S": "v"}}}` | `mapValue` | JSON object `{"k": "v"}` | Nested JSON or `d:<map>.<k>` | Lossless. |
| `SS` (String Set) | `{"SS": ["a", "b"]}` | `arrayValue` of strings + `__ddb_sets` field bitmask/list `["tags"]` | `ARRAY<STRING(MAX)>` or JSON array + metadata | JSON sorted string array + set flag | Deduplicated on write; `ADD`/`DELETE` set semantics enforced. |
| `NS` (Number Set) | `{"NS": ["1", "2.5"]}` | `arrayValue` of numbers + `__ddb_sets` entry | `ARRAY<NUMERIC>` or JSON array + metadata | JSON sorted numeric array + set flag | Deduplicated by mathematical numeric equality (`"1.0"` == `"1"`). |
| `BS` (Binary Set) | `{"BS": ["AA==", "AQ=="]}` | `arrayValue` of `bytesValue` + `__ddb_sets` entry | `ARRAY<BYTES(MAX)>` or Base64 JSON array | Length-prefixed byte array + set flag | Deduplicated by byte-slice equality. |

### 3.4 Expression Grammar & AST Compiler

The bridge embeds a zero-dependency hand-written LL(1)/Pratt parser (`internal/ddbexpr`) covering all four DynamoDB expression grammars with `ExpressionAttributeNames` (`#alias`) and `ExpressionAttributeValues` (`:val`) substitution:

1. **`KeyConditionExpression`:**
   - Grammar: `pk = :pk [AND sk_cond]`, where `sk_cond` is `=`, `<`, `<=`, `>`, `>=`, `sk BETWEEN :lo AND :hi`, or `begins_with(sk, :prefix)`.
   - **Compilation:**
     - *Firestore Enterprise:* `Where("PK", "==", pk)` + range filter on `SK`. `begins_with(sk, prefix)` compiles to `SK >= prefix && SK < incrementLastUTF8Byte(prefix)` (for strings) or byte-slice successor (for `bytesValue`).
     - *Spanner:* `WHERE PK = @pk AND STARTS_WITH(SK, @prefix)` (or `SK BETWEEN @lo AND @hi`).
     - *Bigtable:* `bt.PrefixRange(pk + "\x00" + prefix)` or `bt.NewRange(pk + "\x00" + lo, pk + "\x00" + hi)`.
2. **`FilterExpression` & `ConditionExpression`:**
   - Operators: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN (...)`, `AND`, `OR`, `NOT`, parentheses, nested document paths (`info.actors[0].name`).
   - Functions: `attribute_exists(path)`, `attribute_not_exists(path)`, `attribute_type(path, :type)`, `begins_with(path, :substr)`, `contains(path, :operand)`, `size(path)`.
   - **Compilation:**
     - *Firestore Enterprise:* Pushes indexable predicates into **Enterprise Pipeline Operations** (`where` stage with `exists`, `not`, `or`, `arrayContains`, `regexMatch`, `byteLength`/`stringLength`/`arrayLength`) and evaluates any residual DynamoDB-specific `attribute_type(path, "NS")` checks in the Go bridge post-fetch prior to applying `Limit`? **Wait—DynamoDB Pagination Rule:** In DynamoDB, `Limit` bounds the number of items **evaluated BEFORE `FilterExpression` is applied**, and `ScannedCount` reports pre-filter items while `Count` reports post-filter items! Therefore, when `Limit` and `FilterExpression` are both present, the bridge fetches up to `Limit` items matching `KeyConditionExpression`, records `ScannedCount`, applies `FilterExpression` (using Pipeline projection or in-bridge evaluator), and sets `LastEvaluatedKey` to the last item in the `Limit` window! When `Limit` is absent, pushing `FilterExpression` down into Firestore Pipeline / Spanner `WHERE` drastically cuts network bytes while computing `ScannedCount` if `ReturnConsumedCapacity` is off.
3. **`UpdateExpression`:**
   - Clauses (any order, each at most once):
     - `SET path = val | path = if_not_exists(path, default) | path = list_append(list1, list2) | path = path + :inc | path = path - :dec`
     - `REMOVE path1, path2` (supports map keys `REMOVE a.b` and list element shifting `REMOVE items[2]`)
     - `ADD path :val` (atomic numeric increment if number/missing, or set union if `SS`/`NS`/`BS`)
     - `DELETE path :subset` (set difference on `SS`/`NS`/`BS`; removes attribute completely if resulting set becomes empty, matching exact DynamoDB semantics!)
   - **Compilation:** Simple unconditioned atomic increments (`SET v = v + :inc`) without `ALL_OLD` use Firestore `FieldTransform.Increment` / Bigtable `ReadModifyWriteRow` in 1 RTT; complex multi-clause expressions execute inside an optimistic/pessimistic backend transaction.

### 3.5 GSI / LSI Secondary Index Contract

- **Local Secondary Indexes (LSIs):** Same `PK` as base table, alternate `SK`. Supports `ConsistentRead: true` and `ConsistentRead: false`.
  - *Firestore Enterprise:* Composite index `(PK ASC, <lsi_sk> ASC)`. Because Firestore Enterprise Native mode reads are strongly consistent on indexed queries, both `ConsistentRead: true` and `false` succeed natively.
  - *Spanner:* `CREATE INDEX <table>_<lsi> ON <table> (PK, <lsi_sk>) STORING (...)` — strongly consistent via TrueTime.
- **Global Secondary Indexes (GSIs):** Different `GSI_PK` and optional `GSI_SK`. `ConsistentRead: true` MUST be rejected with `ValidationException: Consistent reads are not supported on global secondary indexes` (matching AWS SDK expectations).
  - **Sparse Index Semantics:** In DynamoDB, items missing `GSI_PK` or `GSI_SK` are omitted from the GSI.
    - *Firestore Enterprise:* Provisioned as **Enterprise Sparse Index** (`density: SPARSE_ALL`), which omits documents lacking the indexed fields.
    - *Spanner:* `CREATE NULL_FILTERED INDEX <table>_<gsi> ON <table> (<gsi_pk>, <gsi_sk>) STORING (<projected_cols>)`.
  - **Projections (`ALL`, `KEYS_ONLY`, `INCLUDE`):** Enforced by the bridge catalog (`_bridge_catalog`) so `Select: ALL_PROJECTED_ATTRIBUTES` returns only base keys + GSI keys + projected attributes, preventing Stage 1 code from accidentally relying on non-projected attributes.

### 3.6 `LastEvaluatedKey` & `ExclusiveStartKey` Cursor Design

Applications frequently inspect `LastEvaluatedKey` keys AND pass `LastEvaluatedKey` back into `ExclusiveStartKey`.
- **Key-Native Stateless Resumption (Default for `Query` and serial `Scan`):** Because every DynamoDB item is uniquely ordered by `(PK, SK)` on base tables or `(GSI_PK, GSI_SK, PK, SK)` on GSIs, `LastEvaluatedKey` is emitted as a standard DynamoDB `AttributeValue` map containing the exact key attributes of the last evaluated item. On the next call, `ExclusiveStartKey` compiles directly to Firestore `StartAfter(gsiPk, gsiSk, pk, sk)` / Spanner `WHERE (PK, SK) > (@pk, @sk)` / Bigtable `InfiniteRange(lastRowKey + "\x00")`.
- **Signed Parallel Scan Cursor (`TotalSegments > 1`):** Parallel `Scan` partitions the keyspace into `TotalSegments` deterministic key-range boundaries (`[bound_i, bound_{i+1})`). `LastEvaluatedKey` still contains only pure `PK`(/`SK`) `AttributeValue` entries; the bridge validates that `ExclusiveStartKey` falls within segment `Segment` of `TotalSegments`. If an unindexed backend cursor is ever needed, it is HMAC-SHA256 signed with the pod's Workload Identity derived ephemeral key or KMS secret (`BRIDGE_CURSOR_HMAC_KEY`) to prevent cursor tampering.

### 3.7 DynamoDB Streams Translation (`DynamoDBStreams_20120810`)

Applications using KCL (Kinesis Client Library DynamoDB Streams Adapter), Spring Cloud AWS, or custom polling loops call `ListStreams`, `DescribeStream`, `GetShardIterator`, and `GetRecords`.

| Backend Profile | CDC Source | Shard Model Mapping | SequenceNumber & Retention |
| :--- | :--- | :--- | :--- |
| **`FIRESTORE_ENTERPRISE`** | Firestore Change Streams / Eventarc trigger writing to `_ddb_streams_<Table>` TTL-capped ring collection (24h TTL matching DynamoDB Streams) | Configurable virtual shards (`STREAM_VIRTUAL_SHARDS=4` default), hashed by `xxhash64(PK) % N` to guarantee per-`PK` strict ordering | 21-digit zero-padded commit timestamp + monotonic counter (`000017642660441234560`) |
| **`SPANNER`** | Native `CREATE CHANGE STREAM ddb_stream_<table> FOR <table> OPTIONS (value_capture_type = 'OLD_AND_NEW_VALUES', retention_period = '24h')` | 1:1 mapping from Spanner Change Stream `partition_token` to DynamoDB `ShardId` (`shardId-00000001-<token>`) including parent-child split lineage (`ParentShardId`)! | Encodes `(commit_timestamp, record_sequence)` into `ShardIterator` (AES-GCM + Base64) |
| **`BIGTABLE`** | Native Bigtable Change Streams (`ReadChangeStream` gRPC) | 1:1 mapping from Bigtable `StreamPartition` row-range token to `ShardId` + split/merge `ParentShardId` | Encodes Bigtable `ContinuationToken` inside signed `ShardIterator` |

---

## 4. Data Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 4.1 `BILINGUAL_NATIVE` (Default — Zero-ETL Stage 1/2/3 Co-Existence)

In `BILINGUAL_NATIVE` mode, a DynamoDB item is stored as a clean, idiomatic GCP document/row. Metadata fields are written **only** when disambiguating sets (`SS`/`NS`/`BS`) or ultra-high-precision numbers (>15 significant digits non-integer) so native GCP readers see clean business attributes.

**DynamoDB Wire Input (`PutItem`):**
```json
{
  "PK": {"S": "USER#42"},
  "SK": {"S": "PROFILE"},
  "email": {"S": "ada@example.com"},
  "loginCount": {"N": "17"},
  "balance": {"N": "99999999999999999999999.123456789012345"},
  "roles": {"SS": ["ADMIN", "BILLING"]},
  "active": {"BOOL": true},
  "preferences": {"M": {"theme": {"S": "dark"}}}
}
```

**Stored Firestore Enterprise Document (`collections/Users/documents/USER#42#~#PROFILE`):**
```json
{
  "PK": "USER#42",
  "SK": "PROFILE",
  "email": "ada@example.com",
  "loginCount": 17,
  "balance": "99999999999999999999999.123456789012345",
  "roles": ["ADMIN", "BILLING"],
  "active": true,
  "preferences": {
    "theme": "dark"
  },
  "_ddb_meta": {
    "sets": {"roles": "SS"},
    "big_nums": ["balance"]
  }
}
```
- **Stage 3 Native Reader:** Reads `doc.Data()["email"]` (`"ada@example.com"`), `doc.Data()["loginCount"]` (`17`), `doc.Data()["roles"]` (`[]string{"ADMIN", "BILLING"}`) directly without any wrapper library!
- **Stage 3 Native Writer:** Writes `{"PK": "USER#42", "SK": "PREFS", "theme": "light", "retries": 3}` without `_ddb_meta`; Stage 1 `GetItem` reads it seamlessly as `{"PK": {"S": "USER#42"}, "SK": {"S": "PREFS"}, "theme": {"S": "light"}, "retries": {"N": "3"}}`!

### 4.2 `STRICT_ENVELOPE` (Opt-In `DATA_MODE=STRICT_ENVELOPE`)

Used only when 100% round-trip DynamoDB edge-case type fidelity (e.g., deeply nested sets inside lists `L -> M -> BS`, preserving trailing decimal formatting nuances, or bypassing Firestore's 20-level map depth limit up to DynamoDB's 32-level nesting limit) outweighs native GCP field readability:

```json
{
  "PK": "USER#42",
  "SK": "PROFILE",
  "_gsi_keys": {
    "GSI1PK": "EMAIL#ada@example.com"
  },
  "_ddb_raw": "<zstd-compressed canonical DynamoDB AttributeValue CBOR bytes>",
  "_ddb_schema_v": 1
}
```

---

## 5. Error Mapping & Retry Semantics Matrix

DynamoDB returns HTTP `400 Bad Request` or `500 Internal Server Error` with a JSON body `{"__type": "com.amazonaws.dynamodb.v20120810#<ExceptionName>", "message": "..."}` (and `x-amz-crc32` header!).

| GCP gRPC Status / Condition | HTTP Status | `__type` (`com.amazonaws.dynamodb.v20120810#*`) | Extra Wire Fields Required | AWS SDK Client Retry Behavior |
| :--- | :---: | :--- | :--- | :--- |
| Condition AST evaluates `false` or Firestore `FAILED_PRECONDITION` (`updateTime` mismatch on condition) | `400` | `ConditionalCheckFailedException` | `"Item": {...}` when `ReturnValuesOnConditionCheckFailure == "ALL_OLD"` | Non-retryable (application business logic error) |
| Transaction conflict (`ABORTED` in Firestore/Spanner after internal bridge retries exhausted) | `400` | `TransactionConflictException` (or `TransactionCanceledException` with `TransactionConflict` reason) | `"CancellationReasons": [{"Code": "TransactionConflict", "Message": "..."}, {"Code": "None"}]` | Retryable by transaction runner |
| `TransactWriteItems` condition check fails on item $i$ | `400` | `TransactionCanceledException` | Positional `"CancellationReasons"` array of length `len(TransactItems)` (`"ConditionalCheckFailed"` + `"Item"`, or `"None"`) | Non-retryable |
| `ClientRequestToken` reused with different payload within 10m | `400` | `IdempotentParameterMismatchException` | `message` | Non-retryable |
| `NOT_FOUND` on table/collection/stream metadata | `400` | `ResourceNotFoundException` | `message: "Requested resource not found"` | Non-retryable |
| `ALREADY_EXISTS` on `CreateTable` (`AUTO_PROVISION_DEV=true` with mismatched schema) | `400` | `ResourceInUseException` | `message` | Non-retryable |
| `RESOURCE_EXHAUSTED` (Quota / Hot split / 429) | `400` | `ProvisionedThroughputExceededException` | `message` | **Auto-retried** by AWS SDK adaptive/standard exponential backoff |
| Connection pool / backend rate limiter saturation | `400` | `RequestLimitExceeded` | `message` | **Auto-retried** by AWS SDK |
| Invalid expression syntax, >400KB enforced (`STRICT_LIMITS=true`), empty set, `ConsistentRead` on GSI | `400` | `ValidationException` | Exact AST line/token error message | Non-retryable |
| `PERMISSION_DENIED` (IAM missing or DDL when `AUTO_PROVISION_DEV=false`) | `400` | `AccessDeniedException` | Remediation message citing required IAM role or Terraform module; logged as `DENY` in `bridge.audit.v1` | Non-retryable |
| Tampered SigV4 HMAC, invalid `X-Bridge-Actor-Token` JWT, or expired STS `X-Amz-Security-Token` | `400` | `InvalidSignatureException` / `ExpiredTokenException` / `UnrecognizedClientException` | Emits non-repudiable `decision="DENY"` record to Layer 4 `bridge.audit.v1` sink | `ExpiredTokenException` triggers SDK STS credential refresh; invalid sig non-retryable |
| `DEADLINE_EXCEEDED` / `UNAVAILABLE` | `500` | `InternalServerError` | `message` | **Auto-retried** by AWS SDK |

---

## 6. 3-Stage Evolution Path & Multi-Language Stage 2 Wrapper SDKs

Stage 2 libraries run **in-process** against Cloud Firestore (eliminating localhost HTTP serialization), share the exact `BILINGUAL_NATIVE` codec with the Stage 1 Go bridge, support **verified user attribution on shared pools (`with_audit_actor` / `WithAuditActor`)** stamping `X-Goog-Request-Reason` + `bridge.audit.v1`, and expose `.native` / `.nativeClient(...)` / `.NativeClient` / `.NativeFirestore()` escape hatches. Python (`cloud-migration-bridges-aws-dynamodb`) and TypeScript (`@cloud-migration-bridges/aws-dynamodb`) expose drop-in DynamoDB interfaces, while Java (`io.github.mdhedley:aws-dynamodb`), C#/.NET (`CloudMigrationBridges.Aws.DynamoDb`), and Go (`sdks/go/awsdynamodb`) expose idiomatic `BridgeClient` wrappers without pulling AWS SDK dependencies. (Note: `v0.5.0` is an untagged pre-release; follow [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for local/Git installation and [`examples/quickstart-dynamodb/README.md`](../../../examples/quickstart-dynamodb/README.md) for a runnable quickstart.)

### 6.1 Python (`cloud-migration-bridges-aws-dynamodb`) — `boto3` Client & `Table` Resource Drop-In

```python
from cloud_migration_bridges.aws.dynamodb import DynamoDBBridgeResource
from google.cloud import firestore

# Drop-in replacement for boto3.resource("dynamodb")
dynamodb = DynamoDBBridgeResource(
    project_id="prod-commerce-gcp",
    database="(default)",
)
table = dynamodb.Table("Orders")

# Stage 2 (3-Tier Shared Pool): Verified end-user audit attribution (X-Goog-Request-Reason)
with table.with_audit_actor("checkout-svc", oidc_token=request_bearer_jwt, reason="order-dispatch") as actor_table:
    resp = actor_table.update_item(
        Key={"PK": "CUST#9841", "SK": "ORDER#2026-11-27T10:00:00Z"},
        UpdateExpression="SET #st = :s",
        ConditionExpression="attribute_exists(PK)",
        ExpressionAttributeNames={"#st": "status"},
        ExpressionAttributeValues={":s": "DELIVERED"},
        ReturnValues="ALL_NEW",
    )

# Stage 2 -> 3 Escape Hatch: Access underlying google.cloud.firestore.Client
fs_client: firestore.Client = table.native
agg_query = fs_client.collection("Orders").where("PK", "==", "CUST#9841").count()
```

### 6.2 TypeScript / Node.js (`@cloud-migration-bridges/aws-dynamodb`) — `@aws-sdk/lib-dynamodb` Style

```typescript
import { DynamoDBBridgeDocumentClient, QueryCommand } from "@cloud-migration-bridges/aws-dynamodb";
import { Firestore } from "@google-cloud/firestore";

const docClient = DynamoDBBridgeDocumentClient.from({
  projectId: "prod-commerce-gcp",
});

// Scoped verified actor context on shared client pool + standard Command pattern
const out = await docClient.withAuditActor(
  {
    actor: "checkout-svc",
    oid: "user-123",
    oidcToken: req.headers.authorization,
    reason: "order-history",
  },
  () =>
    docClient.send(
      new QueryCommand({
        TableName: "Orders",
        KeyConditionExpression: "PK = :pk AND begins_with(SK, :prefix)",
        ExpressionAttributeValues: { ":pk": "CUST#9841", ":prefix": "ORDER#2026" },
      }),
    ),
);

// Escape Hatch: Native @google-cloud/firestore instance
const nativeFirestore: Firestore = docClient.native;
```

### 6.3 Java (`io.github.mdhedley:aws-dynamodb`) — `DynamoDbBridgeClient` (`BridgeClient<Firestore>`)

```java
import io.github.mdhedley.cloudmigrationbridges.aws.dynamodb.DynamoAttributeValue;
import io.github.mdhedley.cloudmigrationbridges.aws.dynamodb.DynamoDbBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import com.google.cloud.firestore.Firestore;
import java.util.Map;

DynamoDbBridgeClient ddb = DynamoDbBridgeClient.builder()
    .projectId("prod-commerce-gcp")
    .databaseId("(default)")
    .build();

try (AuditScope scope = ddb.withAuditActor(
    AuditActor.builder().actor("checkout@example.com").reason("checkout-verify").build())) {
    Map<String, DynamoAttributeValue> item = ddb.getItem(
        "Orders",
        Map.of(
            "PK", DynamoAttributeValue.fromS("CUST#9841"),
            "SK", DynamoAttributeValue.fromS("ORDER#2026-11-27T10:00:00Z")));
}

// Escape Hatch: Unwrap native Firestore client
Firestore firestore = ddb.nativeClient(Firestore.class);
```

### 6.4 C# / .NET (`CloudMigrationBridges.Aws.DynamoDb`) — `DynamoDbBridgeClient` (`BridgeClient<FirestoreDb>`)

```csharp
using CloudMigrationBridges.Aws.DynamoDb;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;

var ddb = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
{
    ProjectId = "prod-commerce-gcp",
    DatabaseId = "(default)",
});

using var scope = ddb.WithAuditActor(new AuditActor
{
    Actor = "orders@example.com",
    Reason = "order-create",
});

await ddb.PutItemAsync(
    "Orders",
    new Dictionary<string, DynamoAttributeValue>
    {
        ["PK"] = DynamoAttributeValue.FromS("CUST#9841"),
        ["SK"] = DynamoAttributeValue.FromS("ORDER#2026-11-27T10:00:00Z"),
        ["status"] = DynamoAttributeValue.FromS("CREATED"),
    });

// Escape Hatch: Native FirestoreDb
FirestoreDb nativeDb = ddb.NativeClient;
```

### 6.5 Go (`github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb`)

```go
package main

import (
	"context"

	"cloud.google.com/go/firestore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func example(ctx context.Context) error {
	bridge, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{
		ProjectID: "prod-commerce-gcp",
	})
	if err != nil {
		return err
	}
	defer bridge.Close()

	// Attach verified human actor context -> stamps X-Goog-Request-Reason
	auditCtx := bridge.WithAuditActor(ctx, core.AuditActor{
		Actor:  "orders@example.com",
		Reason: "order-lookup",
	})

	_, err = bridge.GetItem(auditCtx, "Orders", awsdynamodb.Item{
		"PK": awsdynamodb.StringAV("CUST#9841"),
		"SK": awsdynamodb.StringAV("ORDER#2026-11-27T10:00:00Z"),
	})

	// Escape Hatch: Native *firestore.Client
	var fsClient *firestore.Client = bridge.NativeFirestore()
	_ = fsClient
	return err
}
```

---

## 7. Deployment Topologies & Composable Terraform Contract

### 7.1 Deployment Topologies

1. **Topology A — Localhost Sidecar (`127.0.0.1:8081`, Default):**
   - Deployed as a secondary container inside the same **GKE Pod** or **Cloud Run multi-container service**.
   - Zero network hops, zero TLS handshake overhead over loopback, `< 0.35 ms` p50 bridge translation latency, supporting `FEDERATED_PRINCIPAL` (default for user-attributed services) or explicit opt-in `WORKLOAD_PASSTHROUGH` (headless workers).
2. **Topology B — Standalone VPC-Internal Cloud Run Service:**
   - Deployed with `ingress = "INGRESS_TRAFFIC_INTERNAL_ONLY"`, `http2_enabled = true`, enforcing `AUTH_MODE = "FEDERATED_PRINCIPAL"` or `"VERIFIED_HMAC_MAPPING"` (`WORKLOAD_PASSTHROUGH` is blocked on `0.0.0.0`).

### 7.2 Stage 1 Go Bridge Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `BRIDGE_LISTEN_ADDR` | `127.0.0.1:8081` | Bind address (`0.0.0.0:8081` on standalone Cloud Run). |
| `AUTH_MODE` | `FEDERATED_PRINCIPAL` | `FEDERATED_PRINCIPAL` (STS + full SigV4 + Workforce/Workload Federation), `VERIFIED_HMAC_MAPPING` (Secret Manager HMAC -> SA impersonation), or `WORKLOAD_PASSTHROUGH` (`127.0.0.1` headless only). |
| `WORKFORCE_IDENTITY_POOL_ID` / `OIDC_JWKS_URI` | `""` | GCP Workforce/Workload Identity Pool & IdP JWKS URI for OIDC JWT verification and RFC 8693 STS exchange. |
| `STS_SESSION_KMS_KEY_ID` | `""` | Cloud KMS AES-256-GCM key URI sealing stateless `X-Amz-Security-Token` sessions across bridge replicas. |
| `AUDIT_PROFILE` / `AUDIT_LOG_RAW_KEYS` | `mutations_and_denials` / `false` | `compliance_strict`, `mutations_and_denials`, or `minimal`; `PK`/`SK` hashed (`sha256`) in `bridge.audit.v1` unless `AUDIT_LOG_RAW_KEYS=true`. |
| `GCP_PROJECT_ID` | Auto-detected from MDS | Target GCP Project ID hosting backing database. |
| `BACKEND_PROFILE` | `FIRESTORE_ENTERPRISE` | `FIRESTORE_ENTERPRISE`, `SPANNER`, or `BIGTABLE`. |
| `FIRESTORE_DATABASE_ID` | `(default)` | Target Firestore Enterprise database ID. |
| `SPANNER_INSTANCE_ID` / `SPANNER_DATABASE_ID` | `""` | Required when `BACKEND_PROFILE=SPANNER`. |
| `BIGTABLE_INSTANCE_ID` | `""` | Required when `BACKEND_PROFILE=BIGTABLE`. |
| `DATA_MODE` | `BILINGUAL_NATIVE` | `BILINGUAL_NATIVE` or `STRICT_ENVELOPE`. |
| `AUTO_PROVISION_DEV` | `false` | Enables idempotent `CreateTable`/`UpdateTable`/`DeleteTable`. |
| `STRICT_DDB_ITEM_LIMIT` | `false` | If `true`, enforces DynamoDB's `400 KB` item cap; if `false`, permits up to backend max (`1 MiB` Firestore Native / `10 MiB` Spanner). |
| `LOG_LEVEL` / `OTEL_EXPORTER_OTLP_ENDPOINT` | `INFO` / `""` | Structured JSON logging + OpenTelemetry trace/metric export. |

### 7.3 Terraform Module Contract (`//terraform/modules/aws-dynamodb`)

#### Input Variables

| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(Required)* | GCP Project ID. |
| `region` | `string` | *(Required)* | GCP region (e.g., `us-central1`, `nam5`). |
| `backend_profile` | `string` | `"FIRESTORE_ENTERPRISE"` | `"FIRESTORE_ENTERPRISE"`, `"SPANNER"`, or `"BIGTABLE"`. |
| `deployment_topology` | `string` | `"SIDECAR"` | `"SIDECAR"` (outputs container spec & IAM) or `"CLOUD_RUN_INTERNAL"`. |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"`, `"VERIFIED_HMAC_MAPPING"`, or `"WORKLOAD_PASSTHROUGH"`. |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Pool ID for per-user federated Cloud Audit attribution. |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | OIDC IdP JWKS URI & issuer URL for STS `WebIdentityToken` and `X-Bridge-Actor-Token` verification. |
| `sts_session_kms_key_id` | `string` | `null` | Cloud KMS key resource ID for AEAD-sealing `X-Amz-Security-Token` (auto-provisioned if `null` in `FEDERATED_PRINCIPAL`). |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"` (`DATA_READ`+`DATA_WRITE` + locked sink), `"mutations_and_denials"`, or `"minimal"`. |
| `immutable_audit_retention_days` | `number` | `365` | Locked retention period (e.g. `2555` for 7-year HIPAA/PCI) on `_ImmutableBridgeAudit` log bucket. |
| `tables` | `list(object)` | *(Required)* | Declarative DynamoDB table definitions (`name`, `hash_key`, `range_key`, `attributes`, `global_secondary_indexes`, `local_secondary_indexes`, `ttl_attribute`, `stream_enabled`, `stream_view_type`). |
| `data_mode` | `string` | `"BILINGUAL_NATIVE"` | `"BILINGUAL_NATIVE"` or `"STRICT_ENVELOPE"`. |
| `workload_service_account_email` | `string` | `null` | Existing workload SA to grant least-privilege database IAM; creates dedicated SA if `null`. |
| `spanner_processing_units` | `number` | `100` | Spanner autoscaling baseline PU (used when `backend_profile == "SPANNER"`). |
| `bigtable_num_nodes` | `number` | `1` | Bigtable cluster baseline nodes (used when `backend_profile == "BIGTABLE"`). |

#### Output Values

| Output | Description |
| :--- | :--- |
| `bridge_endpoint_url` | `http://127.0.0.1:8081` (sidecar) or internal Cloud Run HTTPS URL. |
| `sidecar_container_spec` | Rendered Cloud Run / Kubernetes container YAML/JSON map (`image`, `env`, `ports`, `resources`). |
| `client_env_vars` | Map of env vars (`AWS_ENDPOINT_URL_DYNAMODB`, `AWS_ENDPOINT_URL_STS`, `AWS_REGION`; plus loopback placeholder creds only when `auth_mode == "WORKLOAD_PASSTHROUGH"`). |
| `service_account_email` | Least-privilege GCP Service Account bound via Workload Identity. |
| `audit_log_bucket_id` | Provisioned locked Cloud Logging / BigQuery-linked audit bucket URI. |
| `backend_resource_id` | Full resource URI of provisioned Firestore Enterprise DB, Spanner DB, or Bigtable Instance. |

#### Least-Privilege IAM Roles Provisioned

- `FIRESTORE_ENTERPRISE`: `roles/datastore.user` scoped to the target database (via IAM Condition `resource.name == "projects/.../databases/..."`); `roles/datastore.owner` is **never** granted in production (`AUTO_PROVISION_DEV=false`).
- `SPANNER`: `roles/spanner.databaseUser` scoped to the specific Spanner database.
- `BIGTABLE`: `roles/bigtable.user` scoped to the specific Bigtable tables + catalog table.
- Identity & Audit (`FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`): `roles/cloudkms.cryptoKeyEncrypterDecrypter` on the STS session AEAD key, `roles/iam.serviceAccountTokenCreator` only on explicitly mapped caller SAs, and `roles/logging.logWriter` on the locked `_ImmutableBridgeAudit` sink.

---

## 8. Quantitative Scaling, Throughput & Limit Analysis

### 8.1 Item & Payload Limits Comparison

| Limit Dimension | AWS DynamoDB | Firestore Enterprise (Native) | Cloud Spanner (`SPANNER`) | Cloud Bigtable (`BIGTABLE`) | Bridge Engineering Behavior |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Max Item Size** | `400 KB` (409,600 B) | `1 MiB` (1,048,576 B) (`16 MiB` in Mongo mode) | `10 MiB` per row | `100 MiB` per row | 100% of valid `400 KB` DynamoDB items fit with **2.56x headroom** in Firestore Native mode even with `_ddb_meta`. |
| **BatchWriteItem** | `25` items / `16 MB` | `500` writes / `10 MiB` per `BatchWrite` RPC | `80,000` mutations / `100 MB` per commit | `100,000` mutations / `100 MiB` per `MutateRows` | Bridge splits >`9 MiB` batches into 2 concurrent Firestore `BatchWrite` calls transparently. |
| **TransactWriteItems** | `100` items / `4 MB` | `500` docs / `10 MiB` per `Commit` | `80,000` mutations | Single-row only | Firestore Enterprise & Spanner exceed DynamoDB's `100`-item / `4 MB` cap natively in a single ACID commit! |
| **Query / Scan Page** | `1 MB` max response | `128 MiB` query memory, streaming gRPC | Streaming `ExecuteStreamingSql` | Streaming `ReadRows` | Bridge tracks serialized UTF-8/CBOR response size on the fly, halts at `1,048,576` bytes, and emits `LastEvaluatedKey` to honor strict DynamoDB `1 MB` page expectations. |

### 8.2 Hot Partitions, Split Mechanics & Lexicographic Key Hotspotting

1. **Single-Partition QPS Ceilings:**
   - DynamoDB throttles a single physical partition at `3,000 RCU` / `1,000 WCU` per second, and throttles a single hot item key at `1,000 WCU/s`.
   - **Firestore Enterprise** eliminates Standard Edition's automatic single-field index fanout (where every field write triggered $2N$ index tablet mutations) and runs on pure SSD storage, scaling linearly across key splits. However, **monotonically increasing Document IDs** (e.g., `PK = "2026-11-27T17:54:04Z"` or sequential auto-increment IDs without a high-cardinality prefix) still concentrate writes onto the rightmost storage tablet during split warm-up (the classic `500/50/5` ramp-up curve on unsplit ranges).
   - **Mitigation in Bridge & Schema:**
     - Well-designed DynamoDB `PK`s already use high-cardinality prefixes (`CUST#9841`, `DEVICE#<uuid>`), which distribute uniformly across Firestore Enterprise, Spanner, and Bigtable splits from second zero!
     - For legacy DynamoDB tables with monotonic `PK`s where `Scan` order does not matter (since DynamoDB `Scan` is unordered across hash buckets anyway!), the Terraform module supports `hash_prefix_buckets = true` (`xxhash32(PK) % 256` 2-hex prefix on physical storage keys while keeping logical `PK` clean), eliminating sequential hotspotting across all three GCP backends!
2. **Cloud Spanner Split Behavior (`SPANNER` Profile):**
   - Spanner splits ranges by size (~`4 GiB`) and load. Rapid zero-to-100k WCU bursts on an empty table can contend on initial splits for 2–5 minutes unless pre-split. When `backend_profile = "SPANNER"`, the Terraform module optionally generates `CREATE SPLIT POINTS` DDL spaced uniformly across the hex/UUID keyspace so Day-1 cutover traffic hits pre-warmed splits immediately.
3. **Sidecar Memory & CPU Footprint:**
   - Binary size: `~16 MB` static Go binary (`< 25 MB` container image).
   - Memory footprint: Bounded `sync.Pool` JSON/CBOR buffers (`64 KiB` pooled slices); steady-state RSS at `5,000 RPS` (`4 KB` avg item) is `< 64 MiB` RAM with `0.25 vCPU`, adding `< 0.35 ms` p50 and `< 1.1 ms` p99 translation overhead over loopback gRPC connection pools (4 HTTP/2 gRPC channels per backend).

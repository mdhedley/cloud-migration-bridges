# Specification 02: Azure Cosmos DB (NoSQL SQL API, Table API & Change Feed) Bridge

| Metadata | Value |
| :--- | :--- |
| **Specification ID** | `SPEC-T1-02` |
| **Bridge Slug** | `azure-cosmos-nosql` |
| **Tier** | Tier 1 (Core Data & Storage) |
| **Source Services** | Azure Cosmos DB for NoSQL (Core SQL API + Change Feed), Azure Cosmos DB for Table / Azure Table Storage (OData REST) |
| **Target GCP Services** | **Default:** Firestore Enterprise Edition<br>**Pluggable Profile A:** Cloud Spanner (Global Strong/Bounded-Staleness ACID, >1 MiB Native JSON, Relational SQL)<br>**Pluggable Profile B:** Cloud Bigtable (Ultra-Low-Latency Wide-Column KV — optimal for **Table API** at scale) |
| **Stage 1 Runtime** | Go 1.24 (`CGO_ENABLED=0`), `gcr.io/distroless/static-debian12:nonroot` (`< 26 MB` image) |
| **Stage 2 SDK Languages** | C#/.NET (`Microsoft.Azure.Cosmos` / `Azure.Data.Tables`), Python, TypeScript/Node.js, Java, Go |
| **Terraform Module** | `//terraform/modules/azure-cosmos-nosql` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (opt-in `STRICT_ENVELOPE`) |

---

## 1. Executive Summary & Architectural Scope

> [!IMPORTANT]
> **Explicit API Scope Boundary (Native GCP Compatibility vs. Bridge):**
> Azure Cosmos DB is an umbrella brand spanning five distinct wire protocols. **Do NOT deploy this bridge for MongoDB, Cassandra, or PostgreSQL APIs:**
> - **Cosmos DB for MongoDB (RU & vCore):** Migrate directly to **Firestore Enterprise with MongoDB compatibility** (native MongoDB wire protocol, up to `16 MiB` BSON documents, zero proxy required).
> - **Cosmos DB for Apache Cassandra:** Migrate directly to **Cloud Bigtable** using Google's official **Cassandra-to-Bigtable Proxy Adapter / CQL Client** (`cloud-bigtable-ecosystem`).
> - **Cosmos DB for PostgreSQL (Citus):** Migrate directly to **AlloyDB for PostgreSQL** or **Cloud SQL for PostgreSQL**.
>
> **This bridge (`azure-cosmos-nosql`) exclusively targets Microsoft's two proprietary NoSQL protocols that have zero native wire support on GCP:**
> 1. **Cosmos DB for NoSQL (Core SQL API & Change Feed):** `dbs/{db}/colls/{coll}/docs`, Cosmos SQL dialect (`SELECT ... FROM c JOIN t IN c.tags`), `TransactionalBatch`, `Patch`, `_etag` preconditions, `x-ms-session-token`, and `A-IM: Incremental feed`.
> 2. **Azure Cosmos DB for Table & Azure Table Storage:** OData v3/v4 REST protocol (`/{table}(PartitionKey='...',RowKey='...')`, `$filter` predicates, EDM type annotations, and `$batch` Entity Group Transactions).

### 1.1 Architectural Alignment & 3-Stage Evolution

1. **Stage 1 (Zero-Code Go Wire-Protocol Bridge):** Applications configure their Cosmos DB endpoint (`AccountEndpoint=https://127.0.0.1:8082/` with `GET /_explorer/emulator.pem` CA trust in native loopback HTTPS mode, using `DefaultAzureCredential` / Entra ID RBAC `type=aad` tokens, or `AccountKey=...` / `TableEndpoint=https://127.0.0.1:8082/bridge`) in **Gateway Mode**. Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), caller identity is governed by `AUTH_MODE`: **`FEDERATED_PRINCIPAL`** (default—cryptographically verifies Entra ID `type=aad` / `Bearer` OIDC JWTs via JWKS and exchanges them via GCP Workforce/Workload Identity Federation so Cloud Audit Logs record `principalSubject`, plus `X-Bridge-Actor-Token` for 3-tier shared pools), **`VERIFIED_HMAC_MAPPING`** (verifies Cosmos MasterKey / Table SharedKey / SAS HMAC-SHA256 against Secret Manager -> per-caller GCP SA impersonation), or **`WORKLOAD_PASSTHROUGH`** (explicit opt-in strictly restricted to `127.0.0.1` headless workers using pod ADC).
2. **Stage 2 (Source-Compatible Multi-Language Wrappers):** Libraries across **C#/.NET (`CloudMigrationBridges.Azure.Cosmos`, where `GcpCosmosClient` subclasses `Microsoft.Azure.Cosmos.CosmosClient`), Python (`cloud-migration-bridges-azure-cosmos-nosql`), TypeScript (`@cloud-migration-bridges/azure-cosmos-nosql`), Java (`io.github.mdhedley:azure-cosmos-nosql`), and Go (`sdks/go/azcosmos`)** translate directly to Cloud Firestore gRPC SDKs in-process (Python, TypeScript, and .NET `GcpCosmosClient` provide drop-in interfaces; Java `CosmosBridgeClient` and Go `azcosmos.Client` provide idiomatic `BridgeClient` wrappers), support `WithAuditActor(...)` / `with_audit_actor(...)` user attribution, and expose `.NativeClient` / `.native` / `.nativeClient()` / `.NativeFirestore()` escape hatches. See [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for pre-registry `v0.5.0` local/Git install instructions.
3. **Stage 3 (Pure Native GCP SDKs):** Native Firestore Enterprise, Cloud Spanner, or Cloud Bigtable clients read and write the exact same `BILINGUAL_NATIVE` documents/rows concurrently with Stage 1 and Stage 2 workloads with zero ETL.

### 1.2 Pluggable Backend Profile Selection

| Dimension | `FIRESTORE_ENTERPRISE` (Default) | `SPANNER` (Global SQL & >1 MiB Native) | `BIGTABLE` (Table API & Extreme KV) |
| :--- | :--- | :--- | :--- |
| **Primary Fit** | Cosmos NoSQL document workloads (`<= 1 MiB` Native / `16 MiB` Enterprise overflow), serverless scaling, rich JSON queries | Multi-region strong consistency, heavy `JOIN`/`GROUP BY` Cosmos SQL, native `2 MB` Cosmos items in `10 MiB` `JSON` columns | **Azure Table Storage / Cosmos Table API** (`PartitionKey` + `RowKey`), multi-million QPS telemetry KV |
| **Consistency Mapping** | Strong (default) & Session (`updateTime` token) | External Consistency (Strong), Bounded Staleness (`exact_staleness`), Session | Single-row strong consistency (per cluster); eventual cross-cluster replication |
| **`TransactionalBatch`** | Atomic `Commit` across up to 500 docs in logical partition | Full TrueTime ACID `ReadWriteTransaction` | Atomic single-row (`MutateRow`); Entity Group Txn via row-packing or Spanner/Firestore profile |
| **Cosmos SQL Engine** | Firestore Enterprise **Pipeline Operations** (`unwind` for intra-doc `JOIN`, aggregations, expressions) | Compiled GoogleSQL (`JSON_VALUE`, `UNNEST(JSON_QUERY_ARRAY(...))`) | OData `$filter` compiled to `RowFilter` chain + prefix/range scans |
| **Change Feed Backing** | Firestore Change Streams / Eventarc CDC ring collection | Spanner Change Streams (`OLD_AND_NEW_VALUES`) | Bigtable Change Streams (`ReadChangeStream`) |

```mermaid
flowchart TD
    subgraph AppPod["GKE Pod / Cloud Run Multi-Container"]
        DotNet["Stage 1 App (.NET CosmosClient / TableClient)"]
        Mux["Go Cosmos & Table Bridge (127.0.0.1:8082 HTTPS / HTTP)"]
        DotNet -->|"HTTP Gateway Mode + Entra JWT / Verified HMAC / 127.0.0.1 Passthrough"| Mux
    end

    Mux -->|"Cosmos SQL AST + 4-Layer Audit Metadata"| Router["Profile Storage Driver (Federated / Impersonated / ADC)"]
    S2App["Stage 2 App (GcpCosmosClient / CosmosBridgeClient + WithAuditActor + .Native)"] -->|"In-Process gRPC + Audit"| FS
    S3App["Stage 3 App (Native GCP SDK)"] -->|"Direct gRPC + ADC"| FS

    subgraph Backends["GCP Backing Resources (BILINGUAL_NATIVE + Cloud Audit)"]
        FS["Firestore Enterprise (Default)"]
        SP["Cloud Spanner (SPANNER Profile + RequestTag)"]
        BT["Cloud Bigtable (BIGTABLE Profile)"]
    end

    Router --> FS
    Router -.-> SP
    Router -.-> BT
```

---

## 2. Wire Protocol & Transport Specification (Stage 1)

### 2.1 Gateway Mode Discovery & `rntbd://` Guardrail

Cosmos DB SDKs in Python (`azure-cosmos`), Node.js (`@azure/cosmos`), and Go (`azcosmos`) use **HTTP/HTTPS Gateway Mode** exclusively. However, `.NET` (`Microsoft.Azure.Cosmos`) and Java (`com.azure:azure-cosmos`) default to `ConnectionMode.Direct` (`rntbd://` binary TCP transport).
- **Gateway Mode & Native Loopback HTTPS:** Stage 1 `.NET` and Java applications set `ConnectionMode = ConnectionMode.Gateway` (via `AZURE_COSMOS_CONNECTION_MODE=Gateway` config binding or `CosmosClientOptions`). Official Cosmos SDKs enforce `https://` endpoints on loopback; `azure-cosmos-nosql` serves native loopback HTTPS on `https://127.0.0.1:8082/` via `BRIDGE_TLS_SELF_SIGNED_LOOPBACK=true` (or operator `BRIDGE_TLS_CERT_FILE`/`BRIDGE_TLS_KEY_FILE`) and exposes the self-signed CA cert at `GET /_explorer/emulator.pem` (mirroring the official Cosmos emulator trust workflow; see [`examples/quickstart-cosmos/`](../../../examples/quickstart-cosmos/README.md)). Plain HTTP remains available for non-TLS loopback or TLS-terminating Cloud Run ingress.
- **Account & Partition Key Range Bootstrap (`GET /` & `pkranges`):** Every Cosmos SDK executes three discovery calls before sending its first data request. The bridge MUST implement all three accurately:
  1. `GET /` -> Returns `DatabaseAccount` JSON with `writableLocations` and `readableLocations` echoing the incoming `Host` URL (`https://127.0.0.1:8082/`), `userConsistencyPolicy.defaultConsistencyLevel = "Session"`, and `enableMultipleWriteLocations = false`.
  2. `GET /dbs/{db}/colls/{coll}` -> Returns `DocumentCollection` JSON containing `partitionKey` (`paths: ["/tenantId"]`, `kind: "Hash"` or `"MultiHash"` for Hierarchical Partition Keys, `version: 2`) and `_rid` resource identifiers.
  3. `GET /dbs/{db}/colls/{coll}/pkranges` -> Returns `PartitionKeyRanges` (`[{"id": "0", "minInclusive": "", "maxExclusive": "FF"}]` or `N` virtual ranges for parallel Change Feed consumers).
  4. `POST /addresses` -> If a `.NET`/Java client accidentally starts in `Direct` mode, the bridge immediately returns `400 BadRequest` with `"message": "Direct TCP (rntbd) is not supported by cloud-migration-bridges; configure ConnectionMode.Gateway."` for instant root-cause visibility.

### 2.2 Cosmos DB NoSQL Core Headers, `AUTH_MODE` & 4-Layer Audit Attribution

Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), authentication and Cloud Audit attribution operate across three selectable `AUTH_MODE` profiles:
- **`FEDERATED_PRINCIPAL` *(Default for User-Attributed & `CLOUD_RUN_INTERNAL` Workloads)*:** Cryptographically verifies Cosmos RBAC `Authorization: type=aad&ver=1.0&sig=<Entra-JWT>` (and Table API `Authorization: Bearer <Entra-JWT>`) against cached Entra ID / OIDC JWKS, exchanges the token via **GCP Workforce/Workload Identity Federation (`sts.googleapis.com`)** using a sharded singleflight encrypted cache, and executes outbound GCP calls as the verified user (`principalSubject`). Shared-pool 3-tier apps using a single `CosmosClient` singleton may attach `X-Bridge-Actor-Token: <OIDC JWT>` per request (verified locally via JWKS in `< 0.05 ms`).
- **`VERIFIED_HMAC_MAPPING`:** Recomputes Cosmos `type=master` HMAC-SHA256 (`verb\nresourceType\nresourceLink\ndate\n`) or Table `SharedKey` / SAS signatures against keys stored in **GCP Secret Manager** and impersonates the mapped per-caller GCP Service Account.
- **`WORKLOAD_PASSTHROUGH` *(Explicit Opt-In Restricted Strictly to `127.0.0.1` Headless Workers)*:** Skips per-request HMAC/JWT checks on loopback (note: dummy `AccountKey` in connection strings must still be valid Base64, e.g., `AccountKey=C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==`, to satisfy client SDK decoders) and executes via pod **Workload Identity (ADC)**.
- **4-Layer Cloud Audit Trail:** Every operation stamps (1) `principalSubject` / `serviceAccountDelegationInfo`, (2) universal `X-Goog-Request-Reason` (`actor=<upn/oid>;src=cosmos.<Op>;trace=<traceId>`), (3) **Cloud Spanner `RequestOptions.RequestTag`** (`actor=<upn>;op=cosmos.<Op>;coll=<db>.<coll>`) on `SPANNER` + `ce-actorsubject` on Change Feed sinks, and (4) `bridge.audit.v1` structured JSON to the locked Cloud Logging audit sink.

| Header | Direction | Bridge Behavior |
| :--- | :---: | :--- |
| `x-ms-version` | Req / Resp | Accepts `2017-02-22` through `2020-11-05+`; echoes negotiated version. |
| `Authorization` & `X-Bridge-Actor-Token` | Req | Enforced per `AUTH_MODE` (`type=aad` OIDC JWT JWKS + GCP STS exchange in `FEDERATED_PRINCIPAL`; Secret Manager HMAC-SHA256 in `VERIFIED_HMAC_MAPPING`; loopback-only skip in `WORKLOAD_PASSTHROUGH`). |
| `x-ms-documentdb-partitionkey` | Req | JSON array e.g. `["tenant-42"]` or MultiHash `["tenant-42","us-west"]` or `[{}]` (`Undefined` PK). Extracted to build physical composite key and scope queries. |
| `x-ms-session-token` | Req / Resp | Format `<pkrangeId>:0#<GlobalLSN>`. Bridge encodes backend commit timestamp (`unixMicros`) as `<GlobalLSN>`. On read, if backend replica lags `<GlobalLSN>`, bridge enforces strong read (`readTime >= GlobalLSN` or Spanner `min_read_timestamp`). |
| `If-Match` / `If-None-Match` | Req | Optimistic concurrency against document `_etag` (mapped to Firestore `updateTime` microsecond hex `"\"00001764266044123456\""` or Spanner `etag` column). |
| `x-ms-documentdb-is-upsert` | Req | `True` -> `Put`/`InsertOrUpdate`; `False`/absent on `POST` -> `Create` (`409 Conflict` if exists). |
| `x-ms-cosmos-is-query-plan-request` | Req | When `True`, bridge parses the SQL query and returns `PartitionedQueryExecutionInfo` (`queryExecutionInfoVersion: 2`) specifying `rewrittenQuery`, `orderByExpressions`, `aggregates`, and `top`/`offset`/`limit` so `.NET`/Java/JS SDKs execute Gateway queries without client-side fallback errors. |
| `x-ms-continuation` | Req / Resp | Signed JSON/Base64url pagination cursor (`{"pk": "...", "id": "...", "offset": 0}`). |
| `x-ms-request-charge` | Resp | **Synthesized on every response:** `max(1.0, ceil(bytes / 1024.0))` for point reads, `5.0 * ceil(bytes / 1024.0)` for writes, `1.0 + 0.5 * scannedDocs` for queries. Prevents SDK diagnostics/rate-telemetry from crashing on missing header. |

### 2.3 Concrete Wire Example: `TransactionalBatch` (`POST /dbs/shop/colls/orders/docs`)

**Request:**
```http
POST /dbs/shop/colls/orders/docs HTTP/1.1
Host: 127.0.0.1:8082
x-ms-version: 2020-07-15
x-ms-documentdb-partitionkey: ["TENANT#77"]
x-ms-cosmos-is-batch-request: True
x-ms-cosmos-batch-atomic: True
Content-Type: application/json

[
  {
    "operationType": "Create",
    "resourceBody": {
      "id": "ord-9001",
      "tenantId": "TENANT#77",
      "total": 249.99,
      "status": "CONFIRMED"
    }
  },
  {
    "operationType": "Patch",
    "id": "customer-summary",
    "ifMatch": "\"00001764266000111222\"",
    "resourceBody": {
      "condition": "from c where c.creditLimit >= 250",
      "operations": [
        {"op": "incr", "path": "/orderCount", "value": 1},
        {"op": "set", "path": "/lastOrderId", "value": "ord-9001"}
      ]
    }
  }
]
```

**Response (`200 OK`):**
```http
HTTP/1.1 200 OK
Content-Type: application/json
x-ms-activity-id: 94f1c8b2-4e11-4d8a-bc21-0192837465ab
x-ms-request-charge: 11.40
x-ms-session-token: 0:0#1764266044987654

[
  {"statusCode": 201, "eTag": "\"00001764266044987654\"", "requestCharge": 5.20},
  {"statusCode": 200, "eTag": "\"00001764266044987654\"", "requestCharge": 6.20}
]
```
*(If any operation in an atomic batch fails, e.g. `412 PreconditionFailed` on operation 1, the entire Firestore/Spanner transaction rolls back, the response HTTP status is `207 Multi-Status` or the failed op's status per SDK version, the failed entry reports `412`, and all sibling entries report `424 Failed Dependency` (`StatusCodes.FailedDependency`) exactly matching Cosmos DB wire rules!)*

### 2.4 Change Feed Sequence Diagram (`A-IM: Incremental feed`)

```mermaid
sequenceDiagram
    participant CFP as "Cosmos ChangeFeedProcessor (SDK)"
    participant Bridge as "Go Cosmos Bridge"
    participant Stream as "Firestore Enterprise / Spanner Change Stream"

    CFP->>Bridge: GET /dbs/shop/colls/orders/pkranges
    Bridge-->>CFP: 200 OK (PartitionKeyRanges id 0..3)
    CFP->>Bridge: GET /dbs/shop/colls/orders/docs (A-IM Incremental feed, PartitionKeyRangeId 0, If-None-Match 1764266000000000)
    Bridge->>Stream: Query CDC Mutations for Virtual Range 0 where commit_ts > 1764266000000000
    alt New Mutations Present
        Stream-->>Bridge: Ordered Document Snapshots (commit_ts = 1764266044987654)
        Bridge-->>CFP: 200 OK (Documents array, ETag 1764266044987654, x-ms-item-count N)
        CFP->>Bridge: PUT /dbs/shop/colls/leases/docs/lease-0 (Checkpoint ETag in Leases Container)
        Bridge-->>CFP: 200 OK
    else Caught Up (Zero New Changes)
        Stream-->>Bridge: Empty
        Bridge-->>CFP: 304 Not Modified (ETag 1764266000000000, x-ms-request-charge 1.0)
    end
```

---

## 3. Complete API Operation Matrix & Translation Semantics

### 3.1 Cosmos DB for NoSQL (Core SQL API) Operations

| Resource | HTTP Verb & Headers | Prod (`AUTO_PROVISION_DEV=false`) | Dev (`AUTO_PROVISION_DEV=true`) | Translation Semantics |
| :--- | :--- | :---: | :---: | :--- |
| **Account** | `GET /` | Supported | Supported | Synthesizes `DatabaseAccount` pointing back to bridge endpoint. |
| **Database** | `GET /dbs`, `GET /dbs/{db}` | Supported | Supported | Reads `_bridge_catalog` / Firestore DB / Spanner schema. |
| **Database** | `POST /dbs`, `DELETE /dbs/{db}` | Blocked (`403 Forbidden`) | Idempotent | Registers logical database namespace in `_bridge_catalog`. |
| **Container** | `GET /dbs/{db}/colls`, `GET /dbs/{db}/colls/{coll}`, `GET .../pkranges` | Supported | Supported | Returns partition key path (`paths`, `kind: Hash` or `MultiHash`), indexing policy, and virtual `pkranges`. |
| **Container** | `POST /dbs/{db}/colls`, `PUT`, `DELETE` | Blocked (`403 Forbidden`) | Idempotent | Creates backing collection/table + composite/unique indexes + TTL policy (`defaultTtl`). |
| **Document CRUD** | `POST .../docs` (Create / Upsert), `GET .../docs/{id}`, `PUT .../docs/{id}` (Replace), `DELETE .../docs/{id}` | Supported | Supported | Deterministic Document/Row ID `<encoded_pk>#~#<id>` with `_etag` & `_ts` synthesis. |
| **Partial Update** | `PATCH .../docs/{id}` (`application/json_patch+json`) | Supported | Supported | Atomic RMW transaction evaluating optional `condition` SQL filter predicate + `add`, `set`, `replace`, `remove`, `incr`, `move` RFC 6902 / Cosmos Patch ops (max 10 ops per Patch). |
| **TransactionalBatch** | `POST .../docs` (`x-ms-cosmos-is-batch-request: True`) | Supported | Supported | Enforces single logical `PartitionKey` boundary; executes atomic Firestore/Spanner transaction (up to 100 ops); emits `424 Failed Dependency` on sibling rollback. |
| **SQL Query** | `POST .../docs` (`x-ms-documentdb-isquery: True`) | Supported | Supported | Compiles Cosmos SQL AST to Firestore Enterprise Pipeline or Spanner GoogleSQL (single-partition or cross-partition). |
| **Change Feed** | `GET .../docs` (`A-IM: Incremental feed` or `FullFidelity feed`) | Supported | Supported | Streams ordered mutations per `PartitionKeyRangeId` using `If-None-Match` LSN checkpoints (`200 OK` or `304 Not Modified`). Note: `Incremental feed` omits deletes unless `FullFidelity` is requested, matching exact Cosmos DB behavior! |
| **Stored Procs / Triggers / UDFs** | `/sprocs`, `/triggers`, `/udfs` | Unsupported (`501 NotImplemented`) | Unsupported (`501`) | Legacy server-side V8 JS sprocs are deprecated in modern Cosmos patterns; migrate sprocs to `TransactionalBatch` or Stage 2 application logic. |

### 3.2 Cosmos SQL Dialect Compiler (`internal/cosmossql`)

Cosmos DB's SQL dialect looks like ANSI SQL on the surface, but operates over hierarchical JSON trees with distinct semantics:

1. **Intra-Document `JOIN` (`UNNEST` Cross-Apply):**
   - In Cosmos SQL, `SELECT c.id, t.sku FROM c JOIN t IN c.items WHERE t.price > 50` does **not** join two collections; it iterates over the `c.items` array within each document `c`!
   - *Firestore Enterprise Compilation:* Compiles to an **Enterprise Pipeline** query: `collection("{db}_{coll}") -> where(PK_filter) -> unwind("items", alias="t") -> where(t.price > 50) -> select(id, sku=t.sku)`.
   - *Cloud Spanner Compilation:* Compiles to `SELECT JSON_VALUE(c.doc, '$.id') AS id, JSON_VALUE(t, '$.sku') AS sku FROM orders c, UNNEST(JSON_QUERY_ARRAY(c.doc, '$.items')) AS t WHERE CAST(JSON_VALUE(t, '$.price') AS FLOAT64) > 50`.
2. **`SELECT VALUE` & Projections:**
   - Standard `SELECT c.name FROM c` returns `[{"name": "Ada"}]`.
   - `SELECT VALUE c.name FROM c` unwraps the object wrapper and returns scalar/custom JSON `["Ada"]`. The bridge AST tracks `isSelectValue` and formats the output `Documents` array identically.
3. **Built-In System Functions Supported:**
   - **Array:** `ARRAY_CONTAINS(arr, expr [, boolPartialMatch])` (including partial JSON object matching!), `ARRAY_LENGTH`, `ARRAY_SLICE`, `ARRAY_CONCAT`, `SetUnion`, `SetIntersect`.
   - **String:** `STARTSWITH(s, p [, boolIgnoreCase])`, `ENDSWITH`, `CONTAINS`, `STRINGEQUALS`, `LOWER`, `UPPER`, `LEFT`, `RIGHT`, `SUBSTRING`, `TRIM`, `CONCAT`, `RegexMatch`.
   - **Type Checking:** `IS_DEFINED(c.field)` (crucial distinction in Cosmos between missing property `undefined` and `{"field": null}`!), `IS_NULL`, `IS_BOOL`, `IS_NUMBER`, `IS_STRING`, `IS_ARRAY`, `IS_OBJECT`.
   - **Math & Date:** `ABS`, `CEILING`, `FLOOR`, `ROUND`, `GetCurrentDateTime()`, `GetCurrentTimestamp()`, `DateTimeAdd`, `DateTimeDiff`, `DateTimePart`.
   - **Aggregations:** `COUNT(1)`, `SUM`, `MIN`, `MAX`, `AVG` with `GROUP BY`.

### 3.3 Per-Item TTL (`ttl` Field)

Cosmos DB supports container-level `defaultTtl` (seconds) AND per-document `{"ttl": 3600}` overrides (`ttl: -1` disables expiration on a specific document!).
- Both Firestore Enterprise and Cloud Spanner native TTL policies expire rows based on a **target expiration `Timestamp` column/field** (`_bridge_expire_at`), whereas Cosmos stores a **relative duration in seconds** (`ttl`).
- **Translation Rule:** On every `Create`, `Upsert`, `Replace`, or `Patch`, the bridge computes `_bridge_expire_at = now() + duration(doc.ttl ?? container.defaultTtl)` as a native GCP `Timestamp` (or omits/`NULL`s `_bridge_expire_at` if `doc.ttl == -1`), allowing GCP's managed background TTL reaper to garbage-collect expired documents at zero RU/compute cost!

### 3.4 Azure Table Storage / Cosmos Table API (OData REST)

Enabled concurrently on port `:8082` (or path-routed `/table/{account}/...`):

| Table API Operation | OData HTTP Wire Request | Backend Translation (`BIGTABLE` / `FIRESTORE_ENTERPRISE` / `SPANNER`) |
| :--- | :--- | :--- |
| **Point Get Entity** | `GET /{table}(PartitionKey='pk1',RowKey='rk1')` | $O(1)$ lookup on key `pk1\x00rk1` (`Bigtable ReadRows` / `Firestore GetDocument` / `Spanner Read`). |
| **Insert / Upsert / Merge / Replace** | `POST /{table}`, `PUT /{table}(...)`, `MERGE` or `PATCH /{table}(...)` (with or without `If-Match: *` or `W/"datetime'...' "`) | Full replace (`PUT`) vs property-level merge (`MERGE`/`PATCH`); `If-Match` mapped to cell/row version precondition. |
| **Query Entities (`$filter`)** | `GET /{table}()?$filter=PartitionKey eq 'pk1' and RowKey ge '2026-' and Price lt 99.5&$select=RowKey,Price&$top=500` | Compiles OData boolean AST (`eq`, `ne`, `gt`, `ge`, `lt`, `le`, `and`, `or`, `not`, `guid'...'`, `datetime'...'`, `X'hex'`) into range scan + backend filter; caps page at `1,000` entities and emits `x-ms-continuation-NextPartitionKey` + `x-ms-continuation-NextRowKey`. |
| **Entity Group Transaction (`$batch`)** | `POST /$batch` (`multipart/mixed; boundary=batch_...` wrapping `multipart/mixed; boundary=changeset_...`) | Parses MIME multipart envelope, validates all operations share the same `PartitionKey` (max 100 entities / 4 MB), executes atomically, and formats MIME `multipart/mixed` HTTP sub-responses (`202 Accepted` outer, `204`/`201` inner, or single `400`/`409`/`412` error envelope with failed command index `0:The specified entity already exists.`). |

---

## 4. Data Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 4.1 `BILINGUAL_NATIVE` (Default)

Cosmos DB automatically injects five system properties on every document response: `id`, `_rid`, `_self`, `_etag`, and `_ts` (Unix epoch seconds). Storing fake `_rid` and `_self` bloat in GCP would pollute native Stage 3 schemas. Instead, `BILINGUAL_NATIVE` stores **pure business JSON** plus partition/ID fields, and **synthesizes** Cosmos system fields dynamically on wire egress from native GCP metadata (`updateTime`!):

**Cosmos Wire Input (`POST /dbs/shop/colls/orders/docs`):**
```json
{
  "id": "ord-9001",
  "tenantId": "TENANT#77",
  "customer": {"name": "Grace Hopper", "tier": "ENTERPRISE"},
  "items": [{"sku": "GCP-MIG-01", "qty": 2}],
  "ttl": 86400
}
```

**Stored Firestore Enterprise Document (`collections/shop__orders/documents/TENANT#77#~#ord-9001`):**
```json
{
  "id": "ord-9001",
  "tenantId": "TENANT#77",
  "customer": {
    "name": "Grace Hopper",
    "tier": "ENTERPRISE"
  },
  "items": [
    {"sku": "GCP-MIG-01", "qty": 2}
  ],
  "ttl": 86400,
  "_bridge_expire_at": "2026-11-28T17:54:04Z"
}
```
**Synthesized Cosmos Wire Output (`GET`):**
- `_ts`: `doc.UpdateTime.Unix()` (`1764266044`)
- `_etag`: `fmt.Sprintf("\"%020d\"", doc.UpdateTime.UnixNano())` (losslessly round-trips back into Firestore `firestore.LastUpdateTime(ts)` precondition on `If-Match`!)
- `_self`: `dbs/shop/colls/orders/docs/TENANT%2377~ord-9001/`
- `_rid`: Deterministic base64 hash of `(db, coll, pk, id)`.

### 4.2 `STRICT_ENVELOPE` (Opt-In `DATA_MODE=STRICT_ENVELOPE`)

Used when documents contain keys forbidden by Firestore Native mode (e.g., field names matching `__.*__`, empty field names `""`, >20 levels of nested JSON objects, or Table API EDM distinction between `Edm.Int32` and `Edm.Int64` when no metadata column is desired): wraps raw canonical JSON bytes in `_cosmos_raw` alongside extracted indexed Partition Key and Secondary Index fields.

---

## 5. Error Mapping & Retry Semantics Matrix

Cosmos DB SDKs rely heavily on **both** the HTTP status code and `x-ms-substatus` + `x-ms-retry-after-ms` headers to drive built-in retry policies.

| Backend Condition | HTTP Status | `x-ms-substatus` | Required Headers & Body | SDK Client Behavior |
| :--- | :---: | :---: | :--- | :--- |
| Document missing (`NOT_FOUND`) | `404 NotFound` | `0` | `{"code": "NotFound", "message": "Entity with the specified id does not exist..."}` | Non-retryable (`CosmosException(404)` / `NullableResponse` in .NET) |
| Database or Container missing | `404 NotFound` | `1003` | `x-ms-substatus: 1003` (**Critical:** `1003` tells SDKs the *container* is gone vs `0` for *document*!) | Refresh collection cache / fail fast |
| Create with existing `(PK, id)` or Unique Key violation (`ALREADY_EXISTS`) | `409 Conflict` | `0` (or `3302` unique index) | `{"code": "Conflict", "message": "Entity with the specified id already exists..."}` | Non-retryable |
| `If-Match` `_etag` mismatch or Patch `condition` false (`FAILED_PRECONDITION`) | `412 PreconditionFailed` | `0` | `{"code": "PreconditionFailed", "message": "One of the specified pre-condition is not met."}` | Non-retryable (application optimistic concurrency loop) |
| Item exceeds `2 MB` Cosmos cap (`STRICT_COSMOS_ITEM_LIMIT=true`) or backend max | `413 RequestEntityTooLarge` | `0` | `{"code": "RequestEntityTooLarge", "message": "Request size is too large"}` | Non-retryable |
| Quota / Hot Partition / `RESOURCE_EXHAUSTED` | `429 TooManyRequests` | `3200` | **`x-ms-retry-after-ms: <jittered-ms>`** (e.g. `250`) | **Auto-retried** up to `MaxRetryAttemptsOnRateLimitedRequests` (default 9 attempts / 30s in `Microsoft.Azure.Cosmos`!) |
| Transient Transaction `ABORTED` concurrency contention | `449 RetryWith` | `0` | **`449 RetryWith`** (Cosmos DB proprietary transient write contention status) | **Auto-retried** transparently by Cosmos SDK retry handler! |
| Invalid SQL syntax / missing `PartitionKey` / >10 Patch ops | `400 BadRequest` | `0` | Detailed syntax diagnostic | Non-retryable |
| Invalid/expired Entra `type=aad` JWT, invalid `X-Bridge-Actor-Token`, or invalid `type=master` HMAC | `401 Unauthorized` | `0` | `{"code": "Unauthorized", "message": "The input authorization token can't serve the request..."}` + `bridge.audit.v1` `DENY` log | Entra `TokenCredential` refreshes token if expired; invalid HMAC non-retryable |
| DDL attempted when `AUTO_PROVISION_DEV=false` or IAM `PERMISSION_DENIED` | `403 Forbidden` | `0` | Terraform / IAM remediation guidance + `bridge.audit.v1` `DENY` log | Non-retryable |
| Backend `UNAVAILABLE` / `DEADLINE_EXCEEDED` | `503 ServiceUnavailable` | `0` | `x-ms-retry-after-ms: 500` | **Auto-retried** by SDK availability strategy |

---

## 6. 3-Stage Evolution Path & Multi-Language Stage 2 Wrapper SDKs

In Stage 2, `CloudMigrationBridges.Azure.Cosmos` (`GcpCosmosClient : Microsoft.Azure.Cosmos.CosmosClient` + `CosmosBridgeClient`) provides compatibility with `Microsoft.Azure.Cosmos` (`CosmosClient`, `Database`, `Container`, `TransactionalBatch`, `FeedIterator<T>`) and `AzureTableProxy` (alongside Python, TypeScript, Java, and Go packages backed by Cloud Firestore), including **verified user attribution on shared pools (`WithAuditActor` / `with_audit_actor`)** stamping `X-Goog-Request-Reason` + `bridge.audit.v1`. (Note: `v0.5.0` is an untagged pre-release; see [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for local/Git installation and [`examples/quickstart-cosmos/README.md`](../../../examples/quickstart-cosmos/README.md) for a runnable quickstart.)

### 6.1 C# / .NET (`CloudMigrationBridges.Azure.Cosmos`) — `Microsoft.Azure.Cosmos.CosmosClient` Drop-In

```csharp
using CloudMigrationBridges.Azure.Cosmos;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;
using Microsoft.Azure.Cosmos;

// Drop-in replacement inheriting from Microsoft.Azure.Cosmos.CosmosClient
CosmosClient cosmosClient = new GcpCosmosClient(new CosmosBridgeOptions
{
    ProjectId = "prod-retail-gcp",
    DatabaseId = "(default)",
});

Container orders = cosmosClient.GetContainer("shop", "orders");
var gcpClient = (GcpCosmosClient)cosmosClient;

// Stage 2 (3-Tier Shared Pool): Verified Entra ID user attribution -> X-Goog-Request-Reason
using var scope = gcpClient.WithAuditActor(new AuditActor
{
    Actor = "user@example.com",
    Reason = "order-detail-view",
});

ItemResponse<Order> read = await orders.ReadItemAsync<Order>(
    id: "ord-9001",
    partitionKey: new PartitionKey("TENANT#77"));

QueryDefinition sql = new QueryDefinition(
    "SELECT c.id, t.sku FROM c JOIN t IN c.items WHERE c.tenantId = @tid AND t.qty >= @minQty")
    .WithParameter("@tid", "TENANT#77")
    .WithParameter("@minQty", 2);

using FeedIterator<OrderLineDto> feed = orders.GetItemQueryIterator<OrderLineDto>(
    sql, requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey("TENANT#77") });

while (feed.HasMoreResults)
{
    FeedResponse<OrderLineDto> page = await feed.ReadNextAsync();
}

// Stage 2 -> 3 Escape Hatch: Access underlying Google.Cloud.Firestore.FirestoreDb
FirestoreDb nativeDb = gcpClient.NativeClient;
```

### 6.2 Python (`cloud-migration-bridges-azure-cosmos-nosql`) — `azure.cosmos.CosmosClient` & `azure.data.tables`

```python
from cloud_migration_bridges.azure.cosmos import GcpCosmosClient
from google.cloud import firestore

client = GcpCosmosClient(project_id="prod-retail-gcp")
container = client.get_database_client("shop").get_container_client("orders")

# Scoped verified user audit context on pooled container client
with container.with_audit_actor("user@example.com", oidc_token=entra_bearer_jwt, reason="increment-view"):
    doc = container.patch_item(
        item="ord-9001",
        partition_key="TENANT#77",
        patch_operations=[{"op": "incr", "path": "/viewCount", "value": 1}],
    )

# Escape Hatch
fs: firestore.Client = container.native
```

### 6.3 TypeScript / Node.js (`@cloud-migration-bridges/azure-cosmos-nosql`) — `@azure/cosmos`

```typescript
import { GcpCosmosClient } from "@cloud-migration-bridges/azure-cosmos-nosql";
import { Firestore } from "@google-cloud/firestore";

const client = new GcpCosmosClient({
  projectId: "prod-retail-gcp",
});
const container = client.database("shop").container("orders");

const { resources } = await container.withAuditActor(
  { actor: "vip-search", oidcToken: req.headers.authorization, reason: "vip-search" },
  () =>
    container.items
      .query(
        {
          query: "SELECT * FROM c WHERE c.tenantId = @tid AND ARRAY_CONTAINS(c.tags, @tag)",
          parameters: [
            { name: "@tid", value: "TENANT#77" },
            { name: "@tag", value: "VIP" },
          ],
        },
        "TENANT#77",
      )
      .fetchAll(),
);

const nativeFs: Firestore = container.native;
```

### 6.4 Java (`io.github.mdhedley:azure-cosmos-nosql`) — `CosmosBridgeClient` (`BridgeClient<Firestore>`)

```java
import com.google.cloud.firestore.Firestore;
import io.github.mdhedley.cloudmigrationbridges.azure.cosmos.CosmosBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import java.util.Map;

CosmosBridgeClient client = CosmosBridgeClient.builder()
    .projectId("prod-retail-gcp")
    .databaseId("(default)")
    .build();

var container = client.getDatabase("shop").getContainer("orders");
try (AuditScope scope = client.withAuditActor(
    AuditActor.builder().actor("user@example.com").reason("order-upsert").build())) {
    container.upsertItem(Map.of("id", "ord-9001", "tenantId", "TENANT#77"), "TENANT#77");
}

// Escape Hatch to Cloud Firestore
Firestore nativeFs = client.nativeClient();
```

### 6.5 Go (`github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos`)

```go
package main

import (
	"context"

	"cloud.google.com/go/firestore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/azcosmos"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func example(ctx context.Context) error {
	client, err := azcosmos.NewClient(ctx, azcosmos.ClientOptions{
		ProjectID: "prod-retail-gcp",
	})
	if err != nil {
		return err
	}
	defer client.Close()

	container := client.Database("shop").Container("orders")
	auditCtx := client.WithAuditActor(ctx, core.AuditActor{
		Actor:  "user@example.com",
		Reason: "order-read",
	})
	_, err = container.ReadItem(auditCtx, "TENANT#77", "ord-9001")

	var fs *firestore.Client = container.NativeFirestore()
	_ = fs
	return err
}
```

---

## 7. Deployment Topologies & Composable Terraform Contract

### 7.1 Stage 1 Go Bridge Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `BRIDGE_LISTEN_ADDR` | `127.0.0.1:8082` | Unified Cosmos DB NoSQL Gateway & Azure Table OData HTTP/HTTPS listener (`GET /_explorer/emulator.pem` served when `BRIDGE_TLS_SELF_SIGNED_LOOPBACK=true`). |
| `AUTH_MODE` | `FEDERATED_PRINCIPAL` | `FEDERATED_PRINCIPAL` (Entra ID JWT JWKS + GCP Workforce/Workload Federation), `VERIFIED_HMAC_MAPPING` (Secret Manager MasterKey/SharedKey HMAC -> SA impersonation), or `WORKLOAD_PASSTHROUGH` (`127.0.0.1` headless only). |
| `WORKFORCE_IDENTITY_POOL_ID` / `OIDC_JWKS_URI` | `""` | GCP Workforce/Workload Identity Pool & Entra ID JWKS URI (`https://login.microsoftonline.com/<tid>/discovery/v2.0/keys`). |
| `AUDIT_PROFILE` / `AUDIT_LOG_RAW_KEYS` | `mutations_and_denials` / `false` | `compliance_strict`, `mutations_and_denials`, or `minimal`; hashes `PartitionKey`/`id` in `bridge.audit.v1` unless `AUDIT_LOG_RAW_KEYS=true`. |
| `GCP_PROJECT_ID` | Auto-detected | Target GCP Project ID. |
| `BACKEND_PROFILE` | `FIRESTORE_ENTERPRISE` | `FIRESTORE_ENTERPRISE`, `SPANNER`, or `BIGTABLE`. |
| `LARGE_ITEM_OVERFLOW_MODE` | `AUTO_CHUNK` | How `FIRESTORE_ENTERPRISE` Native mode handles `(1 MiB, 2 MiB]` Cosmos items: `AUTO_CHUNK` (splits overflow payload into `_cosmos_overflow` subcollection transparently inside ACID txn) or `REJECT_413`. (`SPANNER` handles up to `10 MiB` natively without chunking.) |
| `DATA_MODE` | `BILINGUAL_NATIVE` | `BILINGUAL_NATIVE` or `STRICT_ENVELOPE`. |
| `AUTO_PROVISION_DEV` | `false` | Controls `POST /dbs`, `POST /colls`, and `POST /Tables` DDL permissions. |
| `CHANGE_FEED_VIRTUAL_RANGES` | `4` | Number of `PartitionKeyRanges` advertised for parallel `ChangeFeedProcessor` workers. |

### 7.2 Terraform Module Contract (`//terraform/modules/azure-cosmos-nosql`)

#### Input Variables

| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(Required)* | GCP Project ID. |
| `region` | `string` | *(Required)* | GCP region or multi-region (`nam5`, `eur3`, `us-central1`). |
| `backend_profile` | `string` | `"FIRESTORE_ENTERPRISE"` | `"FIRESTORE_ENTERPRISE"`, `"SPANNER"`, or `"BIGTABLE"`. |
| `deployment_topology` | `string` | `"SIDECAR"` | `"SIDECAR"` or `"CLOUD_RUN_INTERNAL"`. |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"`, `"VERIFIED_HMAC_MAPPING"`, or `"WORKLOAD_PASSTHROUGH"`. |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID exchanging Entra ID RBAC JWTs for per-user GCP audit tokens. |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | Entra ID / OIDC JWKS URI & issuer URL for `type=aad` and `X-Bridge-Actor-Token` verification. |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"`, `"mutations_and_denials"`, or `"minimal"`. |
| `immutable_audit_retention_days` | `number` | `365` | Locked retention days (e.g. `2555` for 7-year HIPAA/FinServ) on `_ImmutableBridgeAudit` log bucket. |
| `databases` | `list(object)` | *(Required)* | Logical Cosmos databases & containers (`name`, `partition_key_paths`, `unique_keys`, `composite_indexes`, `default_ttl_seconds`, `change_feed_enabled`). |
| `tables` | `list(string)` | `[]` | Azure Table API table names to provision. |
| `workload_service_account_email` | `string` | `null` | Existing GKE/Cloud Run SA for Workload Identity IAM binding. |

#### Output Values

| Output | Description |
| :--- | :--- |
| `cosmos_endpoint_url` | `https://127.0.0.1:8082/` (sidecar loopback HTTPS) or internal Cloud Run HTTPS URL for `CosmosClient(endpoint, tokenCredential)` (`FEDERATED_PRINCIPAL`). |
| `cosmos_connection_string` | Connection string (`AccountEndpoint=...;AccountKey=...`) populated for `VERIFIED_HMAC_MAPPING` or `127.0.0.1` `WORKLOAD_PASSTHROUGH`. |
| `table_connection_string` | Table endpoint / connection string (`TableEndpoint=https://127.0.0.1:8082/bridge;`). |
| `client_env_vars` | Includes `COSMOS_ENDPOINT`, `AZURE_COSMOS_CONNECTION_MODE="Gateway"`, and auth/endpoint variables matching `auth_mode`. |
| `audit_log_bucket_id` | Provisioned locked Cloud Logging / BigQuery-linked audit bucket URI. |
| `sidecar_container_spec` | Cloud Run / Kubernetes sidecar container definition (`< 26 MB` distroless image). |

---

## 8. Quantitative Scaling, Throughput & Limit Analysis

### 8.1 Document Size Gap Analysis (`2 MB` Cosmos vs. `1 MiB` / `10 MiB` / `16 MiB` GCP)

| Limit Axis | Cosmos DB for NoSQL | Firestore Enterprise (Native Mode) | Cloud Spanner (`SPANNER`) | Bridge Mitigation & Guidance |
| :--- | :--- | :--- | :--- | :--- |
| **Max Document Size** | `2 MB` (2,097,152 B) | `1 MiB` (1,048,576 B) *(Note: Enterprise MongoDB mode is `16 MiB`, Native mode is `1 MiB`)* | `10 MiB` per row (`JSON` column) | **99%+ of Cosmos docs are `< 64 KB`.** If a container stores `(1 MiB, 2 MB]` documents, either select `BACKEND_PROFILE=SPANNER` (native `10 MiB` row) OR leave `LARGE_ITEM_OVERFLOW_MODE=AUTO_CHUNK` (transparently shards excess bytes across 2 docs in an ACID Firestore transaction). |
| **Logical Partition Size** | `20 GB` hard ceiling per PartitionKey! | **Unlimited** (splits dynamically across SSD tablets) | **Unlimited** (`4 GiB` automatic range splits) | **Major Upgrade:** Cosmos DB's notorious `20 GB` logical partition wall (`403 PartitionKeyReachedMaximumSize`) disappears completely on GCP! |
| **`TransactionalBatch`** | `100` ops / `2 MB` payload | `500` writes / `10 MiB` payload | `80,000` mutations / `100 MB` | Exceeds Cosmos DB batch limits natively. |
| **Table API Entity** | `1 MiB` (`64 KiB` per string/binary prop) | `1 MiB` | `10 MiB` (`100 MiB` on `BIGTABLE`) | `BIGTABLE` profile handles 100% of Table API entities with **100x** size headroom and `< 4 ms` p99 latency. |

### 8.2 RU/s Removal, Cross-Partition Fanout & Session Consistency Scaling

1. **Eliminating Provisioned RU/s Partition Dilution:**
   - In Cosmos DB, provisioning `10,000 RU/s` across `20` physical partitions caps each physical partition at **only `500 RU/s`**, causing `429 RequestRateTooLarge` throttling on mildly skewed B2B tenants even when total cluster utilization is `< 10%`.
   - Firestore Enterprise and Bigtable allocate throughput dynamically to active key splits without static `RU / num_partitions` division, while the bridge still returns accurate `x-ms-request-charge` telemetry headers so existing FinOps/observability dashboards continue functioning.
2. **Cross-Partition Query Fanout Guardrails:**
   - In Cosmos DB, omitting `PartitionKey` with `x-ms-documentdb-query-enablecrosspartition: True` fans a query across every physical partition.
   - On Firestore Enterprise, if a composite index covers the non-partition `WHERE` predicate (e.g., `WHERE c.email = @email`), Firestore executes a **single O(log N) global index seek** rather than scanning N partitions—making cross-partition lookups dramatically faster and cheaper than Cosmos DB! Unindexed cross-partition queries execute via Enterprise Pipeline collection scans and emit an OpenTelemetry metric (`cosmos_bridge_unindexed_cross_partition_query_total`) so platform teams can promote hot queries to Terraform-managed Enterprise indexes.
3. **Stateless Session Token Scalability (`x-ms-session-token`):**
   - Because `x-ms-session-token` encodes the monotonic backend commit timestamp (`0:0#<commitUnixMicros>`) rather than sticky in-memory sidecar state, any horizontal Cloud Run revision or GKE Pod can validate and honor `Session` consistency tokens generated by any other pod with zero cross-pod coordination.

# Specification 09: Azure Blob Storage REST API Bridge (Block, Append & Page Blobs)

| Metadata | Value |
| :--- | :--- |
| **Specification ID** | `SPEC-T1-09` |
| **Bridge Slug** | `azure-blob-storage` |
| **Tier** | Tier 1 (Core Data & Storage) |
| **Source Service** | Azure Blob Storage REST API (`Microsoft.Storage/storageAccounts/blobServices` — Block, Append, and Page Blobs) |
| **Target GCP Service** | **Google Cloud Storage (GCS)** (Standard Regional/Multi-Regional Buckets + Optional GCS Zonal Rapid Storage for high-QPS Append Blobs + Optional Firestore Lease/Extent Coordinator) |
| **Stage 1 Runtime** | Go 1.24 (`CGO_ENABLED=0`), `gcr.io/distroless/static-debian12:nonroot` (`< 24 MB` image) |
| **Stage 2 SDK Languages** | Python, TypeScript/Node.js, C#/.NET, Java, Go |
| **Terraform Module** | `//terraform/modules/azure-blob-storage` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (opt-in `STRICT_ENVELOPE`) |

---

## 1. Executive Summary & Why This Bridge Is Critical

While Google Cloud Storage (GCS) provides built-in XML API interoperability for **Amazon S3**, **GCS has zero native protocol compatibility with the Azure Blob Storage REST API**. Enterprise Azure estates rely pervasively on `Azure.Storage.Blobs` (`BlobServiceClient`), Azure Functions host coordination (`AzureWebJobsStorage` leases and checkpoints), Event Hubs `BlobCheckpointStore`, Apache Spark/Databricks (`wasbs://`), and Azure's three distinct blob primitives (`BlockBlob`, `AppendBlob`, and `PageBlob`). Without a wire-compatible bridge, migrating any Azure service touching object storage forces immediate invasive code rewrites before compute can move to GKE or Cloud Run.

The `azure-blob-storage` bridge eliminates this blocker across three progressive stages:

1. **Stage 1 (Zero-Code Go Wire-Protocol Bridge):** Applications point `BlobServiceClient` at `http://127.0.0.1:8089/gcpbridge` (with `DefaultAzureCredential` / `OnBehalfOfCredential` Entra ID Bearer tokens, User-Delegation SAS, or connection strings) or an internal Cloud Run URL. Per [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), caller identity is governed by `AUTH_MODE`: **`FEDERATED_PRINCIPAL`** (default—cryptographically verifies Entra ID `Bearer` JWTs via JWKS and **User-Delegation SAS `skoid`/`sig`** tokens, exchanges via GCP Workforce/Workload Identity Federation so GCS Data Access Audit Logs record `principalSubject` + `x-goog-custom-audit-*`), **`VERIFIED_HMAC_MAPPING`** (Secret Manager-backed `SharedKey`/Account SAS HMAC verification -> per-caller SA impersonation), or **`WORKLOAD_PASSTHROUGH`** (explicit opt-in strictly restricted to `127.0.0.1` headless workers using pod ADC).
2. **Stage 2 (Source-Compatible Multi-Language Wrappers):** Libraries across Python (`cloud-migration-bridges-azure-blob-storage`: `BlobServiceClient`), TypeScript (`@cloud-migration-bridges/azure-blob-storage`: `BlobServiceClient` + `signUserDelegationSasQuery`), C#/.NET (`CloudMigrationBridges.Azure.BlobStorage`: `BlobServiceBridgeClient`), Java (`io.github.mdhedley:azure-blob-storage`: `BlobServiceBridgeClient`), and Go (`sdks/go/azblob`: `azblob.Client`) execute directly against GCS in-process, support `with_audit_actor(...)` / `WithAuditActor(...)` custom audit stamping, and expose `.native` / `.nativeClient()` / `.NativeClient` / `.Native()` escape hatches so applications can issue **IAM-signed GCS V4 Signed URLs** directly via the underlying GCS client (zero static service-account keys). See [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for pre-registry `v0.5.0` local/Git install instructions.
3. **Stage 3 (Pure Native GCS SDKs):** Because `BILINGUAL_NATIVE` mode writes clean, unmangled GCS objects (`gs://{bucket}/{key}`), Stage 1, Stage 2, and Stage 3 workloads (plus BigQuery BigLake external tables, Dataflow, and Vertex AI) read and write the exact same live GCS objects concurrently with zero ETL.

### 1.1 Architecture & Data-Path Overview

```mermaid
flowchart LR
    subgraph WorkloadPod["GKE Pod / Cloud Run Multi-Container"]
        App["Stage 1 App (Azure.Storage.Blobs)"]
        Bridge["Go Azure Blob Bridge (127.0.0.1:8089, <24MB)"]
        App -->|"HTTP/1.1 & H2 Streaming + Entra JWT / Verified User-SAS / 127.0.0.1"| Bridge
    end

    S2["Stage 2 App (BlobServiceClient / BlobServiceBridgeClient + WithAuditActor + .Native)"]
    Browser["External Client (Presigned Upload/Download)"]

    subgraph GCP["Google Cloud Platform"]
        GCS["Google Cloud Storage Bucket (BILINGUAL_NATIVE + customAudit Logs)"]
        Staging["GCS _bridge_staging/ Prefix (7-Day Lifecycle GC)"]
        IAM["GCP Workforce STS & IAM signBlob API"]
    end

    Bridge -->|"Zero-Copy Stream + Federated Token + x-goog-custom-audit-*"| GCS
    Bridge -->|"Uncommitted Blocks & 32-Ary Tree Compose"| Staging
    Staging -->|"Server-Side Objects.Compose (0 Bridge Bytes)"| GCS
    S2 -->|"Direct GCS SDK + x-goog-custom-audit-*"| GCS
    S2 -.->|"Native V4 Signed URL -> signBlob"| IAM
    Bridge -.->|"RFC 8693 Entra JWT Exchange"| IAM
    Browser -->|"Direct HTTPS V4 Signed URL"| GCS
```

---

## 2. Wire Protocol & Transport Specification (Stage 1)

### 2.1 URI Addressing & Container-to-Bucket Mapping

Azure Blob SDKs address resources using either **Path-Style** (`http://127.0.0.1:8089/{account}/{container}/{blob}`)—which is automatically selected by all official Azure SDKs when `BlobEndpoint` includes an account path segment—or **Host-Style** (`https://{account}.blob.<domain>/{container}/{blob}`). Both styles are parsed by the Stage 1 router.

Because Azure Storage Accounts nest dynamic **Containers** inside an **Account** (and container names have looser uniqueness scope than globally unique GCS bucket names), the bridge supports two configurable mapping strategies (`BUCKET_MAPPING_MODE`):

| Mapping Mode | Azure URI | Target GCS Location | When to Use |
| :--- | :--- | :--- | :--- |
| **`CONTAINER_TO_BUCKET` (Default)** | `/{account}/{container}/{blob...}` | `gs://{BUCKET_PREFIX}{container}/{blob...}` | Clean 1:1 mapping between Terraform-provisioned Azure containers and dedicated GCS buckets (`roles/storage.objectUser` per bucket). |
| **`CONTAINER_TO_PREFIX`** | `/{account}/{container}/{blob...}` | `gs://{SINGLE_TARGET_BUCKET}/{container}/{blob...}` | Workloads creating hundreds of tenant containers dynamically or migrating an entire Azure Storage Account into one consolidated GCS bucket. |

### 2.2 Core Azure REST Headers, 3-Mode Identity (`AUTH_MODE`), Checksums & GCS `customAudit`

Following [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md), Stage 1 enforces caller authentication and **4-Layer Cloud Audit Attribution** on every GCS request:
- **`FEDERATED_PRINCIPAL` *(Recommended Default)*:**
  - **Entra ID `Bearer` JWTs:** Cryptographically validates `Authorization: Bearer <JWT>` (`iss`, `aud`, `exp`, signature) against cached Entra ID JWKS, exchanges via **GCP Workforce/Workload Identity Federation (`sts.googleapis.com`)** (sharded singleflight token cache), and executes the upstream GCS call as the verified user (`principalSubject`).
  - **User-Delegation SAS (`sv=...&skoid=<entra-oid>&sig=...`):** When an app calls `POST /?restype=service&comp=userdelegationkey` with a verified Entra `Bearer` token, the bridge mints a Cloud KMS AEAD-bound `<UserDelegationKey>` embedding the caller's verified `oid`/`upn`. When a client subsequently presents a User-Delegation SAS URL, the bridge **cryptographically verifies `sig`**, extracts the verified `skoid`/`upn`, and records that user in Cloud Audit Logs!
  - **3-Tier Shared Pool (`X-Bridge-Actor-Token`):** Verifies user OIDC JWTs locally (`< 0.05 ms`) when a shared `BlobServiceClient` acts on behalf of web users.
- **`VERIFIED_HMAC_MAPPING`:** Verifies `Authorization: SharedKey` / `SharedKeyLite` / Account SAS HMAC-SHA256 against verifier keys in **GCP Secret Manager** and impersonates the mapped per-caller GCP Service Account.
- **`WORKLOAD_PASSTHROUGH` *(Loopback `127.0.0.1` Headless Opt-In Only)*:** Skips per-request `SharedKey`/SAS crypto checks on `127.0.0.1` (dummy `AccountKey` must still be valid Base64, e.g., `Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==`) and authenticates via pod **Workload Identity (ADC)**.
- **GCS Native `x-goog-custom-audit-*` Attribution (All Modes with Verified Actor):** Every outbound GCS HTTP/gRPC call attaches:
  1. `X-Goog-Request-Reason: actor=<upn>;src=azure-blob.<Op>;trace=<traceId>`
  2. **`x-goog-custom-audit-actor: <upn-or-spn>`**, **`x-goog-custom-audit-oid: <entra-oid-or-skoid>`**, **`x-goog-custom-audit-tenant: <tid>`**, and **`x-goog-custom-audit-src-op: AzureBlob.<Op>`** — natively persisted by Google Cloud Storage inside `protoPayload.metadata.customAudit` in `cloudaudit.googleapis.com/data_access`!
  3. Layer 4 `bridge.audit.v1` structured JSON record (including auth failures) routed to the locked audit sink.

| Azure Header / Param | Direction | Bridge Translation & Engineering Nuance |
| :--- | :---: | :--- |
| `x-ms-version` | Req / Resp | Accepts `2019-02-02` through `2024-11-04+`; echoes negotiated version on every response. |
| `Authorization` / `?sig=...` / `X-Bridge-Actor-Token` | Req | Enforced per `AUTH_MODE` (JWKS + GCP STS exchange for `Bearer` & KMS-bound `skoid` User-Delegation SAS in `FEDERATED_PRINCIPAL`; Secret Manager HMAC in `VERIFIED_HMAC_MAPPING`; `127.0.0.1`-only skip in `WORKLOAD_PASSTHROUGH`). |
| `x-ms-client-request-id` | Req / Resp | Propagated to `x-ms-client-request-id` response header + OpenTelemetry span attribute; bridge generates `x-ms-request-id` UUID. |
| `x-ms-blob-type` | Req / Resp | `BlockBlob`, `AppendBlob`, or `PageBlob`. Persisted in GCS `metadata.azure-blob-type` (defaulting to `BlockBlob` if absent on native Stage 3 objects!). |
| `Content-MD5` / `x-ms-blob-content-md5` | Req / Resp | Transactional MD5 verified during stream read; stored/returned via GCS `md5Hash` (`metadata.azure-content-md5` preserved for composite objects since GCS clears top-level `md5Hash` on `Compose`!). |
| **`x-ms-content-crc64`** | Req / Resp | **Critical Checksum Difference:** Azure uses **64-bit CRC-64-ECMA-182** (little-endian Base64, 8 bytes), whereas GCS natively uses **32-bit CRC32C** (Castagnoli). Official `.NET`/`Python`/`Java` Azure SDKs validate `x-ms-content-crc64` on chunked downloads and `Put Block`! The Go bridge computes `hash/crc64` (`crc64.MakeTable(crc64.ECMA)`) inline in a zero-alloc `io.Reader` wrapper during streaming uploads and range reads (`x-ms-range-get-content-crc64: true`). |
| `ETag` | Resp | Deterministic `"0x" + strconv.FormatInt(obj.Generation, 16)` (uppercase hex in quotes, matching Azure's exact `"0x8DCF1A2B3C4D5E6"` format!). Losslessly maps back to GCS integer `generation` on `If-Match`! |
| `x-ms-meta-<name>` | Req / Resp | Mapped 1:1 to GCS custom object metadata `metadata.<name>` (Azure metadata keys are ASCII case-insensitive C# identifiers; preserved lowercased in GCS). |

### 2.3 Concrete Wire Sequence: Multi-Block Upload (`Put Block` + `Put Block List` > 32 Blocks)

```mermaid
sequenceDiagram
    participant SDK as "Stage 1 App (BlobClient.UploadAsync)"
    participant Bridge as "Go Azure Blob Bridge"
    participant Stage as "GCS (_bridge_staging/ Prefix)"
    participant Final as "GCS Target Object (gs://bucket/report.parquet)"

    par Concurrent Block Uploads (100 x 4 MiB Blocks)
        SDK->>Bridge: PUT /acct/data/report.parquet?comp=block&blockid=YmxvY2stMDAwMQ==
        Bridge->>Stage: Stream Write _bridge_staging/hash/u/YmxvY2stMDAwMQ== (Compute CRC64-ECMA)
        Stage-->>Bridge: 200 OK (generation, crc32c)
        Bridge-->>SDK: 201 Created (x-ms-content-crc64, x-ms-request-server-encrypted: true)
    end

    SDK->>Bridge: PUT /acct/data/report.parquet?comp=blocklist (BlockList XML with 100 Latest IDs)
    Bridge->>Stage: Level-1 Server-Side Compose (4 parallel 32-way Compose calls -> L1_0..L1_3)
    Stage-->>Bridge: 4 Intermediate Composites Ready (Zero bytes through Bridge)
    Bridge->>Final: Level-2 Final Compose (L1_0..L1_3 -> gs://bucket/report.parquet, ifGenerationMatch)
    Final-->>Bridge: 200 OK (generation=1764266044999111)
    Bridge-->>SDK: 201 Created (ETag 0x6449F28E4C787, Content-Length 0)
    Bridge--)Stage: Async Batch Delete _bridge_staging/hash/* (7-day Lifecycle Rule safety net)
```

---

## 3. Complete API Operation Matrix & Blob-Type Translation

### 3.1 Control Plane vs. Data Plane Operations

| Scope | Operation (`restype` / `comp`) | Prod (`AUTO_PROVISION_DEV=false`) | Dev (`AUTO_PROVISION_DEV=true`) | GCS Translation Semantics |
| :--- | :--- | :---: | :---: | :--- |
| **Service** | `GET /?restype=service&comp=properties` / `comp=list` | Supported | Supported | Lists mapped buckets/prefixes as XML `<EnumerationResults><Containers>...`; returns static CORS/Retention service properties. |
| **Service** | `POST /?restype=service&comp=userdelegationkey` | Supported | Supported | Verifies caller Entra `Bearer` JWT in `FEDERATED_PRINCIPAL` and mints KMS AEAD-bound `<UserDelegationKey>` (`SignedOid` / `Value`) so User-Delegation SAS `sig` & `skoid` verify cryptographically; synthetic key in `WORKLOAD_PASSTHROUGH`. |
| **Container** | `GET /{c}?restype=container` (`Head`/`GetProperties`/`GetMetadata`/`GetACL`) | Supported | Supported | `Buckets.Get` (or prefix marker check); always reports `x-ms-blob-public-access` disabled unless public IAM exists. |
| **Container** | `PUT /{c}?restype=container`, `DELETE /{c}?restype=container` | Blocked (`403 AuthorizationPermissionMismatch`) | Idempotent | Creates GCS bucket (with `_bridge_staging/` 7-day lifecycle rule) or prefix marker; `201 Created` / `409 ContainerAlreadyExists` if required. |
| **Listing** | `GET /{c}?restype=container&comp=list` (`prefix`, `delimiter`, `marker`, `maxresults`, `include=metadata,tags,uncommittedblobs,versions`) | Supported | Supported | Maps `Objects.List` (`Prefix`, `Delimiter`, `PageToken` <- `NextMarker`) into Azure `<EnumerationResults>` XML, automatically filtering out internal `_bridge_staging/` objects! |
| **Block Blob** | `PUT /{c}/{b}` (`Put Blob` <= 5,000 MiB) | Supported | Supported | Single-stream `storage.Writer` upload + inline MD5 & CRC64-ECMA computation. |
| **Block Blob** | `PUT ?comp=block`, `PUT ?comp=blocklist`, `GET ?comp=blocklist` | Supported | Supported | Uncommitted staging + 32-ary DAG `Objects.Compose` (up to `50,000` blocks / `5 TiB` GCS max object size!). |
| **Blob Read** | `GET /{c}/{b}`, `HEAD /{c}/{b}` (`Range` / `x-ms-range`) | Supported | Supported | Zero-copy streaming `NewRangeReader(offset, length)` (`200 OK` or `206 Partial Content`), plus on-the-fly range MD5/CRC64 when `<= 4 MiB` and requested. |
| **Blob Copy & Delete** | `PUT /{c}/{b}` (`x-ms-copy-source`), `DELETE /{c}/{b}` (`x-ms-delete-snapshots`) | Supported | Supported | Server-side `Objects.Rewrite` loop (`x-ms-copy-status: success`) for intra-GCS copies; external URL copy disabled unless `ALLOW_EXTERNAL_COPY_URL=true` (SSRF protection!). |
| **Append Blob** | `PUT /{c}/{b}` (`AppendBlob`), `PUT ?comp=appendblock` | Supported | Supported | Zonal Appendable Object (`ZONAL_APPENDABLE`) OR Group-Commit Segment Compose (`COALESCED_COMPOSE`). |
| **Page Blob** | `PUT /{c}/{b}` (`PageBlob`), `PUT ?comp=page`, `GET ?comp=pagelist`, `PUT ?comp=properties` (`x-ms-blob-content-length` resize) | Supported (App-level) | Supported | Sparse 512-byte extent log + background compaction (`SPARSE_EXTENTS`). |
| **Leases** | `PUT ?comp=lease` (`acquire`, `renew`, `change`, `release`, `break`) | Supported | Supported | Atomic CAS via GCS `ifMetagenerationMatch` (`GCS_METADATA`) or Firestore lock doc (`FIRESTORE_LOCK`). |
| **Metadata & Tags** | `PUT/GET ?comp=metadata`, `PUT/GET ?comp=tags` (`x-ms-tags`) | Supported | Supported | `metadata.*` (`comp=metadata`) and `metadata.azure-tag-<k>` (`comp=tags`, up to 10 tags). |
| **Access Tiers** | `PUT ?comp=tier` (`Hot`, `Cool`, `Cold`, `Archive`) | Supported | Supported | Maps `Hot -> STANDARD`, `Cool -> NEARLINE`, `Cold -> COLDLINE`, `Archive -> ARCHIVE` via GCS `Rewrite` storage-class change! |

### 3.2 Deep Dive: Block Blob Staging & Splicing (`<Committed>` + `<Uncommitted>`)

In Azure Blob Storage, `Put Block List` accepts an ordered XML list of up to `50,000` block IDs, each tagged `<Latest>`, `<Uncommitted>`, or `<Committed>`:
```xml
<?xml version="1.0" encoding="utf-8"?>
<BlockList>
  <Committed>YmxvY2stMDAwMQ==</Committed>
  <Uncommitted>YmxvY2stMDAwMg==</Uncommitted>
  <Latest>YmxvY2stMDAwMw==</Latest>
</BlockList>
```
1. **Pure New Upload (99.9% of SDK `UploadAsync` calls):** Every entry is `<Latest>` or `<Uncommitted>`. The bridge verifies all staged objects exist under `_bridge_staging/{blob_hash}/u/{b64_id}` (returning `400 InvalidBlockList` if any block is missing or block ID decoded lengths vary), executes the **32-ary Tree-Compose DAG** (Section 2.3), writes compact block-index metadata (`metadata.azure-blocklist-ref` if `Get Block List` inspection is needed), and deletes staging objects asynchronously.
2. **Block Splicing (Mixing `<Committed>` with `<Uncommitted>`):** When an application updates the middle of an existing Block Blob by referencing prior `<Committed>` block IDs alongside new `<Uncommitted>` blocks, the bridge looks up the byte ranges `(offset, length)` of the referenced `<Committed>` blocks from the committed manifest, extracts non-staging ranges into temporary slice objects via server-side byte-range copy (or streaming reader -> staging), and runs the exact same 32-ary Tree-Compose into a new atomic GCS `generation`!

### 3.3 Deep Dive: `AppendBlob` & Mitigating GCS's 1 Write/Sec/Object Limit

Azure `AppendBlock` appends up to `4 MiB` per call (up to `50,000` blocks) and supports two atomic preconditions:
- `x-ms-blob-condition-maxsize`: Fails with `412 MaxBlobSizeConditionNotMet` if `current_size + block_size > maxsize`.
- `x-ms-blob-condition-appendpos`: Fails with `412 AppendPositionConditionNotMet` if `current_size != appendpos`.

**The GCS Physics Challenge:** Standard regional/multi-regional GCS buckets enforce a soft/hard mutation limit of **~1 object overwrite or `Compose` per second per object name**. Naive 1:1 `Compose` per `AppendBlock` call will trigger GCS `429` throttling as soon as an application logs more than 1 message/sec to the same `AppendBlob`!

**Dual-Mode Engineering Solution:**
1. **Mode A — `COALESCED_COMPOSE` (Default for Standard/Regional/Multi-Regional Buckets):**
   - Each incoming `AppendBlock` immediately writes its payload (`<= 4 MiB`) to a **unique immutable segment object** `_bridge_staging/append/{blob_hash}/{uuid}` (GCS buckets scale to **thousands of writes/sec** across distinct object names!).
   - A per-blob-key **Group-Commit Coordinator** (`internal/appendcoord`) batches up to `31` concurrent/sequential pending segments within an adaptive window (`0 ms` immediate commit if >`1,000 ms` since last mutation on this key; otherwise waits up to `1,000 ms - elapsed` to respect GCS's 1 Hz object mutation rate!).
   - A single GCS `Objects.Compose([target_obj, seg_1, ..., seg_k])` with `ifGenerationMatch: current_gen` commits the entire batch atomically in one GCS mutation! Each waiting HTTP caller receives its exact individual `x-ms-blob-append-offset` (`base_size + sum(prior_seg_sizes)`) and `x-ms-blob-committed-block-count`!
   - If multiple stateless bridge replicas contend on the same `AppendBlob`, `ifGenerationMatch` guarantees zero lost appends; the losing replica re-reads `generation` & `size`, re-validates `maxsize`/`appendpos`, and re-composes after jittered backoff.
2. **Mode B — `ZONAL_APPENDABLE` (For GCS Rapid Storage Zonal Buckets):**
   - When backed by a GCS Zonal bucket (`storageClass: RAPID`), the bridge uses GCS's native gRPC `BidiWriteObject` **Appendable Objects** protocol (`AppendObjectSpec` with `generation` and `write_offset` preconditions), delivering `< 5 ms` high-frequency appends with zero staging objects and zero `1 Hz` compose throttling!

### 3.4 Deep Dive: `PageBlob` (512-Byte Sparse Extents & Explicit Trade-Offs)

> [!WARNING]
> **Explicit Architectural Guidance on Page Blobs:**
> - **Do NOT** run VM OS/Data disks (`*.vhd`) or database data files (SQL Server on Azure Blob) through an object-storage bridge. Migrate Azure VM disks to **Compute Engine Persistent Disk / Hyperdisk** and SQL Server to **Cloud SQL for SQL Server**.
> - `PageBlob` support in `azure-blob-storage` is engineered specifically for **application-level sparse files** (distributed state checkpoints, legacy binary journals, custom header-indexed archives) accessed via `PageBlobClient` (`UploadPages`, `ClearPages`, `GetPageRanges`).

- **Alignment Enforcement:** `x-ms-blob-content-length` and every `Range` (`bytes=start-end`) on `Put Page` MUST be an exact multiple of `512` bytes (`start % 512 == 0` and `(end - start + 1) % 512 == 0`), or the bridge immediately returns `400 InvalidPageRange` (`Max Put Page = 4 MiB`).
- **Sparse Extent Representation (`SPARSE_EXTENTS`):**
  - `Create Page Blob` (`x-ms-blob-content-length: N`) does **not** write `N` zero bytes (which could be `8 TiB`!). It creates a metadata manifest (`azure-blob-type: PageBlob`, `azure-logical-length: N`, `x-ms-blob-sequence-number: 0`).
  - `Put Page` (`x-ms-page-write: update`) writes `_bridge_staging/pages/{blob_hash}/{seq}_{start}_{end}` and atomically appends the extent descriptor `(start, end, gen_seq, op=UPDATE|CLEAR)` to the manifest (stored in Firestore when `EXTENT_INDEX=FIRESTORE` or GCS manifest with `ifMetagenerationMatch`).
  - `Get Page Ranges` (`comp=pagelist`) merges overlapping intervals in memory and returns `<PageList><PageRange><Start>...</Start><End>...</End></PageRange></PageList>`.
  - `Get Blob` (`Range: bytes=A-B`) streams merged extent slices interleaved with `io.Reader` zero-fill buffers for unallocated regions—maintaining `BILINGUAL_NATIVE` materialized snapshots via background compaction when idle!

### 3.5 Blob Leases (`comp=lease`) & Conditional Preconditions

| Conditional / Lease Header | GCS Precondition / Coordinator Mapping | Failure Response |
| :--- | :--- | :--- |
| `If-Match: "0x6449F28E4C787"` | `ifGenerationMatch: 1764266044999111` | `412 ConditionNotMet` |
| `If-None-Match: *` (Create-only) | `ifGenerationMatch: 0` | `409 BlobAlreadyExists` (on Put) / `412 ConditionNotMet` |
| `If-None-Match: "0x6449F28E4C787"` | `ifGenerationNotMatch: 1764266044999111` | `304 Not Modified` (on GET/HEAD) or `412 ConditionNotMet` (on Write) |
| `If-Modified-Since` / `If-Unmodified-Since` | Checked against `obj.Updated` inside `ifMetagenerationMatch` CAS | `304 Not Modified` / `412 ConditionNotMet` |
| `x-ms-lease-action: acquire` (`15..60`s or `-1`) | `Objects.Patch` with `ifMetagenerationMatch` writing `metadata.azure-lease-id`, `azure-lease-until` (or Firestore lock doc if `LEASE_BACKEND=FIRESTORE`) | `409 LeaseAlreadyPresent` |
| Mutate/Delete leased blob without matching `x-ms-lease-id` | Checked atomically prior to mutation with `ifMetagenerationMatch` guard | `412 LeaseIdMissing` or `412 LeaseIdMismatchWithBlobOperation` |

---

## 4. Data Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 4.1 `BILINGUAL_NATIVE` (Default)

Committed `BlockBlob` and `AppendBlob` payloads are stored **byte-for-byte identically** as standard GCS objects at `gs://{bucket}/{blob}` with native `Content-Type`, `Content-Encoding`, `Content-Language`, `Cache-Control`, and `Content-Disposition`:

| Azure Property / Metadata | Native GCS Object Representation | Stage 3 Native Readability |
| :--- | :--- | :--- |
| Blob Payload Bytes | Raw GCS Object Bytes (`gs://bucket/path/file.parquet`) | **100% Native** — readable directly by `gcloud storage`, BigQuery, Spark `gs://`, and GCS SDKs! |
| `Content-Type`, `Cache-Control`, `Content-Encoding`, `Content-Disposition` | Native top-level `ObjectAttrs` HTTP headers | **100% Native** |
| Custom Metadata `x-ms-meta-author: ada` | `ObjectAttrs.Metadata["author"] = "ada"` | **100% Native** |
| Blob Index Tags `env=prod&pii=false` | `ObjectAttrs.Metadata["azure-tag-env"] = "prod"`, `Metadata["azure-tag-pii"] = "false"` | Cleanly namespaced in custom metadata |
| Blob Type & CRC64 | `Metadata["azure-blob-type"] = "BlockBlob"`, `Metadata["azure-crc64"] = "<b64>"` | Ignored harmlessly by native readers; objects written by Stage 3 without `azure-blob-type` automatically appear to Stage 1 as `BlockBlob`! |

### 4.2 `STRICT_ENVELOPE` (Opt-In `DATA_MODE=STRICT_ENVELOPE`)

Preserves exact mixed-case C# metadata keys (`x-ms-meta-MyCamelKey`), full historical `<Committed>` per-block ID boundaries across arbitrarily large block lists in sidecar `.meta` manifests, and strict uncompacted `PageBlob` sparse layouts when byte-level metadata round-tripping outweighs clean GCS custom metadata keys.

---

## 5. Error Mapping & Retry Semantics Matrix

Azure Blob Storage returns HTTP `4xx`/`5xx` responses with an XML `<Error><Code>...</Code><Message>...</Message></Error>` body AND an **`x-ms-error-code`** HTTP response header (which official Azure SDKs parse directly even on `HEAD` requests where no XML body is allowed!).

| Condition / Upstream GCS Error | HTTP Status | `x-ms-error-code` & XML `<Code>` | Azure SDK Client Behavior |
| :--- | :---: | :--- | :--- |
| Object `NOT_FOUND` (`404`) | `404` | `BlobNotFound` | Non-retryable (`RequestFailedException` with `ErrorCode == "BlobNotFound"`) |
| Bucket `NOT_FOUND` (`404`) | `404` | `ContainerNotFound` | Non-retryable |
| `ifGenerationMatch: 0` failed (`If-None-Match: *`) | `409` | `BlobAlreadyExists` | Non-retryable |
| Lease conflict on `acquire` / `break` | `409` | `LeaseAlreadyPresent` / `LeaseIsBreakingAndCannotBeAcquired` | Handled by distributed lock / `BlobLeaseClient` loops |
| `ifGenerationMatch` / `If-Match` failed | `412` | `ConditionNotMet` | Non-retryable (optimistic concurrency) |
| `AppendBlock` offset / maxsize violation | `412` | `AppendPositionConditionNotMet` / `MaxBlobSizeConditionNotMet` | Application re-reads length or rolls over log blob |
| Missing or wrong `x-ms-lease-id` on leased blob | `412` | `LeaseIdMissing` / `LeaseIdMismatchWithBlobOperation` | Non-retryable |
| Invalid `Range` (`>= blob size`) | `416` | `InvalidRange` (with `Content-Range: bytes */<total>`) | SDK falls back or surfaces range error |
| Bad `Content-MD5` or `x-ms-Transactional-CRC64` | `400` | `Md5Mismatch` / `Crc64Mismatch` | **Auto-retried** by SDK transport pipeline (corrupted frame) |
| Missing staged block in `Put Block List` | `400` | `InvalidBlockList` | Non-retryable |
| Invalid Entra `Bearer` JWT, tampered User-Delegation SAS `sig`/`skoid`, or invalid `SharedKey` HMAC | `403` (or `401` on expired `Bearer`) | `AuthenticationFailed` (`x-ms-authentication-error-detail`) + `bridge.audit.v1` `DENY` record | `TokenCredential` refreshes expired JWT; tampered SAS/HMAC non-retryable |
| Container `PUT`/`DELETE` when `AUTO_PROVISION_DEV=false` or IAM `403` | `403` | `AuthorizationPermissionMismatch` + `bridge.audit.v1` `DENY` record | Non-retryable |
| GCS `429 Too Many Requests` / rate limit | `503` (or `429`) | `ServerBusy` (`Retry-After: 2`) | **Auto-retried** by Azure SDK exponential retry policy |
| GCS `500` / `502` / `503` / `504` | `500` / `503` | `InternalError` / `ServerBusy` | **Auto-retried** by Azure SDK |

---

## 6. 3-Stage Evolution Path & Multi-Language Stage 2 Wrapper SDKs

All 5 Stage 2 libraries wrap the native GCS SDK in-process (Python and TypeScript expose `BlobServiceClient` / `ContainerClient` / `BlobClient`; C#/.NET, Java, and Go expose idiomatic `BridgeClient` wrappers without pulling upstream Azure SDK dependencies), support **verified user audit attribution (`with_audit_actor` / `WithAuditActor`)** stamping GCS `x-goog-custom-audit-actor`/`-oid`/`-tenant`/`-src-op` + `X-Goog-Request-Reason`, and expose `.native` / `.nativeClient()` / `.NativeClient` / `.Native()` escape hatches so callers can generate **IAM-signed GCS V4 Signed URLs** directly on the underlying Google Cloud Storage client (or use `signUserDelegationSasQuery` in TypeScript). (Note: `v0.5.0` is an untagged pre-release; follow [`sdks/README.md`](../../../sdks/README.md#consumer-installation-pre-registry-050) for local/Git installation.)

### 6.1 C# / .NET (`CloudMigrationBridges.Azure.BlobStorage`) — `BlobServiceBridgeClient` (`BridgeClient<StorageClient>`)

```csharp
using CloudMigrationBridges.Azure.BlobStorage;
using CloudMigrationBridges.Core;
using Google.Cloud.Storage.V1;

// Idiomatic BridgeClient<StorageClient> wrapper (no upstream Azure.Storage.Blobs dependency)
using var blobService = new BlobServiceBridgeClient(StorageClient.Create(), SchemaMode.BilingualNative);

// Verified Entra user attribution -> stamps GCS x-goog-custom-audit-actor / -oid / -tenant / -src-op
using var scope = blobService.WithAuditActor(new AuditActor
{
    Actor = "user@example.com",
    Cloud = "azure",
    Reason = "invoice-upload",
});

blobService.UploadBlockBlob("invoices", "2026/11/inv-9001.pdf", pdfBytes, "application/pdf");

// Stage 2 -> 3 Escape Hatch: Access underlying Google.Cloud.Storage.V1.StorageClient
// (Use UrlSigner.FromCredential(...) with NativeClient to issue GCS V4 Signed URLs)
StorageClient nativeGcs = blobService.NativeClient;
```

### 6.2 Python (`cloud-migration-bridges-azure-blob-storage`) — `azure.storage.blob`

```python
from cloud_migration_bridges.azure.blob import BlobServiceClient
from google.cloud import storage

service = BlobServiceClient(storage.Client(project="prod-media-gcp"))
blob_client = service.get_container_client("invoices").get_blob_client("2026/11/inv-9001.pdf")

with blob_client.with_audit_actor("user@example.com", oidc_token=entra_bearer_jwt, reason="invoice-preview") as audited_blob:
    data = audited_blob.download_blob(offset=0, length=4096)

# Escape Hatch (use service.native.bucket(...).blob(...).generate_signed_url(...) for V4 Signed URLs)
gcs_client: storage.Client = service.native
```

### 6.3 TypeScript / Node.js (`@cloud-migration-bridges/azure-blob-storage`) — `@azure/storage-blob`

```typescript
import { BlobServiceClient } from "@cloud-migration-bridges/azure-blob-storage";
import { Storage } from "@google-cloud/storage";

const blobService = new BlobServiceClient(new Storage({ projectId: "prod-media-gcp" }));

await blobService.withAuditActor(
  { actor: "user@example.com", oidcToken: req.headers.authorization, reason: "invoice-write" },
  async () => {
    const blob = blobService.getContainerClient("invoices").getBlobClient("2026/11/inv-9001.pdf");
    await blob.uploadData(Buffer.from("..."), "application/pdf");
  },
);

// Escape Hatch
const gcs: Storage = blobService.native;
```

### 6.4 Java (`io.github.mdhedley:azure-blob-storage`) — `BlobServiceBridgeClient` (`BridgeClient<Storage>`)

```java
import com.google.cloud.storage.Storage;
import io.github.mdhedley.cloudmigrationbridges.azure.blob.BlobServiceBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import java.nio.charset.StandardCharsets;

BlobServiceBridgeClient serviceClient = BlobServiceBridgeClient.builder().build();

BlobServiceBridgeClient scoped = serviceClient.forAuditActor(
    AuditActor.builder().actor("user@example.com").reason("batch-export").build());
scoped.uploadBlockBlob("invoices", "2026/11/inv-9001.pdf", "pdf-bytes".getBytes(StandardCharsets.UTF_8), "application/pdf");

// Escape Hatch
Storage nativeStorage = serviceClient.nativeClient();
```

### 6.5 Go (`github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob`)

```go
package main

import (
	"context"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/azblob"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

func example(ctx context.Context) error {
	gcs, err := storage.NewClient(ctx)
	if err != nil {
		return err
	}
	defer gcs.Close()

	client, err := azblob.NewClient(gcs)
	if err != nil {
		return err
	}

	auditCtx := core.WithAuditActor(ctx, core.AuditActor{
		Actor:  "user@example.com",
		Reason: "invoice-upload",
	})
	_, _, err = client.UploadBlockBlob(auditCtx, "invoices", "2026/11/inv-9001.pdf", []byte("pdf-bytes"), "application/pdf")

	var gcsClient *storage.Client = client.Native()
	_ = gcsClient
	return err
}
```

---

## 7. Deployment Topologies & Composable Terraform Contract

### 7.1 Stage 1 Go Bridge Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `BRIDGE_LISTEN_ADDR` | `127.0.0.1:8089` | Bind address (`8089` is the canonical `azure-blob-storage` bridge port). |
| `AUTH_MODE` | `FEDERATED_PRINCIPAL` | `FEDERATED_PRINCIPAL` (Entra ID `Bearer` JWKS + User-Delegation SAS `skoid` verification -> GCP Workforce/Workload Federation), `VERIFIED_HMAC_MAPPING` (Secret Manager `SharedKey`/SAS HMAC -> SA impersonation), or `WORKLOAD_PASSTHROUGH` (`127.0.0.1` headless only). |
| `WORKFORCE_IDENTITY_POOL_ID` / `OIDC_JWKS_URI` | `""` | GCP Workforce/Workload Pool & Entra ID JWKS URI for RFC 8693 token exchange and `X-Bridge-Actor-Token` verification. |
| `STS_SESSION_KMS_KEY_ID` | `""` | Cloud KMS AES-256-GCM key sealing `<UserDelegationKey>` tokens for stateless User-Delegation SAS `sig`/`skoid` verification. |
| `AUDIT_PROFILE` | `mutations_and_denials` | `compliance_strict` (full `DATA_READ`+`DATA_WRITE` + `x-goog-custom-audit-*` + locked sink), `mutations_and_denials`, or `minimal`. |
| `GCP_PROJECT_ID` | Auto-detected | Target GCP Project ID. |
| `BUCKET_MAPPING_MODE` | `CONTAINER_TO_BUCKET` | `CONTAINER_TO_BUCKET` (`{BUCKET_PREFIX}{container}`) or `CONTAINER_TO_PREFIX` (`{SINGLE_TARGET_BUCKET}/{container}`). |
| `BUCKET_PREFIX` / `SINGLE_TARGET_BUCKET` | `""` | Target bucket prefix or consolidated bucket name. |
| `APPEND_STRATEGY` | `COALESCED_COMPOSE` | `COALESCED_COMPOSE` (1 Hz group-commit for standard buckets) or `ZONAL_APPENDABLE` (Rapid Storage). |
| `LEASE_BACKEND` | `GCS_METADATA` | `GCS_METADATA` (`ifMetagenerationMatch` CAS) or `FIRESTORE` (high-frequency lock offload). |
| `EXTENT_INDEX` | `GCS_MANIFEST` | `GCS_MANIFEST` or `FIRESTORE` (for `PageBlob` extent tracking). |
| `DATA_MODE` | `BILINGUAL_NATIVE` | `BILINGUAL_NATIVE` or `STRICT_ENVELOPE`. |
| `AUTO_PROVISION_DEV` | `false` | Permits `PUT / DELETE ?restype=container` bucket creation/deletion in dev/test. |
| `ALLOW_EXTERNAL_COPY_URL` | `false` | Blocks SSRF via `x-ms-copy-source` pointing outside mapped GCS buckets unless explicitly enabled. |

### 7.2 Terraform Module Contract (`//terraform/modules/azure-blob-storage`)

#### Input Variables

| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(Required)* | GCP Project ID. |
| `location` | `string` | *(Required)* | GCS bucket location (`US`, `EU`, `us-central1`, etc.). |
| `containers` | `list(object)` | *(Required)* | List of containers to provision (`name`, `storage_class`, `versioning_enabled`, `retention_days`, `cors_rules`). |
| `bucket_mapping_mode` | `string` | `"CONTAINER_TO_BUCKET"` | `"CONTAINER_TO_BUCKET"` or `"CONTAINER_TO_PREFIX"`. |
| `bucket_prefix` | `string` | `""` | Globally unique prefix prepended to container names. |
| `deployment_topology` | `string` | `"SIDECAR"` | `"SIDECAR"` or `"CLOUD_RUN_INTERNAL"`. |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"`, `"VERIFIED_HMAC_MAPPING"`, or `"WORKLOAD_PASSTHROUGH"`. |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID for Entra ID user attribution in GCS Cloud Audit Logs. |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | Entra ID JWKS URI & issuer URL for `Bearer` and `X-Bridge-Actor-Token` verification. |
| `sts_session_kms_key_id` | `string` | `null` | Cloud KMS key ID sealing `<UserDelegationKey>` User-Delegation SAS keys across stateless replicas. |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"` (enables GCS `DATA_READ`/`DATA_WRITE` Audit Logs + locked `bridge.audit.v1` sink), `"mutations_and_denials"`, or `"minimal"`. |
| `immutable_audit_retention_days` | `number` | `365` | Retention days (e.g. `2555` for 7-year HIPAA/FinServ) on locked `_ImmutableBridgeAudit` bucket. |
| `staging_ttl_days` | `number` | `7` | GCS Object Lifecycle `Delete` age on `matches_prefix = ["_bridge_staging/"]` (matches Azure's 7-day uncommitted block GC). |
| `enable_signed_url_iam` | `bool` | `true` | Grants `roles/iam.serviceAccountTokenCreator` to the workload SA on itself so Stage 2 native GCS V4 Signed URLs can call `signBlob` keyless! |

#### Output Values

| Output | Description |
| :--- | :--- |
| `blob_service_endpoint` | `http://127.0.0.1:8089/gcpbridge` (sidecar) or internal Cloud Run URL for `BlobServiceClient(uri, tokenCredential)` (`FEDERATED_PRINCIPAL`). |
| `blob_connection_string` | Connection string (`BlobEndpoint=...;AccountKey=...`) populated for `VERIFIED_HMAC_MAPPING` or `127.0.0.1` `WORKLOAD_PASSTHROUGH`. |
| `bucket_names` | Map of Azure container name -> provisioned GCS bucket name. |
| `audit_log_bucket_id` | Provisioned locked Cloud Logging / BigQuery-linked audit bucket URI. |
| `sidecar_container_spec` | Cloud Run / GKE sidecar container definition (`< 24 MB` distroless image). |
| `service_account_email` | Least-privilege SA (`roles/storage.objectUser` on target buckets; **no** `storage.admin` in prod). |

---

## 8. Quantitative Scaling, Throughput & Limit Analysis

### 8.1 Streaming Memory Bounds & Zero-Copy Data Path

A naive HTTP proxy reading entire `Put Block` (`up to 4,000 MiB` in API `2019-12-12+`!) or `Put Blob` (`up to 5,000 MiB`) payloads into Go heap memory will OOM under concurrent transfers.
- **Strict Streaming Invariant:** The Stage 1 Go bridge **never** calls `io.ReadAll` on blob data payloads (`Put Blob`, `Put Block`, `Append Block`, `Get Blob`). Instead, `http.Request.Body` is wrapped in a pooled `64 KiB` `bufio.Reader` + `io.TeeReader` (computing MD5 + CRC64-ECMA registers in 40 bytes of state) piped directly into GCS `storage.Writer` (`ChunkSize: 16 MiB` or streaming gRPC `BidiWriteObject` with `2 MiB` frames).
- **Deterministic Memory Math:**
  $$\text{Bridge RSS} \approx 18\text{ MiB (base)} + C_{\text{active}} \times 2.2\text{ MiB (gRPC stream window)}$$
  At `100` concurrent `10 GiB` blob uploads/downloads, total bridge memory stays below **`~240 MiB` RAM** while saturating `10–25 Gbps` pod network bandwidth!

### 8.2 GCS Mutation Rate Limits & 32-Object `Compose` Fan-In Math

| Bottleneck / Limit | Azure Blob Limit | Native GCS Limit | Bridge Mitigation & Quantitative Envelope |
| :--- | :--- | :--- | :--- |
| **Max Single Object Size** | `~190.7 TiB` (`50,000 x 4,000 MiB`) | `5 TiB` (`5,497,558,138,880 B`) | Covers **99.999%** of enterprise blobs; uploads exceeding `5 TiB` fail early (`413 RequestBodyTooLarge`) if `Content-Length` or `Put Block List` sum exceeds `5 TiB`. |
| **`Compose` Fan-In (`Put Block List`)** | `50,000` blocks per `Put Block List` | `32` source objects per `Compose` RPC (unlimited composite depth) | 32-ary Tree-Compose DAG: `<= 32` blocks = **1 RPC** (`~45 ms`); `1,000` blocks = **33 RPCs across 2 parallel stages** (`~140 ms`); `50,000` blocks = **4 stages** (`~450 ms`), transferring **0 payload bytes** through the bridge! |
| **Same-Object Mutation Rate (`AppendBlock` & Leases)** | Up to ~`60–100` appends/sec on one `AppendBlob` | **`~1 mutation/sec` per object name** (Standard Buckets) | **`COALESCED_COMPOSE`:** Absorbs up to `31` appends/sec per `AppendBlob` (and unlimited across distinct blobs) into 1 Hz group-commits; **`ZONAL_APPENDABLE`** removes the 1 Hz ceiling completely for sub-10ms streaming logs; **Azure Leases** (`>= 15s` min duration) naturally renew at `<= 0.067 Hz`, well below `1 Hz`! |
| **Standalone Cloud Run Request Body Limit** | Up to `4,000 MiB` per `Put Block` | Cloud Run HTTP/1.1 non-streaming buffer cap is **`32 MiB`**! | **Topology Rule:** Localhost Sidecar (`127.0.0.1`) has **no `32 MiB` proxy cap**! If deploying Topology B (Standalone Cloud Run), enable **HTTP/2 end-to-end (`h2c`)** or keep Azure SDK `MaximumTransferSize <= 16 MiB` (note: `.NET`/`Python`/`JS` SDKs default to `4 MiB`–`8 MiB` blocks, which fit under `32 MiB` automatically, or bypass the proxy via Stage 2 V4 Signed URLs). |

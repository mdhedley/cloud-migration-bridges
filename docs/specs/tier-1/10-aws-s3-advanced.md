# Specification 10: AWS S3 Workload-Identity & Advanced API Bridge

| Metadata | Value |
| :--- | :--- |
| **Specification ID** | `SPEC-T1-10` |
| **Bridge Slug** | `aws-s3-advanced` |
| **Tier** | Tier 1 (Core Data & Storage) |
| **Source Service** | Amazon Simple Storage Service (`Amazon S3` REST XML API, `2006-03-01`) |
| **Target GCP Service** | **Google Cloud Storage (GCS)** (leveraging GCS Native gRPC/JSON/XML APIs + Pub/Sub / Eventarc Notifications) |
| **Stage 1 Runtime** | Go 1.23+ (`CGO_ENABLED=0`), `gcr.io/distroless/static-debian12:nonroot` (`< 24 MB` image) |
| **Stage 2 SDK Languages** | Python (`boto3`), TypeScript/Node.js (`@aws-sdk/client-s3`), Java (`S3Client`), C#/.NET (`IAmazonS3`), Go (`s3.Client`) |
| **Terraform Module** | `//terraform/modules/aws-s3-advanced` |
| **Default Data Mode** | `BILINGUAL_NATIVE` (opt-in `STRICT_ENVELOPE`) |

---

## 1. Executive Summary: Native GCS XML Interop vs. Enterprise Migration Blockers

Google Cloud Storage natively exposes an S3-compatible XML API at `https://storage.googleapis.com`. For simple CLI scripts using static HMAC keys, native GCS XML interop works out of the box. **In real-world enterprise AWS-to-GCP migrations, however, pointing production AWS microservices or data platforms directly at `https://storage.googleapis.com` fails immediately across six critical dimensions:**

| Dimension | Native GCS XML API (`storage.googleapis.com`) | `aws-s3-advanced` Bridge Solution |
| :--- | :--- | :--- |
| **1. Zero-Secret Identity & Per-User Audit** | Requires **static GCS HMAC keys** (hard limit of **5 keys per Service Account**, violating zero-static-secret mandates) OR rewriting app code to inject GCP OAuth2 plugins. Rejects AWS STS `ASIA...` SigV4 requests and loses per-user identity. | Implements 3-mode `AUTH_MODE` ([06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md)): **`FEDERATED_PRINCIPAL`** (built-in STS Broker + full streaming SigV4 verification -> GCP Workforce/Workload Federation + GCS `x-goog-custom-audit-*`), **`VERIFIED_HMAC_MAPPING`**, or `127.0.0.1`-only **`WORKLOAD_PASSTHROUGH`**. |
| **2. 2025+ AWS SDK `aws-chunked` Trailing Checksums** | AWS SDKs (`boto3 >= 1.36`, `aws-cli >= 2.23`, Go v2, Java `>= 2.30`, JS `>= 3.729`, .NET `>= 3.7.412`) now default to `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER` (`Content-Encoding: aws-chunked` + `x-amz-trailer: x-amz-checksum-crc64nvme`/`crc32`). Non-AWS endpoints fail with `MissingContentLength` or `InvalidArgument` unless every pod/operator overrides SDK internals. | Full streaming **`aws-chunked` SigV4 Chunk-HMAC & Trailer Decoder** (`CRC32`, `CRC32C`, `CRC64NVME`, `SHA1`, `SHA256`), verifying seed/chunk signatures and trailers in `O(1)` RAM before committing clean bytes + native `CRC32C` to GCS. |
| **3. `DeleteObjects` (`POST /?delete`)** | **Unsupported** on GCS XML API—breaking Apache Spark, Hadoop `S3A`, Iceberg, Grafana Loki, Velero, Terraform state cleanup, and `aws s3 rm --recursive`. | Translates up to `1,000`-key `<Delete>` XML payloads into bounded-concurrency GCS Batch/gRPC deletes with idempotent `404` handling and exact `<DeleteResult>` XML. |
| **4. Object Tagging (`/?tagging` & `x-amz-tagging`)** | **Unsupported** on GCS XML API (GCS buckets have labels, not S3's 10-tag per-object XML subresource). | Maps `PutObjectTagging`, `GetObjectTagging`, `DeleteObjectTagging`, and `x-amz-tagging` headers cleanly to `BILINGUAL_NATIVE` GCS custom metadata (`metadata.s3-tag-<key>`) with `ifMetagenerationMatch` CAS. |
| **5. `UploadPartCopy` (`x-amz-copy-source-range`)** | **Unsupported** on GCS XML API (explicitly documented as a blocker for Hadoop S3A / Spark / Trino server-side file compaction). | Bridges byte-ranged `UploadPartCopy` seamlessly into active GCS XML Multipart Uploads via zero-copy streaming range pipes. |
| **6. Object Lock, Bucket Location & Notifications** | Incompatible XML schemas for `GetBucketNotificationConfiguration`, `GetBucketLocation` region strings, and `x-amz-object-lock-*` (`GOVERNANCE`/`COMPLIANCE`, legal holds). | Translates S3 Object Lock headers/subresources to **GCS Object Retention (`Unlocked`/`Locked`) + `temporaryHold`**, normalizes region discovery, and maps bucket notifications to Pub/Sub / Eventarc. |

### 1.1 Architecture & 3-Stage Evolution Path

```mermaid
flowchart LR
    subgraph Pod["GKE Pod / Cloud Run Revision"]
        S1["Stage 1 App (Unmodified boto3 / S3Client / Loki / Spark)"]
        Bridge["Go S3 + STS Bridge (127.0.0.1:9000, <24MB)"]
        S1 -->|"HTTP S3 REST + SigV4 aws-chunked + STS Session"| Bridge
    end

    S2["Stage 2 App (Wrapper SDK + with_audit_actor + Presigned V4 + .native)"]
    S3["Stage 3 App (Native GCS SDK / BigQuery / Dataflow)"]
    Ext["Browser / Partner Client"]

    subgraph GCP["Google Cloud Platform"]
        GCS["Google Cloud Storage Bucket (BILINGUAL_NATIVE + customAudit Logs)"]
        PubSub["Cloud Pub/Sub / Eventarc (S3 Event + ce-actorsubject)"]
        IAM["GCP Workforce STS & IAM signBlob API"]
    end

    Bridge -->|"Decoded Stream + Federated OAuth2 + x-goog-custom-audit-*"| GCS
    Bridge -.->|"STS WebIdentity Exchange"| IAM
    GCS -->|"OBJECT_FINALIZE / DELETE"| PubSub
    S2 -->|"Direct GCS SDK + x-goog-custom-audit-*"| GCS
    S2 -.->|"generate_presigned_url -> signBlob"| IAM
    Ext -->|"Direct Multi-GB PUT/GET (Bypasses App & Bridge!)"| GCS
    S3 -->|"Direct Native Read/Write"| GCS
```

---

## 2. Wire Protocol & Transport Specification (Stage 1)

### 2.1 Addressing Styles, 3-Mode Identity (`AUTH_MODE`) & GCS `customAudit` Attribution

All caller verification and audit controls implement [06-identity-and-audit-architecture.md](../../architecture/06-identity-and-audit-architecture.md):

- **Endpoint Configuration & Path-Style Routing:**
  - `AWS_ENDPOINT_URL_S3=http://127.0.0.1:9000` and `AWS_ENDPOINT_URL_STS=http://127.0.0.1:9000` (built-in STS Identity Broker).
  - **Automatic Path-Style Behavior on `127.0.0.1`:** All official AWS SDKs (`botocore`, `aws-sdk-go-v2`, `@aws-sdk/client-s3`, AWS SDK for Java v2, `AWSSDK.S3`) automatically select Path-Style (`http://127.0.0.1:9000/{bucket}/{key}`) when the endpoint host is an IP literal (`127.0.0.1` / `[::1]`). For standalone Cloud Run hostnames, set `AWS_S3_FORCE_PATH_STYLE=true` (or wildcard DNS `*.s3.internal`).
- **3-Mode `AUTH_MODE` & Cryptographic SigV4 Verification:**
  1. **`FEDERATED_PRINCIPAL` *(Recommended Default for User-Attributed Workloads & `CLOUD_RUN_INTERNAL`)*:**
     - Built-in STS Broker (`AssumeRoleWithWebIdentity` / `AssumeRole`) validates OIDC JWTs via cached JWKS, exchanges via **GCP Workforce/Workload Identity Federation (`sts.googleapis.com`)**, and mints ephemeral `ASIA...` + Cloud KMS AES-256-GCM AEAD-sealed `X-Amz-Security-Token`.
     - On every S3 request (header `Authorization: AWS4-HMAC-SHA256` or presigned `?X-Amz-Signature=...`), the bridge unseals `X-Amz-Security-Token` and **cryptographically verifies the full SigV4 signature**—including incremental `chunk-signature` HMAC chains on `aws-chunked` uploads!—before committing to GCS as the federated principal.
     - Shared-pool 3-tier apps can also pass `X-Bridge-Actor-Token: <User OIDC JWT>` (verified locally via JWKS in `< 0.05 ms`).
  2. **`VERIFIED_HMAC_MAPPING`:** Verifies static `AKIA...` SigV4 signatures against **GCP Secret Manager** and impersonates the mapped per-caller GCP Service Account.
  3. **`WORKLOAD_PASSTHROUGH` *(Explicit Opt-In Restricted Strictly to `127.0.0.1` Headless Workers)*:** Skips per-request SigV4 HMAC verification on `127.0.0.1` (accepting dummy credentials for headless pipelines like Loki/Spark) and executes via pod **Workload Identity (ADC)**. Refuses `0.0.0.0` bind without explicit break-glass override.
- **4-Layer Native GCS Cloud Audit Attribution:**
  - Stamps (1) `principalSubject` / `serviceAccountDelegationInfo`, (2) `X-Goog-Request-Reason: actor=<sub/arn>;src=s3.<Op>;trace=<traceId>`, (3) **GCS Native Custom Audit Headers (`x-goog-custom-audit-actor`, `x-goog-custom-audit-tenant`, `x-goog-custom-audit-src-op: S3.<Op>`)** persisted directly inside `protoPayload.metadata.customAudit` in GCS `DATA_READ`/`DATA_WRITE` Audit Logs, and (4) `bridge.audit.v1` JSON records in the locked Cloud Logging sink.

### 2.2 Streaming `aws-chunked` & Flexible Trailing Checksum State Machine

Modern AWS SDKs frame `PutObject` and `UploadPart` requests using four `x-amz-content-sha256` payload modes. The Stage 1 Go bridge (`internal/s3chunked`) MUST handle all four in `O(1)` memory (`64 KiB` pooled ring buffer):

| `x-amz-content-sha256` Header Value | Wire Body Format | Bridge Streaming Decoder & SigV4 Verification Behavior |
| :--- | :--- | :--- |
| `<64-char hex sha256>` or `UNSIGNED-PAYLOAD` | Raw unframed object bytes (`Content-Length: N`) | Verifies header SigV4 upfront (`FEDERATED_PRINCIPAL` / `VERIFIED_HMAC_MAPPING`), streams `http.Request.Body` to GCS, and aborts before `storage.Writer.Close()` (`400 XAmzContentSHA256Mismatch`) if rolling `SHA256` mismatches `<hex>`. |
| `STREAMING-AWS4-HMAC-SHA256-PAYLOAD` | `<hex-size>;chunk-signature=<64-hex>\r\n<bytes>\r\n...0;chunk-signature=<64-hex>\r\n\r\n` | Verifies seed signature upfront, strips framing via `io.Reader` state machine, incrementally verifies each `AWS4-HMAC-SHA256-PAYLOAD` `chunk-signature` chain in active `AUTH_MODE` (**aborting uncommitted GCS upload with `403 SignatureDoesNotMatch` on any tampered chunk!**). |
| **`STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`** *(2025+ SDK Default!)* | `<hex-size>;chunk-signature=<sig>\r\n<bytes>\r\n...0;chunk-signature=<sig>\r\nx-amz-checksum-<algo>:<b64>\r\nx-amz-trailer-signature:<sig>\r\n\r\n` | Verifies seed, per-chunk `chunk-signature`, AND `x-amz-trailer-signature` (`AWS4-HMAC-SHA256-TRAILER`), computes `<algo>` hash over decoded bytes, aborts GCS commit (`400 BadDigest` or `403 SignatureDoesNotMatch`) on mismatch, and echoes `x-amz-checksum-<algo>` on `200 OK`! |
| **`STREAMING-UNSIGNED-PAYLOAD-TRAILER`** | `<hex-size>\r\n<bytes>\r\n...0\r\nx-amz-checksum-<algo>:<b64>\r\n\r\n` | Verifies signed request headers upfront + trailing `<algo>` checksum before finalizing GCS write. |

> [!CAUTION]
> **`Content-Encoding: aws-chunked` Stripping Rule:** When a client sends `Content-Encoding: aws-chunked`, it is a transport framing directive, NOT an object compression encoding. If a client sends `Content-Encoding: gzip,aws-chunked`, the bridge MUST strip `aws-chunked` and persist `Content-Encoding: gzip` on the GCS object; if `Content-Encoding` is solely `aws-chunked`, the persisted GCS `Content-Encoding` MUST be empty (`""`), or downstream HTTP readers will fail trying to decompress `aws-chunked`!

#### Supported Checksum Algorithms (`x-amz-sdk-checksum-algorithm` / `x-amz-checksum-*`)

1. **`CRC32C`:** Hardware-accelerated SSE4.2 / ARMv8 CRC32C (`crc32.MakeTable(crc32.Castagnoli)`) — **passed straight through to GCS native `ObjectAttrs.CRC32C` for end-to-end storage verification!**
2. **`CRC64NVME`:** AWS's newest default checksum (Rocksoft NVMe 64-bit reflected polynomial `0x9A6C9329AC4BC9B5`); computed in SIMD/lookup-table Go register and stored in `metadata.s3-checksum-crc64nvme` so subsequent `GetObject`/`HeadObject` with `ChecksumMode=ENABLED` returns exact `x-amz-checksum-crc64nvme`!
3. **`CRC32` (IEEE)**, **`SHA1`**, **`SHA256`**, and **`Content-MD5`**: Verified inline during stream read; stored in `metadata.s3-checksum-<algo>` (`md5Hash` native on non-composite GCS objects).

### 2.3 Concrete Wire Example: 2025+ SDK `PutObject` with `STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER`

**Request:**
```http
PUT /analytics-raw-prod/events/2026/11/27/batch-01.json HTTP/1.1
Host: 127.0.0.1:9000
Content-Encoding: aws-chunked
x-amz-content-sha256: STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER
x-amz-decoded-content-length: 29
x-amz-sdk-checksum-algorithm: CRC32C
x-amz-trailer: x-amz-checksum-crc32c
x-amz-tagging: env=prod&classification=internal
x-amz-security-token: v1.aead.kms.<sealed-sts-session-for-alice@corp.com>
Authorization: AWS4-HMAC-SHA256 Credential=ASIABRIDGE7X9/20261127/us-east-1/s3/aws4_request, SignedHeaders=content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-sdk-checksum-algorithm;x-amz-security-token;x-amz-tagging;x-amz-trailer, Signature=e4b19c02...
Transfer-Encoding: chunked

1d;chunk-signature=7a91c4e28b10f3d5629a08c17e43b9f120d4a8e7c6b51928374655647382910a
{"event":"signup","uid":9841}
0;chunk-signature=3f82a190c4b7e6d51209384756a1b2c3d4e5f60718293a4b5c6d7e8f90123456
x-amz-checksum-crc32c:8Z9xAA==
x-amz-trailer-signature:9c01d2e3f4a5b6c7d8e9f00112233445566778899aabbccddeeff0011223344a


```

**Response (`200 OK`):**
```http
HTTP/1.1 200 OK
ETag: "5b8d9a1c2e3f4a5b6c7d8e9f0a1b2c3d"
x-amz-checksum-crc32c: 8Z9xAA==
x-amz-version-id: 1764266044918273
x-amz-request-id: 4A9F8B1C2D3E4F50
x-amz-id-2: gcp-bridge-s3-advanced
Content-Length: 0
```

---

## 3. Complete API Operation Matrix & Advanced Translation Semantics

### 3.1 Operation Support Matrix

| Category | S3 REST Operation | Prod (`AUTO_PROVISION_DEV=false`) | Dev (`AUTO_PROVISION_DEV=true`) | Upstream GCS Execution Path |
| :--- | :--- | :---: | :---: | :--- |
| **Bucket Discovery** | `HeadBucket`, `ListBuckets`, `GetBucketLocation`, `GetBucketVersioning`, `GetObjectLockConfiguration` | Supported | Supported | `Buckets.Get` / `Buckets.List`; returns `x-amz-bucket-region` (`us-east-1` alias or real GCS location per `REGION_ECHO_MODE`). |
| **Bucket DDL** | `CreateBucket`, `DeleteBucket`, `PutBucketVersioning` | Blocked (`403 AccessDenied`) | Idempotent | Creates/updates GCS bucket with uniform bucket-level access. |
| **Object CRUD** | `PutObject`, `GetObject` (`Range`, `partNumber`), `HeadObject`, `DeleteObject`, `CopyObject` | Supported | Supported | Streaming gRPC/JSON/XML with ADC OAuth2 Bearer token; `If-Match`/`If-None-Match` mapped to `ifGenerationMatch`. |
| **Batch Delete** | **`DeleteObjects` (`POST /{bucket}?delete`)** | Supported | Supported | Parses up to `1,000` `<Object>` keys; executes parallel/batched GCS `Objects.Delete`; treats `404` on unversioned delete as `<Deleted>` success. |
| **Multipart Upload** | `CreateMultipartUpload` (`POST ?uploads`), `UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`, `ListParts`, `ListMultipartUploads` | Supported | Supported | Proxies multipart lifecycle to **GCS XML Multipart API (`storage.googleapis.com`) authenticated via ADC OAuth2 `Authorization: Bearer`** while stripping `aws-chunked` trailers and persisting `x-amz-tagging` / checksums! |
| **Multipart Copy** | **`UploadPartCopy` (`PUT ?partNumber=N&uploadId=ID` + `x-amz-copy-source`)** | Supported | Supported | Streams exact `x-amz-copy-source-range` from GCS source object directly into GCS XML `UploadPart` for `uploadId`; returns `<CopyPartResult>`. |
| **Object Listing** | `ListObjectsV2` (`list-type=2`), `ListObjects` (v1), `ListObjectVersions` (`?versions`) | Supported | Supported | `Objects.List` (`Prefix`, `Delimiter`, `StartOffset` <- `StartAfter`, `PageToken` <- `ContinuationToken`, `Versions: true`). |
| **Object Tagging** | **`GetObjectTagging`, `PutObjectTagging`, `DeleteObjectTagging` (`/?tagging`)** | Supported | Supported | Atomic `Objects.Patch` (`ifMetagenerationMatch`) reading/writing `metadata.s3-tag-<key>`; enforces S3 limits (<=10 tags, key <=128 UTF-8 chars, val <=256 chars). |
| **Object Lock** | `GetObjectRetention`, `PutObjectRetention`, `GetObjectLegalHold`, `PutObjectLegalHold` + `x-amz-object-lock-*` headers | Supported | Supported | Maps `GOVERNANCE -> Unlocked`, `COMPLIANCE -> Locked`, `RetainUntilDate -> retainUntilTime`, `LegalHold ON/OFF -> temporaryHold: true/false`. |
| **Notifications** | `GetBucketNotificationConfiguration`, `PutBucketNotificationConfiguration` | Read Supported (`PUT` gated by `AUTO_PROVISION_DEV`) | Supported | Reads `Buckets.NotificationConfigs` (Pub/Sub topics) and renders `<NotificationConfiguration>` XML. |
| **ACLs** | `GetBucketAcl`, `GetObjectAcl`, `PutObjectAcl` (`x-amz-acl`) | Stubbed / UBLA Safe | Stubbed / UBLA Safe | GCS best practice enforces **Uniform Bucket-Level Access (UBLA)** (`acl` disabled). `Get*Acl` returns canonical owner `FULL_CONTROL` XML; `x-amz-acl` values `private` and `bucket-owner-full-control` accepted as no-op; `public-read` rejected with `AccessControlListNotSupported` unless explicitly permitted! |

### 3.2 `DeleteObjects` (`POST /{bucket}?delete`) Sequence & Idempotency Contract

```mermaid
sequenceDiagram
    participant Spark as "Spark / Loki / AWS SDK"
    participant Bridge as "Go S3 Advanced Bridge"
    participant GCS as "Google Cloud Storage (ADC)"

    Spark->>Bridge: POST /analytics-raw-prod?delete (Delete XML with 500 Object Key entries)
    Bridge->>Bridge: Validate Content-MD5 / x-amz-checksum-* (Mandatory on S3 DeleteObjects)
    Bridge->>GCS: Dispatch 5x GCS JSON Batch Calls (100 Deletes/Batch) or Bounded 32-Worker gRPC Pool
    GCS-->>Bridge: Per-Object Statuses (492x 204 No Content, 7x 404 Not Found, 1x 403 Retention Locked)
    Bridge->>Bridge: Map 404 (no VersionId) to Idempotent Deleted and 403 to Error Code AccessDenied
    Bridge-->>Spark: 200 OK (DeleteResult XML with 499 Deleted and 1 Error)
```
*(Note: S3's `DeleteObjects` API returns HTTP `200 OK` even when individual keys fail deletion; callers **must** inspect `<Error>` elements inside `<DeleteResult>`, which the bridge populates accurately per key!)*

### 3.3 S3 Event Notifications -> Pub/Sub / Eventarc Envelope Mapping

When migrating workloads that consume S3 Event Notifications (`s3:ObjectCreated:*`, `s3:ObjectRemoved:*`), GCS natively publishes `OBJECT_FINALIZE` and `OBJECT_DELETE` notifications to Cloud Pub/Sub or Eventarc.
- **Stage 3 Native Consumers:** Consume standard CloudEvents (`google.cloud.storage.object.v1.finalized`) directly.
- **Stage 1 / Legacy Consumers (Expecting AWS `Records[].s3` JSON on SQS/SNS):** When paired with the repository's `aws-sqs-sns` Terraform module, an optional lightweight Cloud Run / Pub/Sub SMT (Single Message Transform) UDF included in `//terraform/modules/aws-s3-advanced` transforms GCS Pub/Sub notifications in flight into exact S3 Event JSON:
  ```json
  {
    "Records": [{
      "eventVersion": "2.1",
      "eventSource": "aws:s3",
      "awsRegion": "us-central1",
      "eventTime": "2026-11-27T17:54:04.000Z",
      "eventName": "ObjectCreated:Put",
      "s3": {
        "bucket": {"name": "analytics-raw-prod", "arn": "arn:aws:s3:::analytics-raw-prod"},
        "object": {"key": "events/2026/11/27/batch-01.json", "size": 29, "eTag": "5b8d9a...", "versionId": "1764266044918273"}
      }
    }]
  }
  ```

### 3.4 Versioning & Conditional Write Mapping (`ETag` & `If-Match`)

S3 recently added conditional writes (`If-None-Match: *` and `If-Match: "<etag>"` on `PutObject`).
- **Create-Only (`If-None-Match: *`):** Maps 1:1 to GCS `ifGenerationMatch: 0` (atomic single-RPC guarantee; returns `412 PreconditionFailed` if object exists).
- **Compare-And-Swap (`If-Match: "<etag>"` on `PutObject`/`DeleteObject`):** Bridge reads current `(generation, etag)` via `Objects.Get` (`Projection: noAcl`), verifies `etag == If-Match`, and executes the write/delete with `ifGenerationMatch: current_gen`, guaranteeing strict linearizable CAS even under concurrent writers!
- **Object Versioning (`VersionId`):** GCS integer object `generation` (`1764266044918273`) is a globally unique, immutable version identifier per object—mapping 1:1 to S3 `x-amz-version-id` and `?versionId=<generation>`!

---

## 4. Data Representation: `BILINGUAL_NATIVE` vs. `STRICT_ENVELOPE`

### 4.1 `BILINGUAL_NATIVE` (Default)

Objects written through `aws-s3-advanced` are **100% native, unmangled GCS objects**:

| S3 Attribute | Native GCS Storage Field | Concurrent Stage 1 / 2 / 3 Interoperability |
| :--- | :--- | :--- |
| Object Body | Raw GCS Object Payload (`aws-chunked` framing stripped!) | Readable directly by BigQuery, Dataflow, `gcloud storage`, and GCS SDKs. |
| `Content-Type`, `Content-Disposition`, `Cache-Control`, `Content-Encoding` | Native GCS `ObjectAttrs` standard headers | 1:1 native HTTP semantics. |
| User Metadata `x-amz-meta-owner: data-eng` | `ObjectAttrs.Metadata["owner"] = "data-eng"` | Matches GCS native XML interop convention (`x-goog-meta-owner` <-> `x-amz-meta-owner`)! |
| Object Tags (`env=prod&team=core`) | `ObjectAttrs.Metadata["s3-tag-env"] = "prod"`, `Metadata["s3-tag-team"] = "core"` | Visible in GCS metadata; Stage 1/2 hides `s3-tag-*` from `x-amz-meta-*` and surfaces them via `/?tagging` and `x-amz-tagging-count: 2`! |
| Storage Class (`STANDARD`, `STANDARD_IA`, `GLACIER_IR`, `DEEP_ARCHIVE`) | `STANDARD`, `NEARLINE`, `COLDLINE`, `ARCHIVE` | Mapped bi-directionally. |
| Object Lock Retention & Legal Hold | Native GCS `ObjectRetention` (`Unlocked`/`Locked`, `RetainUntilTime`) + `TemporaryHold` | Enforced at the storage layer by GCS itself—even against native Stage 3 clients! |

### 4.2 `STRICT_ENVELOPE` (Opt-In `DATA_MODE=STRICT_ENVELOPE`)

Used only when S3 object tag keys contain characters disallowed in HTTP/GCS metadata keys (e.g., spaces, `+`, `/`, `=` inside tag keys—S3 allows arbitrary UTF-8 tag keys!) by Base64url-encoding the entire tag set into `Metadata["s3-tags-b64"]`.

---

## 5. Error Mapping & Retry Semantics Matrix

S3 errors return an HTTP `4xx`/`5xx` status with `application/xml` body:
```xml
<?xml version="1.0" encoding="UTF-8"?>
<Error>
  <Code>NoSuchKey</Code>
  <Message>The specified key does not exist.</Message>
  <Key>events/missing.json</Key>
  <RequestId>4A9F8B1C2D3E4F50</RequestId>
  <HostId>gcp-bridge-s3-advanced</HostId>
</Error>
```

| Upstream GCS Error / Condition | HTTP Status | S3 XML `<Code>` | AWS SDK Retry Behavior |
| :--- | :---: | :--- | :--- |
| Object `404 Not Found` | `404` | `NoSuchKey` | Non-retryable |
| Bucket `404 Not Found` | `404` | `NoSuchBucket` | Non-retryable |
| Multipart `uploadId` `404 Not Found` | `404` | `NoSuchUpload` | Non-retryable |
| Object has no tags on `GetObjectTagging` | **`200 OK`!** | Returns empty `<Tagging><TagSet/></Tagging>` (**Crucial:** S3 returns `200` with empty `TagSet` for untagged objects, NOT `NoSuchTagSet`—unlike Bucket Tagging!) | Succeeds cleanly |
| `ifGenerationMatch` / `If-Match` / `If-None-Match` failed | `412` | `PreconditionFailed` | Non-retryable |
| `If-None-Match` matched on `GET` / `HEAD` | `304` | *(Empty body, `304 Not Modified`)* | Cache hit |
| Trailing checksum / `Content-MD5` mismatch | `400` | `BadDigest` (or `XAmzContentSHA256Mismatch`) | **Auto-retried** by AWS SDK |
| Part `< 5 MiB` (non-final part) in `CompleteMultipartUpload` | `400` | `EntityTooSmall` | Non-retryable |
| Object / part exceeds `5 GiB` single PUT (`5 TiB` multipart) | `400` | `EntityTooLarge` | Non-retryable |
| Invalid `Range` (`>= object size`) | `416` | `InvalidRange` | Non-retryable |
| SigV4 header/chunk/trailer HMAC mismatch, invalid `X-Bridge-Actor-Token`, or expired STS `X-Amz-Security-Token` | `403` | `SignatureDoesNotMatch` / `ExpiredToken` / `InvalidAccessKeyId` (plus `bridge.audit.v1` `DENY` sink entry) | `ExpiredToken` triggers AWS SDK STS credential refresh; invalid sig non-retryable |
| `CreateBucket` / `DeleteBucket` when `AUTO_PROVISION_DEV=false` or IAM `403` | `403` | `AccessDenied` (plus `bridge.audit.v1` `DENY` sink entry) | Non-retryable |
| `public-read` ACL attempted on UBLA bucket | `400` | `AccessControlListNotSupported` | Non-retryable (matches AWS S3 `BucketOwnerEnforced` error!) |
| GCS `429 Too Many Requests` (1 write/sec/key or bucket ramp-up) | **`503`** | **`SlowDown`** | **Auto-retried** by AWS SDK (AWS SDKs specifically treat `503 SlowDown` as S3 throttling signal!) |
| GCS `500` / `502` / `503` / `504` | `500` / `503` | `InternalError` / `ServiceUnavailable` | **Auto-retried** by AWS SDK |

---

## 6. 3-Stage Evolution Path & Multi-Language Stage 2 Wrapper SDKs

In Stage 2, all 5 language wrappers execute in-process against the native GCS SDK, support **verified user audit attribution (`with_audit_actor` / `WithAuditActor`)** stamping GCS `x-goog-custom-audit-actor`/`-tenant`/`-src-op` + `X-Goog-Request-Reason`, expose `.native` escape hatches, and **automatically translate S3 Presigned URL calls (`generate_presigned_url`, `getSignedUrl`, `PresignPutObject`, `GetPreSignedURL`) into IAM-signed GCS V4 Signed URLs** (`https://storage.googleapis.com/...`) so multi-gigabyte client/partner transfers flow directly to Google's edge network without touching application pods!

### 6.1 Python (`cloud-migration-bridges-aws-s3-advanced`) — `boto3` S3 Client & Resource Drop-In

```python
from cloud_migration_bridges.aws.s3 import GcpS3Client
from google.cloud import storage

# Drop-in replacement for boto3.client("s3")
s3 = GcpS3Client(project_id="prod-analytics-gcp")

# Stage 2: Verified user audit attribution -> stamps GCS x-goog-custom-audit-actor / -tenant / -src-op!
with s3.with_audit_actor(oidc_token=request_bearer_jwt, reason="event-ingest") as user_s3:
    user_s3.put_object(
        Bucket="analytics-raw-prod",
        Key="events/2026/11/27/batch-01.json",
        Body=b'{"event":"signup"}',
        Tagging="env=prod&team=core",
    )

# Presigned URL -> Generates native GCS V4 Signed URL via Workload Identity signBlob!
upload_url = s3.generate_presigned_url(
    ClientMethod="put_object",
    Params={"Bucket": "analytics-raw-prod", "Key": "uploads/large.mp4", "ContentType": "video/mp4"},
    ExpiresIn=3600,
)

# Stage 2 -> 3 Escape Hatch: Underlying google.cloud.storage.Client
gcs_client: storage.Client = s3.native
```

### 6.2 TypeScript / Node.js (`@cloud-migration-bridges/aws-s3-advanced`) — `@aws-sdk/client-s3` & `s3-request-presigner`

```typescript
import { GcpS3Client, getGcpSignedUrl } from "@cloud-migration-bridges/aws-s3-advanced";
import { DeleteObjectsCommand, PutObjectCommand } from "@aws-sdk/client-s3";
import { Storage } from "@google-cloud/storage";

const s3 = new GcpS3Client({ projectId: "prod-analytics-gcp" });

// Accepts standard @aws-sdk/client-s3 Commands + stamps GCS customAudit headers!
await s3
  .withAuditActor({ oidcToken: req.headers.authorization, reason: "tmp-cleanup" })
  .send(
    new DeleteObjectsCommand({
      Bucket: "analytics-raw-prod",
      Delete: { Objects: [{ Key: "tmp/a.parquet" }, { Key: "tmp/b.parquet" }] },
    })
  );

// Presigned URL bypass -> Direct GCS V4 Signed URL
const presignedPut = await getGcpSignedUrl(
  s3,
  new PutObjectCommand({ Bucket: "analytics-raw-prod", Key: "uploads/large.mp4" }),
  { expiresIn: 3600 }
);

const nativeGcs: Storage = s3.native;
```

### 6.3 Java (`dev.gcpbridge:aws-s3-v2`) — `software.amazon.awssdk.services.s3.S3Client` & `S3Presigner`

```java
import dev.gcpbridge.aws.s3.GcpS3Client;
import dev.gcpbridge.aws.s3.GcpS3Presigner;
import com.google.cloud.storage.Storage;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.model.*;

GcpS3Client s3 = GcpS3Client.builder()
    .projectId("prod-analytics-gcp")
    .build(); // Implements software.amazon.awssdk.services.s3.S3Client!

s3.withAuditActor(userOidcJwt, "report-upload")
    .putObject(PutObjectRequest.builder()
        .bucket("analytics-raw-prod")
        .key("events/batch-01.json")
        .tagging("env=prod")
        .build(), RequestBody.fromString("{\"ok\":true}"));

// Escape Hatch
Storage gcs = s3.nativeStorage();
```

### 6.4 C# / .NET (`GcpBridge.Aws.S3`) — `Amazon.S3.IAmazonS3`

```csharp
using Amazon.S3;
using Amazon.S3.Model;
using GcpBridge.Aws.S3;
using Google.Cloud.Storage.V1;

var s3 = new GcpAmazonS3Client(new GcpS3Options {
    ProjectId = "prod-analytics-gcp"
});

await s3.WithAuditActor(userOidcJwt, "log-prune").DeleteObjectsAsync(new DeleteObjectsRequest {
    BucketName = "analytics-raw-prod",
    Objects = [new KeyVersion { Key = "tmp/old-1.log" }, new KeyVersion { Key = "tmp/old-2.log" }]
});

// Presigned URL -> Keyless GCS V4 Signed URL
string v4Url = await s3.GetPreSignedURLAsync(new GetPreSignedUrlRequest {
    BucketName = "analytics-raw-prod",
    Key = "uploads/large.mp4",
    Verb = HttpVerb.PUT,
    Expires = DateTime.UtcNow.AddMinutes(30)
});

StorageClient nativeStorage = s3.Native;
```

### 6.5 Go (`github.com/mdhedley/cloud-migration-bridges/sdk/go/awss3`) — `aws-sdk-go-v2/service/s3`

```go
package main

import (
	"bytes"
	"context"
	"time"
	"cloud.google.com/go/storage"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/mdhedley/cloud-migration-bridges/sdk/go/awss3"
)

func example(ctx context.Context, userOIDCToken string) error {
	bridge, err := awss3.NewClient(ctx, awss3.Options{ProjectID: "prod-analytics-gcp"})
	if err != nil {
		return err
	}
	defer bridge.Close()

	auditCtx, err := bridge.WithAuditActor(ctx, userOIDCToken, "event-upload")
	if err != nil {
		return err
	}

	_, err = bridge.PutObject(auditCtx, &s3.PutObjectInput{
		Bucket:  aws.String("analytics-raw-prod"),
		Key:     aws.String("events/batch-01.json"),
		Body:    bytes.NewReader([]byte(`{"ok":true}`)),
		Tagging: aws.String("env=prod"),
	})

	presigned, err := bridge.PresignPutObject(auditCtx, &s3.PutObjectInput{
		Bucket: aws.String("analytics-raw-prod"),
		Key:    aws.String("uploads/large.mp4"),
	}, 30*time.Minute)
	_ = presigned

	var gcs *storage.Client = bridge.Native()
	_ = gcs
	return err
}
```

---

## 7. Deployment Topologies & Composable Terraform Contract

### 7.1 Stage 1 Go Bridge Environment Variables

| Variable | Default | Description |
| :--- | :--- | :--- |
| `BRIDGE_LISTEN_ADDR` | `127.0.0.1:9000` | S3 + STS HTTP/H2C bind address (`0.0.0.0:8080` on standalone Cloud Run). |
| `AUTH_MODE` | `FEDERATED_PRINCIPAL` | `FEDERATED_PRINCIPAL` (STS Broker + full streaming SigV4 verification -> GCP Workforce/Workload Federation + GCS `x-goog-custom-audit-*`), `VERIFIED_HMAC_MAPPING` (Secret Manager SigV4 -> SA impersonation), or `WORKLOAD_PASSTHROUGH` (`127.0.0.1` headless only). |
| `WORKFORCE_IDENTITY_POOL_ID` / `OIDC_JWKS_URI` | `""` | GCP Workforce/Workload Identity Pool & IdP JWKS URI for STS `AssumeRoleWithWebIdentity` and `X-Bridge-Actor-Token`. |
| `STS_SESSION_KMS_KEY_ID` | `""` | Cloud KMS AES-256-GCM key sealing stateless `X-Amz-Security-Token` sessions across replicas. |
| `AUDIT_PROFILE` | `mutations_and_denials` | `compliance_strict` (GCS `DATA_READ`+`DATA_WRITE` + `x-goog-custom-audit-*` + locked `bridge.audit.v1` sink), `mutations_and_denials`, or `minimal`. |
| `GCP_PROJECT_ID` | Auto-detected | Target GCP Project ID (used for `ListBuckets` and `CreateBucket` in dev). |
| `BUCKET_NAME_MAP` | `""` | Optional JSON/CSV alias map (`{"legacy-aws-bucket-name": "globally-unique-gcs-bucket"}`) so hardcoded AWS bucket names resolve to new GCP bucket names without code edits! |
| `REGION_ECHO_MODE` | `CLIENT_DEFAULT` | `CLIENT_DEFAULT` (echoes `us-east-1` or request's SigV4 region in `x-amz-bucket-region` so strict AWS SDK region matchers never reject responses) or `NATIVE_GCS`. |
| `DATA_MODE` | `BILINGUAL_NATIVE` | `BILINGUAL_NATIVE` or `STRICT_ENVELOPE`. |
| `AUTO_PROVISION_DEV` | `false` | Controls `CreateBucket`, `DeleteBucket`, `PutBucketVersioning`, and `PutBucketNotificationConfiguration`. |
| `DELETE_BATCH_CONCURRENCY` | `32` | Max concurrent upstream GCS delete workers per `DeleteObjects` call. |

### 7.2 Terraform Module Contract (`//terraform/modules/aws-s3-advanced`)

#### Input Variables

| Variable | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `project_id` | `string` | *(Required)* | GCP Project ID. |
| `location` | `string` | *(Required)* | GCS bucket location (`US`, `EU`, `us-central1`). |
| `buckets` | `list(object)` | *(Required)* | Declarative bucket configs (`s3_alias_name`, `gcs_bucket_name`, `storage_class`, `versioning_enabled`, `object_lock_enabled`, `lifecycle_rules`, `pubsub_notification_topic`). |
| `deployment_topology` | `string` | `"SIDECAR"` | `"SIDECAR"` (default `127.0.0.1:9000`) or `"CLOUD_RUN_INTERNAL"`. |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"`, `"VERIFIED_HMAC_MAPPING"`, or `"WORKLOAD_PASSTHROUGH"`. |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce/Workload Identity Pool ID for per-user GCS Cloud Audit attribution (`principalSubject`). |
| `oidc_jwks_uri` / `oidc_issuer` | `string` | `null` | OIDC IdP JWKS URI & issuer URL for STS `WebIdentityToken` and `X-Bridge-Actor-Token` verification. |
| `sts_session_kms_key_id` | `string` | `null` | Cloud KMS key ID sealing stateless STS `X-Amz-Security-Token` credentials. |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"` (enables GCS `DATA_READ`/`DATA_WRITE` Audit Logs + locked `bridge.audit.v1` sink), `"mutations_and_denials"`, or `"minimal"`. |
| `immutable_audit_retention_days` | `number` | `365` | Locked retention days (e.g. `2555` for 7-year HIPAA/PCI) on `_ImmutableBridgeAudit` log bucket. |
| `enable_s3_event_envelope_transform` | `bool` | `false` | Provisions Pub/Sub Single Message Transform converting GCS `OBJECT_FINALIZE`/`DELETE` JSON into S3 `Records[].s3` format. |
| `enable_presigned_url_iam` | `bool` | `true` | Grants self-scoped `roles/iam.serviceAccountTokenCreator` for keyless Stage 2 V4 Signed URLs. |

#### Output Values

| Output | Description |
| :--- | :--- |
| `bridge_endpoint_url` | `http://127.0.0.1:9000` (sidecar) or internal Cloud Run HTTPS URL. |
| `client_env_vars` | `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL_STS`, `AWS_REGION`, `AWS_S3_FORCE_PATH_STYLE="true"` (plus loopback placeholder creds only when `auth_mode == "WORKLOAD_PASSTHROUGH"`). |
| `bucket_alias_map` | Rendered `BUCKET_NAME_MAP` JSON injected automatically into Stage 1 & Stage 2 containers. |
| `audit_log_bucket_id` | Provisioned locked Cloud Logging / BigQuery-linked audit bucket URI. |
| `sidecar_container_spec` | Cloud Run / GKE sidecar container definition (`< 24 MB` distroless image). |

---

## 8. Quantitative Scaling, Throughput & Cloud Run Transport Analysis

### 8.1 Cloud Run HTTP/1.1 `32 MiB` Limit vs. HTTP/2 Streaming & Sidecar Loopback

> [!IMPORTANT]
> **Critical Cloud Run Transport Constraint (Topology A vs. Topology B):**
> Google Cloud Run's external/internal Google Front End (GFE) enforces a **`32 MiB` maximum request body limit on non-streaming HTTP/1.1 requests**, whereas **HTTP/2 (`h2c` / TLS ALPN `h2`) supports unlimited bidirectional streaming sizes** (bounded only by request timeout up to 60 minutes)!
> - **Topology A — Localhost Sidecar (`127.0.0.1:9000`, Recommended Default):** Traffic flows directly over the Linux kernel loopback socket inside the GKE Pod or Cloud Run multi-container sandbox, **completely bypassing GFE**. HTTP/1.1 `PutObject` and `UploadPart` streams of **`5 GiB` per part (`5 TiB` multipart)** work at `> 20 Gbps` loopback speed with **zero `32 MiB` limit**!
> - **Topology B — Standalone VPC-Internal Cloud Run Service:** Because standard AWS SDKs (`boto3`, Java `ApacheHttpClient`, Go `net/http` over `https://` without `h2` or `http://` without `h2c`) often negotiate HTTP/1.1 for S3 uploads:
>   1. Multipart transfer managers (`s3.upload_file`, `@aws-sdk/lib-storage`, Java `S3TransferManager`) default to **`8 MiB` (`boto3` / Java) or `5 MiB` (JS / Go) part sizes**, which fit comfortably below Cloud Run's `32 MiB` HTTP/1.1 ceiling!
>   2. Single-shot `PutObject` calls `> 32 MiB` over HTTP/1.1 against Standalone Cloud Run WILL be rejected with `413 Content Too Large` by GFE unless the client uses multipart upload (`MultipartThreshold <= 16 MiB`), negotiates HTTP/2, runs Topology A (Localhost Sidecar), or uses Stage 2 Presigned V4 URLs!

### 8.2 Data-Path Bypass, Streaming Memory & QPS Scaling

1. **Multi-Gigabyte Presigned URL Bypass (Stage 2):**
   - When web/mobile clients or partner pipelines upload/download `100 MiB–5 TiB` artifacts, Stage 2's `generate_presigned_url` / `getSignedUrl` emits a native `https://storage.googleapis.com/...` V4 Signed URL. Zero payload bytes traverse the application container or bridge!
   - *(Why Stage 1 cannot transparently `307 Redirect` signed `PUT`/`GET` requests to GCS:* Official AWS SDKs attach `Authorization: AWS4-HMAC-SHA256` headers and either refuse to forward credentials across cross-host `307` redirects or forward the AWS `Authorization` header alongside the GCS V4 query signature, causing GCS to reject the dual-authenticated request with `400 InvalidArgument`. Moving presigned generation to Stage 2 solves this cleanly!)*
2. **Bounded `aws-chunked` Decoder Memory:**
   - Each active upload/download allocates a single `64 KiB` pooled ring buffer (`sync.Pool`) + `128 B` hash state (`CRC32C` + `CRC64NVME` + `SHA256`), yielding `< 160 MiB` total Go bridge RSS at `100` concurrent multi-gigabyte streams.
3. **Bucket QPS & Hot-Prefix Scaling:**
   - GCS buckets start at `~1,000` object writes/sec and `~5,000` object reads/sec and auto-scale storage splits transparently every few minutes without manual prefix partitioning (`3,500 PUT / 5,500 GET` per S3 prefix ceiling is auto-managed by GCS). Single-object mutation limits (`~1 write/sec` to the exact same key, e.g., rapid `PutObjectTagging` right after `PutObject`) are mitigated automatically when tags are supplied inline via `x-amz-tagging` on `PutObject` (single atomic GCS write!).

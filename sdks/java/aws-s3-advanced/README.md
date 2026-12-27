# `io.github.mdhedley:aws-s3-advanced`

Java 21+ Stage 2 GA Tier-A compatibility wrapper (`0.5.2`) for AWS S3 Advanced features (object CRUD, batch delete, listing, bucket tagging, 32-ary multipart upload, checksums, and `aws-chunked` decoding) backed by Google Cloud Storage (`com.google.cloud:google-cloud-storage`).

- **Local Maven Coordinate:** `io.github.mdhedley:aws-s3-advanced:0.5.2`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:aws-s3-advanced`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.aws.s3`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-storage`

## Installation

Install all modules locally into `~/.m2`:

```bash
cd sdks/java
mvn -B -DskipTests install
```

Maven (`pom.xml`):

```xml
<dependency>
    <groupId>io.github.mdhedley</groupId>
    <artifactId>aws-s3-advanced</artifactId>
    <version>0.5.2</version>
</dependency>
```

JitPack (`https://jitpack.io`):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>aws-s3-advanced</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Packages & Key APIs

- **`S3BridgeClient extends BridgeClient<Storage> implements AutoCloseable`:**
  - `builder()`: `.storage(...)`, `.host(...)`, `.schemaMode(...)`, `.boundAuditActor(...)`, `.build()`.
  - Object Operations: `putObject(bucket, key, body, contentType)` and `putObject(bucket, key, body, contentType, metadata, checksumAlgorithm)` (`CRC32`, `CRC32C`, `CRC64NVME`, `SHA256`), `getObject(bucket, key)` and `getObject(bucket, key, range)` (`bytes=start-end`, `bytes=start-`, `bytes=-suffix`), `deleteObject(bucket, key)` (idempotent `204`), `deleteObjects(bucket, keys)` / `deleteObjects(bucket, keys, quiet)`, `listObjectsV2(bucket)` / `listObjectsV2(bucket, prefix, delimiter, maxKeys)` (filters `_bridge_staging/`).
  - Bucket & Multipart Operations: `getBucketTagging(bucketName)`, `validateMultipartParts(List<CompletedPart>)`, `createMultipartUpload(bucket, key)`, `uploadPart(bucket, key, uploadId, partNumber, body)`, `completeMultipartUpload(bucket, key, uploadId, parts)` (`MAX_COMPOSE_SOURCES` = `32` multi-level compose with staging cleanup), `abortMultipartUpload(bucket, key, uploadId)`.
  - Typed Errors (`S3BridgeException`): `code()`, `statusCode()`, `S3BridgeException.mapStorageException(StorageException, bucket, key)` (`NoSuchKey`, `NoSuchBucket`, `NoSuchUpload`, `InvalidRange`, `MalformedXML`, `InvalidPartOrder`, `InvalidPart`, `EntityTooSmall`, `PreconditionFailed`, `AccessDenied`, `SlowDown`).
  - Audit & Escape Hatch: `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` (`Storage`).
- **Checksums & Framing (`S3BridgeChecksums`):** `crc32Base64`, `crc32cBase64`, `crc64NvmeS3Base64`, `stripAwsChunkedEncoding`, `decodeAwsChunked`, `DecodedChunked`.

## Usage Example

```java
import com.google.cloud.storage.Storage;
import io.github.mdhedley.cloudmigrationbridges.aws.s3.S3BridgeChecksums;
import io.github.mdhedley.cloudmigrationbridges.aws.s3.S3BridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

try (S3BridgeClient client = S3BridgeClient.builder()
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build()) {

    S3BridgeClient scoped = client.forAuditActor(AuditActor.builder()
            .actor("media-svc@example.com")
            .cloud("aws")
            .reason("put-object")
            .build());

    byte[] payload = "{\"hello\":\"world\"}".getBytes(StandardCharsets.UTF_8);
    Map<String, String> result = scoped.putObject(
            "my-bucket", "items/hello.json", payload, "application/json",
            Map.of("env", "prod"), "CRC64NVME");

    S3BridgeClient.GetObjectResult fetched = scoped.getObject("my-bucket", "items/hello.json");
    S3BridgeClient.ListObjectsV2Result listed = scoped.listObjectsV2("my-bucket", "items/", "/", 100);
    Map<String, String> tags = scoped.getBucketTagging("my-bucket");

    scoped.deleteObject("my-bucket", "items/hello.json");
    scoped.deleteObjects("my-bucket", List.of("items/a.json", "items/b.json"));

    // Multipart upload lifecycle (32-ary compose tree when > 32 parts)
    S3BridgeClient.CreateMultipartUploadResult mpu =
            scoped.createMultipartUpload("my-bucket", "archives/bundle.bin");
    S3BridgeClient.UploadPartResult p1 =
            scoped.uploadPart("my-bucket", "archives/bundle.bin", mpu.uploadId(), 1, payload);
    scoped.completeMultipartUpload(
            "my-bucket",
            "archives/bundle.bin",
            mpu.uploadId(),
            List.of(new S3BridgeClient.CompletedPart(1, p1.etag(), payload.length)));

    String crc64 = S3BridgeChecksums.crc64NvmeS3Base64(payload);

    // Stage 3 escape hatch to native Cloud Storage client
    Storage gcs = client.nativeClient();
}
```

## Architecture & Configuration

- **Native 6-Way Parity:** Runs directly over `com.google.cloud.storage.Storage` without invoking the Wasm kernel; checksums and framing match cross-language golden vectors.
- **Environment Variables:** `STORAGE_EMULATOR_HOST`, `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `NO_GCE_CHECK`.

## Build & Test

```bash
cd sdks/java
mvn -B -pl aws-s3-advanced -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Java Core Runtime (`core`)](../core/README.md)
- [AWS S3 Advanced Bridge Spec](../../../docs/specs/tier-1/10-aws-s3-advanced.md)
- [AWS S3 Advanced Golden Vectors](../../../conformance/vectors/tier-a/aws-s3-advanced.golden.json)

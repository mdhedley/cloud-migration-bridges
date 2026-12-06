# `io.github.mdhedley:aws-s3-advanced`

Java 21+ Stage 2 Tier-A compatibility wrapper (`0.5.0`) for AWS S3 Advanced features (checksums, multipart validation, bucket tagging, and `aws-chunked` decoding) backed by Google Cloud Storage (`com.google.cloud:google-cloud-storage`).

- **Local Maven Coordinate:** `io.github.mdhedley:aws-s3-advanced:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:aws-s3-advanced`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.aws.s3`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-storage`

## Installation

Install all modules locally into `~/.m2` (recommended for pre-release `0.5.0`):

```bash
cd sdks/java
mvn -B -DskipTests install
```

Maven (`pom.xml`):

```xml
<dependency>
    <groupId>io.github.mdhedley</groupId>
    <artifactId>aws-s3-advanced</artifactId>
    <version>0.5.0</version>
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
  - Operations: `putObject(bucket, key, body, contentType)`, `getBucketTagging(bucketName)`, `validateMultipartParts(List<CompletedPart>)`, `CompletedPart(partNumber, etag, size)`, `MIN_MPU_PART_BYTES`.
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
            "my-bucket", "items/hello.json", payload, "application/json");
    Map<String, String> tags = scoped.getBucketTagging("my-bucket");

    scoped.validateMultipartParts(List.of(
            new S3BridgeClient.CompletedPart(1, "\"etag-1\"", S3BridgeClient.MIN_MPU_PART_BYTES),
            new S3BridgeClient.CompletedPart(2, "\"etag-2\"", 1024L)));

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

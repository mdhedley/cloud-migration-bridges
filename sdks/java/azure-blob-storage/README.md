# `io.github.mdhedley:azure-blob-storage`

Java 21+ Stage 2 Tier-A compatibility wrapper (`0.5.0`) for Azure Blob Storage backed by Google Cloud Storage (`com.google.cloud:google-cloud-storage`), providing block staging/compose, page-range validation, CRC64-NVME/MD5 checksums, and 4-layer audit attribution.

- **Local Maven Coordinate:** `io.github.mdhedley:azure-blob-storage:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:azure-blob-storage`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.azure.blob`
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
    <artifactId>azure-blob-storage</artifactId>
    <version>0.5.0</version>
</dependency>
```

JitPack (`https://jitpack.io`):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>azure-blob-storage</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Packages & Key APIs

- **`BlobServiceBridgeClient extends BridgeClient<Storage> implements AutoCloseable`:**
  - `builder()`: `.storage(...)`, `.host(...)`, `.schemaMode(...)`, `.boundAuditActor(...)`, `.build()`.
  - Operations: `uploadBlockBlob(container, blobName, data, contentType)`, `validatePageRange(offset, length)`, `commitBlockList(container, destBlob, stagedBlockObjects)` (`MAX_COMPOSE_SOURCES` = `32` multi-level compose).
  - Audit & Escape Hatch: `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` (`Storage`).
- **Checksums & Safety (`BlobBridgeChecksums`):** `crc64Nvme`, `crc64NvmeAzureBase64`, `md5Base64`, `safeBlockId`.

## Usage Example

```java
import com.google.cloud.storage.Storage;
import io.github.mdhedley.cloudmigrationbridges.azure.blob.BlobBridgeChecksums;
import io.github.mdhedley.cloudmigrationbridges.azure.blob.BlobServiceBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder()
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build()) {

    BlobServiceBridgeClient scoped = client.forAuditActor(AuditActor.builder()
            .actor("ingest-svc@example.com")
            .cloud("azure")
            .reason("upload-blob")
            .build());

    byte[] payload = "{\"event\":\"created\"}".getBytes(StandardCharsets.UTF_8);
    Map<String, String> checksums = scoped.uploadBlockBlob(
            "assets", "reports/q1.json", payload, "application/json");

    scoped.validatePageRange(0L, 512L);
    scoped.commitBlockList(
            "assets",
            "reports/combined.bin",
            List.of("_bridge_staging/block-1", "_bridge_staging/block-2"));

    String crc64 = BlobBridgeChecksums.crc64NvmeAzureBase64(payload);

    // Stage 3 escape hatch to native Cloud Storage client
    Storage gcs = client.nativeClient();
}
```

## Architecture & Configuration

- **Native 6-Way Parity:** Runs directly over `com.google.cloud.storage.Storage` without invoking the Wasm kernel; CRC64-NVME and block-list composition match cross-language golden vectors.
- **Environment Variables:** `STORAGE_EMULATOR_HOST`, `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `NO_GCE_CHECK`.

## Build & Test

```bash
cd sdks/java
mvn -B -pl azure-blob-storage -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Java Core Runtime (`core`)](../core/README.md)
- [Azure Blob Storage Bridge Spec](../../../docs/specs/tier-1/09-azure-blob-storage.md)
- [Azure Blob Storage Golden Vectors](../../../conformance/vectors/tier-a/azure-blob-storage.golden.json)

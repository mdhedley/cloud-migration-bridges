# `io.github.mdhedley:azure-blob-storage`

Java 21+ Stage 2 GA Tier-A compatibility wrapper (`0.5.2`) for Azure Blob Storage backed by Google Cloud Storage (`com.google.cloud:google-cloud-storage`), providing container/blob listing, block blob upload/download/delete, block staging and 32-ary compose, page range validation, storage tiers, blob leases, CRC64-NVME/MD5 checksums, and 4-layer audit attribution.

- **Local Maven Coordinate:** `io.github.mdhedley:azure-blob-storage:0.5.2`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:azure-blob-storage`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.azure.blob`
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
    <artifactId>azure-blob-storage</artifactId>
    <version>0.5.2</version>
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
  - Discovery & CRUD: `listContainers()` / `listContainers(nameStartsWith)`, `listBlobs(container)` / `listBlobs(container, nameStartsWith)` (filters `_bridge_staging/`), `uploadBlockBlob(container, blobName, data, contentType)` and `uploadBlockBlob(container, blobName, data, contentType, metadata, overwrite)`, `downloadBlob(container, blobName)` and `downloadBlob(container, blobName, offset, length)`, `deleteBlob(container, blobName)`.
  - Staged Blocks & Page Blobs: `stageBlock(container, blobName, blockId, data)`, `commitBlockList(container, destBlob, blockIds)` (`MAX_COMPOSE_SOURCES` = `32` multi-level compose with staging cleanup; empty list writes a 0-byte blob), `validatePageRange(offset, length)`, `uploadPages(container, blobName, data, offset, length)`.
  - Tiers & Leases: `setStandardBlobTier(container, blobName, standardBlobTier)` (`Hot`, `Cool`, `Cold`, `Archive`), `acquireLease(container, blobName, durationSeconds)` returning `BlobLeaseHandle` (`acquire`, `renew`, `change`, `release`, `leaseId`, `isActive`).
  - Typed Errors (`AzureBlobBridgeException`): `code()`, `statusCode()`, `AzureBlobBridgeException.mapStorageException(StorageException, container, blob)` (`BlobNotFound`, `ContainerNotFound`, `BlobAlreadyExists`, `ConditionNotMet`, `AuthorizationFailure`, `ServerBusy`, `InvalidBlockList`, `InvalidPageRange`, `InvalidHeaderValue`, `LeaseAlreadyPresent`, `LeaseNotPresentWithLeaseOperation`).
  - Audit & Escape Hatch: `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` (`Storage`).
- **Checksums & Safety (`BlobBridgeChecksums`):** `crc64Nvme`, `crc64NvmeAzureBase64`, `md5Base64`, `validateRangeCrc64Length`, `safeBlockId`.

## Usage Example

```java
import com.google.cloud.storage.Storage;
import io.github.mdhedley.cloudmigrationbridges.azure.blob.BlobBridgeChecksums;
import io.github.mdhedley.cloudmigrationbridges.azure.blob.BlobLeaseHandle;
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
            "assets", "reports/q1.json", payload, "application/json",
            Map.of("env", "prod"), true);

    byte[] full = scoped.downloadBlob("assets", "reports/q1.json");
    byte[] slice = scoped.downloadBlob("assets", "reports/q1.json", 0L, 8L);
    List<String> blobs = scoped.listBlobs("assets", "reports/");

    scoped.stageBlock("assets", "reports/combined.bin", "blk-0001", payload);
    scoped.stageBlock("assets", "reports/combined.bin", "blk-0002", payload);
    scoped.commitBlockList("assets", "reports/combined.bin", List.of("blk-0001", "blk-0002"));

    scoped.setStandardBlobTier("assets", "reports/combined.bin", "Cool");
    BlobLeaseHandle lease = scoped.acquireLease("assets", "reports/combined.bin", 30);
    lease.renew(30);
    lease.release();

    scoped.validatePageRange(0L, 512L);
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

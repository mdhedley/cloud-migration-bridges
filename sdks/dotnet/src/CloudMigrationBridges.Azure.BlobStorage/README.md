# CloudMigrationBridges.Azure.BlobStorage

> **Maturity: Preview (`0.5.0-preview.1`)** — `BlobServiceBridgeClient` currently exposes `UploadBlockBlob`, `ValidatePageRange`, `StageBlockKey`, `BlobLeaseHandle`, and `BlobBridgeChecksums`. `DownloadBlob`, `ListBlobs`, `DeleteBlob`, and `CommitBlockList` are **not yet wrapped** in .NET — use `client.NativeClient` (`Google.Cloud.Storage.V1.StorageClient`) or the Stage 1 Go `azure-blob-storage` sidecar for full blob operations.

Stage 2 .NET 8.0 **preview** wrapper (`0.5.0-preview.1`) for Azure Blob Storage workloads backed by Google Cloud Storage (`Google.Cloud.Storage.V1`), providing lease handles, CRC64-NVME/MD5 checksums, page-range validation, block staging keys, and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Azure.BlobStorage`
- **Maturity / Version:** `Preview` (`0.5.0-preview.1`)
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Azure.BlobStorage`
- **Dependencies:** `Google.Cloud.Storage.V1`, `CloudMigrationBridges.Core`

## Key APIs

- **`BlobServiceBridgeClient : BridgeClient<StorageClient>`:** `CreateOfflineUnauthenticated`, `UploadBlockBlob`, `ValidatePageRange`, `StageBlockKey`, `ForAuditActor`, `NativeClient` (`StorageClient`).
- **Lease & Checksums:** `BlobLeaseHandle` (`Acquire`, `Release`), `BlobBridgeChecksums` (`ComputeCrc64Nvme`, `Crc64NvmeAzureBase64`, `Md5Base64`).
- **Exceptions:** `AzureBlobBridgeException`.

> **Interface Note:** `BlobServiceBridgeClient` inherits `BridgeClient<StorageClient>` over `Google.Cloud.Storage.V1.StorageClient` rather than subclassing `Azure.Storage.Blobs.BlobServiceClient`.

## Installing

Packages are versioned `0.5.0-preview.1` (prerelease preview) and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Azure.BlobStorage/CloudMigrationBridges.Azure.BlobStorage.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Azure.BlobStorage --version 0.5.0-preview.1 --source ./sdks/dotnet/nupkgs
```

Consumer `nuget.config` snippet:

```xml
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <add key="cloud-migration-bridges-local" value="./sdks/dotnet/nupkgs" />
  </packageSources>
</configuration>
```

## Usage

```csharp
using CloudMigrationBridges.Azure.BlobStorage;
using CloudMigrationBridges.Core;
using Google.Cloud.Storage.V1;

using var client = new BlobServiceBridgeClient(StorageClient.Create(), SchemaMode.BilingualNative);

using var scope = client.WithAuditActor(new AuditActor
{
    Actor = "ingestion-worker@example.com",
    Cloud = "azure",
    Reason = "upload-block-blob"
});

byte[] data = System.Text.Encoding.UTF8.GetBytes("blob payload");
var (crc64, md5) = client.UploadBlockBlob("my-gcs-bucket", "blobs/item.txt", data, "text/plain");

var lease = new BlobLeaseHandle();
string leaseId = lease.Acquire(durationSeconds: 30);
lease.Release();

// Stage 3 escape hatch to native GCS StorageClient
StorageClient gcs = client.NativeClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [Azure Blob Storage Bridge Spec](../../../../docs/specs/tier-1/09-azure-blob-storage.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

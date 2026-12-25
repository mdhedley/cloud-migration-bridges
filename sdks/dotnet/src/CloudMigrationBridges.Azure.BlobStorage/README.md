# CloudMigrationBridges.Azure.BlobStorage

> **Maturity: GA (`0.5.2`)** — Full Stage 2 .NET 8.0 wrapper for Azure Blob Storage backed by Google Cloud Storage (`Google.Cloud.Storage.V1`), exposing `ListContainers`, `ListBlobs`, `UploadBlockBlob`, `DownloadBlob`, `DeleteBlob`, `StageBlock`, 32-ary `CommitBlockList`, `UploadPages`, `SetStandardBlobTier`, and `AcquireLease` (sync & `Async`) alongside `BlobLeaseHandle`, `BlobBridgeChecksums`, and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Azure.BlobStorage`
- **Maturity / Version:** `GA` (`0.5.2`)
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Azure.BlobStorage`
- **Dependencies:** `Google.Cloud.Storage.V1`, `CloudMigrationBridges.Core`

## Key APIs

- **`BlobServiceBridgeClient : BridgeClient<StorageClient>`:** `ListContainers`/`ListContainersAsync`, `ListBlobs`/`ListBlobsAsync`, `UploadBlockBlob`/`UploadBlockBlobAsync`, `DownloadBlob`/`DownloadBlobAsync`, `DeleteBlob`/`DeleteBlobAsync`, `StageBlock`/`StageBlockAsync`, `CommitBlockList`/`CommitBlockListAsync`, `UploadPages`/`UploadPagesAsync`, `SetStandardBlobTier`/`SetStandardBlobTierAsync`, `AcquireLease`/`AcquireLeaseAsync`, `ValidatePageRange`, `StageBlockKey`, `ForAuditActor`, `CreateOfflineUnauthenticated`, `NativeClient` (`StorageClient`).
- **Lease, Transport & Checksums:** `IGcsStorageTransport`, `BlobLeaseHandle` (`Acquire`, `Renew`, `Change`, `Release`), `BlobBridgeChecksums` (`ComputeCrc64Nvme`, `Crc64NvmeAzureBase64`, `Md5Base64`).
- **Exceptions:** `AzureBlobBridgeException`.

> **Interface Note:** `BlobServiceBridgeClient` inherits `BridgeClient<StorageClient>` over `Google.Cloud.Storage.V1.StorageClient` rather than subclassing `Azure.Storage.Blobs.BlobServiceClient`.

## Installing

Packages are versioned `0.5.2` and ready for local packing pending NuGet.org publication.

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
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Azure.BlobStorage --version 0.5.2 --source ./sdks/dotnet/nupkgs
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
var (crc64, md5) = await client.UploadBlockBlobAsync("my-gcs-bucket", "blobs/item.txt", data, "text/plain");

var lease = await client.AcquireLeaseAsync("my-gcs-bucket", "blobs/item.txt", durationSeconds: 30);
lease.Renew(45);
lease.Release();

// Stage 3 escape hatch to native GCS StorageClient
StorageClient gcs = client.NativeClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [Azure Blob Storage Bridge Spec](../../../../docs/specs/tier-1/09-azure-blob-storage.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

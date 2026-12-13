# CloudMigrationBridges.Aws.S3Advanced

> **Maturity: Preview (`0.5.0-preview.1`)** — `S3BridgeClient` currently exposes **only** `ValidateMultipartParts`, `ForAuditActor`, and `NativeClient` alongside `S3BridgeChecksums` (`Crc32Base64`, `Crc32CBase64`, `Crc64NvmeS3Base64`, `StripAwsChunkedEncoding`, `DecodeAwsChunked`). S3 object I/O operations (`PutObject`, `GetObject`, `DeleteObject`, `DeleteObjects`, `ListObjectsV2`, `GetBucketTagging`, and multipart upload execution) are **not yet wrapped** in .NET — use `client.NativeClient` (`Google.Cloud.Storage.V1.StorageClient`) or the Stage 1 Go `aws-s3-advanced` sidecar for full object operations.

Stage 2 .NET 8.0 **preview** wrapper (`0.5.0-preview.1`) for AWS S3 Advanced workloads backed by Google Cloud Storage (`Google.Cloud.Storage.V1`), providing CRC32/CRC32C/CRC64-NVME checksum helpers, `aws-chunked` decoding, multipart validation, and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Aws.S3Advanced`
- **Maturity / Version:** `Preview` (`0.5.0-preview.1`)
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Aws.S3Advanced`
- **Dependencies:** `Google.Cloud.Storage.V1`, `CloudMigrationBridges.Core`

## Key APIs

- **`S3BridgeClient : BridgeClient<StorageClient>`:** `CreateOfflineUnauthenticated`, `ValidateMultipartParts`, `ForAuditActor`, `NativeClient` (`StorageClient`).
- **Models & Exceptions:** `CompletedPartInfo(int PartNumber, string ETag, long Size)`, `S3BridgeException`.
- **`S3BridgeChecksums`:** `Crc32Base64`, `Crc32CBase64`, `Crc64NvmeS3Base64`, `StripAwsChunkedEncoding`, `DecodeAwsChunked`.

> **Interface Note:** `S3BridgeClient` inherits `BridgeClient<StorageClient>` over `Google.Cloud.Storage.V1.StorageClient` rather than implementing `AWSSDK.S3.IAmazonS3`.

## Installing

Packages are versioned `0.5.0-preview.1` (prerelease preview) and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Aws.S3Advanced/CloudMigrationBridges.Aws.S3Advanced.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Aws.S3Advanced --version 0.5.0-preview.1 --source ./sdks/dotnet/nupkgs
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
using CloudMigrationBridges.Aws.S3Advanced;
using CloudMigrationBridges.Core;
using Google.Cloud.Storage.V1;

using var client = new S3BridgeClient(StorageClient.Create(), SchemaMode.BilingualNative);

byte[] payload = System.Text.Encoding.UTF8.GetBytes("hello s3 bridge");
string crc32c = S3BridgeChecksums.Crc32CBase64(payload);
string crc64 = S3BridgeChecksums.Crc64NvmeS3Base64(payload);

client.ValidateMultipartParts([
    new CompletedPartInfo(1, "\"etag-1\"", S3BridgeClient.MinMpuPartBytes),
    new CompletedPartInfo(2, "\"etag-2\"", 1024)
]);

// Stage 3 escape hatch to native GCS StorageClient
StorageClient gcs = client.NativeClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [AWS S3 Advanced Bridge Spec](../../../../docs/specs/tier-1/10-aws-s3-advanced.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

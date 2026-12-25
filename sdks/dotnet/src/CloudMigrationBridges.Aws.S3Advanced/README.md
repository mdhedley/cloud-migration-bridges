# CloudMigrationBridges.Aws.S3Advanced

> **Maturity: GA (`0.5.2`)** — Full Stage 2 .NET 8.0 wrapper for AWS S3 Advanced backed by Google Cloud Storage (`Google.Cloud.Storage.V1`), exposing `PutObject`, `GetObject` (full & byte-range), `DeleteObject`, `DeleteObjects`, `ListObjectsV2`, `GetBucketTagging`, and 32-ary `CreateMultipartUpload`/`UploadPart`/`CompleteMultipartUpload` (sync & `Async`) alongside `S3BridgeChecksums` and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Aws.S3Advanced`
- **Maturity / Version:** `GA` (`0.5.2`)
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Aws.S3Advanced`
- **Dependencies:** `Google.Cloud.Storage.V1`, `CloudMigrationBridges.Core`

## Key APIs

- **`S3BridgeClient : BridgeClient<StorageClient>`:** `PutObject`/`PutObjectAsync`, `GetObject`/`GetObjectAsync`, `DeleteObject`/`DeleteObjectAsync`, `DeleteObjects`/`DeleteObjectsAsync`, `ListObjectsV2`/`ListObjectsV2Async`, `GetBucketTagging`/`GetBucketTaggingAsync`, `CreateMultipartUpload`/`CreateMultipartUploadAsync`, `UploadPart`/`UploadPartAsync`, `CompleteMultipartUpload`/`CompleteMultipartUploadAsync`, `ValidateMultipartParts`, `ForAuditActor`, `CreateOfflineUnauthenticated`, `NativeClient` (`StorageClient`).
- **Transport, Models & Exceptions:** `IGcsStorageTransport`, `CompletedPartInfo`, `S3PutObjectResult`, `S3GetObjectResult`, `S3DeleteObjectResult`, `S3DeleteObjectsResult`, `S3ListObjectsV2Result`, `S3GetBucketTaggingResult`, `S3CreateMultipartUploadResult`, `S3UploadPartResult`, `S3CompleteMultipartUploadResult`, `S3BridgeException`.
- **`S3BridgeChecksums`:** `Crc32Base64`, `Crc32CBase64`, `Crc64NvmeS3Base64`, `StripAwsChunkedEncoding`, `DecodeAwsChunked`.

> **Interface Note:** `S3BridgeClient` inherits `BridgeClient<StorageClient>` over `Google.Cloud.Storage.V1.StorageClient` rather than implementing `AWSSDK.S3.IAmazonS3`.

## Installing

Packages are versioned `0.5.2` and ready for local packing pending NuGet.org publication.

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
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Aws.S3Advanced --version 0.5.2 --source ./sdks/dotnet/nupkgs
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
using var scoped = client.ForAuditActor(new AuditActor { Actor = "worker@example.com", Reason = "ingest" });

byte[] payload = System.Text.Encoding.UTF8.GetBytes("hello s3 bridge");
var put = await scoped.PutObjectAsync("my-gcs-bucket", "events/hello.txt", payload, "text/plain", checksumAlgorithm: "CRC32C");
var fetched = await scoped.GetObjectAsync("my-gcs-bucket", "events/hello.txt", range: "bytes=0-4");

// Stage 3 escape hatch to native GCS StorageClient
StorageClient gcs = client.NativeClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [AWS S3 Advanced Bridge Spec](../../../../docs/specs/tier-1/10-aws-s3-advanced.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

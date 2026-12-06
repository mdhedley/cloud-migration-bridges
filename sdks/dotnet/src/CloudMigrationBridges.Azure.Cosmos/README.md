# CloudMigrationBridges.Azure.Cosmos

Stage 2 .NET 8.0 wrapper (`0.5.0`) for Azure Cosmos DB NoSQL and Azure Table API workloads backed by Google Cloud Firestore (`Google.Cloud.Firestore`), with Wasm SQL/OData/patch evaluation and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Azure.Cosmos`
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Azure.Cosmos`
- **Dependencies:** `Google.Cloud.Firestore` `3.10.0`, `Microsoft.Azure.Cosmos` `3.45.0`, `CloudMigrationBridges.Core`

## Key APIs

- **`GcpCosmosClient : Microsoft.Azure.Cosmos.CosmosClient`:** Drop-in `CosmosClient` subclass exposing `GetDatabase`, `GetContainer` (`GcpCosmosContainer : Container` supporting `CreateItemAsync`, `ReadItemAsync`, `UpsertItemAsync`, `ReplaceItemAsync`, `PatchItemAsync`, `DeleteItemAsync`, `ReadManyItemsAsync`, `GetItemQueryIterator<T>`, `CreateTransactionalBatch`, and `*StreamAsync`), `GetTableClient`, `WithAuditActor`, `ForAuditActor`, `Bridge`, `NativeClient` (`FirestoreDb`), and `Native<TNative>()`.
- **`CosmosBridgeClient : BridgeClient<FirestoreDb>`:** Lower-level proxy client exposing `CosmosDatabaseProxy`, `CosmosContainerProxy`, and `AzureTableProxy`.
- **Models & Exceptions:** `CosmosBridgeOptions`, `LargeItemOverflowMode`, `PatchOperation`, `CosmosBatchOp`, `CosmosCodec`, `CosmosBridgeException` (`CosmosBadRequestException`, `CosmosNotFoundException`, `CosmosConflictException`, `CosmosPreconditionFailedException`, `CosmosPayloadTooLargeException`, `CosmosBatchFailedException`).

## Installing

Packages are versioned `0.5.0` and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Azure.Cosmos/CloudMigrationBridges.Azure.Cosmos.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Azure.Cosmos --version 0.5.0 --source ./sdks/dotnet/nupkgs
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
using CloudMigrationBridges.Azure.Cosmos;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;
using Microsoft.Azure.Cosmos;

using CosmosClient client = new GcpCosmosClient(new CosmosBridgeOptions
{
    ProjectId = "my-gcp-project",
    DatabaseId = "(default)",
    SchemaMode = SchemaMode.BilingualNative
});

var gcpClient = (GcpCosmosClient)client;
using var scope = gcpClient.WithAuditActor(new AuditActor
{
    Actor = "catalog-api@example.com",
    Cloud = "azure",
    Reason = "upsert-product"
});

Container container = client.GetContainer("appdb", "products");
await container.UpsertItemAsync(
    new { id = "sku-42", tenant = "tenant-a", price = 19.99 },
    new PartitionKey("tenant-a"));

// Stage 3 escape hatch to native FirestoreDb
FirestoreDb firestore = gcpClient.NativeClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [Azure Cosmos DB Bridge Spec](../../../../docs/specs/tier-1/02-azure-cosmos-nosql.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

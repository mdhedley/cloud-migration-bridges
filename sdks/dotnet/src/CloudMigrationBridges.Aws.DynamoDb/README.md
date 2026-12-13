# CloudMigrationBridges.Aws.DynamoDb

> **Maturity: Preview (`0.5.0-preview.1`)** — `DynamoDbBridgeClient` currently exposes `PutItemAsync`, `GetItemAsync`, `DeleteItemAsync`, `ScanAsync`, `ExecutePartiQLAsync`, `TransactWritePutsAsync`, and Wasm expression/PartiQL helpers. `Query`, `UpdateItem`, `BatchGetItem`, and `BatchWriteItem` are **not yet wrapped** in .NET — use `client.NativeClient` (`Google.Cloud.Firestore.FirestoreDb`) or the Stage 1 Go `aws-dynamodb` sidecar for those operations.

Stage 2 .NET 8.0 **preview** wrapper (`0.5.0-preview.1`) for AWS DynamoDB workloads backed by Google Cloud Firestore (`Google.Cloud.Firestore`), with Wasm query/expression compilation and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Aws.DynamoDb`
- **Maturity / Version:** `Preview` (`0.5.0-preview.1`)
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Aws.DynamoDb`
- **Dependencies:** `Google.Cloud.Firestore`, `CloudMigrationBridges.Core`

## Key APIs

- **`DynamoDbBridgeClient : BridgeClient<FirestoreDb>`:** `PutItemAsync`, `GetItemAsync`, `DeleteItemAsync`, `ScanAsync`, `ExecutePartiQLAsync`, `TransactWritePutsAsync`, `CompileDdbExpression`, `CompilePartiQL`, `EvaluateConditionExpression`, `ForAuditActor`, `NativeClient` (`FirestoreDb`).
- **Models & Codec:** `DynamoDbBridgeOptions`, `DynamoAttributeValue` (`FromS`, `FromN`, `FromB`, `FromBool`, `FromNull`, `FromL`, `FromM`, `FromSs`, `FromNs`, `FromBs`), `TransactPutRequest`, `DynamoDbCodec`, `IDocumentStoreBackend`, `ITxContext`.
- **Exceptions:** `DynamoDbBridgeException`, `ValidationException`, `ConditionalCheckFailedException`, `TransactionCanceledException`, `IdempotentParameterMismatchException`.

> **Interface Note:** `DynamoDbBridgeClient` inherits `BridgeClient<FirestoreDb>` with idiomatic async methods rather than implementing `AWSSDK.DynamoDBv2.IAmazonDynamoDB`.

## Installing

Packages are versioned `0.5.0-preview.1` (prerelease preview) and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Aws.DynamoDb/CloudMigrationBridges.Aws.DynamoDb.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Aws.DynamoDb --version 0.5.0-preview.1 --source ./sdks/dotnet/nupkgs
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
using CloudMigrationBridges.Aws.DynamoDb;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;

var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
{
    ProjectId = "my-gcp-project",
    DatabaseId = "(default)",
    SchemaMode = SchemaMode.BilingualNative
});

using var scope = client.WithAuditActor(new AuditActor
{
    Actor = "orders-service@example.com",
    Cloud = "aws",
    Reason = "put-order"
});

var item = new Dictionary<string, DynamoAttributeValue>
{
    ["pk"] = DynamoAttributeValue.FromS("order#1001"),
    ["status"] = DynamoAttributeValue.FromS("OPEN")
};

await client.PutItemAsync(
    "orders",
    item,
    conditionExpression: "attribute_not_exists(pk)");

var fetched = await client.GetItemAsync(
    "orders",
    new Dictionary<string, DynamoAttributeValue>
    {
        ["pk"] = DynamoAttributeValue.FromS("order#1001")
    });

// Stage 3 escape hatch to native FirestoreDb
FirestoreDb firestore = client.NativeClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [AWS DynamoDB Bridge Spec](../../../../docs/specs/tier-1/01-aws-dynamodb.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

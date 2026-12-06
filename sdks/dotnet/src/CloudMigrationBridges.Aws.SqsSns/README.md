# CloudMigrationBridges.Aws.SqsSns

Stage 2 .NET 8.0 wrapper (`0.5.0`) for AWS SQS and SNS workloads backed by Google Cloud Pub/Sub (`Google.Cloud.PubSub.V1`), with Wasm SNS filter-policy evaluation, signed receipt codecs, and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Aws.SqsSns`
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Aws.SqsSns`
- **Dependencies:** `Google.Cloud.PubSub.V1` `3.21.0`, `CloudMigrationBridges.Core`

## Key APIs

- **`SqsBridgeClient : BridgeClient<PublisherServiceApiClient>`:** `NativeSubscriberClient`, `GetQueueUrl`, `SendMessageAsync`, `SendMessageBatchAsync`, `ReceiveMessageAsync`, `DeleteMessageAsync`, `ChangeMessageVisibilityAsync`, `PurgeQueue`, `ForAuditActor`.
- **`SnsBridgeClient : BridgeClient<PublisherServiceApiClient>`:** `PublishAsync`, `ForAuditActor`.
- **`SnsFilterPolicy`:** `MatchesFilterPolicy`, `CompilePubSubFilter` (backed by the embedded Wasm kernel).
- **Models, Codecs & Exceptions:** `SqsSnsBridgeOptions`, `IPubSubTransport`, `SqsMessageAttributeValue` (`FromString`, `FromNumber`, `FromBinary`), `SqsBatchEntry`, `SqsSendMessageResult`, `SqsReceivedMessage`, `ReceiptCodec`, `SqsMd5`, `SqsSnsBridgeException`.

> **Interface Note:** `SqsBridgeClient` and `SnsBridgeClient` inherit `BridgeClient<PublisherServiceApiClient>` with idiomatic async methods rather than implementing `AWSSDK.SQS.IAmazonSQS` or `AWSSDK.SimpleNotificationService.IAmazonSimpleNotificationService`.

## Installing

Packages are versioned `0.5.0` and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Aws.SqsSns/CloudMigrationBridges.Aws.SqsSns.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Aws.SqsSns --version 0.5.0 --source ./sdks/dotnet/nupkgs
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
using CloudMigrationBridges.Aws.SqsSns;
using CloudMigrationBridges.Core;
using Google.Cloud.PubSub.V1;

var options = new SqsSnsBridgeOptions
{
    ProjectId = "my-gcp-project",
    SchemaMode = SchemaMode.BilingualNative
};

using var sqs = new SqsBridgeClient(options);
using var sns = new SnsBridgeClient(options);

string queueUrl = sqs.GetQueueUrl("orders");
await sqs.SendMessageAsync(
    queueUrl,
    """{"orderId":"1001"}""",
    new Dictionary<string, SqsMessageAttributeValue>
    {
        ["event"] = SqsMessageAttributeValue.FromString("order.created")
    });

// Evaluate an SNS filter policy locally via the embedded Wasm kernel
bool matches = SnsFilterPolicy.MatchesFilterPolicy(
    """{"event":["order.created"]}""",
    new Dictionary<string, SqsMessageAttributeValue>
    {
        ["event"] = SqsMessageAttributeValue.FromString("order.created")
    });

// Stage 3 escape hatch to native Pub/Sub publisher & subscriber clients
PublisherServiceApiClient publisher = sqs.NativeClient;
SubscriberServiceApiClient subscriber = sqs.NativeSubscriberClient;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [AWS SQS & SNS Bridge Spec](../../../../docs/specs/tier-1/03-aws-sqs-sns.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

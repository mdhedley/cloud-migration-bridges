# CloudMigrationBridges.Azure.ServiceBus

Stage 2 .NET 8.0 wrapper (`0.5.0`) for Azure Service Bus and Azure Queue Storage workloads backed by Google Cloud Pub/Sub (`Google.Cloud.PubSub.V1`), with Wasm SQL-92 rule/filter evaluation, correlation filters, mixed-endian .NET `Guid` delivery tags, and 4-layer audit attribution.

- **Package ID:** `CloudMigrationBridges.Azure.ServiceBus`
- **Target Framework:** `net8.0`
- **Namespace:** `CloudMigrationBridges.Azure.ServiceBus`
- **Dependencies:** `Google.Cloud.PubSub.V1` `3.21.0`, `CloudMigrationBridges.Core`

## Key APIs

- **`ServiceBusClient : BridgeClient<PublisherServiceApiClient>`:** `NativeSubscriber`, `EnsureQueueAsync`, `CreateSender`, `CreateReceiver`, `ForAuditActor`.
- **`ServiceBusSender` & `ServiceBusReceiver`:** `SendMessagesAsync`, `ReceiveMessagesAsync`, `CompleteMessageAsync`, `AbandonMessageAsync`, `DeadLetterMessageAsync`, `RenewMessageLockAsync`.
- **`QueueClient : BridgeClient<PublisherServiceApiClient>`:** Azure Queue Storage wrapper with `CreateAsync`, `SendMessageAsync`, `ReceiveMessagesAsync`, `UpdateMessageAsync`, `DeleteMessageAsync`, `ForAuditActor`.
- **`ServiceBusRuleEvaluator`:** `MatchesSqlFilter`, `EvalSqlFilterBatch`, `MatchesCorrelationFilter`, `MatchesRule`, `ApplyRuleAction`, `CompileSqlFilterToPubSub`, `CompileCorrelationFilterToPubSub`, `CompileRuleToPubSub`.
- **Models, Codecs & Exceptions:** `ServiceBusMessage`, `ServiceBusReceivedMessage`, `QueueMessage`, `CorrelationFilter`, `ServiceBusRuleDefinition`, `DotNetGuidCodec`, `IPubSubTransport`, `ServiceBusBridgeException`.

> **Interface Note:** `ServiceBusClient` and `QueueClient` mirror Azure naming and inherit `BridgeClient<PublisherServiceApiClient>` rather than subclassing `Azure.Messaging.ServiceBus.ServiceBusClient` or `Azure.Storage.Queues.QueueClient`.

## Installing

Packages are versioned `0.5.0` and ready for local packing pending NuGet.org publication.

### Git Checkout + Project Reference

```bash
git clone https://github.com/mdhedley/cloud-migration-bridges.git
dotnet add path/to/YourApp.csproj reference \
  path/to/cloud-migration-bridges/sdks/dotnet/src/CloudMigrationBridges.Azure.ServiceBus/CloudMigrationBridges.Azure.ServiceBus.csproj
```

### Local NuGet Feed (`dotnet pack`)

```bash
cd sdks/dotnet
dotnet pack CloudMigrationBridges.sln --configuration Release --output ./nupkgs
dotnet add path/to/YourApp.csproj package CloudMigrationBridges.Azure.ServiceBus --version 0.5.0 --source ./sdks/dotnet/nupkgs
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
using CloudMigrationBridges.Azure.ServiceBus;
using CloudMigrationBridges.Core;
using Google.Cloud.PubSub.V1;

using var sb = new ServiceBusClient(projectId: "my-gcp-project");
await sb.EnsureQueueAsync("orders");

var sender = sb.CreateSender("orders");
var msg = new ServiceBusMessage("""{"orderId":"1001"}""")
{
    Subject = "order.created",
    CorrelationId = "corr-1001"
};
await sender.SendMessagesAsync([msg]);

// Evaluate a Service Bus SQL-92 filter via the embedded Wasm kernel
bool match = ServiceBusRuleEvaluator.MatchesSqlFilter(
    "sys.Label = 'order.created'",
    msg);

// Stage 3 escape hatch to native Pub/Sub clients
PublisherServiceApiClient publisher = sb.NativeClient;
SubscriberServiceApiClient subscriber = sb.NativeSubscriber;
```

## Related Documentation

- [.NET Stage 2 SDK Workspace](../../README.md)
- [Azure Service Bus & Queues Bridge Spec](../../../../docs/specs/tier-1/04-azure-servicebus-queues.md)
- [Three-Stage Evolution Model](../../../../docs/architecture/02-three-stage-evolution-model.md)
- [Identity and Audit Architecture](../../../../docs/architecture/06-identity-and-audit-architecture.md)

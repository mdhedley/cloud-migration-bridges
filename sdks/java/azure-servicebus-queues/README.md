# `io.github.mdhedley:azure-servicebus-queues`

Java 21+ Stage 2 Tier-A compatibility wrappers (`0.5.0`) for Azure Service Bus and Azure Queue Storage backed by Google Cloud Pub/Sub (`com.google.cloud:google-cloud-pubsub`), with Wasm SQL/correlation rule evaluation, mixed-endian `.NET` `Guid` lock tokens, and 4-layer audit attribution.

- **Local Maven Coordinate:** `io.github.mdhedley:azure-servicebus-queues:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:azure-servicebus-queues`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.azure.servicebus`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-pubsub`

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
    <artifactId>azure-servicebus-queues</artifactId>
    <version>0.5.0</version>
</dependency>
```

JitPack (`https://jitpack.io`):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>azure-servicebus-queues</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Packages & Key APIs

- **`GcpServiceBusClient extends BridgeClient<TopicAdminClient> implements AutoCloseable`:**
  - `builder()`: `.projectId(...)`, `.schemaMode(...)`, `.boundAuditActor(...)`, `.topicAdminClient(...)`, `.subscriberStub(...)`, `.channel(...)`, `.endpointHost(host, plaintext)`, `.credentials(...)`, `.retrySettings(...)`, `.build()`.
  - Operations: `ensureQueue(queueName, requiresSession)`, `createSender(queueOrTopicName)` -> `Sender.sendMessages(...)`, `createReceiver(...)` -> `Receiver` (`receiveMessages`, `completeMessage`, `abandonMessage`, `deadLetterMessage`, `renewMessageLock`), `clampAckDeadline`.
  - Audit & Escape Hatch: `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` (`TopicAdminClient`), `nativeSubscriber()` (`SubscriberStub`).
- **`GcpQueueClient extends BridgeClient<TopicAdminClient> implements AutoCloseable`:**
  - `builder()`: `.projectId(...)`, `.accountName(...)`, `.queueName(...)`, `.schemaMode(...)`, `.boundAuditActor(...)`, `.build()`.
  - Operations: `createQueue()`, `sendMessage`, `receiveMessages`, `updateMessage`, `deleteMessage`, `nativeSubscriber()`.
- **Models & Rules:** `ServiceBusMessage`, `ServiceBusReceivedMessage`, `ServiceBusRuleEvaluator` (`matchesSqlFilter`, `matchesCorrelationFilter`, `matchesRule`, `evalSqlFilterBatch`, `applyRuleAction`, `compileSqlFilterToPubSub`, `compileCorrelationFilterToPubSub`), `DotNetGuid` (`toBytes`, `fromBytes`), `ServiceBusBridgeException`.

## Usage Example

```java
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.DotNetGuid;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.GcpQueueClient;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.GcpServiceBusClient;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.ServiceBusMessage;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.ServiceBusReceivedMessage;
import io.github.mdhedley.cloudmigrationbridges.azure.servicebus.ServiceBusRuleEvaluator;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.util.List;
import java.util.UUID;

try (GcpServiceBusClient sb = GcpServiceBusClient.builder()
        .projectId("my-gcp-project")
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build();
     GcpQueueClient queue = GcpQueueClient.builder()
        .projectId("my-gcp-project")
        .accountName("storageacct")
        .queueName("jobs")
        .build()) {

    AuditActor actor = AuditActor.builder()
            .actor("fulfillment-svc@example.com")
            .cloud("azure")
            .reason("process-order")
            .build();

    try (AuditScope scope = sb.withAuditActor(actor)) {
        sb.ensureQueue("orders", false);
        GcpServiceBusClient.Sender sender = sb.createSender("orders");
        sender.sendMessages(List.of(
                ServiceBusMessage.builder("{\"orderId\":\"1001\"}")
                        .applicationProperty("priority", "high")
                        .build()));

        GcpServiceBusClient.Receiver receiver = sb.createReceiver("orders");
        List<ServiceBusReceivedMessage> messages = receiver.receiveMessages(10);
        for (ServiceBusReceivedMessage msg : messages) {
            receiver.completeMessage(msg);
        }

        queue.createQueue();
        queue.sendMessage("background-job-payload");
    }

    String pubSubFilter = ServiceBusRuleEvaluator.compileSqlFilterToPubSub("priority = 'high'");
    byte[] guidBytes = DotNetGuid.toBytes(UUID.randomUUID());

    // Stage 3 escape hatches to native Pub/Sub clients
    TopicAdminClient publisher = sb.nativeClient();
    SubscriberStub subscriber = sb.nativeSubscriber();
}
```

## Architecture & Configuration

- **Wasm-Kernel-Backed:** `ServiceBusRuleEvaluator` evaluates SQL filters, rule actions, and Pub/Sub subscription filter compilation inside `bridge-kernel.wasm` via `io.github.mdhedley:core`.
- **Environment Variables:** `PUBSUB_EMULATOR_HOST`, `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `BRIDGE_WASM_ENGINE`.

## Build & Test

```bash
cd sdks/java
mvn -B -pl azure-servicebus-queues -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Java Core Runtime (`core`)](../core/README.md)
- [Azure Service Bus & Queues Bridge Spec](../../../docs/specs/tier-1/04-azure-servicebus-queues.md)
- [Azure Service Bus & Queues Golden Vectors](../../../conformance/vectors/tier-a/azure-servicebus-queues.golden.json)

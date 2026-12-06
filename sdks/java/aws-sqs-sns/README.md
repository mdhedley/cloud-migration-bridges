# `io.github.mdhedley:aws-sqs-sns`

Java 21+ Stage 2 Tier-A compatibility wrappers (`0.5.0`) for AWS SQS and SNS backed by Google Cloud Pub/Sub (`com.google.cloud:google-cloud-pubsub`), with Wasm SNS filter-policy evaluation/compilation and 4-layer audit attribution.

- **Local Maven Coordinate:** `io.github.mdhedley:aws-sqs-sns:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:aws-sqs-sns`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.aws.sqssns`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-pubsub`, `com.fasterxml.jackson.core:jackson-databind`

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
    <artifactId>aws-sqs-sns</artifactId>
    <version>0.5.0</version>
</dependency>
```

JitPack (`https://jitpack.io`):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>aws-sqs-sns</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Packages & Key APIs

- **`GcpSqsClient extends BridgeClient<TopicAdminClient> implements AutoCloseable`:**
  - `builder()`: `.projectId(...)`, `.schemaMode(...)`, `.boundAuditActor(...)`, `.topicAdminClient(...)`, `.subscriberStub(...)`, `.channel(...)`, `.endpointHost(host, plaintext)`, `.credentials(...)`, `.retrySettings(...)`, `.receiptSecret(...)`, `.endpointBaseUrl(...)`, `.build()`.
  - Operations: `getQueueUrl`, `sendMessage`, `sendMessageBatch`, `receiveMessage`, `deleteMessage`, `changeMessageVisibility`, `purgeQueue`, `forAuditActor`, `nativeClient()` (`TopicAdminClient`), `nativeSubscriber()` (`SubscriberStub`).
- **`GcpSnsClient extends BridgeClient<TopicAdminClient> implements AutoCloseable`:**
  - `builder()`: `.projectId(...)`, `.schemaMode(...)`, `.boundAuditActor(...)`, `.topicAdminClient(...)`, `.channel(...)`, `.endpointHost(...)`, `.credentials(...)`, `.retrySettings(...)`, `.build()`.
  - Operations: `publish(topicArn, message, subject, messageAttributes, messageGroupId)`, `forAuditActor`, `nativeClient()` (`TopicAdminClient`).
- **Helpers & Filter Policies:** `MessageAttributeValue` (`ofString`, `ofNumber`, `ofBinary`), `SnsFilterPolicy` (`matchesFilterPolicy`, `matchesFilterPolicyBatch`, `compilePubSubFilter`), `ReceiptCodec`, `SqsMd5`, `SqsSnsBridgeException`.

## Usage Example

```java
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.GcpSnsClient;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.GcpSqsClient;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.MessageAttributeValue;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SnsFilterPolicy;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.util.List;
import java.util.Map;

try (GcpSqsClient sqs = GcpSqsClient.builder()
        .projectId("my-gcp-project")
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build();
     GcpSnsClient sns = GcpSnsClient.builder()
        .projectId("my-gcp-project")
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build()) {

    AuditActor actor = AuditActor.builder()
            .actor("checkout-svc@example.com")
            .cloud("aws")
            .reason("publish-order-event")
            .build();

    try (AuditScope scope = sqs.withAuditActor(actor)) {
        String queueUrl = sqs.getQueueUrl("orders-queue");
        sqs.sendMessage(
                queueUrl,
                "{\"orderId\":\"1001\"}",
                Map.of("tier", MessageAttributeValue.ofString("gold")),
                null,
                null,
                0);

        List<GcpSqsClient.ReceivedSqsMessage> received = sqs.receiveMessage(
                queueUrl, 5, 30, 0, List.of("All"), List.of("All"));
        for (GcpSqsClient.ReceivedSqsMessage msg : received) {
            sqs.deleteMessage(queueUrl, msg.receiptHandle());
        }

        sns.publish(
                "arn:aws:sns:us-east-1:000000000000:order-events",
                "{\"status\":\"shipped\"}",
                "order-shipped",
                Map.of("region", MessageAttributeValue.ofString("us-east")),
                null);
    }

    String pubSubFilter = SnsFilterPolicy.compilePubSubFilter(
            "{\"region\":[\"us-east\",\"us-west\"]}");
    boolean matched = SnsFilterPolicy.matchesFilterPolicy(
            "{\"region\":[\"us-east\"]}",
            Map.of("region", MessageAttributeValue.ofString("us-east")),
            "",
            "MessageAttributes");

    // Stage 3 escape hatches to native Pub/Sub clients
    TopicAdminClient publisher = sqs.nativeClient();
    SubscriberStub subscriber = sqs.nativeSubscriber();
}
```

## Architecture & Configuration

- **Wasm-Kernel-Backed:** `SnsFilterPolicy` delegates filter matching and Pub/Sub subscription filter compilation to `bridge-kernel.wasm` via `io.github.mdhedley:core`.
- **Environment Variables:** `PUBSUB_EMULATOR_HOST`, `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `BRIDGE_WASM_ENGINE`.

## Build & Test

```bash
cd sdks/java
mvn -B -pl aws-sqs-sns -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Java Core Runtime (`core`)](../core/README.md)
- [AWS SQS & SNS Bridge Spec](../../../docs/specs/tier-1/03-aws-sqs-sns.md)
- [AWS SQS & SNS Golden Vectors](../../../conformance/vectors/tier-a/aws-sqs-sns.golden.json)

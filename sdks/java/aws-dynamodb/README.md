# `io.github.mdhedley:aws-dynamodb`

Java 21+ Stage 2 Tier-A compatibility wrapper (`0.5.0`) for AWS DynamoDB workloads backed by Google Cloud Firestore (`com.google.cloud:google-cloud-firestore`), with embedded Wasm expression/PartiQL evaluation and 4-layer audit attribution.

- **Local Maven Coordinate:** `io.github.mdhedley:aws-dynamodb:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:aws-dynamodb`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.aws.dynamodb`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-firestore`, `com.fasterxml.jackson.core:jackson-databind`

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
    <artifactId>aws-dynamodb</artifactId>
    <version>0.5.0</version>
</dependency>
```

JitPack (`https://jitpack.io`):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>aws-dynamodb</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Packages & Key APIs

- **`DynamoDbBridgeClient extends BridgeClient<Firestore> implements AutoCloseable`:**
  - `builder()`: `.projectId(...)`, `.databaseId(...)`, `.schemaMode(...)`, `.firestore(...)`, `.backend(...)`, `.strictItemLimit(...)`, `.emulatorHost(...)`, `.build()`.
  - Operations: `putItem(...)`, `getItem(...)`, `deleteItem(...)`, `transactWritePuts(List<TransactPut>, clientRequestToken)`, `queryItems(...)`, `executePartiQL(...)`.
  - Audit & Escape Hatch: `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` / `nativeClient(Firestore.class)`.
- **Models & Codec:** `DynamoAttributeValue` (`fromS`, `fromN`, `fromB`, `fromBool`, `fromNul`, `fromL`, `fromM`, `fromSs`, `fromNs`, `fromBs`, `toWireMap`, `fromWireMap`), `DynamoDbCodec` (`encodeDocKeyComponent`, `encodeOrderedStringKey`, `encodeElen`, `validateItemSize`, `itemToDocumentFields`, `documentFieldsToItem`).
- **Exceptions:** `DynamoDbBridgeException` (`ValidationException`, `ConditionalCheckFailedException`, `TransactionCanceledException`, `IdempotentParameterMismatchException`).

## Usage Example

```java
import com.google.cloud.firestore.Firestore;
import io.github.mdhedley.cloudmigrationbridges.aws.dynamodb.DynamoAttributeValue;
import io.github.mdhedley.cloudmigrationbridges.aws.dynamodb.DynamoDbBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.util.List;
import java.util.Map;

try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
        .projectId("my-gcp-project")
        .databaseId("(default)")
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build()) {

    AuditActor actor = AuditActor.builder()
            .actor("orders-svc@example.com")
            .cloud("aws")
            .reason("put-order")
            .build();

    try (AuditScope scope = client.withAuditActor(actor)) {
        client.putItem(
                "orders",
                Map.of(
                        "pk", DynamoAttributeValue.fromS("order#1001"),
                        "status", DynamoAttributeValue.fromS("OPEN")),
                "attribute_not_exists(pk)");

        Map<String, DynamoAttributeValue> item = client.getItem(
                "orders",
                Map.of("pk", DynamoAttributeValue.fromS("order#1001")));

        List<Map<String, DynamoAttributeValue>> matched = client.queryItems(
                "orders",
                "pk = :pk",
                "#s = :open",
                Map.of("#s", "status"),
                Map.of(
                        ":pk", DynamoAttributeValue.fromS("order#1001"),
                        ":open", DynamoAttributeValue.fromS("OPEN")),
                null,
                null);

        List<Map<String, DynamoAttributeValue>> partiql = client.executePartiQL(
                "SELECT * FROM \"orders\" WHERE pk = ?",
                List.of(DynamoAttributeValue.fromS("order#1001")),
                null,
                null);
    }

    // Stage 3 escape hatch to native Firestore
    Firestore firestore = client.nativeClient(Firestore.class);
}
```

## Architecture & Configuration

- **Wasm-Kernel-Backed:** Condition expressions, `queryItems` filters (`ddb-expr`), and `executePartiQL` (`ddb-partiql`) compile and evaluate in the shared `bridge-kernel.wasm` via `io.github.mdhedley:core`.
- **Environment Variables:** `FIRESTORE_EMULATOR_HOST`, `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `BRIDGE_WASM_ENGINE`, `BRIDGE_MAX_RESIDUAL_SCAN_DOCS`.

## Build & Test

```bash
cd sdks/java
mvn -B -pl aws-dynamodb -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Java Core Runtime (`core`)](../core/README.md)
- [AWS DynamoDB Bridge Spec](../../../docs/specs/tier-1/01-aws-dynamodb.md)
- [AWS DynamoDB Golden Vectors](../../../conformance/vectors/tier-a/aws-dynamodb.golden.json)

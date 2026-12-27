# `io.github.mdhedley:aws-dynamodb`

Java 21+ Stage 2 **GA** Tier-A compatibility wrapper (`0.5.2`) for AWS DynamoDB workloads backed by Google Cloud Firestore (`com.google.cloud:google-cloud-firestore`), with embedded Wasm expression/PartiQL evaluation, host `UpdateExpression` engine, GSI/LSI shadow index maintenance, and 4-layer audit attribution.

- **Local Maven Coordinate:** `io.github.mdhedley:aws-dynamodb:0.5.2`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:aws-dynamodb`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.aws.dynamodb`
- **Dependencies:** `io.github.mdhedley:core`, `com.google.cloud:google-cloud-firestore`, `com.fasterxml.jackson.core:jackson-databind`

## Installation

Install all modules locally into `~/.m2` (recommended for pre-release `0.5.2`):

```bash
cd sdks/java
mvn -B -DskipTests install
```

Maven (`pom.xml`):

```xml
<dependency>
    <groupId>io.github.mdhedley</groupId>
    <artifactId>aws-dynamodb</artifactId>
    <version>0.5.2</version>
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
  - `builder()`: `.projectId(...)`, `.databaseId(...)`, `.schemaMode(...)`, `.firestore(...)`, `.backend(...)`, `.strictItemLimit(...)`, `.emulatorHost(...)`, `.tableSchema(...)`, `.tableSchemas(...)`, `.build()`.
  - Operations: `putItem(...)`, `getItem(...)`, `deleteItem(...)`, `updateItem(...)` (`SET`/`REMOVE`/`ADD`/`DELETE`, `ConditionExpression`, `ReturnValues` `NONE`/`ALL_OLD`/`UPDATED_OLD`/`ALL_NEW`/`UPDATED_NEW`), `transactWritePuts(List<TransactPut>, clientRequestToken)`, `queryItems(...)`, `queryPage(...)`, `scan(...)`, `scanPage(...)`, `executePartiQL(...)`, `setTableSchema(...)`.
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

        Map<String, DynamoAttributeValue> updated = client.updateItem(
                "orders",
                Map.of("pk", DynamoAttributeValue.fromS("order#1001")),
                "SET #s = :paid ADD retryCount :one",
                "attribute_exists(pk) AND #s = :open",
                Map.of("#s", "status"),
                Map.of(
                        ":open", DynamoAttributeValue.fromS("OPEN"),
                        ":paid", DynamoAttributeValue.fromS("PAID"),
                        ":one", DynamoAttributeValue.fromN("1")),
                "ALL_NEW");

        List<Map<String, DynamoAttributeValue>> matched = client.queryItems(
                "orders",
                "pk = :pk",
                "#s = :paid",
                Map.of("#s", "status"),
                Map.of(
                        ":pk", DynamoAttributeValue.fromS("order#1001"),
                        ":paid", DynamoAttributeValue.fromS("PAID")),
                null,
                null);

        DynamoDbBridgeClient.QueryResult scannedPage = client.scanPage(
                "orders",
                "#s = :paid",
                null,
                Map.of("#s", "status"),
                Map.of(":paid", DynamoAttributeValue.fromS("PAID")),
                null,
                null,
                null,
                25,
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

- **Wasm-Kernel-Backed & Host `UpdateExpression`:** Condition expressions, `queryItems` / `queryPage` / `scan` / `scanPage` filters (`ddb-expr`), and `executePartiQL` (`ddb-partiql`) compile and evaluate in the shared `bridge-kernel.wasm` via `io.github.mdhedley:core`; `updateItem` combines transactional Firestore RMW with host `UpdateExpression` evaluation, Wasm `ConditionExpression` checks, and sparse GSI/LSI shadow index maintenance (`__idx__<table>__<index>`) when `tableSchema` is configured.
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

# `io.github.mdhedley:azure-cosmos-nosql`

Java 21+ Stage 2 Tier-A compatibility wrapper (`0.5.0`) for Azure Cosmos DB (NoSQL API & Table API) backed by Google Cloud Firestore (`com.google.cloud:google-cloud-firestore`), with Wasm Cosmos SQL / JSON Patch / Table OData evaluation and 4-layer audit attribution.

- **Local Maven Coordinate:** `io.github.mdhedley:azure-cosmos-nosql:0.5.0`
- **JitPack Coordinate:** `com.github.mdhedley.cloud-migration-bridges:azure-cosmos-nosql`
- **Java Package:** `io.github.mdhedley.cloudmigrationbridges.azure.cosmos`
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
    <artifactId>azure-cosmos-nosql</artifactId>
    <version>0.5.0</version>
</dependency>
```

JitPack (`https://jitpack.io`):

```xml
<dependency>
    <groupId>com.github.mdhedley.cloud-migration-bridges</groupId>
    <artifactId>azure-cosmos-nosql</artifactId>
    <version>main-SNAPSHOT</version>
</dependency>
```

## Packages & Key APIs

- **`CosmosBridgeClient extends BridgeClient<Firestore> implements AutoCloseable`:**
  - `builder()`: `.projectId(...)`, `.databaseId(...)`, `.schemaMode(...)`, `.firestore(...)`, `.backend(...)`, `.overflowMode(...)`, `.strictLimit(...)`, `.emulatorHost(...)`, `.build()`.
  - NoSQL API: `getDatabase(dbId)` -> `DatabaseProxy.getContainer(containerId)` -> `ContainerProxy` (`createItem`, `upsertItem`, `readItem`, `replaceItem`, `patchItem`, `deleteItem`, `queryItems`, `executeTransactionalBatch`), `BatchOp`.
  - Table API: `getTableClient(tableName)` -> `TableProxy` (`createEntity`, `getEntity`, `queryEntities`, `submitTransaction`).
  - Audit & Escape Hatch: `withAuditActor(...)`, `forAuditActor(...)`, `nativeClient()` (`Firestore`).
- **Codec & Exceptions:** `CosmosCodec` (`PatchOp.of(...)`, `PatchOp.move(...)`, `cosmosDocId`, `tableDocId`, `formatCosmosEtag`, `formatAzureTableEtag`, `executeCosmosSql`, `applyPatch`), `CosmosBridgeException` (`NotFoundException`, `ConflictException`, `PreconditionFailedException`, `BadRequestException`, `PayloadTooLargeException`, `BatchFailedException`).

## Usage Example

```java
import com.google.cloud.firestore.Firestore;
import io.github.mdhedley.cloudmigrationbridges.azure.cosmos.CosmosBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.azure.cosmos.CosmosCodec;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.util.List;
import java.util.Map;

try (CosmosBridgeClient client = CosmosBridgeClient.builder()
        .projectId("my-gcp-project")
        .schemaMode(SchemaMode.BILINGUAL_NATIVE)
        .build()) {

    AuditActor actor = AuditActor.builder()
            .actor("catalog-svc@example.com")
            .cloud("azure")
            .reason("update-order")
            .build();

    try (AuditScope scope = client.withAuditActor(actor)) {
        CosmosBridgeClient.ContainerProxy container =
                client.getDatabase("shop").getContainer("orders");

        container.createItem(
                Map.of("id", "ord-1", "pk", "cust-42", "status", "open"),
                "cust-42");

        container.patchItem(
                "ord-1",
                "cust-42",
                List.of(CosmosCodec.PatchOp.of("replace", "/status", "shipped")),
                null,
                null);

        List<Object> rows = container.queryItems(
                "SELECT * FROM c WHERE c.status = @status",
                Map.of("@status", "shipped"),
                "cust-42");

        CosmosBridgeClient.TableProxy table = client.getTableClient("metrics");
        table.createEntity(Map.of("PartitionKey", "us", "RowKey", "r1", "Count", 5));
    }

    // Stage 3 escape hatch to native Firestore
    Firestore firestore = client.nativeClient();
}
```

## Architecture & Configuration

- **Wasm-Kernel-Backed:** Cosmos SQL queries (`cosmos-sql`), JSON Patch evaluation (`cosmos-patch`), and Table API OData filters (`table-odata`) compile and execute inside `bridge-kernel.wasm` via `io.github.mdhedley:core`.
- **Environment Variables:** `FIRESTORE_EMULATOR_HOST`, `SCHEMA_MODE` (`BILINGUAL_NATIVE` | `STRICT_ENVELOPE`), `BRIDGE_WASM_ENGINE`, `BRIDGE_MAX_RESIDUAL_SCAN_DOCS`.

## Build & Test

```bash
cd sdks/java
mvn -B -pl azure-cosmos-nosql -am test
```

## References

- [Java Stage 2 SDK Workspace](../README.md)
- [Java Core Runtime (`core`)](../core/README.md)
- [Azure Cosmos NoSQL Bridge Spec](../../../docs/specs/tier-1/02-azure-cosmos-nosql.md)
- [Azure Cosmos NoSQL Golden Vectors](../../../conformance/vectors/tier-a/azure-cosmos-nosql.golden.json)

# @cloud-migration-bridges/azure-cosmos-nosql

Stage 2 source-compatible Azure Cosmos DB NoSQL (`@azure/cosmos`) and Azure Table Storage (`@azure/data-tables`) TypeScript wrapper backed directly by Cloud Firestore (`@google-cloud/firestore`) with Wasm-evaluated Cosmos SQL, OData, and JSON Patch parity.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build & pack
cd ../..
pnpm install --frozen-lockfile
pnpm run build
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/azure-cosmos-nosql pack --pack-destination /tmp/cmb-ts-tarballs

# Once published to npm:
pnpm add @cloud-migration-bridges/azure-cosmos-nosql
```

## Quick Start

```ts
import { SchemaMode } from "@cloud-migration-bridges/core";
import {
  CosmosClient,
  GcpTableClient,
} from "@cloud-migration-bridges/azure-cosmos-nosql";

// 1. Cosmos DB NoSQL API
const cosmos = new CosmosClient({
  projectId: "my-gcp-project",
  schemaMode: SchemaMode.BILINGUAL_NATIVE,
});
const container = cosmos.database("shop").container("orders");

await container.withAuditActor({ actor: "storefront", oid: "svc-store" }, async () => {
  await container.items.upsert({ id: "ord-1", pk: "cust-42", total: 99.5, status: "OPEN" }, "cust-42");

  const { resource } = await container.item("ord-1", "cust-42").read();
  console.log("Read:", resource);

  const { resources } = await container.items
    .query(
      {
        query: "SELECT * FROM c WHERE c.status = @status",
        parameters: [{ name: "@status", value: "OPEN" }],
      },
      "cust-42",
    )
    .fetchAll();
  console.log("Queried:", resources);

  await container.item("ord-1", "cust-42").patch([
    { op: "replace", path: "/status", value: "PAID" },
  ]);
});

// 2. Azure Table API
const tableClient = new GcpTableClient("sessions", { projectId: "my-gcp-project" });
await tableClient.createEntity({ partitionKey: "tenant-1", rowKey: "sess-9", role: "editor" });
const matches = await tableClient.queryEntities("PartitionKey eq 'tenant-1'");
console.log("Table rows:", matches.length);

// Stage 3 escape hatch to @google-cloud/firestore:
const firestore = cosmos.native;
console.log("Firestore database:", firestore.databaseId);
```

## Key Exports & Features

- **Cosmos Clients:** `GcpCosmosClient` (exported also as `CosmosClient`), `GcpDatabase`, `GcpContainer` (`.items.{create,upsert,batch,query}` and `.item(id, partitionKey).{read,replace,patch,delete}`), `CosmosBridgeOptions`, `CosmosQuerySpec`, `CosmosBatchOperation`.
- **Table Clients:** `GcpTableClient` (exported also as `TableClient` — `createEntity`, `getEntity`, `queryEntities`, `submitTransaction`), `TableClientOptions`, `TableEntity`, `TableQueryOptions`.
- **Wasm Query & Patch Parity:** Cosmos SQL (`cosmos-sql`), Table OData (`table-odata`), and conditional Cosmos JSON Patch execute via `@cloud-migration-bridges/core`'s embedded `bridge-kernel.wasm`.
- **Codecs & Errors:** `cosmosDocId`, `tableDocId`, `encodeCosmosDocumentWithOverflow` (`AUTO_CHUNK` overflow documents), `applyCosmosPatch`, `executeCosmosSql`, `parseJsonPreservingUnsafeBigInt`, `stringifyJsonWithBigInt`, `CosmosBridgeError` subclasses, `TableBridgeError`.
- **`.native` & Audit:** Inherits `BridgeClient<Firestore>` (`client.native`, `withAuditActor`, `forAuditActor`, `SchemaMode`).

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/azure-cosmos-nosql typecheck
pnpm --filter @cloud-migration-bridges/azure-cosmos-nosql test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`conformance/vectors/tier-a/azure-cosmos-nosql.golden.json`](../../../../conformance/vectors/tier-a/azure-cosmos-nosql.golden.json)
- [`docs/specs/tier-1/02-azure-cosmos-nosql.md`](../../../../docs/specs/tier-1/02-azure-cosmos-nosql.md)

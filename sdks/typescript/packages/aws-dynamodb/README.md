# @cloud-migration-bridges/aws-dynamodb

Stage 2 source-compatible AWS DynamoDB (`@aws-sdk/client-dynamodb` and `@aws-sdk/lib-dynamodb`) TypeScript wrapper backed directly by Cloud Firestore (`@google-cloud/firestore`) with embedded Wasm query/expression parity and 4-layer audit attribution.

## Installation

See [`sdks/typescript/README.md`](../../README.md#consumer-installation) for workspace, `pnpm pack` tarball, and `file:` + `overrides` consumer installation flows.

```bash
# In-repo workspace build & pack
cd ../..
pnpm install --frozen-lockfile
pnpm run build
pnpm --dir packages/core pack --pack-destination /tmp/cmb-ts-tarballs
pnpm --dir packages/aws-dynamodb pack --pack-destination /tmp/cmb-ts-tarballs

# Once published to npm:
pnpm add @cloud-migration-bridges/aws-dynamodb
```

## Quick Start

```ts
import { SchemaMode } from "@cloud-migration-bridges/core";
import {
  DynamoDBBridgeClient,
  DynamoDBBridgeDocumentClient,
  GetCommand,
  GetItemCommand,
  PutCommand,
  PutItemCommand,
  QueryCommand,
} from "@cloud-migration-bridges/aws-dynamodb";

// 1. Low-level AttributeValue client
const ddb = new DynamoDBBridgeClient({
  projectId: "my-gcp-project",
  schemaMode: SchemaMode.BILINGUAL_NATIVE,
});

await ddb.withAuditActor({ actor: "checkout-svc", oid: "svc-checkout" }, async () => {
  await ddb.send(
    new PutItemCommand({
      TableName: "Orders",
      Item: { PK: { S: "ORDER#1001" }, SK: { S: "META" }, Total: { N: "42.50" } },
      ConditionExpression: "attribute_not_exists(PK)",
    }),
  );

  const res = await ddb.send(
    new GetItemCommand({
      TableName: "Orders",
      Key: { PK: { S: "ORDER#1001" }, SK: { S: "META" } },
    }),
  );
  console.log(res["Item"]);
});

// 2. Document client for plain JS objects + PartiQL / Query
const docClient = DynamoDBBridgeDocumentClient.from({ projectId: "my-gcp-project" });
await docClient.send(
  new PutCommand({
    TableName: "Orders",
    Item: { PK: "ORDER#1002", SK: "META", Status: "OPEN" },
  }),
);
const fetched = await docClient.send(
  new GetCommand({
    TableName: "Orders",
    Key: { PK: "ORDER#1002", SK: "META" },
  }),
);
const queried = await docClient.send(
  new QueryCommand({
    TableName: "Orders",
    KeyConditionExpression: "PK = :pk",
    FilterExpression: "#s = :open",
    ExpressionAttributeNames: { "#s": "Status" },
    ExpressionAttributeValues: { ":pk": "ORDER#1002", ":open": "OPEN" },
  }),
);
console.log(fetched["Item"], queried["Items"]);

// Stage 3 escape hatch to @google-cloud/firestore:
const firestore = ddb.native;
console.log("Database:", firestore.databaseId);
```

## Key Exports & Features

- **Clients:** `DynamoDBBridgeClient`, `DynamoDBBridgeDocumentClient` (`DynamoDBBridgeDocumentClient.from(options)`), `DynamoDBBridgeOptions`, `DynamoTableSchema`.
- **Commands:** `PutItemCommand`, `GetItemCommand`, `DeleteItemCommand`, `UpdateItemCommand`, `TransactWriteItemsCommand`, `QueryCommand`, `ScanCommand`, `ExecuteStatementCommand` (PartiQL), plus DocumentClient aliases `PutCommand`, `GetCommand`, `DeleteCommand`, `UpdateCommand`.
- **Wasm Query & Expression Parity:** Condition expressions, update expressions, `KeyConditionExpression`, `FilterExpression`, and PartiQL `ExecuteStatementCommand` run against `@cloud-migration-bridges/core`'s embedded `bridge-kernel.wasm` (`ddb-expr` and `ddb-partiql` dialects).
- **Codecs & Errors:** `itemToDocumentFields`, `documentFieldsToItem`, `marshalDocumentItem`, `unmarshalTypedItem`, `MAX_DYNAMODB_ITEM_BYTES`, `DynamoDBBridgeError`, `ValidationException`, `ConditionalCheckFailedException`, `TransactionCanceledException`, `IdempotentParameterMismatchException`.
- **`.native` & Audit:** Inherits `BridgeClient<Firestore>` (`client.native`, `client.withAuditActor`, `client.forAuditActor`, `SchemaMode`).

## Testing

```bash
cd ../..
pnpm --filter @cloud-migration-bridges/aws-dynamodb typecheck
pnpm --filter @cloud-migration-bridges/aws-dynamodb test
```

## Related Links

- [`sdks/typescript/README.md`](../../README.md)
- [`sdks/README.md`](../../../README.md)
- [`conformance/vectors/stage2-core.golden.json`](../../../../conformance/vectors/stage2-core.golden.json)
- [`conformance/vectors/tier-a/aws-dynamodb.golden.json`](../../../../conformance/vectors/tier-a/aws-dynamodb.golden.json)
- [`docs/specs/tier-1/01-aws-dynamodb.md`](../../../../docs/specs/tier-1/01-aws-dynamodb.md)

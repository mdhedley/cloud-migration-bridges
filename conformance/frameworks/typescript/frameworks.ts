import assert from "node:assert/strict";
import { CreateTableCommand, DynamoDBClient } from "@aws-sdk/client-dynamodb";
import {
  CreateBucketCommand,
  HeadObjectCommand,
  PutObjectAclCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import { DynamoDBDocumentClient, GetCommand, UpdateCommand } from "@aws-sdk/lib-dynamodb";
import { Upload } from "@aws-sdk/lib-storage";
import { CosmosClient, PartitionKeyDefinitionVersion, PartitionKeyKind } from "@azure/cosmos";
import { Entity } from "electrodb";

interface TestResult {
  name: string;
  status: "pass" | "fail";
  durationMs: number;
  error?: string;
}

const runId = process.env.FRAMEWORKS_RUN_ID!;
const region = process.env.AWS_REGION || "us-east-1";
const credentials = {
  accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
  secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
};

async function testElectroDBAndDocClient(): Promise<void> {
  const ddb = new DynamoDBClient({
    region,
    endpoint: process.env.FRAMEWORKS_DDB_ENDPOINT,
    credentials,
  });
  const docClient = DynamoDBDocumentClient.from(ddb);
  const tableName = `fw-electro-${runId}`;

  await ddb.send(
    new CreateTableCommand({
      TableName: tableName,
      AttributeDefinitions: [
        { AttributeName: "pk", AttributeType: "S" },
        { AttributeName: "sk", AttributeType: "S" },
        { AttributeName: "gsi1pk", AttributeType: "S" },
        { AttributeName: "gsi1sk", AttributeType: "S" },
      ],
      KeySchema: [
        { AttributeName: "pk", KeyType: "HASH" },
        { AttributeName: "sk", KeyType: "RANGE" },
      ],
      GlobalSecondaryIndexes: [
        {
          IndexName: "gsi1",
          KeySchema: [
            { AttributeName: "gsi1pk", KeyType: "HASH" },
            { AttributeName: "gsi1sk", KeyType: "RANGE" },
          ],
          Projection: { ProjectionType: "ALL" },
        },
      ],
      BillingMode: "PAY_PER_REQUEST",
    })
  );

  const OrderEntity = new Entity(
    {
      model: { entity: "order", version: "1", service: "commerce" },
      attributes: {
        orderId: { type: "string", required: true },
        customerId: { type: "string", required: true },
        status: { type: "string", default: "OPEN" },
        totalCents: { type: "number", required: true },
      },
      indexes: {
        byOrder: {
          pk: { field: "pk", composite: ["orderId"] },
          sk: { field: "sk", composite: [] },
        },
        byCustomer: {
          index: "gsi1",
          pk: { field: "gsi1pk", composite: ["customerId"] },
          sk: { field: "gsi1sk", composite: ["orderId"] },
        },
      },
    },
    { table: tableName, client: docClient }
  );

  await OrderEntity.put({
    orderId: `ord-${runId}`,
    customerId: "cust-42",
    status: "OPEN",
    totalCents: 1500,
  }).go();

  const fetched = await OrderEntity.get({ orderId: `ord-${runId}` }).go();
  assert.equal(fetched.data?.totalCents, 1500);

  await OrderEntity.patch({ orderId: `ord-${runId}` }).set({ status: "SHIPPED" }).go();

  const byCust = await OrderEntity.query.byCustomer({ customerId: "cust-42" }).go();
  assert.equal(byCust.data.length, 1);
  assert.equal(byCust.data[0].status, "SHIPPED");

  // Complex UpdateExpression: if_not_exists increment
  const counterKey = { pk: `counter#${runId}`, sk: "v1" };
  for (let i = 0; i < 2; i++) {
    await docClient.send(
      new UpdateCommand({
        TableName: tableName,
        Key: counterKey,
        UpdateExpression: "SET #c = if_not_exists(#c, :zero) + :inc",
        ExpressionAttributeNames: { "#c": "hits" },
        ExpressionAttributeValues: { ":zero": 0, ":inc": 1 },
      })
    );
  }
  const gotCounter = await docClient.send(
    new GetCommand({ TableName: tableName, Key: counterKey })
  );
  assert.equal(gotCounter.Item?.hits, 2);
}

async function testS3LibStorage33PartUpload(): Promise<void> {
  const s3 = new S3Client({
    region,
    endpoint: process.env.FRAMEWORKS_S3_ENDPOINT,
    credentials,
    forcePathStyle: true,
    requestChecksumCalculation: "WHEN_SUPPORTED",
  });
  const bucket = `fw-s3-${runId}`.toLowerCase();
  await s3.send(new CreateBucketCommand({ Bucket: bucket }));

  const partSize = 5 * 1024 * 1024;
  const totalBytes = 32 * partSize + 1024; // 33 parts -> exercises >32 ComposeTree
  const payload = Buffer.alloc(totalBytes, 0x41);

  const upload = new Upload({
    client: s3,
    params: {
      Bucket: bucket,
      Key: "large-33parts.bin",
      Body: payload,
      ContentType: "application/octet-stream",
    },
    partSize,
    queueSize: 4,
    leavePartsOnError: false,
  });

  const completed = await upload.done();
  assert.ok(completed.ETag, "Expected ETag on multipart upload");
  assert.match(completed.ETag, /^"[0-9a-f]+-33"$/, `Expected quoted -33 ETag, got ${completed.ETag}`);

  const head = await s3.send(
    new HeadObjectCommand({ Bucket: bucket, Key: "large-33parts.bin" })
  );
  assert.equal(head.ContentLength, totalBytes);
  assert.equal(head.ETag, completed.ETag);
}

async function testCosmosHierarchicalPKAndFeedIterator(): Promise<void> {
  const cosmos = new CosmosClient({
    endpoint: process.env.FRAMEWORKS_COSMOS_ENDPOINT!,
    key: process.env.FRAMEWORKS_COSMOS_KEY!,
    connectionPolicy: { enableEndpointDiscovery: false },
  });
  const { database } = await cosmos.databases.createIfNotExists({ id: `fw_db_${runId}` });
  const { container } = await database.containers.createIfNotExists({
    id: "hier_items",
    partitionKey: {
      paths: ["/tenantId", "/userId"],
      kind: PartitionKeyKind.MultiHash,
      version: PartitionKeyDefinitionVersion.V2,
    },
  });

  for (let i = 0; i < 5; i++) {
    await container.items.upsert({
      id: `doc-${runId}-${i}`,
      tenantId: "acme",
      userId: "u-1",
      seq: i,
    });
  }
  await container.items.upsert({
    id: `doc-${runId}-other`,
    tenantId: "acme",
    userId: "u-2",
    seq: 99,
  });

  // Point read with hierarchical partition key array
  const point = await container.item(`doc-${runId}-0`, ["acme", "u-1"]).read();
  assert.equal(point.resource?.seq, 0);

  // FeedIterator pagination with maxItemCount=2
  const iterator = container.items.query(
    {
      query: "SELECT * FROM c WHERE c.tenantId = @tenantId",
      parameters: [{ name: "@tenantId", value: "acme" }],
    },
    { maxItemCount: 2 }
  );

  const collected: string[] = [];
  let pages = 0;
  while (iterator.hasMoreResults()) {
    const { resources } = await iterator.fetchNext();
    if (resources && resources.length > 0) {
      pages++;
      for (const r of resources) {
        collected.push(String(r.id));
      }
    } else {
      break;
    }
  }
  assert.ok(pages >= 3, `Expected >=3 FeedIterator pages, got ${pages}`);
  assert.equal(collected.length, 6);
}

async function testStrictSemanticGuardsCosmosAndS3(): Promise<void> {
  const cosmosEndpoint = process.env.FRAMEWORKS_COSMOS_ENDPOINT!;
  const cosmos = new CosmosClient({
    endpoint: cosmosEndpoint,
    key: process.env.FRAMEWORKS_COSMOS_KEY!,
    connectionPolicy: { enableEndpointDiscovery: false },
  });
  const { database } = await cosmos.databases.createIfNotExists({ id: `fw_guard_${runId}` });
  const { container } = await database.containers.createIfNotExists({
    id: "items",
    partitionKey: { paths: ["/pk"] },
  });

  // 1. cosmos.unsupported_sql_builtin (ST_DISTANCE + udf.fn)
  for (const sql of [
    'SELECT * FROM c WHERE ST_DISTANCE(c.loc, {"type":"Point","coordinates":[0,0]}) < 100',
    "SELECT udf.customFn(c.id) FROM c",
  ]) {
    let failed = false;
    try {
      await container.items.query(sql).fetchAll();
    } catch (err: unknown) {
      const e = err as { code?: number; substatus?: number; headers?: Record<string, string> };
      assert.equal(e.code, 400);
      assert.equal(e.substatus, 1001);
      assert.equal(e.headers?.["x-bridge-error-origin"], "bridge-semantic-strict");
      failed = true;
    }
    assert.ok(failed, `Expected cosmos.unsupported_sql_builtin failure for ${sql}`);
  }

  // 2. cosmos.consistency_level_mismatch (x-ms-consistency-level: Linearizable)
  const resp = await fetch(`${cosmosEndpoint}/dbs/fw_guard_${runId}/colls/items/docs`, {
    method: "GET",
    headers: {
      "x-ms-version": "2020-07-15",
      "x-ms-consistency-level": "Linearizable",
    },
  });
  assert.equal(resp.status, 400);
  assert.equal(resp.headers.get("x-bridge-error-origin"), "bridge-semantic-strict");

  // 3. s3.non_uniform_acl_grant (PutObject ACL + PutObjectAcl)
  const s3 = new S3Client({
    region,
    endpoint: process.env.FRAMEWORKS_S3_ENDPOINT,
    credentials,
    forcePathStyle: true,
  });
  const bucket = `fw-guard-s3-${runId}`.toLowerCase();
  await s3.send(new CreateBucketCommand({ Bucket: bucket }));
  await s3.send(new PutObjectCommand({ Bucket: bucket, Key: "base.txt", Body: Buffer.from("ok") }));

  let putAclDenied = false;
  try {
    await s3.send(
      new PutObjectCommand({
        Bucket: bucket,
        Key: "pub.txt",
        Body: Buffer.from("nope"),
        ACL: "public-read",
      })
    );
  } catch (err: unknown) {
    const e = err as {
      name?: string;
      $metadata?: { httpStatusCode?: number };
      $response?: { headers?: Record<string, string> };
    };
    assert.equal(e.name, "AccessControlListNotSupported");
    assert.equal(e.$metadata?.httpStatusCode, 400);
    assert.equal(e.$response?.headers?.["x-bridge-error-origin"], "bridge-semantic-strict");
    putAclDenied = true;
  }
  assert.ok(putAclDenied, "Expected AccessControlListNotSupported on PutObject public-read");

  let objAclDenied = false;
  try {
    await s3.send(
      new PutObjectAclCommand({
        Bucket: bucket,
        Key: "base.txt",
        ACL: "public-read",
      })
    );
  } catch (err: unknown) {
    const e = err as {
      name?: string;
      $metadata?: { httpStatusCode?: number };
      $response?: { headers?: Record<string, string> };
    };
    assert.equal(e.name, "AccessControlListNotSupported");
    assert.equal(e.$metadata?.httpStatusCode, 400);
    assert.equal(e.$response?.headers?.["x-bridge-error-origin"], "bridge-semantic-strict");
    objAclDenied = true;
  }
  assert.ok(objAclDenied, "Expected AccessControlListNotSupported on PutObjectAcl");
}

async function runCase(name: string, fn: () => Promise<void>): Promise<TestResult> {
  const t0 = performance.now();
  try {
    await fn();
    const durationMs = Math.round(performance.now() - t0);
    console.error(`[ts-frameworks] PASS ${name} (${durationMs}ms)`);
    return { name, status: "pass", durationMs };
  } catch (err) {
    const durationMs = Math.round(performance.now() - t0);
    const msg = err instanceof Error ? `${err.name}: ${err.message}` : String(err);
    console.error(`[ts-frameworks] FAIL ${name} (${durationMs}ms): ${msg}`);
    return { name, status: "fail", durationMs, error: msg };
  }
}

async function main(): Promise<void> {
  const tests: Array<[string, () => Promise<void>]> = [
    ["electrodb_and_doc_client_if_not_exists", testElectroDBAndDocClient],
    ["s3_lib_storage_33_part_quoted_etag", testS3LibStorage33PartUpload],
    ["cosmos_hierarchical_pk_and_feed_iterator", testCosmosHierarchicalPKAndFeedIterator],
    ["strict_semantic_guards_cosmos_and_s3", testStrictSemanticGuardsCosmosAndS3],
  ];

  const results: TestResult[] = [];
  for (const [name, fn] of tests) {
    results.push(await runCase(name, fn));
  }

  const passed = results.filter((r) => r.status === "pass").length;
  const failed = results.length - passed;
  console.log(
    JSON.stringify({
      language: "typescript",
      status: failed === 0 ? "pass" : "fail",
      passed,
      failed,
      total: results.length,
      tests: results,
    })
  );
  if (failed > 0) {
    process.exit(1);
  }
}

main().catch((err) => {
  console.error(JSON.stringify({ language: "typescript", status: "fail", error: String(err) }));
  process.exit(1);
});

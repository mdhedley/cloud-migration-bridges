import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { Readable } from "node:stream";

import {
  ConditionalCheckFailedException,
  CreateTableCommand,
  DynamoDBClient,
  GetItemCommand,
  PutItemCommand,
} from "@aws-sdk/client-dynamodb";
import {
  CreateKeyCommand,
  DecryptCommand,
  EncryptCommand,
  KMSClient,
} from "@aws-sdk/client-kms";
import {
  CreateBucketCommand,
  GetObjectCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import {
  CreateSecretCommand,
  GetSecretValueCommand,
  SecretsManagerClient,
} from "@aws-sdk/client-secrets-manager";
import {
  CreateQueueCommand,
  DeleteMessageCommand,
  ReceiveMessageCommand,
  SQSClient,
  SendMessageCommand,
} from "@aws-sdk/client-sqs";
import { CosmosClient } from "@azure/cosmos";
import { ServiceBusClient } from "@azure/service-bus";
import { BlobServiceClient, RestError } from "@azure/storage-blob";

const require = createRequire(import.meta.url);

function pkgVersion(name: string): string {
  try {
    const pkg = require(`${name}/package.json`) as { version?: string };
    return pkg.version ?? "unknown";
  } catch {
    return "unknown";
  }
}

async function main(): Promise<void> {
  const runId = process.env.CANARY_RUN_ID!;
  const region = process.env.AWS_REGION || "us-east-1";
  const credentials = {
    accessKeyId: process.env.AWS_ACCESS_KEY_ID || "test",
    secretAccessKey: process.env.AWS_SECRET_ACCESS_KEY || "test",
  };
  const ops: Record<string, boolean> = {};

  // 1-3. DynamoDB
  const ddb = new DynamoDBClient({
    region,
    endpoint: process.env.CANARY_DDB_ENDPOINT,
    credentials,
  });
  const tableName = `canary-tbl-${runId}`;
  await ddb.send(
    new CreateTableCommand({
      TableName: tableName,
      AttributeDefinitions: [{ AttributeName: "pk", AttributeType: "S" }],
      KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }],
      BillingMode: "PAY_PER_REQUEST",
    })
  );
  await ddb.send(
    new PutItemCommand({
      TableName: tableName,
      Item: { pk: { S: `item-${runId}` }, payload: { S: "hello-ddb" } },
    })
  );
  ops.ddb_put_item = true;

  const got = await ddb.send(
    new GetItemCommand({
      TableName: tableName,
      Key: { pk: { S: `item-${runId}` } },
    })
  );
  assert.equal(got.Item?.payload?.S, "hello-ddb");
  ops.ddb_get_item = true;

  let condFailed = false;
  try {
    await ddb.send(
      new PutItemCommand({
        TableName: tableName,
        Item: { pk: { S: `item-${runId}` }, payload: { S: "dup" } },
        ConditionExpression: "attribute_not_exists(pk)",
      })
    );
  } catch (err) {
    if (err instanceof ConditionalCheckFailedException || (err as { name?: string })?.name === "ConditionalCheckFailedException") {
      condFailed = true;
    } else {
      throw err;
    }
  }
  assert.ok(condFailed, "Expected ConditionalCheckFailedException");
  ops.ddb_conditional_fail = true;

  // 4-5. SQS
  const sqs = new SQSClient({
    region,
    endpoint: process.env.CANARY_SQS_ENDPOINT,
    credentials,
  });
  const qRes = await sqs.send(new CreateQueueCommand({ QueueName: `canary-q-${runId}` }));
  const qUrl = qRes.QueueUrl!;
  const sendRes = await sqs.send(
    new SendMessageCommand({ QueueUrl: qUrl, MessageBody: `sqs-${runId}` })
  );
  assert.ok(sendRes.MessageId);
  ops.sqs_send = true;

  const recvRes = await sqs.send(
    new ReceiveMessageCommand({ QueueUrl: qUrl, MaxNumberOfMessages: 1, WaitTimeSeconds: 1 })
  );
  assert.equal(recvRes.Messages?.length, 1);
  assert.equal(recvRes.Messages?.[0].Body, `sqs-${runId}`);
  await sqs.send(
    new DeleteMessageCommand({
      QueueUrl: qUrl,
      ReceiptHandle: recvRes.Messages![0].ReceiptHandle!,
    })
  );
  ops.sqs_receive_delete = true;

  // 6. S3 buffered + streaming/checksum
  const s3 = new S3Client({
    region,
    endpoint: process.env.CANARY_S3_ENDPOINT,
    credentials,
    forcePathStyle: true,
    requestChecksumCalculation: "WHEN_SUPPORTED",
  });
  const bucket = `canary-bkt-${runId}`;
  await s3.send(new CreateBucketCommand({ Bucket: bucket }));
  const bufPut = await s3.send(
    new PutObjectCommand({
      Bucket: bucket,
      Key: "buffered.txt",
      Body: Buffer.from("buffered-payload"),
    })
  );
  assert.ok(bufPut.ETag);

  const streamPayload = Buffer.from("streaming-checksum-payload-".repeat(64));
  const streamPut = await s3.send(
    new PutObjectCommand({
      Bucket: bucket,
      Key: "streaming.txt",
      Body: Readable.from([streamPayload]),
      ContentLength: streamPayload.length,
      ChecksumAlgorithm: "CRC32",
    })
  );
  assert.ok(streamPut.ETag);
  const gotObj = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: "streaming.txt" }));
  const gotBytes = await gotObj.Body!.transformToByteArray();
  assert.deepEqual(Buffer.from(gotBytes), streamPayload);
  ops.s3_put_get = true;

  // 7. Secrets Manager
  const sm = new SecretsManagerClient({
    region,
    endpoint: process.env.CANARY_SECRETS_ENDPOINT,
    credentials,
  });
  const secName = `canary-sec-${runId}`;
  await sm.send(
    new CreateSecretCommand({ Name: secName, SecretString: `super-secret-${runId}` })
  );
  const secVal = await sm.send(new GetSecretValueCommand({ SecretId: secName }));
  assert.equal(secVal.SecretString, `super-secret-${runId}`);
  ops.secrets_create_get = true;

  // 8. KMS
  const kms = new KMSClient({
    region,
    endpoint: process.env.CANARY_SECRETS_ENDPOINT,
    credentials,
  });
  const keyRes = await kms.send(new CreateKeyCommand({ Description: "canary-key" }));
  const keyId = keyRes.KeyMetadata!.KeyId!;
  const plaintext = Buffer.from(`kms-plaintext-${runId}`);
  const encRes = await kms.send(new EncryptCommand({ KeyId: keyId, Plaintext: plaintext }));
  const decRes = await kms.send(
    new DecryptCommand({ CiphertextBlob: encRes.CiphertextBlob!, KeyId: keyId })
  );
  assert.deepEqual(Buffer.from(decRes.Plaintext!), plaintext);
  ops.kms_encrypt_decrypt = true;

  // 9. Azure Cosmos DB (Gateway)
  const cosmos = new CosmosClient({
    endpoint: process.env.CANARY_COSMOS_ENDPOINT!,
    key: process.env.CANARY_COSMOS_KEY!,
    connectionPolicy: { enableEndpointDiscovery: false },
  });
  const { database } = await cosmos.databases.createIfNotExists({ id: `canary_db_${runId}` });
  const { container } = await database.containers.createIfNotExists({
    id: "items",
    partitionKey: { paths: ["/pk"] },
  });
  await container.items.upsert({ id: `doc-${runId}`, pk: "tenant-1", val: 123 });
  const { resources: queried } = await container.items
    .query({
      query: "SELECT * FROM c WHERE c.pk = @pk",
      parameters: [{ name: "@pk", value: "tenant-1" }],
    })
    .fetchAll();
  assert.ok(queried.some((d) => d.id === `doc-${runId}`));
  ops.cosmos_crud_query = true;

  // 10. Azure Service Bus (AMQP)
  console.error("[ts-canary] servicebus start");
  const sbQueue = process.env.CANARY_SB_QUEUE!;
  const sb = new ServiceBusClient(process.env.CANARY_SB_CONNECTION_STRING!);
  try {
    const sender = sb.createSender(sbQueue);
    await sender.sendMessages({ body: `sb-msg-${runId}` });
    console.error("[ts-canary] servicebus sent");
    await sender.close();

    const receiver = sb.createReceiver(sbQueue);
    const msgs = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5000 });
    console.error(`[ts-canary] servicebus received=${msgs.length}`);
    assert.equal(msgs.length, 1);
    assert.ok(String(msgs[0].body).includes(`sb-msg-${runId}`));
    await receiver.completeMessage(msgs[0]);
    console.error("[ts-canary] servicebus completed");
    await receiver.close();
  } finally {
    await sb.close();
    console.error("[ts-canary] servicebus closed");
  }
  ops.servicebus_amqp = true;

  // 11. Azure Blob
  console.error("[ts-canary] blob start");
  const blobSvc = BlobServiceClient.fromConnectionString(
    process.env.CANARY_BLOB_CONNECTION_STRING!
  );
  const contClient = blobSvc.getContainerClient(`canary-blob-${runId}`.toLowerCase());
  await contClient.create();
  const blockBlob = contClient.getBlockBlobClient("hello.txt");
  await blockBlob.uploadData(Buffer.from("hello-azblob"));
  const dlBuf = await blockBlob.downloadToBuffer();
  assert.equal(dlBuf.toString("utf8"), "hello-azblob");
  ops.blob_upload_download = true;

  // 12. Azure Error Round-Trip (404)
  const missingBlob = contClient.getBlockBlobClient("does-not-exist.txt");
  let got404 = false;
  try {
    await missingBlob.downloadToBuffer();
  } catch (err) {
    if (err instanceof RestError && err.statusCode === 404) {
      got404 = true;
    } else if ((err as { statusCode?: number })?.statusCode === 404) {
      got404 = true;
    } else {
      throw err;
    }
  }
  assert.ok(got404, "Expected 404 BlobNotFound");
  ops.azure_error_roundtrip = true;

  const sdkVersions = {
    "@aws-sdk/client-dynamodb": pkgVersion("@aws-sdk/client-dynamodb"),
    "@aws-sdk/client-sqs": pkgVersion("@aws-sdk/client-sqs"),
    "@aws-sdk/client-s3": pkgVersion("@aws-sdk/client-s3"),
    "@aws-sdk/client-secrets-manager": pkgVersion("@aws-sdk/client-secrets-manager"),
    "@aws-sdk/client-kms": pkgVersion("@aws-sdk/client-kms"),
    "@azure/cosmos": pkgVersion("@azure/cosmos"),
    "@azure/service-bus": pkgVersion("@azure/service-bus"),
    "@azure/storage-blob": pkgVersion("@azure/storage-blob"),
  };

  console.log(
    JSON.stringify({
      language: "typescript",
      status: "pass",
      operations: ops,
      sdkVersions,
    })
  );
}

main().catch((err) => {
  console.error(JSON.stringify({ language: "typescript", status: "fail", error: String(err) }));
  process.exit(1);
});

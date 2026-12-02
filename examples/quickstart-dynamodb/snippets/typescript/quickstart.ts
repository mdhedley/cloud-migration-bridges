import assert from "node:assert/strict";
import { DynamoDBClient, GetItemCommand, PutItemCommand } from "@aws-sdk/client-dynamodb";

const endpoint = process.env.AWS_ENDPOINT_URL_DYNAMODB ?? "http://127.0.0.1:8081";
const table = process.env.DDB_TABLE ?? "Orders";
const pk = process.env.QUICKSTART_RUN_ID ?? "qs-ts-1";
const accessKeyId = process.env.AWS_ACCESS_KEY_ID || "test";
const secretAccessKey = process.env.AWS_SECRET_ACCESS_KEY || "test";
const sessionToken = process.env.AWS_SESSION_TOKEN || undefined;

const ddb = new DynamoDBClient({
  region: process.env.AWS_DEFAULT_REGION ?? "us-east-1",
  endpoint,
  credentials: {
    accessKeyId,
    secretAccessKey,
    ...(sessionToken ? { sessionToken } : {}),
  },
});
await ddb.send(new PutItemCommand({
  TableName: table,
  Item: { PK: { S: pk }, SK: { S: "v1" }, msg: { S: "hello-ts" } },
}));
const got = await ddb.send(new GetItemCommand({
  TableName: table,
  Key: { PK: { S: pk }, SK: { S: "v1" } },
}));
assert.equal(got.Item?.msg?.S, "hello-ts");
console.log(`typescript-dynamodb: ok (${got.Item?.msg?.S})`);

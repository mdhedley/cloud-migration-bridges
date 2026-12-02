import assert from "node:assert/strict";
import { CosmosClient } from "@azure/cosmos";

const endpoint = process.env.COSMOS_ENDPOINT ?? "https://127.0.0.1:8082/";
const key = process.env.COSMOS_KEY ?? "C2y6yDjf5/R+ob0N8A7Cgv30VRDJIWEHLM+4QDU5DE2nQ9nDuVTqobD4b8mGGyPMbIZnqyMsEcaGQy67XIw/Jw==";
const bearerToken = process.env.COSMOS_BEARER_TOKEN ?? "";
const docId = process.env.QUICKSTART_RUN_ID ?? "qs-ts-1";

// Set NODE_EXTRA_CA_CERTS=emulator.pem for local self-signed bridge certs.
const client = new CosmosClient({
  endpoint,
  ...(bearerToken
    ? {
        aadCredentials: {
          async getToken() {
            return { token: bearerToken, expiresOnTimestamp: Date.now() + 3600_000 };
          },
        },
      }
    : { key }),
  connectionPolicy: { enableEndpointDiscovery: false },
});
const container = client.database("shop").container("orders");
await container.items.upsert({ id: docId, pk: docId, msg: "hello-ts" });
const { resources } = await container.items
  .query({ query: "SELECT * FROM c WHERE c.pk = @pk", parameters: [{ name: "@pk", value: docId }] })
  .fetchAll();
assert.equal(resources.length, 1);
assert.equal(resources[0].msg, "hello-ts");
console.log(`typescript-cosmos: ok (${resources[0].msg})`);

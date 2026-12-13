import { describe, expect, it } from "vitest";
import { Firestore } from "@google-cloud/firestore";
import { AuditActor, SchemaMode, createAuditActor } from "@cloud-migration-bridges/core";
import {
  CosmosBadRequestError,
  CosmosBatchError,
  CosmosConflictError,
  CosmosPayloadTooLargeError,
  CosmosPreconditionFailedError,
  CosmosResourceNotFoundError,
  GcpCosmosClient,
  GcpTableClient,
  OVERFLOW_COLLECTION,
  TableBridgeError,
  cosmosDocId,
  cosmosItemToDocumentFields,
  currentRequestReason,
  documentFieldsToCosmosItem,
  parseJsonPreservingUnsafeBigInt,
  stringifyJsonWithBigInt,
  tableDocId,
} from "../src/index.js";

function createFakeFirestore(options: { withTransactions?: boolean } = {}) {
  const store = new Map<string, { data: Record<string, unknown>; ts: Date }>();
  const reasons: string[] = [];
  const stats = { begunTxs: 0, committedTxs: 0, rolledBackTxs: 0 };

  function makeDocRef(name: string, id: string) {
    const key = `${name}/${id}`;
    return {
      key,
      async get() {
        reasons.push(currentRequestReason() ?? "");
        const entry = store.get(key);
        if (!entry) return { exists: false, id, data: () => undefined };
        return { exists: true, id, updateTime: entry.ts, data: () => structuredClone(entry.data) };
      },
      async set(data: Record<string, unknown>) {
        reasons.push(currentRequestReason() ?? "");
        const prev = store.get(key)?.ts ?? new Date(Date.UTC(2026, 10, 28, 12, 0, 0));
        store.set(key, { data: structuredClone(data), ts: new Date(prev.getTime() + 1) });
      },
      async delete() {
        reasons.push(currentRequestReason() ?? "");
        store.delete(key);
      },
    };
  }

  const fake: Record<string, unknown> = {
    collection(name: string) {
      return {
        doc(id: string) {
          return makeDocRef(name, id);
        },
        async get() {
          reasons.push(currentRequestReason() ?? "");
          const prefix = `${name}/`;
          const docs = [];
          for (const [k, v] of store.entries()) {
            if (k.startsWith(prefix)) {
              docs.push({
                exists: true,
                id: k.slice(prefix.length),
                updateTime: v.ts,
                data: () => structuredClone(v.data),
              });
            }
          }
          return { docs };
        },
      };
    },
  };

  if (options.withTransactions) {
    fake["runTransaction"] = async <R>(updateFn: (tx: unknown) => Promise<R>): Promise<R> => {
      stats.begunTxs++;
      const staged: Array<{ kind: "set" | "delete"; ref: ReturnType<typeof makeDocRef>; data?: Record<string, unknown> }> = [];
      const tx = {
        get: (ref: ReturnType<typeof makeDocRef>) => ref.get(),
        set: (ref: ReturnType<typeof makeDocRef>, data: Record<string, unknown>) => {
          staged.push({ kind: "set", ref, data: structuredClone(data) });
        },
        delete: (ref: ReturnType<typeof makeDocRef>) => {
          staged.push({ kind: "delete", ref });
        },
      };
      try {
        const res = await updateFn(tx);
        for (const op of staged) {
          if (op.kind === "delete") await op.ref.delete();
          else await op.ref.set(op.data ?? {});
        }
        stats.committedTxs++;
        return res;
      } catch (err) {
        stats.rolledBackTxs++;
        throw err;
      }
    };
  }

  return { fake: fake as unknown as Firestore, store, reasons, stats };
}

describe("azure-cosmos-nosql Stage 2 TypeScript SDK", () => {
  it("matches Stage 1 DocID and Table RowKey parity vectors", () => {
    expect(cosmosDocId("TENANT#77", "ord-9001")).toBe("TENANT#77#~#ord-9001");
    expect(cosmosDocId("a/b", "c/d")).toBe("~b64u~YS9i#~#~b64u~Yy9k");
    expect(cosmosDocId("__proto__", "__proto__")).toBe("~b64u~X19wcm90b19f#~#~b64u~X19wcm90b19f");
    expect(cosmosDocId(".", "..")).toBe("~b64u~Lg#~#~b64u~Li4");
    expect(tableDocId("p1", "a/b")).toBe("p1#~#~x~612f62");
    expect(tableDocId("TENANT#1", "row-1")).toBe("TENANT#1#~#row-1");
  });

  it("exposes first-party Firestore on .native and preserves concrete type on forAuditActor", () => {
    const client = new GcpCosmosClient({ projectId: "offline-proj" });
    expect(client.native).toBeInstanceOf(Firestore);

    const secret = "eyJ.secret.oidc.token";
    const bound = client.forAuditActor({ actor: "bob@corp.com", reason: "view", oidcToken: secret });
    expect(bound).toBeInstanceOf(GcpCosmosClient);
    expect(bound.native).toBe(client.native);
    expect(JSON.stringify(bound.boundAuditActor)).not.toContain(secret);

    const actor: AuditActor = createAuditActor({ actor: "alice@corp.com", oidcToken: secret });
    expect(JSON.stringify(actor)).not.toContain(secret);
  });

  it("supports Cosmos CRUD, ttl=-1, Patch, Query on tenantId, SQL WHERE/projections, and TransactionalBatch rollback", async () => {
    const { fake, store, reasons } = createFakeFirestore();
    const client = new GcpCosmosClient({ firestore: fake, schemaMode: SchemaMode.BILINGUAL_NATIVE });
    const container = client.database("shop").container("orders");

    const created = await container.withAuditActor({ actor: "alice@corp.com", reason: "create", oidcToken: "secret-tok" }, () =>
      container.items.create(
        { id: "ord-1", tenantId: "TENANT#1", ttl: -1, creditLimit: 200, tags: ["STD"], count: 1 },
        "TENANT#1",
      ),
    );

    const rawKey = `orders/${cosmosDocId("TENANT#1", "ord-1")}`;
    expect(store.has(rawKey)).toBe(true);
    expect(store.get(rawKey)?.data["ttl"]).toBe(-1);
    expect(store.get(rawKey)?.data["_bridge_expire_at"]).toBeUndefined();
    expect(store.get(rawKey)?.data["pk"]).toBeUndefined();
    expect(reasons.some((r) => r.includes("alice@corp.com") && !r.includes("secret-tok"))).toBe(true);

    await expect(container.items.create({ id: "ord-1", tenantId: "TENANT#1" }, "TENANT#1")).rejects.toThrow(CosmosConflictError);
    await expect(container.items.create({ id: "", tenantId: "TENANT#1" }, "TENANT#1")).rejects.toThrow(CosmosBadRequestError);
    expect(() => cosmosItemToDocumentFields({ id: "x", ttl: -2 }, "TENANT#1")).toThrow(CosmosBadRequestError);
    expect(() => cosmosItemToDocumentFields({ id: "x", ttl: 1.5 }, "TENANT#1")).toThrow(CosmosBadRequestError);

    await expect(
      container.item("ord-1", "TENANT#1").replace({ id: "ord-1", tenantId: "TENANT#1" }, { etag: '"00000000000000000001"' }),
    ).rejects.toThrow(CosmosPreconditionFailedError);

    const patched = await container.item("ord-1", "TENANT#1").patch(
      [
        { op: "incr", path: "/count", value: 2 },
        { op: "add", path: "/tags/-", value: "VIP" },
        { op: "set", path: "/status", value: "VERIFIED" },
      ],
      { condition: "from c where c.creditLimit >= 100", etag: String(created.resource["_etag"]) },
    );
    expect(patched.resource["count"]).toBe(3);
    expect(patched.resource["tags"]).toContain("VIP");

    const ops11 = Array.from({ length: 11 }, (_, i) => ({ op: "set" as const, path: `/f${i}`, value: i }));
    await expect(container.item("ord-1", "TENANT#1").patch(ops11)).rejects.toThrow(CosmosBadRequestError);

    await container.items.create({ id: "ord-2", tenantId: "TENANT#2", tags: ["VIP"], count: 5 }, "TENANT#2");
    const qRes = await container.items
      .query<string>(
        {
          query: "SELECT VALUE c.id FROM c WHERE ARRAY_CONTAINS(c.tags, @t) AND c.count >= 3 AND STARTSWITH(c.status, 'VER') AND NOT IS_NULL(c.status)",
          parameters: [{ name: "@t", value: "VIP" }],
        },
        "TENANT#1",
      )
      .fetchAll();
    expect(qRes.resources).toEqual(["ord-1"]);

    const projRes = await container.items
      .query<{ id: string; cCount: number }>(
        {
          query: "SELECT c.id, c.count AS cCount FROM c WHERE c.count <> 99 AND CONTAINS(c.status, 'IFI') AND ENDSWITH(c.status, 'ED') AND IS_DEFINED(c.tenantId)",
        },
        "TENANT#1",
      )
      .fetchAll();
    expect(projRes.resources).toEqual([{ id: "ord-1", cCount: 3 }]);

    await expect(
      container.items.query({ query: "SELECT * FROM c WHERE BAD_FN(c.id) = 1" }, "TENANT#1").fetchAll(),
    ).rejects.toThrow(CosmosBadRequestError);

    for (const goodSciSql of [
      "SELECT TOP 1e2 * FROM c",
      "SELECT * FROM c OFFSET 1e2 LIMIT 1",
      "SELECT * FROM c OFFSET 0 LIMIT 1e2",
    ]) {
      await container.items.query({ query: goodSciSql }, "TENANT#1").fetchAll();
    }

    for (const badSql of [
      "SELECT TOP 1e-2 * FROM c",
      "SELECT TOP 1.5 * FROM c",
      "SELECT TOP 99999999999 * FROM c",
      "SELECT * FROM c OFFSET 1e-2 LIMIT 1",
      "SELECT * FROM c OFFSET 0 LIMIT 1.5",
      "SELECT * FROM c OFFSET 99999999999 LIMIT 1",
      "SELECT * FROM c OFFSET 0 LIMIT 99999999999",
      "SELECT * FROM c WHERE c.count = 1e500",
    ]) {
      await expect(container.items.query({ query: badSql }, "TENANT#1").fetchAll()).rejects.toThrow(
        CosmosBadRequestError,
      );
    }
    await expect(
      container.items
        .query(
          {
            query: "SELECT * FROM c WHERE c.count = @x",
            parameters: [{ name: "@x" } as unknown as { name: string; value: unknown }],
          },
          "TENANT#1",
        )
        .fetchAll(),
    ).rejects.toThrow(CosmosBadRequestError);
    const bigNumRes = await container.items
      .query({ query: "SELECT * FROM c WHERE c.count = 999999999999999999999999999" }, "TENANT#1")
      .fetchAll();
    expect(bigNumRes.resources).toEqual([]);

    await expect(
      container.items.batch(
        [
          { operationType: "Create", resourceBody: { id: "rb-1", tenantId: "TENANT#1" } },
          { operationType: "Replace", id: "ord-1", ifMatch: '"00000000000000000001"', resourceBody: { id: "ord-1", tenantId: "TENANT#1" } },
        ],
        "TENANT#1",
      ),
    ).rejects.toThrow(CosmosBatchError);
    await expect(container.item("rb-1", "TENANT#1").read()).rejects.toThrow(CosmosResourceNotFoundError);
  });

  it("uses real Firestore runTransaction and rolls back atomically on failure", async () => {
    const { fake, stats } = createFakeFirestore({ withTransactions: true });
    const client = new GcpCosmosClient({ firestore: fake });
    const orders = client.database("shop").container("orders");

    const okBatch = await orders.items.batch(
      [
        { operationType: "Create", resourceBody: { id: "tx-1", tenantId: "PK1", v: 10 } },
        { operationType: "Upsert", resourceBody: { id: "tx-2", tenantId: "PK1", v: 20 } },
      ],
      "PK1",
    );
    expect(okBatch.result.map((r) => r.statusCode)).toEqual([201, 201]);
    expect(stats.begunTxs).toBe(1);
    expect(stats.committedTxs).toBe(1);
    expect(stats.rolledBackTxs).toBe(0);

    await expect(
      orders.items.batch(
        [
          { operationType: "Create", resourceBody: { id: "tx-3", tenantId: "PK1" } },
          { operationType: "Patch", id: "missing", resourceBody: { operations: [{ op: "set", path: "/a", value: 1 }] } },
        ],
        "PK1",
      ),
    ).rejects.toThrow(CosmosBatchError);
    expect(stats.rolledBackTxs).toBe(1);
    expect(stats.committedTxs).toBe(1);
    await expect(orders.item("tx-3", "PK1").read()).rejects.toThrow(CosmosResourceNotFoundError);

    const tbl = new GcpTableClient("vectable", { firestore: fake });
    await tbl.submitTransaction([
      ["create", { partitionKey: "tpk", rowKey: "r1", v: 1 }],
      ["create", { partitionKey: "tpk", rowKey: "r2", v: 2 }],
    ]);
    expect(stats.committedTxs).toBe(2);

    await expect(
      tbl.submitTransaction([
        ["create", { partitionKey: "tpk", rowKey: "r3", v: 3 }],
        ["create", { partitionKey: "tpk", rowKey: "r1", v: 99 }],
      ]),
    ).rejects.toThrow(TableBridgeError);
    expect(stats.rolledBackTxs).toBe(2);
    await expect(tbl.getEntity("tpk", "r3")).rejects.toThrow(TableBridgeError);
  });

  it("supports _cosmos_overflow AUTO_CHUNK, REJECT_413, STRICT_ENVELOPE, and Azure Table cross-PK rejection", async () => {
    const strict = cosmosItemToDocumentFields({ id: "s1", tenantId: "P1" }, "P1", SchemaMode.STRICT_ENVELOPE);
    expect(strict["_cosmos_raw"]).toBeDefined();
    expect(strict["id"]).toBe("s1");

    const { fake, store } = createFakeFirestore({ withTransactions: true });
    const client = new GcpCosmosClient({ firestore: fake, overflowMode: "AUTO_CHUNK", strictLimit: true });
    const orders = client.database("shop").container("orders");
    const bigBlob = "x".repeat(1_200_000);
    const created = await orders.items.create({ id: "big-1", tenantId: "TENANT#77", blob: bigBlob }, "TENANT#77");
    expect(created.resource["blob"]).toBe(bigBlob);
    expect([...store.keys()].some((k) => k.startsWith(`${OVERFLOW_COLLECTION}/orders__`))).toBe(true);
    const readBack = await orders.item("big-1", "TENANT#77").read<{ blob: string }>();
    expect(readBack.resource.blob).toBe(bigBlob);

    await expect(
      orders.items.create({ id: "huge", blob: "y".repeat(2 * 1024 * 1024 + 1) }, "TENANT#77"),
    ).rejects.toThrow(CosmosPayloadTooLargeError);

    const client413 = new GcpCosmosClient({ firestore: fake, overflowMode: "REJECT_413", strictLimit: true });
    await expect(
      client413.database("shop").container("orders").items.create({ id: "big-2", blob: bigBlob }, "TENANT#77"),
    ).rejects.toThrow(CosmosPayloadTooLargeError);

    const tbl = new GcpTableClient("vectable", { firestore: fake });
    const ent = await tbl.createEntity({ partitionKey: "pk1", rowKey: "rk1", qty: 10 });
    expect(String(ent["odata.etag"])).toMatch(/^"0x/);
    const got = await tbl.getEntity("pk1", "rk1");
    expect(got["qty"]).toBe(10);

    await expect(
      tbl.submitTransaction([
        ["create", { partitionKey: "pka", rowKey: "r1" }],
        ["create", { partitionKey: "pkb", rowKey: "r1" }],
      ]),
    ).rejects.toThrow(TableBridgeError);
  });

  it("preserves unsafe int64 bigint (> 2^53-1) while keeping safe integers as number", async () => {
    const defaultClient = new GcpCosmosClient({ projectId: "bigint-proj" });
    expect((defaultClient.native as unknown as { _settings?: { useBigInt?: boolean } })._settings?.useBigInt).toBe(true);
    await defaultClient.native.terminate();

    const parsed = parseJsonPreservingUnsafeBigInt(
      '{"id":"bi-1","safe":42,"unsafe":9007199254740993,"huge":99999999999999999999999999999999999999}',
    ) as Record<string, unknown>;
    expect(typeof parsed["safe"]).toBe("number");
    expect(parsed["safe"]).toBe(42);
    expect(typeof parsed["unsafe"]).toBe("bigint");
    expect(parsed["unsafe"]).toBe(9007199254740993n);
    expect(typeof parsed["huge"]).toBe("number");

    const serialized = stringifyJsonWithBigInt({ id: "bi-1", safe: 42, unsafe: 9007199254740993n });
    expect(serialized).toContain('"unsafe":9007199254740993');

    const decodedFromFirestore = documentFieldsToCosmosItem(
      { id: "bi-1", safe: 42n, unsafe: 9007199254740993n },
      { databaseId: "db", containerId: "c", docId: "d", updateTimeNs: 1000n },
    );
    expect(typeof decodedFromFirestore["safe"]).toBe("number");
    expect(decodedFromFirestore["safe"]).toBe(42);
    expect(typeof decodedFromFirestore["unsafe"]).toBe("bigint");
    expect(decodedFromFirestore["unsafe"]).toBe(9007199254740993n);

    const { fake } = createFakeFirestore();
    const client = new GcpCosmosClient({ firestore: fake });
    const c = client.database("db").container("c");
    await c.items.create({ id: "bi-1", pk: "P1", num: 9007199254740993n, safe: 42 }, "P1");
    await c.items.create({ id: "bi-2", pk: "P1", num: 9007199254740992, safe: 42 }, "P1");
    const exact = await c.items.query({ query: "SELECT VALUE c.id FROM c WHERE c.num = 9007199254740993" }, "P1").fetchAll();
    expect(exact.resources).toEqual(["bi-1"]);
  });

  it("preserves __proto__ as an own property across Cosmos codec helpers without prototype pollution", () => {
    const doc = JSON.parse(
      '{"id":"proto-1","__proto__":{"polluted":true},"nested":{"__proto__":{"deep":1}}}',
    ) as Record<string, unknown>;

    const encoded = cosmosItemToDocumentFields(doc, "P1", SchemaMode.BILINGUAL_NATIVE);
    expect(Object.getPrototypeOf(encoded)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(encoded, "__proto__")).toBe(true);
    expect(encoded["__proto__"]).toEqual({ polluted: true });
    expect("polluted" in encoded).toBe(false);

    const decoded = documentFieldsToCosmosItem(encoded, {
      databaseId: "db",
      containerId: "c",
      docId: "proto-1",
      updateTimeNs: 1000n,
    });
    expect(Object.getPrototypeOf(decoded)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(decoded, "__proto__")).toBe(true);
    expect(decoded["__proto__"]).toEqual({ polluted: true });
    expect("polluted" in decoded).toBe(false);

    const nested = decoded["nested"] as Record<string, unknown>;
    expect(Object.getPrototypeOf(nested)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(nested, "__proto__")).toBe(true);
    expect(nested["__proto__"]).toEqual({ deep: 1 });
  });
});

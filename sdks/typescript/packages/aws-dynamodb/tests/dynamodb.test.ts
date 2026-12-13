import { Firestore } from "@google-cloud/firestore";
import { SchemaMode, createAuditActor } from "@cloud-migration-bridges/core";
import { describe, expect, it } from "vitest";
import {
  type AttributeValueMap,
  ConditionalCheckFailedException,
  DeleteCommand,
  DynamoDBBridgeClient,
  DynamoDBBridgeDocumentClient,
  GetCommand,
  IdempotentParameterMismatchException,
  MAX_DYNAMODB_ITEM_BYTES,
  PutCommand,
  PutItemCommand,
  TransactionCanceledException,
  TransactWriteItemsCommand,
  UpdateCommand,
  ValidationException,
  currentRequestReason,
  documentFieldsToItem,
  encodeDocKeyComponent,
  encodeElen,
  encodeOrderedStringKey,
  itemToDocumentFields,
  marshalDocumentItem,
  unmarshalTypedItem,
} from "../src/index.js";

class FakeFirestore {
  readonly cols = new Map<string, Map<string, Record<string, unknown>>>();
  readonly recordedReasons: string[] = [];

  collection(name: string) {
    let map = this.cols.get(name);
    if (!map) {
      map = new Map();
      this.cols.set(name, map);
    }
    const store = map;
    const recorded = this.recordedReasons;
    return {
      doc(id: string) {
        return {
          id,
          async get() {
            recorded.push(currentRequestReason() ?? "");
            const d = store.get(id);
            return {
              id,
              exists: d !== undefined,
              data: () => (d ? { ...d } : undefined),
            };
          },
          async set(data: Record<string, unknown>) {
            recorded.push(currentRequestReason() ?? "");
            store.set(id, { ...data });
          },
          async delete() {
            recorded.push(currentRequestReason() ?? "");
            store.delete(id);
          },
        };
      },
    };
  }

  async runTransaction<T>(
    fn: (tx: {
      get: (ref: { get(): Promise<unknown> }) => Promise<unknown>;
      set: (ref: { set(d: Record<string, unknown>): Promise<unknown> }, data: Record<string, unknown>) => void;
      delete: (ref: { delete(): Promise<unknown> }) => void;
    }) => Promise<T>,
  ): Promise<T> {
    const staged: Array<() => Promise<unknown>> = [];
    const res = await fn({
      get: (ref) => ref.get(),
      set: (ref, data) => {
        staged.push(() => ref.set(data));
      },
      delete: (ref) => {
        staged.push(() => ref.delete());
      },
    });
    for (const op of staged) {
      await op();
    }
    return res;
  }
}

describe("@cloud-migration-bridges/aws-dynamodb", () => {
  it("instantiates real AuditedFirestore escape hatch and attaches x-goog-request-reason without oidcToken", async () => {
    const client = new DynamoDBBridgeClient({ projectId: "demo-proj" });
    expect(client.native).toBeInstanceOf(Firestore);
    expect(client.schemaMode).toBe(SchemaMode.BILINGUAL_NATIVE);

    const secret = "ts-oidc-secret-token";
    const actor = createAuditActor({ actor: "alice@corp.com", oidcToken: secret });
    expect(actor.toString()).not.toContain(secret);
    expect(JSON.stringify(actor)).not.toContain(secret);

    const bound = client.forAuditActor(actor);
    await bound["runWithAuditReason"]("GetItem", "Orders", async () => {
      const callOpts = (
        bound.native as unknown as {
          createCallOptions(m: string): { otherArgs?: { headers?: Record<string, string> } };
        }
      ).createCallOptions("batchGetDocuments");
      const reason = callOpts.otherArgs?.headers?.["x-goog-request-reason"] ?? "";
      expect(reason).toContain("actor=alice@corp.com");
      expect(reason).toContain("src=dynamodb.GetItem");
      expect(reason).not.toContain(secret);
    });
  });

  it("matches Stage 1 DocID encoding, short-decimal float64, and _ddb_meta schema", async () => {
    expect(encodeDocKeyComponent("CUST#1")).toBe("CUST#1");
    expect(encodeDocKeyComponent("user:a@b-1_2.3")).toBe("user:a@b-1_2.3");
    expect(encodeDocKeyComponent(".")).toBe("~b64u~Lg");
    expect(encodeDocKeyComponent("..")).toBe("~b64u~Li4");
    expect(encodeDocKeyComponent("__proto__")).toBe("~b64u~X19wcm90b19f");
    expect(encodeDocKeyComponent("a/b")).toBe("~b64u~YS9i");
    expect(encodeDocKeyComponent("x~y")).toBe("~b64u~eH55");
    expect(encodeDocKeyComponent("x".repeat(257))).toMatch(/^~b64u~/);

    expect(encodeOrderedStringKey("ORD#1")).toBe("ORD#1");
    expect(encodeOrderedStringKey("a/b")).toBe("~x~612f62");
    expect(encodeOrderedStringKey("..")).toBe("~x~2e2e");

    const fake = new FakeFirestore();
    const raw = new DynamoDBBridgeClient({ firestore: fake as unknown as Firestore });
    await raw.send(
      new PutItemCommand({
        TableName: "BinKeys",
        Item: { PK: { B: Buffer.from([0xde, 0xad, 0xbe, 0xef]).toString("base64") }, v: { S: "ok" } },
      }),
    );
    expect(fake.cols.get("BinKeys")?.has("deadbeef")).toBe(true);

    const item = {
      PK: { S: "ORD#1" },
      SK: { S: "META" },
      n: { N: "-42.5" },
      big: { N: "10000000000000000000000000000000000001" },
      trail: { N: "1.230" },
      b: { B: Buffer.from([0xde, 0xad, 0xbe, 0xef]).toString("base64") },
      flag: { BOOL: true },
      nil: { NULL: true },
      lst: { L: [{ S: "a" }, { N: "1.230" }, { SS: ["y", "x"] }] },
      mp: { M: { k: { BOOL: false }, sub: { N: "9999999999999999999999" } } },
      ss: { SS: ["b", "a"] },
      ns: { NS: ["10", "2.5", "10000000000000000000000000000000000001"] },
      bs: { BS: [Buffer.from("z").toString("base64")] },
    } as const;

    const nativeFields = itemToDocumentFields(item, SchemaMode.BILINGUAL_NATIVE);
    expect(nativeFields["PK"]).toBe("ORD#1");
    expect(nativeFields["n"]).toBe(-42.5);
    expect(nativeFields["_ddb_raw"]).toBeUndefined();
    const meta = nativeFields["_ddb_meta"] as Record<string, unknown>;
    expect(Object.keys(meta).sort()).toEqual(["big_nums", "ns_exact", "sets"]);
    expect(meta["sets"]).toEqual({ ss: "SS", ns: "NS", bs: "BS", "lst[2]": "SS" });
    expect(meta["big_nums"]).toEqual({
      big: "10000000000000000000000000000000000001",
      trail: "1.230",
      "lst[1]": "1.230",
      "mp.sub": "9999999999999999999999",
    });
    expect((meta["ns_exact"] as Record<string, string[]>)["ns"]).toEqual([
      "10",
      "2.5",
      "10000000000000000000000000000000000001",
    ]);

    const back = documentFieldsToItem(nativeFields);
    expect(back["n"]).toEqual({ N: "-42.5" });
    expect(back["big"]).toEqual({ N: "10000000000000000000000000000000000001" });
    expect(back["trail"]).toEqual({ N: "1.230" });
    expect(back["ss"]).toEqual({ SS: ["a", "b"] });

    const strictFields = itemToDocumentFields(item, SchemaMode.STRICT_ENVELOPE);
    expect(typeof strictFields["_ddb_raw"]).toBe("string");
    expect(documentFieldsToItem(strictFields)["nil"]).toEqual({ NULL: true });
  });

  it("validates empty sets, NULL=false, >400 KiB items, and ELEN order", () => {
    const ordered = [
      "-100",
      "-2.5",
      "0",
      "0.5",
      "9",
      "100",
      "10000000000000000000000000000000000000",
      "10000000000000000000000000000000000001",
    ].map(encodeElen);
    expect(ordered).toEqual([...ordered].sort());
    expect(ordered[6]).not.toBe(ordered[7]);

    expect(() => encodeElen("100000000000000000000000000000000000001")).toThrow(ValidationException);
    expect(() => itemToDocumentFields({ PK: { S: "1" }, bad: { SS: [] } })).toThrow(ValidationException);
    expect(() => itemToDocumentFields({ PK: { S: "1" }, bad: { NULL: false } })).toThrow(ValidationException);
    for (const badAv of [
      { L: "not-a-list" },
      { M: "not-a-dict" },
      { B: "not-base64!" },
      { SS: "not-a-list" },
      { NS: "not-a-list" },
      { BS: "not-a-list" },
      { BS: ["not-base64!"] },
      { SS: [123] },
      { NS: ["not-a-num"] },
      { S: 123 },
      { N: "not-a-num" },
      { BOOL: "true" },
    ]) {
      expect(() =>
        itemToDocumentFields({ PK: { S: "1" }, bad: badAv } as unknown as Record<string, never>),
      ).toThrow(ValidationException);
    }
    expect(() =>
      itemToDocumentFields({ PK: { S: "1" }, big: { S: "x".repeat(MAX_DYNAMODB_ITEM_BYTES + 1) } }),
    ).toThrow(ValidationException);
  });

  it("supports DocumentClient Put/Get/Update/Delete, minification-safe send, audit propagation, and atomic TransactWriteItems", async () => {
    const fake = new FakeFirestore();
    const docClient = DynamoDBBridgeDocumentClient.from({ firestore: fake as unknown as Firestore });
    expect(docClient.native).toBe(fake);

    const secret = "ts-secret-jwt-value";
    const bound = docClient.forAuditActor({ actor: "alice@corp.com", reason: "order-ts", oidcToken: secret });
    expect(bound.effectiveAuditActor()?.actor).toBe("alice@corp.com");

    // Simulate minified constructor.name on command instance
    const putCmd = new PutCommand({
      TableName: "Orders",
      Item: { PK: "CUST#1", SK: "ORD#1", status: "CREATED" },
    });
    Object.defineProperty(putCmd, "constructor", { value: { name: "a" } });
    await bound.send(putCmd);

    expect(fake.cols.get("Orders")?.has("CUST#1#~#ORD#1")).toBe(true);
    expect(fake.recordedReasons.some((r) => r.includes("actor=alice@corp.com"))).toBe(true);
    expect(fake.recordedReasons.every((r) => !r.includes(secret))).toBe(true);

    const updated = await bound.send(
      new UpdateCommand({
        TableName: "Orders",
        Key: { PK: "CUST#1", SK: "ORD#1" },
        UpdateExpression: "SET #s = :s",
        ExpressionAttributeNames: { "#s": "status" },
        ExpressionAttributeValues: { ":s": "PAID" },
        ReturnValues: "ALL_NEW",
      }),
    );
    expect((updated["Attributes"] as Record<string, unknown>)["status"]).toBe("PAID");

    const got = await bound.send(new GetCommand({ TableName: "Orders", Key: { PK: "CUST#1", SK: "ORD#1" } }));
    expect((got["Item"] as Record<string, unknown>)["status"]).toBe("PAID");

    const raw = new DynamoDBBridgeClient({ firestore: fake as unknown as Firestore });
    await expect(
      raw.send(
        new PutItemCommand({
          TableName: "Orders",
          Item: {},
        }),
      ),
    ).rejects.toThrow(ValidationException);
    await expect(
      raw.send(
        new PutItemCommand({
          TableName: "Orders",
          Item: { PK: { B: "not-base64!" } },
        }),
      ),
    ).rejects.toThrow(ValidationException);

    await expect(
      raw.send(
        new PutItemCommand({
          TableName: "Orders",
          Item: { PK: { S: "CUST#1" }, SK: { S: "ORD#1" } },
          ConditionExpression: "attribute_not_exists(PK)",
        }),
      ),
    ).rejects.toThrow(ConditionalCheckFailedException);

    // Atomic rollback check: item 0 must not commit if item 1 fails condition
    await expect(
      raw.send(
        new TransactWriteItemsCommand({
          TransactItems: [
            { Put: { TableName: "Orders", Item: { PK: { S: "TX#ROLLBACK" }, SK: { S: "1" } } } },
            { Put: { TableName: "Orders", Item: { PK: { S: "CUST#1" }, SK: { S: "ORD#1" } }, ConditionExpression: "attribute_not_exists(PK)" } },
          ],
        }),
      ),
    ).rejects.toThrow(TransactionCanceledException);
    expect(fake.cols.get("Orders")?.has("TX#ROLLBACK#~#1")).toBe(false);

    const txItems = [{ Put: { TableName: "Orders", Item: { PK: { S: "TX#1" }, SK: { S: "A" } }, ConditionExpression: "attribute_not_exists(PK)" } }];
    await raw.send(new TransactWriteItemsCommand({ TransactItems: txItems, ClientRequestToken: "tok-1" }));
    await raw.send(new TransactWriteItemsCommand({ TransactItems: txItems, ClientRequestToken: "tok-1" }));
    await expect(
      raw.send(new TransactWriteItemsCommand({ TransactItems: [{ Put: { TableName: "Orders", Item: { PK: { S: "TX#2" } } } }], ClientRequestToken: "tok-1" })),
    ).rejects.toThrow(IdempotentParameterMismatchException);
    await expect(raw.send(new TransactWriteItemsCommand({ TransactItems: txItems }))).rejects.toThrow(
      TransactionCanceledException,
    );

    await bound.send(new DeleteCommand({ TableName: "Orders", Key: { PK: "CUST#1", SK: "ORD#1" } }));
    const gone = await bound.send(new GetCommand({ TableName: "Orders", Key: { PK: "CUST#1", SK: "ORD#1" } }));
    expect(gone["Item"]).toBeUndefined();
  });

  it("preserves __proto__ and Object.prototype keys as own properties without prototype pollution", () => {
    const item = JSON.parse(
      '{"PK":{"S":"p1"},"__proto__":{"M":{"polluted":{"BOOL":true}}},"toString":{"S":"literal"}}',
    ) as AttributeValueMap;

    const fields = itemToDocumentFields(item);
    expect(Object.getPrototypeOf(fields)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(fields, "__proto__")).toBe(true);
    expect(fields["__proto__"]).toEqual({ polluted: true });
    expect("polluted" in fields).toBe(false);
    expect(fields["toString"]).toBe("literal");

    const roundTripped = documentFieldsToItem(fields);
    expect(Object.getPrototypeOf(roundTripped)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(roundTripped, "__proto__")).toBe(true);
    expect(roundTripped["__proto__"]).toEqual({ M: { polluted: { BOOL: true } } });
    expect(roundTripped["toString"]).toEqual({ S: "literal" });

    const unmarshaled = unmarshalTypedItem(roundTripped);
    expect(Object.getPrototypeOf(unmarshaled)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(unmarshaled, "__proto__")).toBe(true);
    expect(unmarshaled["__proto__"]).toEqual({ polluted: true });

    const marshaled = marshalDocumentItem(unmarshaled);
    expect(Object.getPrototypeOf(marshaled)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(marshaled, "__proto__")).toBe(true);
    expect(marshaled["__proto__"]).toEqual({ M: { polluted: { BOOL: true } } });
  });
});

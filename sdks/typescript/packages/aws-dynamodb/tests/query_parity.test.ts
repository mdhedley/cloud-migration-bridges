import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Firestore } from "@google-cloud/firestore";
import {
  BridgeKernelError,
  SchemaMode,
  compileQuery,
  evalResidualBatch,
  parseJsonLossless,
} from "@cloud-migration-bridges/core";
import { describe, expect, it } from "vitest";
import {
  type AttributeValueMap,
  ConditionalCheckFailedException,
  DeleteItemCommand,
  type DynamoAttributeValue,
  DynamoDBBridgeClient,
  type DynamoTableSchema,
  ExecuteStatementCommand,
  PutItemCommand,
  QueryCommand,
  ScanCommand,
  UpdateItemCommand,
  ValidationException,
  itemToDocumentFields,
} from "../src/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..", "..", "..", "..", "..");
const DDB_EXPR_GOLDEN = path.join(REPO_ROOT, "conformance", "vectors", "queries", "ddb-expr.golden.json");
const DDB_PARTIQL_GOLDEN = path.join(REPO_ROOT, "conformance", "vectors", "queries", "ddb-partiql.golden.json");
const SEED_PATH = path.join(REPO_ROOT, "conformance", "queries", "datasets", "torture-seed.v1.json");

const TORTURE_SCHEMA: DynamoTableSchema = {
  name: "torture",
  pk: { name: "pk", type: "S" },
  sk: { name: "sk", type: "S" },
  gsis: {
    gsi_status: {
      name: "gsi_status",
      pk: { name: "status", type: "S" },
      sk: { name: "count", type: "N" },
      projectionType: "ALL",
    },
  },
};

function genericAnyToAv(v: unknown): DynamoAttributeValue {
  if (v === null || v === undefined) return { NULL: true };
  if (typeof v === "boolean") return { BOOL: v };
  if (typeof v === "string") return { S: v };
  if (typeof v === "number" || typeof v === "bigint") return { N: String(v) };
  if (Array.isArray(v)) return { L: v.map(genericAnyToAv) };
  if (typeof v === "object") {
    const m: AttributeValueMap = {};
    for (const [k, val] of Object.entries(v as Record<string, unknown>)) {
      m[k] = genericAnyToAv(val);
    }
    return { M: m };
  }
  return { S: String(v) };
}

function tortureRecordToWireItem(rec: Record<string, unknown>): AttributeValueMap {
  const out: AttributeValueMap = {};
  for (const [k, v] of Object.entries(rec)) {
    if (k === "numDec") continue;
    if (k === "num" && typeof rec["numDec"] === "string" && rec["numDec"] !== "") {
      out["num"] = { N: rec["numDec"] };
      continue;
    }
    if (k === "bin" && typeof v === "string") {
      out["bin"] = { B: v };
      continue;
    }
    if (k === "sets" && v && typeof v === "object" && !Array.isArray(v)) {
      const sm = v as { ss?: string[]; ns?: string[]; bs?: string[] };
      const setsM: AttributeValueMap = {};
      if (Array.isArray(sm.ss) && sm.ss.length > 0) setsM["ss"] = { SS: [...sm.ss].sort() };
      if (Array.isArray(sm.ns) && sm.ns.length > 0) setsM["ns"] = { NS: sm.ns };
      if (Array.isArray(sm.bs) && sm.bs.length > 0) setsM["bs"] = { BS: sm.bs };
      out["sets"] = { M: setsM };
      continue;
    }
    out[k] = genericAnyToAv(v);
  }
  return out;
}

class InMemoryFirestore {
  readonly cols = new Map<string, Map<string, Record<string, unknown>>>();

  collection(name: string) {
    let map = this.cols.get(name);
    if (!map) {
      map = new Map();
      this.cols.set(name, map);
    }
    const store = map;
    return {
      doc(id: string) {
        return {
          id,
          async get() {
            const d = store.get(id);
            return { id, exists: d !== undefined, data: () => (d ? structuredClone(d) : undefined) };
          },
          async set(data: Record<string, unknown>) {
            store.set(id, structuredClone(data));
          },
          async delete() {
            store.delete(id);
          },
        };
      },
      async get() {
        const docs = [];
        for (const [id, data] of store.entries()) {
          docs.push({ id, exists: true, data: () => structuredClone(data) });
        }
        return { docs };
      },
    };
  }

  async runTransaction<T>(fn: (tx: unknown) => Promise<T>): Promise<T> {
    const staged: Array<() => Promise<unknown>> = [];
    const res = await fn({
      get: (ref: { get(): Promise<unknown> }) => ref.get(),
      set: (ref: { set(d: Record<string, unknown>): Promise<unknown> }, data: Record<string, unknown>) => {
        staged.push(() => ref.set(data));
      },
      delete: (ref: { delete(): Promise<unknown> }) => {
        staged.push(() => ref.delete());
      },
    });
    for (const op of staged) await op();
    return res;
  }
}

describe("aws-dynamodb Stage 2 Wasm golden parity & client operations", () => {
  it("matches ddb-expr.golden.json Scan, Condition, and Query vectors via Wasm kernel", () => {
    if (!fs.existsSync(DDB_EXPR_GOLDEN)) return;
    const golden = parseJsonLossless(fs.readFileSync(DDB_EXPR_GOLDEN, "utf-8")) as {
      vectors: Array<{
        id: string;
        subMode: string;
        input: Record<string, unknown>;
        expected: { status: number; matchedIds?: string[]; matched?: boolean };
      }>;
    };
    const seed = parseJsonLossless(fs.readFileSync(SEED_PATH, "utf-8")) as {
      records: Array<Record<string, unknown>>;
    };
    const seedItems = seed.records.map(tortureRecordToWireItem);
    const byId = new Map<string, AttributeValueMap>();
    for (const it of seedItems) {
      const idAv = it["id"];
      if (idAv && "S" in idAv) byId.set(idAv.S, it);
    }

    let scanCount = 0;
    let condCount = 0;
    let queryCount = 0;

    for (const vec of golden.vectors) {
      const inp = vec.input;
      const wantStatus = vec.expected.status || 200;
      const names = (inp["expressionAttributeNames"] ?? inp["ExpressionAttributeNames"]) as
        | Record<string, string>
        | undefined;
      const values = (inp["expressionAttributeValues"] ?? inp["ExpressionAttributeValues"]) as
        | Record<string, unknown>
        | undefined;
      const strField = (...keys: string[]): string => {
        for (const k of keys) {
          if (typeof inp[k] === "string") return inp[k] as string;
        }
        return "";
      };

      if (vec.subMode === "scan") {
        scanCount++;
        const flt = strField("filterExpression", "FilterExpression", "expression");
        const proj = strField("projectionExpression", "ProjectionExpression");
        const limit = typeof inp["limit"] === "number" ? inp["limit"] : undefined;

        if (wantStatus >= 400) {
          expect(
            () =>
              compileQuery({
                dialect: "ddb-expr",
                tableSchema: TORTURE_SCHEMA as unknown as Record<string, unknown>,
                query: flt,
                projection: proj,
                names,
                values,
                limit,
              }),
            `[${vec.id}]`,
          ).toThrow(BridgeKernelError);
          continue;
        }

        const compiled = compileQuery({
          dialect: "ddb-expr",
          tableSchema: TORTURE_SCHEMA as unknown as Record<string, unknown>,
          query: flt,
          projection: proj,
          names,
          values,
          limit,
        });
        expect(compiled.error, `[${vec.id}]`).toBeUndefined();

        const res = evalResidualBatch({
          dialect: "ddb-expr",
          query: flt,
          names,
          values,
          wireItems: true,
          docs: seedItems,
        });
        expect(res.kind).toBe("indices");
        if (res.kind === "indices" && vec.expected.matchedIds && !limit) {
          const gotIds = res.indices
            .map((idx) => {
              const idAv = seedItems[idx]?.["id"];
              return idAv && "S" in idAv ? idAv.S : "";
            })
            .sort();
          const wantIds = [...vec.expected.matchedIds].sort();
          expect(gotIds, `[${vec.id}] flt=${flt}`).toEqual(wantIds);
        }
      } else if (vec.subMode === "condition") {
        condCount++;
        const cond = strField("conditionExpression", "ConditionExpression", "expression");
        const targetId = strField("targetId") || "rec-00";
        const target = byId.get(targetId) ?? {};

        if (wantStatus >= 400) {
          let passed = false;
          try {
            const res = evalResidualBatch({
              dialect: "ddb-expr",
              query: cond,
              names,
              values,
              wireItems: true,
              docs: [target],
            });
            passed = res.kind === "indices" && res.indices.length === 1;
          } catch (err) {
            expect(err, `[${vec.id}]`).toBeInstanceOf(BridgeKernelError);
            passed = false;
          }
          expect(passed, `[${vec.id}] cond=${cond}`).toBe(false);
        } else {
          const res = evalResidualBatch({
            dialect: "ddb-expr",
            query: cond,
            names,
            values,
            wireItems: true,
            docs: [target],
          });
          expect(res, `[${vec.id}] cond=${cond}`).toEqual({ kind: "indices", indices: [0] });
        }
      } else if (vec.subMode === "query") {
        queryCount++;
        const kc = strField("keyConditionExpression", "KeyConditionExpression", "expression");
        const flt = strField("filterExpression", "FilterExpression");
        const proj = strField("projectionExpression", "ProjectionExpression");
        const indexName = strField("indexName", "IndexName") || undefined;
        const limit = typeof inp["limit"] === "number" ? inp["limit"] : undefined;
        const scanForward = typeof inp["scanIndexForward"] === "boolean" ? inp["scanIndexForward"] : undefined;

        if (wantStatus >= 400) {
          expect(
            () =>
              compileQuery({
                dialect: "ddb-expr",
                tableSchema: TORTURE_SCHEMA as unknown as Record<string, unknown>,
                indexName,
                keyCondition: kc,
                query: flt,
                projection: proj,
                names,
                values,
                limit,
                scanForward,
              }),
            `[${vec.id}]`,
          ).toThrow(BridgeKernelError);
        } else {
          const compiled = compileQuery({
            dialect: "ddb-expr",
            tableSchema: TORTURE_SCHEMA as unknown as Record<string, unknown>,
            indexName,
            keyCondition: kc,
            query: flt,
            projection: proj,
            names,
            values,
            limit,
            scanForward,
          });
          expect(compiled.error, `[${vec.id}]`).toBeUndefined();
        }
      }
    }

    expect(scanCount).toBeGreaterThanOrEqual(150);
    expect(condCount).toBeGreaterThanOrEqual(70);
    expect(queryCount).toBeGreaterThanOrEqual(70);
  });

  it("matches ddb-partiql.golden.json SELECT vectors via Wasm kernel", () => {
    if (!fs.existsSync(DDB_PARTIQL_GOLDEN)) return;
    const golden = parseJsonLossless(fs.readFileSync(DDB_PARTIQL_GOLDEN, "utf-8")) as {
      vectors: Array<{
        id: string;
        subMode: string;
        input: { statement?: string; Statement?: string; parameters?: unknown[]; Parameters?: unknown[] };
        expected: { status: number; matchedIds?: string[] };
      }>;
    };
    const seed = parseJsonLossless(fs.readFileSync(SEED_PATH, "utf-8")) as {
      records: Array<Record<string, unknown>>;
    };
    const seedItems = seed.records.map(tortureRecordToWireItem);

    let executed = 0;
    for (const vec of golden.vectors) {
      if (vec.subMode !== "partiql-select") continue;
      executed++;
      const stmt = vec.input.statement ?? vec.input.Statement ?? "";
      const params = vec.input.parameters ?? vec.input.Parameters;
      const wantStatus = vec.expected.status || 200;

      if (wantStatus >= 400) {
        let errored = false;
        try {
          const compiled = compileQuery({
            dialect: "ddb-partiql",
            tableSchema: TORTURE_SCHEMA as unknown as Record<string, unknown>,
            query: stmt,
            params,
          });
          if (compiled.error) errored = true;
          else {
            evalResidualBatch({
              dialect: "ddb-partiql",
              query: stmt,
              params,
              wireItems: true,
              docs: seedItems.slice(0, 5),
            });
          }
        } catch (err) {
          expect(err).toBeInstanceOf(BridgeKernelError);
          errored = true;
        }
        expect(errored, `[${vec.id}] stmt=${stmt}`).toBe(true);
        continue;
      }

      const compiled = compileQuery({
        dialect: "ddb-partiql",
        tableSchema: TORTURE_SCHEMA as unknown as Record<string, unknown>,
        query: stmt,
        params,
      });
      expect(compiled.error, `[${vec.id}]`).toBeUndefined();

      const res = evalResidualBatch({
        dialect: "ddb-partiql",
        query: stmt,
        params,
        wireItems: true,
        docs: seedItems,
      });
      if (vec.expected.matchedIds && !/\bORDER\s+BY\b/i.test(stmt)) {
        // Note: if projection omits `id` (e.g. `select unique_key from torture`), matchedIds in golden is [].
        const selectMatch = stmt.match(/^\s*select\s+(.*?)\s+from\s+/i);
        const selectProj = selectMatch?.[1]?.trim() ?? "*";
        const projectsId =
          selectProj === "*" ||
          selectProj
            .split(",")
            .map((s) => s.trim().toLowerCase())
            .includes("id");
        if (projectsId) {
          expect(res.kind).toBe("indices");
          if (res.kind === "indices") {
            const gotIds = res.indices
              .map((idx) => {
                const idAv = seedItems[idx]?.["id"];
                return idAv && "S" in idAv ? idAv.S : "";
              })
              .sort();
            const wantIds = [...vec.expected.matchedIds].sort();
            expect(gotIds, `[${vec.id}] stmt=${stmt}`).toEqual(wantIds);
          }
        }
      }
    }

    expect(executed).toBeGreaterThanOrEqual(200);
  });

  it("supports DynamoDBBridgeClient Query, Scan, ExecuteStatement, rich ConditionExpression, and UpdateExpression", async () => {
    const fake = new InMemoryFirestore();
    const client = new DynamoDBBridgeClient({
      firestore: fake as unknown as Firestore,
      tableSchemas: { Orders: TORTURE_SCHEMA },
    });

    await client.send(
      new PutItemCommand({
        TableName: "Orders",
        Item: {
          pk: { S: "P1" },
          sk: { S: "SK#1" },
          status: { S: "open" },
          qty: { N: "10" },
          tags: { SS: ["a", "b"] },
        },
        ConditionExpression: "attribute_not_exists(pk)",
      }),
    );
    await client.send(
      new PutItemCommand({
        TableName: "Orders",
        Item: {
          pk: { S: "P1" },
          sk: { S: "SK#2" },
          status: { S: "closed" },
          qty: { N: "25" },
        },
      }),
    );

    // Rich ConditionExpression with reserved keyword & alias validation
    await expect(
      client.send(
        new PutItemCommand({
          TableName: "Orders",
          Item: { pk: { S: "P1" }, sk: { S: "SK#1" }, status: { S: "x" } },
          ConditionExpression: "#st = :closed AND qty > :min",
          ExpressionAttributeNames: { "#st": "status" },
          ExpressionAttributeValues: { ":closed": { S: "closed" }, ":min": { N: "5" } },
        }),
      ),
    ).rejects.toThrow(ConditionalCheckFailedException);

    // Reserved keyword 'status' without alias must throw ValidationException via Wasm kernel
    await expect(
      client.send(
        new DeleteItemCommand({
          TableName: "Orders",
          Key: { pk: { S: "P1" }, sk: { S: "SK#1" } },
          ConditionExpression: "status = :s",
          ExpressionAttributeValues: { ":s": { S: "open" } },
        }),
      ),
    ).rejects.toThrow(ValidationException);

    // UpdateItem with arithmetic + ADD/DELETE
    const updated = await client.send(
      new UpdateItemCommand({
        TableName: "Orders",
        Key: { pk: { S: "P1" }, sk: { S: "SK#1" } },
        UpdateExpression: "SET qty = qty + :inc, #st = if_not_exists(missing, :next) DELETE tags :rm",
        ExpressionAttributeNames: { "#st": "status" },
        ExpressionAttributeValues: {
          ":inc": { N: "5" },
          ":next": { S: "active" },
          ":rm": { SS: ["a"] },
          ":ten": { N: "10" },
        },
        ConditionExpression: "attribute_exists(pk) AND qty = :ten",
        ReturnValues: "ALL_NEW",
      }),
    );
    const attrs = updated["Attributes"] as AttributeValueMap;
    expect(attrs["qty"]).toEqual({ N: "15" });
    expect(attrs["status"]).toEqual({ S: "active" });
    expect(attrs["tags"]).toEqual({ SS: ["b"] });

    // QueryCommand with KeyConditionExpression + FilterExpression
    const qRes = await client.send(
      new QueryCommand({
        TableName: "Orders",
        KeyConditionExpression: "pk = :pk AND begins_with(sk, :pref)",
        FilterExpression: "#st = :st",
        ExpressionAttributeNames: { "#st": "status" },
        ExpressionAttributeValues: {
          ":pk": { S: "P1" },
          ":pref": { S: "SK#" },
          ":st": { S: "active" },
        },
      }),
    );
    expect(qRes["Count"]).toBe(1);
    expect((qRes["Items"] as AttributeValueMap[])[0]?.["sk"]).toEqual({ S: "SK#1" });

    // ScanCommand
    const sRes = await client.send(
      new ScanCommand({
        TableName: "Orders",
        FilterExpression: "qty >= :q",
        ExpressionAttributeValues: { ":q": { N: "20" } },
        ProjectionExpression: "pk, qty",
      }),
    );
    expect(sRes["Count"]).toBe(1);
    expect((sRes["Items"] as AttributeValueMap[])[0]).toEqual({ pk: { S: "P1" }, qty: { N: "25" } });

    // ExecuteStatementCommand (PartiQL)
    const pRes = await client.send(
      new ExecuteStatementCommand({
        TableName: "Orders",
        Statement: 'SELECT * FROM "Orders" WHERE pk = ? AND qty >= ?',
        Parameters: [{ S: "P1" }, { N: "20" }],
      }),
    );
    expect((pRes["Items"] as AttributeValueMap[]).length).toBe(1);

    // wireItems=false bilingual native evaluation check
    const nativeDoc = itemToDocumentFields(
      { pk: { S: "P1" }, qty: { N: "9007199254740993" } },
      SchemaMode.BILINGUAL_NATIVE,
    );
    const nativeRes = evalResidualBatch({
      dialect: "ddb-expr",
      query: "qty = :big",
      values: { ":big": { N: "9007199254740993" } },
      wireItems: false,
      schemaMode: SchemaMode.BILINGUAL_NATIVE,
      docs: [nativeDoc],
    });
    expect(nativeRes).toEqual({ kind: "indices", indices: [0] });
  });

  it("enforces BRIDGE_MAX_RESIDUAL_SCAN_DOCS=5 with ValidationException httpStatus=400 and errorOrigin=bridge-semantic-strict", async () => {
    const fake = new InMemoryFirestore();
    const client = new DynamoDBBridgeClient({
      firestore: fake as unknown as Firestore,
      tableSchemas: { Orders: TORTURE_SCHEMA },
    });
    for (let i = 0; i < 6; i++) {
      await client.send(
        new PutItemCommand({
          TableName: "Orders",
          Item: {
            pk: { S: "P1" },
            sk: { S: `SK#${i}` },
            status: { S: "open" },
          },
        }),
      );
    }

    const prev = process.env["BRIDGE_MAX_RESIDUAL_SCAN_DOCS"];
    process.env["BRIDGE_MAX_RESIDUAL_SCAN_DOCS"] = "5";
    try {
      let scanErr: unknown;
      try {
        await client.send(
          new ScanCommand({
            TableName: "Orders",
            FilterExpression: "#st = :s",
            ExpressionAttributeNames: { "#st": "status" },
            ExpressionAttributeValues: { ":s": { S: "open" } },
          }),
        );
      } catch (err) {
        scanErr = err;
      }
      expect(scanErr).toBeInstanceOf(ValidationException);
      expect((scanErr as ValidationException).httpStatus).toBe(400);
      expect((scanErr as ValidationException).errorOrigin).toBe("bridge-semantic-strict");

      let queryErr: unknown;
      try {
        await client.send(
          new QueryCommand({
            TableName: "Orders",
            KeyConditionExpression: "pk = :pk",
            ExpressionAttributeValues: { ":pk": { S: "P1" } },
          }),
        );
      } catch (err) {
        queryErr = err;
      }
      expect(queryErr).toBeInstanceOf(ValidationException);
      expect((queryErr as ValidationException).httpStatus).toBe(400);
      expect((queryErr as ValidationException).errorOrigin).toBe("bridge-semantic-strict");

      for (const stmtInput of [
        { Statement: 'SELECT * FROM "Orders" WHERE "status" = ?', Parameters: [{ S: "open" }] },
        { Statement: "SELECT * FROM Orders WHERE status = ?", Parameters: [{ S: "open" }] },
        { Statement: "SELECT * FROM Orders" },
      ]) {
        let pqlErr: unknown;
        try {
          await client.send(new ExecuteStatementCommand(stmtInput));
        } catch (err) {
          pqlErr = err;
        }
        expect(pqlErr, stmtInput.Statement).toBeInstanceOf(ValidationException);
        expect((pqlErr as ValidationException).httpStatus, stmtInput.Statement).toBe(400);
        expect((pqlErr as ValidationException).errorOrigin, stmtInput.Statement).toBe("bridge-semantic-strict");
      }
    } finally {
      if (prev === undefined) {
        delete process.env["BRIDGE_MAX_RESIDUAL_SCAN_DOCS"];
      } else {
        process.env["BRIDGE_MAX_RESIDUAL_SCAN_DOCS"] = prev;
      }
    }
  });

  it("resolves ExecuteStatementCommand table name from PartiQL FROM clause without TableName or TableSchema", async () => {
    const fake = new InMemoryFirestore();
    const client = new DynamoDBBridgeClient({
      firestore: fake as unknown as Firestore,
    });

    await client.send(
      new PutItemCommand({
        TableName: "Orders",
        Item: {
          pk: { S: "P1" },
          sk: { S: "SK#1" },
          status: { S: "open" },
        },
      }),
    );
    await client.send(
      new PutItemCommand({
        TableName: "Orders",
        Item: {
          pk: { S: "P1" },
          sk: { S: "SK#2" },
          status: { S: "closed" },
        },
      }),
    );

    const cases: Array<{ label: string; input: ExecuteStatementCommand["input"] }> = [
      {
        label: "quoted table",
        input: {
          Statement: 'SELECT * FROM "Orders" WHERE "status" = ?',
          Parameters: [{ S: "open" }],
        },
      },
      {
        label: "quoted table and index",
        input: {
          Statement: 'SELECT * FROM "Orders"."gsi_status" WHERE status = ?',
          Parameters: [{ S: "open" }],
        },
      },
      {
        label: "unquoted table",
        input: {
          Statement: "SELECT * FROM Orders WHERE status = ?",
          Parameters: [{ S: "open" }],
        },
      },
      {
        label: "unquoted table and index",
        input: {
          Statement: "SELECT * FROM Orders.gsi_status WHERE status = ?",
          Parameters: [{ S: "open" }],
        },
      },
      {
        label: "empty TableName fallback",
        input: {
          TableName: "",
          Statement: 'SELECT * FROM "Orders" WHERE "status" = ?',
          Parameters: [{ S: "open" }],
        },
      },
    ];

    for (const c of cases) {
      const res = await client.send(new ExecuteStatementCommand(c.input));
      const items = res["Items"] as AttributeValueMap[];
      expect(items.length, c.label).toBe(1);
      expect(items[0]?.["sk"], c.label).toEqual({ S: "SK#1" });
    }
  });
});

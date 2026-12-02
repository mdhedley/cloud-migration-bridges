import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { Firestore } from "@google-cloud/firestore";
import {
  CosmosBadRequestError,
  CosmosBridgeError,
  GcpCosmosClient,
  GcpTableClient,
  type PatchOperation,
  TableBridgeError,
  applyCosmosPatch,
  currentRequestReason,
  executeCosmosSql,
  parseJsonPreservingUnsafeBigInt,
  stringifyJsonWithBigInt,
  tableDocId,
} from "../src/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..", "..", "..", "..", "..");
const COSMOS_SQL_GOLDEN_PATH = path.join(REPO_ROOT, "conformance", "vectors", "queries", "cosmos-sql.golden.json");
const COSMOS_PATCH_GOLDEN_PATH = path.join(REPO_ROOT, "conformance", "vectors", "queries", "cosmos-patch.golden.json");
const TABLE_ODATA_GOLDEN_PATH = path.join(REPO_ROOT, "conformance", "vectors", "queries", "table-odata.golden.json");
const SEED_PATH = path.join(REPO_ROOT, "conformance", "queries", "datasets", "torture-seed.v1.json");

function stripUnderscoreFields(val: unknown): unknown {
  if (!Array.isArray(val)) return val;
  return val.map((el) => {
    if (el !== null && typeof el === "object" && !Array.isArray(el)) {
      const cleaned: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(el as Record<string, unknown>)) {
        if (!k.startsWith("_")) {
          cleaned[k] = v;
        }
      }
      return cleaned;
    }
    return el;
  });
}

async function hasDistinguishingOrderBy(
  container: ReturnType<ReturnType<GcpCosmosClient["database"]>["container"]>,
  query: string,
): Promise<boolean> {
  const upper = query.toUpperCase();
  const idx = upper.indexOf("ORDER BY");
  if (idx < 0) return false;
  let rest = query.slice(idx + "ORDER BY".length).trim();
  const offIdx = rest.toUpperCase().indexOf("OFFSET");
  if (offIdx >= 0) {
    rest = rest.slice(0, offIdx).trim();
  }
  for (const term of rest.split(",")) {
    let expr = term.trim();
    const upTerm = expr.toUpperCase();
    if (upTerm.endsWith(" DESC")) expr = expr.slice(0, -5).trim();
    else if (upTerm.endsWith(" ASC")) expr = expr.slice(0, -4).trim();
    if (!expr) continue;
    try {
      const res = await container.items.query({ query: `SELECT (${expr}) AS v FROM c` }).fetchAll();
      const seen = new Set<string>();
      for (const r of res.resources) {
        seen.add(stringifyJsonWithBigInt(r, true));
        if (seen.size > 1) return true;
      }
    } catch {
      return true;
    }
  }
  return false;
}

function createFakeFirestore() {
  const store = new Map<string, { data: Record<string, unknown>; ts: Date }>();
  function makeDocRef(name: string, id: string) {
    const key = `${name}/${id}`;
    return {
      async get() {
        const entry = store.get(key);
        if (!entry) return { exists: false, id, data: () => undefined };
        return { exists: true, id, updateTime: entry.ts, data: () => structuredClone(entry.data) };
      },
      async set(data: Record<string, unknown>) {
        const prev = store.get(key)?.ts ?? new Date(Date.UTC(2026, 10, 28, 12, 0, 0));
        store.set(key, { data: structuredClone(data), ts: new Date(prev.getTime() + 1) });
      },
      async delete() {
        store.delete(key);
      },
    };
  }
  const fake = {
    collection(name: string) {
      return {
        doc(id: string) {
          return makeDocRef(name, id);
        },
        async get() {
          void currentRequestReason();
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
  return { fake: fake as unknown as Firestore, store };
}

describe("azure-cosmos-nosql Stage 2 Wasm golden vector parity", () => {
  it("matches all cosmos-sql.golden.json vectors including aggregates, subqueries, and strict errors", async () => {
    if (!fs.existsSync(COSMOS_SQL_GOLDEN_PATH)) {
      return;
    }
    const golden = parseJsonPreservingUnsafeBigInt(fs.readFileSync(COSMOS_SQL_GOLDEN_PATH, "utf-8")) as {
      vectors: Array<{
        id: string;
        strictModeExpected?: boolean;
        input: {
          query: string;
          parameters?: Array<{ name: string; value: unknown }>;
          partitionKey?: unknown;
          documents?: Array<Record<string, unknown>>;
        };
        expected: { status: number; substatus?: number; items: unknown[] };
      }>;
    };
    const seed = parseJsonPreservingUnsafeBigInt(fs.readFileSync(SEED_PATH, "utf-8")) as {
      records: Array<Record<string, unknown>>;
    };

    const { fake } = createFakeFirestore();
    const client = new GcpCosmosClient({ firestore: fake });
    const container = client.database("conformance").container("torture");

    const baseDocs: Record<string, unknown>[] = [];
    for (const rec of seed.records) {
      const doc: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(rec)) {
        if (k !== "numDec") doc[k] = v;
      }
      baseDocs.push(doc);
      await container.items.create(doc, rec["pk"]);
    }

    let tested = 0;
    for (const vec of golden.vectors) {
      tested++;
      const inlineDocs = vec.input.documents;
      const pkRaw = Array.isArray(vec.input.partitionKey)
        ? vec.input.partitionKey[0]
        : vec.input.partitionKey;
      const pk = pkRaw === null ? undefined : pkRaw;
      const spec = {
        query: vec.input.query,
        parameters: vec.input.parameters ?? [],
      };

      const runQuery = async (): Promise<unknown[]> => {
        if (inlineDocs && inlineDocs.length > 0) {
          const filtered =
            pk !== undefined ? inlineDocs.filter((d) => String(d["pk"]) === String(pk)) : inlineDocs;
          return executeCosmosSql(spec.query, filtered, spec.parameters);
        }
        const res = await container.items.query(spec, pk).fetchAll();
        return res.resources;
      };

      if (vec.strictModeExpected) {
        let caught: unknown;
        try {
          await runQuery();
        } catch (err) {
          caught = err;
        }
        expect(caught, `[${vec.id}]`).toBeInstanceOf(CosmosBadRequestError);
        const cbe = caught as CosmosBridgeError;
        expect(cbe.errorOrigin, `[${vec.id}]`).toBe("bridge-semantic-strict");
        if (vec.expected.substatus && vec.expected.substatus > 0) {
          expect(cbe.subStatus, `[${vec.id}]`).toBe(vec.expected.substatus);
        }
        continue;
      }

      const wantStatus = vec.expected.status || 200;
      if (wantStatus >= 400) {
        await expect(runQuery(), `[${vec.id}]`).rejects.toThrow(CosmosBadRequestError);
        continue;
      }

      const resources = await runQuery();
      let gotNorm = parseJsonPreservingUnsafeBigInt(
        stringifyJsonWithBigInt(stripUnderscoreFields(resources), true),
      ) as unknown[];
      let wantNorm = parseJsonPreservingUnsafeBigInt(
        stringifyJsonWithBigInt(stripUnderscoreFields(vec.expected.items), true),
      ) as unknown[];
      if (!(await hasDistinguishingOrderBy(container, vec.input.query))) {
        gotNorm = [...gotNorm].sort((a, b) =>
          stringifyJsonWithBigInt(a, true).localeCompare(stringifyJsonWithBigInt(b, true)),
        );
        wantNorm = [...wantNorm].sort((a, b) =>
          stringifyJsonWithBigInt(a, true).localeCompare(stringifyJsonWithBigInt(b, true)),
        );
      }
      expect(gotNorm, `[${vec.id}] ${vec.input.query}`).toEqual(wantNorm);
    }

    expect(tested).toBe(golden.vectors.length);
  });

  it("matches all cosmos-patch.golden.json vectors via Wasm evalCosmosPatch", () => {
    if (!fs.existsSync(COSMOS_PATCH_GOLDEN_PATH)) {
      return;
    }
    const golden = parseJsonPreservingUnsafeBigInt(fs.readFileSync(COSMOS_PATCH_GOLDEN_PATH, "utf-8")) as {
      vectors: Array<{
        id: string;
        strictModeExpected?: boolean;
        input: {
          targetId?: string;
          document?: Record<string, unknown>;
          operations?: PatchOperation[];
          condition?: string;
          filterPredicate?: string;
          patch?: { operations?: PatchOperation[]; condition?: string };
        };
        expected: { status: number; result?: Record<string, unknown> };
      }>;
    };
    const seed = parseJsonPreservingUnsafeBigInt(fs.readFileSync(SEED_PATH, "utf-8")) as {
      records: Array<Record<string, unknown>>;
    };
    const byId = new Map<string, Record<string, unknown>>();
    for (const rec of seed.records) {
      const doc: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(rec)) {
        if (k !== "numDec") doc[k] = v;
      }
      if (typeof doc["id"] === "string") {
        byId.set(doc["id"], doc);
      }
    }

    for (let i = 0; i < golden.vectors.length; i++) {
      const vec = golden.vectors[i]!;
      const doc = vec.input.targetId
        ? structuredClone(byId.get(vec.input.targetId)!)
        : vec.input.document
          ? structuredClone(vec.input.document)
          : { id: `patch-${i}`, pk: "P1" };
      const ops = vec.input.patch?.operations ?? vec.input.operations ?? [];
      const condition =
        vec.input.patch?.condition ?? vec.input.filterPredicate ?? vec.input.condition;

      if (vec.strictModeExpected) {
        let caught: unknown;
        try {
          applyCosmosPatch(doc, ops, condition);
        } catch (err) {
          caught = err;
        }
        expect(caught, `[${vec.id}]`).toBeInstanceOf(CosmosBridgeError);
        expect((caught as CosmosBridgeError).errorOrigin, `[${vec.id}]`).toBe("bridge-semantic-strict");
        continue;
      }

      const wantStatus = vec.expected.status || 200;
      if (wantStatus >= 400) {
        let caught: unknown;
        try {
          applyCosmosPatch(doc, ops, condition);
        } catch (err) {
          caught = err;
        }
        expect(caught, `[${vec.id}]`).toBeInstanceOf(CosmosBridgeError);
        expect((caught as CosmosBridgeError).statusCode, `[${vec.id}]`).toBe(wantStatus);
        continue;
      }

      const patched = applyCosmosPatch(doc, ops, condition);
      if (vec.expected.result) {
        for (const [k, wantV] of Object.entries(vec.expected.result)) {
          if (k.startsWith("_")) continue;
          expect(stringifyJsonWithBigInt(patched[k], true), `[${vec.id}] field=${k}`).toBe(
            stringifyJsonWithBigInt(wantV, true),
          );
        }
      }
    }
  });

  it("matches all table-odata.golden.json vectors via GcpTableClient.queryEntities", async () => {
    if (!fs.existsSync(TABLE_ODATA_GOLDEN_PATH)) {
      return;
    }
    const golden = parseJsonPreservingUnsafeBigInt(fs.readFileSync(TABLE_ODATA_GOLDEN_PATH, "utf-8")) as {
      vectors: Array<{
        id: string;
        strictModeExpected?: boolean;
        input: {
          filter?: string;
          select?: string;
          top?: number;
          entities?: Array<Record<string, unknown>>;
        };
        expected: { status: number; matchedIds?: string[] };
      }>;
    };
    const seed = parseJsonPreservingUnsafeBigInt(fs.readFileSync(SEED_PATH, "utf-8")) as {
      records: Array<Record<string, unknown>>;
    };

    const prepEntity = (ent: Record<string, unknown>): Record<string, unknown> => {
      const ec = structuredClone(ent);
      if (ec["PartitionKey"] === undefined && typeof ec["pk"] === "string") {
        ec["PartitionKey"] = ec["pk"].replaceAll("/", "_SLASH_").replaceAll("#", "_HASH_");
      }
      if (ec["RowKey"] === undefined && ec["id"] !== undefined) {
        ec["RowKey"] = ec["id"];
      }
      if (ec["str"] === null) {
        delete ec["str"];
      }
      if ("num" in ec && typeof ec["numDec"] === "string") {
        const numDec = ec["numDec"];
        if (numDec !== "" && !/[.eE]/.test(numDec)) {
          const f = Number(ec["num"]);
          if (f > 9007199254740991 || f < -9007199254740991) {
            delete ec["num"];
          }
        }
      }
      return ec;
    };

    const seedEntities = seed.records.map(prepEntity);

    const runWithEntities = async (
      entities: Record<string, unknown>[],
      vec: (typeof golden.vectors)[number],
    ) => {
      const { fake, store } = createFakeFirestore();
      for (const ent of entities) {
        const pk = String(ent["PartitionKey"] ?? "");
        const rk = String(ent["RowKey"] ?? "");
        store.set(`vectable/${tableDocId(pk, rk)}`, {
          data: structuredClone(ent),
          ts: new Date(Date.UTC(2026, 10, 28, 12, 0, 0)),
        });
      }
      const tbl = new GcpTableClient("vectable", { firestore: fake });
      let filterRaw = vec.input.filter ?? "";
      if (filterRaw) {
        filterRaw = filterRaw.replaceAll("P/SPECIAL", "P_SLASH_SPECIAL").replaceAll("P#🚀", "P_HASH_🚀");
      }
      return tbl.queryEntities({
        filter: filterRaw,
        select: vec.input.select,
        top: vec.input.top,
      });
    };

    const baseSetup = createFakeFirestore();
    for (const ent of seedEntities) {
      const pk = String(ent["PartitionKey"] ?? "");
      const rk = String(ent["RowKey"] ?? "");
      baseSetup.store.set(`vectable/${tableDocId(pk, rk)}`, {
        data: structuredClone(ent),
        ts: new Date(Date.UTC(2026, 10, 28, 12, 0, 0)),
      });
    }
    const baseTbl = new GcpTableClient("vectable", { firestore: baseSetup.fake });

    for (const vec of golden.vectors) {
      const exec = async () => {
        if (vec.input.entities && vec.input.entities.length > 0) {
          return runWithEntities(vec.input.entities.map(prepEntity), vec);
        }
        let filterRaw = vec.input.filter ?? "";
        if (filterRaw) {
          filterRaw = filterRaw.replaceAll("P/SPECIAL", "P_SLASH_SPECIAL").replaceAll("P#🚀", "P_HASH_🚀");
        }
        return baseTbl.queryEntities({
          filter: filterRaw,
          select: vec.input.select,
          top: vec.input.top,
        });
      };

      if (vec.strictModeExpected) {
        let caught: unknown;
        try {
          await exec();
        } catch (err) {
          caught = err;
        }
        expect(caught, `[${vec.id}]`).toBeInstanceOf(TableBridgeError);
        expect((caught as TableBridgeError).errorOrigin, `[${vec.id}]`).toBe("bridge-semantic-strict");
        continue;
      }

      const wantStatus = vec.expected.status || 200;
      if (wantStatus >= 400) {
        await expect(exec(), `[${vec.id}]`).rejects.toThrow(TableBridgeError);
        continue;
      }

      const matched = await exec();
      if (vec.expected.matchedIds) {
        const useComposite =
          vec.expected.matchedIds.length > 0 && vec.expected.matchedIds[0]!.includes("#");
        const gotIds = matched
          .map((e) =>
            useComposite ? `${String(e["PartitionKey"] ?? "")}#${String(e["RowKey"] ?? "")}` : String(e["RowKey"] ?? ""),
          )
          .sort();
        const wantIds = [...vec.expected.matchedIds].sort();
        expect(gotIds, `[${vec.id}] filter=${vec.input.filter ?? ""}`).toEqual(wantIds);
      }
    }
  });
});

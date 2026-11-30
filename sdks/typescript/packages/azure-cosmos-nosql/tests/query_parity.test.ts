import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { Firestore } from "@google-cloud/firestore";
import {
  CosmosBadRequestError,
  GcpCosmosClient,
  currentRequestReason,
  parseJsonPreservingUnsafeBigInt,
  stringifyJsonWithBigInt,
} from "../src/index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, "..", "..", "..", "..", "..");
const GOLDEN_PATH = path.join(REPO_ROOT, "conformance", "vectors", "queries", "cosmos-sql.golden.json");
const SEED_PATH = path.join(REPO_ROOT, "conformance", "queries", "datasets", "torture-seed.v1.json");

const EXCLUDED_TOKENS = [
  "DISTINCT",
  "GROUP BY",
  "COUNT(",
  "MAX(",
  "MIN(",
  "SUM(",
  "FAMILIES.",
  "REGEXMATCH",
  "IIF(",
  "DATETIME",
  "ST_DISTANCE",
  "UDF.",
  "OVER ",
  "EXISTS(",
  "ARRAY(SELECT",
  "FROM R",
  "{",
];

function isTierASql(query: string): boolean {
  const upper = query.toUpperCase();
  return !EXCLUDED_TOKENS.some((tok) => upper.includes(tok));
}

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
  return fake as unknown as Firestore;
}

describe("azure-cosmos-nosql Stage 2 Cosmos SQL oracle parity", () => {
  it("matches upstream azure-cosmos-emulator golden vectors", async () => {
    if (!fs.existsSync(GOLDEN_PATH)) {
      return;
    }
    const golden = parseJsonPreservingUnsafeBigInt(fs.readFileSync(GOLDEN_PATH, "utf-8")) as {
      vectors: Array<{
        id: string;
        input: { query: string; parameters?: Array<{ name: string; value: unknown }>; partitionKey?: unknown };
        expected: { status: number; items: unknown[] };
      }>;
    };
    const seed = parseJsonPreservingUnsafeBigInt(fs.readFileSync(SEED_PATH, "utf-8")) as {
      records: Array<Record<string, unknown>>;
    };

    const client = new GcpCosmosClient({ firestore: createFakeFirestore() });
    const container = client.database("conformance").container("torture");

    for (const rec of seed.records) {
      const doc: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(rec)) {
        if (k !== "numDec") doc[k] = v;
      }
      await container.items.create(doc, rec["pk"]);
    }

    let tested = 0;
    for (const vec of golden.vectors) {
      if (!isTierASql(vec.input.query)) {
        continue;
      }
      tested++;
      const pk = vec.input.partitionKey === null ? undefined : vec.input.partitionKey;
      const spec = {
        query: vec.input.query,
        parameters: vec.input.parameters ?? [],
      };

      if (vec.expected.status >= 400) {
        await expect(container.items.query(spec, pk).fetchAll()).rejects.toThrow(CosmosBadRequestError);
        continue;
      }

      const res = await container.items.query(spec, pk).fetchAll();
      let gotNorm = parseJsonPreservingUnsafeBigInt(
        stringifyJsonWithBigInt(stripUnderscoreFields(res.resources), true),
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

    expect(tested).toBeGreaterThanOrEqual(100);
  });
});

import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  CosmosPreconditionFailedError,
  cosmosDocId,
  deterministicRid,
  encodeDocKeyComponent,
  encodeOrderedStringKey,
  formatCosmosEtag,
  isPlainSafeKey,
  parseCosmosEtag,
} from "../src/index.js";

interface AzureCosmosGoldenVectors {
  schemaVersion: string;
  bridgeId: string;
  docKeyEncoding: Array<{
    name: string;
    partitionKey: string;
    itemId: string;
    expectedCosmosDocId: string;
    pkIsPlainSafe: boolean;
    pkDocKey: string;
    pkOrderedKey: string;
  }>;
  etag: {
    roundTrip: Array<{
      name: string;
      tsNsStr: string;
      expectedEtag: string;
      weakEtag: string;
    }>;
    invalid: Array<{ name: string; input: string }>;
  };
  deterministicRid: Array<{
    name: string;
    databaseId: string;
    containerId: string;
    docId: string;
    expectedStage1Rid: string;
    expectedStage2Rid: string;
  }>;
  deterministicRidHierarchy: Array<{
    name: string;
    parts: string[];
    expectedRid: string;
  }>;
}

function loadVectors(): AzureCosmosGoldenVectors {
  let cur = dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 10; i++) {
    const candidate = join(cur, "conformance", "vectors", "tier-a", "azure-cosmos-nosql.golden.json");
    try {
      return JSON.parse(readFileSync(candidate, "utf8")) as AzureCosmosGoldenVectors;
    } catch {
      cur = resolve(cur, "..");
    }
  }
  throw new Error("azure-cosmos-nosql.golden.json not found");
}

describe("azure-cosmos-nosql tier-a golden vectors", () => {
  it("matches docKeyEncoding, etag, and deterministicRid", () => {
    const vec = loadVectors();
    expect(vec.schemaVersion).toBe("tier-a.vectors.v1");
    expect(vec.bridgeId).toBe("azure-cosmos-nosql");

    for (const c of vec.docKeyEncoding as Array<{
      name: string;
      partitionKey: string;
      itemId: string;
      expectedCosmosDocId: string;
      pkIsPlainSafe: boolean;
      pkDocKey: string;
      pkOrderedKey: string;
    }>) {
      expect(isPlainSafeKey(c.partitionKey), c.name).toBe(c.pkIsPlainSafe);
      expect(encodeDocKeyComponent(c.partitionKey), c.name).toBe(c.pkDocKey);
      expect(encodeOrderedStringKey(c.partitionKey), c.name).toBe(c.pkOrderedKey);
      expect(cosmosDocId(c.partitionKey, c.itemId), c.name).toBe(c.expectedCosmosDocId);
    }

    for (const c of vec.etag.roundTrip as Array<{
      name: string;
      tsNsStr: string;
      expectedEtag: string;
      weakEtag: string;
    }>) {
      const tsNs = BigInt(c.tsNsStr);
      const etag = formatCosmosEtag(tsNs);
      expect(etag, c.name).toBe(c.expectedEtag);
      expect(parseCosmosEtag(etag), c.name).toBe(tsNs);
      expect(parseCosmosEtag(c.weakEtag), c.name).toBe(tsNs);
    }

    for (const c of vec.etag.invalid as Array<{ name: string; input: string }>) {
      expect(() => parseCosmosEtag(c.input), c.name).toThrow(CosmosPreconditionFailedError);
    }

    for (const c of vec.deterministicRid) {
      const rid = deterministicRid("doc", c.databaseId, c.containerId, c.docId);
      expect(rid, c.name).toBe(c.expectedStage1Rid);
      expect(rid.length, c.name).toBe(24);
    }

    for (const c of vec.deterministicRidHierarchy) {
      expect(deterministicRid(...c.parts), c.name).toBe(c.expectedRid);
    }
  });
});

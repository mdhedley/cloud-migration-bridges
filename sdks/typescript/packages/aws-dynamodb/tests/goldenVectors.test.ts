import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  type AttributeValueMap,
  ValidationException,
  documentFieldsToItem,
  encodeDocKeyComponent,
  encodeElen,
  encodeOrderedStringKey,
  formatFloatGoG,
  isPlainSafeKey,
  itemToDocumentFields,
  validateTypedItem,
} from "../src/index.js";

interface DynamoDbGoldenVectors {
  schemaVersion: string;
  bridgeId: string;
  docKeyEncoding: Array<{
    name: string;
    input: string;
    isPlainSafe: boolean;
    expectedDocKey: string;
    expectedOrderedKey: string;
  }>;
  encodeElen: Array<{ name: string; input: string; expected: string; expectError: boolean }>;
  itemBilingualRoundTrip: {
    modes: Array<"BILINGUAL_NATIVE" | "STRICT_ENVELOPE">;
    item: AttributeValueMap;
    invalidItems: Array<{ name: string; item: AttributeValueMap }>;
  };
  staleMetaCases: Array<{
    name: string;
    fields: Record<string, unknown>;
    expectedItem: AttributeValueMap;
  }>;
  setDedupCases: Array<{
    name: string;
    inputItem: AttributeValueMap;
    expectedItem: AttributeValueMap;
  }>;
  floatFormattingCases: Array<{
    name: string;
    value: number;
    expected: string;
  }>;
  floatRoundTripItem: AttributeValueMap;
  metaPathEscapingCases: Array<{
    name: string;
    item: AttributeValueMap;
    expectedMeta: Record<string, unknown>;
    stage1Fields?: Record<string, unknown>;
  }>;
}

function loadVectors(): DynamoDbGoldenVectors {
  let cur = dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 10; i++) {
    const candidate = join(cur, "conformance", "vectors", "tier-a", "aws-dynamodb.golden.json");
    try {
      return JSON.parse(readFileSync(candidate, "utf8")) as DynamoDbGoldenVectors;
    } catch {
      cur = resolve(cur, "..");
    }
  }
  throw new Error("aws-dynamodb.golden.json not found");
}

describe("aws-dynamodb tier-a golden vectors", () => {
  it("matches docKeyEncoding, encodeElen, and itemBilingualRoundTrip", () => {
    const vec = loadVectors();
    expect(vec.schemaVersion).toBe("tier-a.vectors.v1");
    expect(vec.bridgeId).toBe("aws-dynamodb");

    for (const c of vec.docKeyEncoding as Array<{
      name: string;
      input: string;
      isPlainSafe: boolean;
      expectedDocKey: string;
      expectedOrderedKey: string;
    }>) {
      expect(isPlainSafeKey(c.input), c.name).toBe(c.isPlainSafe);
      expect(encodeDocKeyComponent(c.input), c.name).toBe(c.expectedDocKey);
      expect(encodeOrderedStringKey(c.input), c.name).toBe(c.expectedOrderedKey);
    }

    for (const c of vec.encodeElen as Array<{ name: string; input: string; expected: string; expectError: boolean }>) {
      if (c.expectError) {
        expect(() => encodeElen(c.input), c.name).toThrow(ValidationException);
      } else {
        expect(encodeElen(c.input), c.name).toBe(c.expected);
      }
    }

    const item = vec.itemBilingualRoundTrip.item;
    validateTypedItem(item);
    for (const mode of vec.itemBilingualRoundTrip.modes as Array<"BILINGUAL_NATIVE" | "STRICT_ENVELOPE">) {
      const fields = itemToDocumentFields(item, mode, true);
      const restored = documentFieldsToItem(fields);
      expect(restored, mode).toEqual(item);
    }

    for (const c of vec.itemBilingualRoundTrip.invalidItems) {
      expect(() => validateTypedItem(c.item), c.name).toThrow(ValidationException);
    }

    for (const c of vec.staleMetaCases) {
      expect(documentFieldsToItem(c.fields), c.name).toEqual(c.expectedItem);
    }

    for (const c of vec.setDedupCases) {
      const fields = itemToDocumentFields(c.inputItem, "BILINGUAL_NATIVE", true);
      expect(documentFieldsToItem(fields), c.name).toEqual(c.expectedItem);
    }

    for (const c of vec.floatFormattingCases) {
      expect(formatFloatGoG(c.value), c.name).toBe(c.expected);
      if (!Number.isSafeInteger(c.value)) {
        expect(documentFieldsToItem({ v: c.value }), c.name).toEqual({ v: { N: c.expected } });
      }
    }

    const fltFields = itemToDocumentFields(vec.floatRoundTripItem, "BILINGUAL_NATIVE", true);
    expect(documentFieldsToItem(fltFields)).toEqual(vec.floatRoundTripItem);

    for (const c of vec.metaPathEscapingCases) {
      const fields = itemToDocumentFields(c.item, "BILINGUAL_NATIVE", true);
      expect(fields["_ddb_meta"], c.name).toEqual(c.expectedMeta);
      expect(documentFieldsToItem(fields), c.name).toEqual(c.item);
      if (c.stage1Fields !== undefined) {
        expect(documentFieldsToItem(c.stage1Fields), `${c.name}:stage1Fields`).toEqual(c.item);
      }
    }
  });
});

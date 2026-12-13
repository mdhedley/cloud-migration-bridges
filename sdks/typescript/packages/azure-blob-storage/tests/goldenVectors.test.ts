import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { Storage } from "@google-cloud/storage";
import { describe, expect, it } from "vitest";
import { AzureBlobError, BlobServiceClient, crc64NvmeAzureB64, md5B64, validateRangeCrc64Length } from "../src/index.js";

interface AzureBlobGoldenVectors {
  schemaVersion: string;
  bridgeId: string;
  crc64NvmeAzure: Array<{ name: string; inputBase64: string; expected: string }>;
  md5Base64: Array<{ name: string; inputBase64: string; expected: string }>;
  pageRangeValidation: Array<{ name: string; offset: number; length: number; expectError: boolean }>;
  rangeCrc64Validation: Array<{ name: string; length: number; expectError: boolean }>;
}

function loadVectors(): AzureBlobGoldenVectors {
  let cur = dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 10; i++) {
    const candidate = join(cur, "conformance", "vectors", "tier-a", "azure-blob-storage.golden.json");
    try {
      return JSON.parse(readFileSync(candidate, "utf8")) as AzureBlobGoldenVectors;
    } catch {
      cur = resolve(cur, "..");
    }
  }
  throw new Error("azure-blob-storage.golden.json not found");
}

describe("azure-blob-storage tier-a golden vectors", () => {
  it("matches crc64NvmeAzure, md5Base64, and pageRangeValidation", () => {
    const vec = loadVectors();
    expect(vec.schemaVersion).toBe("tier-a.vectors.v1");
    expect(vec.bridgeId).toBe("azure-blob-storage");

    for (const c of vec.crc64NvmeAzure as Array<{ name: string; inputBase64: string; expected: string }>) {
      const raw = Buffer.from(c.inputBase64, "base64");
      expect(crc64NvmeAzureB64(raw), c.name).toBe(c.expected);
    }

    for (const c of vec.md5Base64 as Array<{ name: string; inputBase64: string; expected: string }>) {
      const raw = Buffer.from(c.inputBase64, "base64");
      expect(md5B64(raw), c.name).toBe(c.expected);
    }

    const blob = new BlobServiceClient({} as unknown as Storage).getContainerClient("c").getBlobClient("b");
    for (const c of vec.pageRangeValidation as Array<{ name: string; offset: number; length: number; expectError: boolean }>) {
      const data = new Uint8Array(Math.max(0, c.length));
      if (c.expectError) {
        expect(() => blob.uploadPages(data, c.offset), c.name).toThrow(AzureBlobError);
      } else {
        expect(() => blob.uploadPages(data, c.offset), c.name).not.toThrow(AzureBlobError);
      }
    }

    for (const c of vec.rangeCrc64Validation) {
      if (c.expectError) {
        expect(() => validateRangeCrc64Length(c.length), c.name).toThrow(RangeError);
      } else {
        expect(() => validateRangeCrc64Length(c.length), c.name).not.toThrow();
      }
    }
  });
});

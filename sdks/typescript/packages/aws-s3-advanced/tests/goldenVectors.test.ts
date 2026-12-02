import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  crc32B64,
  crc32cB64,
  crc64NvmeS3B64,
  decodeAwsChunked,
  stripAwsChunkedEncoding,
} from "../src/index.js";

interface AwsS3AdvancedGoldenVectors {
  schemaVersion: string;
  bridgeId: string;
  checksums: Array<{
    name: string;
    inputBase64: string;
    crc32Base64: string;
    crc32cBase64: string;
    crc64NvmeS3Base64: string;
  }>;
  stripAwsChunkedEncoding: Array<{ name: string; input: string; expected: string }>;
  decodeAwsChunked: Array<{
    name: string;
    raw: string;
    expectedBody: string;
    expectedTrailers: Record<string, string>;
    expectError: boolean;
  }>;
}

function loadVectors(): AwsS3AdvancedGoldenVectors {
  let cur = dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 10; i++) {
    const candidate = join(cur, "conformance", "vectors", "tier-a", "aws-s3-advanced.golden.json");
    try {
      return JSON.parse(readFileSync(candidate, "utf8")) as AwsS3AdvancedGoldenVectors;
    } catch {
      cur = resolve(cur, "..");
    }
  }
  throw new Error("aws-s3-advanced.golden.json not found");
}

describe("aws-s3-advanced tier-a golden vectors", () => {
  it("matches checksums, stripAwsChunkedEncoding, and decodeAwsChunked", () => {
    const vec = loadVectors();
    expect(vec.schemaVersion).toBe("tier-a.vectors.v1");
    expect(vec.bridgeId).toBe("aws-s3-advanced");

    for (const c of vec.checksums as Array<{
      name: string;
      inputBase64: string;
      crc32Base64: string;
      crc32cBase64: string;
      crc64NvmeS3Base64: string;
    }>) {
      const raw = Buffer.from(c.inputBase64, "base64");
      expect(crc32B64(raw), c.name).toBe(c.crc32Base64);
      expect(crc32cB64(raw), c.name).toBe(c.crc32cBase64);
      expect(crc64NvmeS3B64(raw), c.name).toBe(c.crc64NvmeS3Base64);
    }

    for (const c of vec.stripAwsChunkedEncoding as Array<{ name: string; input: string; expected: string }>) {
      expect(stripAwsChunkedEncoding(c.input), c.name).toBe(c.expected);
    }

    for (const c of vec.decodeAwsChunked as Array<{
      name: string;
      raw: string;
      expectedBody: string;
      expectedTrailers: Record<string, string>;
      expectError: boolean;
    }>) {
      const bytes = Buffer.from(c.raw, "utf8");
      if (c.expectError) {
        expect(() => decodeAwsChunked(bytes), c.name).toThrow();
      } else {
        const res = decodeAwsChunked(bytes);
        expect(res.decoded.toString("utf8"), c.name).toBe(c.expectedBody);
        expect(res.trailers, c.name).toEqual(c.expectedTrailers);
      }
    }
  });
});

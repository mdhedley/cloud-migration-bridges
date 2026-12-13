import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  canonicalAad,
  normalizeSecretName,
  resolveSecretVersionRef,
  unwrapGkms,
  validateDeleteSecretWindow,
  wrapGkms,
} from "../src/index.js";

interface SecretsKmsGoldenVectors {
  schemaVersion: string;
  bridgeId: string;
  normalizeSecretName: Array<{
    name: string;
    raw: string;
    expectedAwsName: string;
    expectedGcpId: string;
  }>;
  canonicalAad: Array<{ name: string; context: Record<string, string>; expected: string }>;
  gkmsEnvelope: {
    valid: Array<{
      name: string;
      keyName: string;
      ciphertextBase64: string;
      expectedBlobBase64: string;
    }>;
    invalid: Array<{ name: string; blobBase64: string }>;
  };
  deleteSecretRecoveryWindow: Array<{
    name: string;
    forceDelete: boolean;
    recoveryWindowInDays: number | null;
    expectedDays: number;
    expectError: boolean;
  }>;
  secretVersionResolution: Array<{
    name: string;
    versionId: string;
    versionStage: string;
    enabledVersions: string[];
    expectedVersion: string;
    expectError: boolean;
  }>;
}

function loadVectors(): SecretsKmsGoldenVectors {
  let cur = dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 10; i++) {
    const candidate = join(cur, "conformance", "vectors", "tier-a", "secrets-config-kms.golden.json");
    try {
      return JSON.parse(readFileSync(candidate, "utf8")) as SecretsKmsGoldenVectors;
    } catch {
      cur = resolve(cur, "..");
    }
  }
  throw new Error("secrets-config-kms.golden.json not found");
}

describe("secrets-config-kms tier-a golden vectors", () => {
  it("matches normalizeSecretName, canonicalAad, and gkmsEnvelope", () => {
    const vec = loadVectors();
    expect(vec.schemaVersion).toBe("tier-a.vectors.v1");
    expect(vec.bridgeId).toBe("secrets-config-kms");

    for (const c of vec.normalizeSecretName as Array<{
      name: string;
      raw: string;
      expectedAwsName: string;
      expectedGcpId: string;
    }>) {
      const res = normalizeSecretName(c.raw);
      expect(res.awsName, c.name).toBe(c.expectedAwsName);
      expect(res.gcpId, c.name).toBe(c.expectedGcpId);
    }

    for (const c of vec.canonicalAad as Array<{ name: string; context: Record<string, string>; expected: string }>) {
      expect(canonicalAad(c.context).toString("utf8"), c.name).toBe(c.expected);
    }

    for (const c of vec.gkmsEnvelope.valid as Array<{
      name: string;
      keyName: string;
      ciphertextBase64: string;
      expectedBlobBase64: string;
    }>) {
      const ct = Buffer.from(c.ciphertextBase64, "base64");
      const wrapped = wrapGkms(c.keyName, ct);
      expect(wrapped.toString("base64"), c.name).toBe(c.expectedBlobBase64);
      const unwrapped = unwrapGkms(wrapped);
      expect(unwrapped.keyName, c.name).toBe(c.keyName);
      expect(Buffer.from(unwrapped.ciphertext).toString("base64"), c.name).toBe(c.ciphertextBase64);
    }

    for (const c of vec.gkmsEnvelope.invalid as Array<{ name: string; blobBase64: string }>) {
      const blob = Buffer.from(c.blobBase64, "base64");
      expect(() => unwrapGkms(blob), c.name).toThrow();
    }

    for (const c of vec.deleteSecretRecoveryWindow) {
      if (c.expectError) {
        expect(() => validateDeleteSecretWindow(c.forceDelete, c.recoveryWindowInDays), c.name).toThrow();
      } else {
        expect(validateDeleteSecretWindow(c.forceDelete, c.recoveryWindowInDays), c.name).toBe(c.expectedDays);
      }
    }

    for (const c of vec.secretVersionResolution) {
      if (c.expectError) {
        expect(() => resolveSecretVersionRef(c.versionId, c.versionStage, c.enabledVersions), c.name).toThrow();
      } else {
        expect(resolveSecretVersionRef(c.versionId, c.versionStage, c.enabledVersions), c.name).toBe(c.expectedVersion);
      }
    }
  });
});

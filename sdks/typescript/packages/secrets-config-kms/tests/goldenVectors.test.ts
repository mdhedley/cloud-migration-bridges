import { readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import {
  PrincipalCache,
  canonicalAad,
  normalizeSecretName,
  parseJsonObjectPayload,
  resolveSecretVersionRef,
  unwrapGkms,
  validateDeleteSecretWindow,
  wrapGkms,
} from "../src/index.js";

interface CacheCoherenceStep {
  op: string;
  saveAs?: string;
  genRef?: string;
  principal?: string;
  variant?: string;
  value?: string;
  expectStored?: boolean;
  expectHit?: boolean;
  expectedValue?: string;
  expected?: number;
}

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
  jsonObjectPayloadValidation: Array<{ name: string; raw: string; expectError: boolean }>;
  cacheCoherence: Array<{
    name: string;
    namespace: string;
    resource: string;
    steps: CacheCoherenceStep[];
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

    for (const c of vec.cacheCoherence) {
      const cache = new PrincipalCache<string>({ bootKey: Buffer.alloc(32, 0), ttlMs: 60_000 });
      const gens = new Map<string, number>();
      for (const [idx, step] of c.steps.entries()) {
        const ctxLabel = `${c.name}#${idx}`;
        switch (step.op) {
          case "snapshotGen":
            gens.set(step.saveAs!, cache.generation(c.namespace, c.resource));
            break;
          case "setIfGen": {
            const stored = cache.setIfGeneration(
              step.principal!,
              c.namespace,
              c.resource,
              step.value!,
              gens.get(step.genRef!)!,
              step.variant!,
            );
            expect(stored, ctxLabel).toBe(step.expectStored);
            break;
          }
          case "get": {
            const got = cache.get(step.principal!, c.namespace, c.resource, step.variant!);
            expect(got !== undefined, ctxLabel).toBe(step.expectHit);
            if (step.expectHit) {
              expect(got, ctxLabel).toBe(step.expectedValue);
            }
            break;
          }
          case "invalidate":
            cache.invalidateResource(c.namespace, c.resource);
            break;
          case "assertTrackedCount":
            expect(cache.trackedKeyCount(c.namespace, c.resource), ctxLabel).toBe(step.expected);
            break;
          case "assertGen":
            expect(cache.generation(c.namespace, c.resource), ctxLabel).toBe(step.expected);
            break;
          default:
            throw new Error(`Unknown cacheCoherence op: ${step.op}`);
        }
      }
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

    for (const c of vec.jsonObjectPayloadValidation) {
      if (c.expectError) {
        expect(() => parseJsonObjectPayload(c.raw), c.name).toThrow();
      } else {
        expect(typeof parseJsonObjectPayload(c.raw), c.name).toBe("object");
      }
    }
  });
});

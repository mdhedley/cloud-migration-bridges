import { inspect } from "node:util";
import type { KeyManagementServiceClient } from "@google-cloud/kms";
import type { SecretManagerServiceClient } from "@google-cloud/secret-manager";
import { describe, expect, it, vi } from "vitest";
import {
  ConfigurationClient,
  KMSClient,
  PrincipalCache,
  SecretsKmsError,
  SecretsManagerClient,
  canonicalAad,
  normalizeSecretName,
} from "../src/index.js";

describe("secrets-config-kms Stage 2 SDK", () => {
  it("computes RFC 8785 AAD & normalizes hierarchical secret names", () => {
    expect(canonicalAad({ z: "2", a: "1" }).toString("utf8")).toBe('{"a":"1","z":"2"}');
    expect(normalizeSecretName("arn:aws:secretsmanager:us-east-1:000000000000:secret:prod/app/key-XyZ123")).toEqual({
      awsName: "prod/app/key",
      gcpId: "prod_--_app_--_key",
    });
  });

  it("isolates principal cache, redacts oidcToken, and enforces KMS/AppConfig invariants", async () => {
    const accessSecretVersion = vi.fn().mockResolvedValue([{ payload: { data: Buffer.from("secret-val") } }]);
    const addSecretVersion = vi.fn().mockResolvedValue([{}]);
    const mockSm = { accessSecretVersion, addSecretVersion } as unknown as SecretManagerServiceClient;

    const cache = new PrincipalCache<Record<string, unknown>>({ bootKey: Buffer.alloc(32, 9) });
    const base = new SecretsManagerClient(mockSm, { projectId: "test-project", cache });
    const ca = base.forAuditActor({ actor: "tenant-a@corp.com", oidcToken: "tok-secret-a" });
    const cb = base.forAuditActor({ actor: "tenant-b-denied@corp.com", oidcToken: "tok-secret-b" });

    expect(JSON.stringify(ca)).not.toContain("tok-secret-a");
    expect(inspect(ca, { depth: 5 })).not.toContain("tok-secret-a");

    await ca.getSecretValue({ SecretId: "e2e/tenant-a-secret" });
    await ca.getSecretValue({ SecretId: "e2e/tenant-a-secret" });
    expect(accessSecretVersion).toHaveBeenCalledTimes(1);

    await expect(cb.getSecretValue({ SecretId: "e2e/tenant-a-secret" })).rejects.toThrow(SecretsKmsError);
    await ca.putSecretValue({ SecretId: "e2e/tenant-a-secret", SecretString: "v2" });
    await ca.getSecretValue({ SecretId: "e2e/tenant-a-secret" });
    expect(accessSecretVersion).toHaveBeenCalledTimes(2);

    const mockKms = {
      encrypt: vi.fn().mockResolvedValue([{ ciphertext: Buffer.from("ct") }]),
      decrypt: vi.fn().mockResolvedValue([{ plaintext: Buffer.from("pt") }]),
    } as unknown as KeyManagementServiceClient;
    const kc = new KMSClient(mockKms).forAuditActor({ actor: "kms@corp.com", oidcToken: "kms-secret-tok" });
    expect(JSON.stringify(kc)).not.toContain("kms-secret-tok");
    expect(inspect(kc, { depth: 5 })).not.toContain("kms-secret-tok");

    const enc = await kc.encrypt({ KeyId: "projects/p/locations/global/keyRings/r/cryptoKeys/k", Plaintext: Buffer.from("pt"), EncryptionContext: { a: "1" } });
    const dec = await kc.decrypt({ CiphertextBlob: enc.CiphertextBlob, EncryptionContext: { a: "1" } });
    expect(dec.Plaintext.toString("utf8")).toBe("pt");
    await expect(kc.decrypt({ CiphertextBlob: Buffer.from("bad") })).rejects.toThrow(SecretsKmsError);

    const smStore = new Map<string, Buffer[]>();
    const createSecret = vi.fn(async (req: { parent: string; secretId: string }) => {
      const name = `${req.parent}/secrets/${req.secretId}`;
      if (smStore.has(name)) {
        const err = new Error("ALREADY_EXISTS") as Error & { code: number };
        err.code = 6;
        throw err;
      }
      smStore.set(name, []);
      return [{ name }];
    });
    const addSecretVersionForAc = vi.fn(async (req: { parent: string; payload: { data: Buffer } }) => {
      const vers = smStore.get(req.parent);
      if (!vers) {
        const err = new Error("NOT_FOUND") as Error & { code: number };
        err.code = 5;
        throw err;
      }
      vers.push(Buffer.from(req.payload.data));
      return [{ name: `${req.parent}/versions/${vers.length}` }];
    });
    const accessSecretVersionForAc = vi.fn(async (req: { name: string }) => {
      const secretName = req.name.replace(/\/versions\/[^/]+$/, "");
      const vers = smStore.get(secretName);
      if (!vers || vers.length === 0) {
        const err = new Error("NOT_FOUND") as Error & { code: number };
        err.code = 5;
        throw err;
      }
      return [{ payload: { data: vers[vers.length - 1] } }];
    });
    const deleteSecret = vi.fn(async (req: { name: string }) => {
      if (!smStore.has(req.name)) {
        const err = new Error("NOT_FOUND") as Error & { code: number };
        err.code = 5;
        throw err;
      }
      smStore.delete(req.name);
      return [{}];
    });
    const fakeSm = {
      createSecret,
      addSecretVersion: addSecretVersionForAc,
      accessSecretVersion: accessSecretVersionForAc,
      deleteSecret,
    } as unknown as SecretManagerServiceClient;

    const ac = new ConfigurationClient(fakeSm, { projectId: "prod-proj" });
    const actorAc = ac.forAuditActor({ actor: "cfg@corp.com", oidcToken: "ac-secret-tok" });
    expect(JSON.stringify(actorAc)).not.toContain("ac-secret-tok");
    expect(inspect(actorAc, { depth: 5 })).not.toContain("ac-secret-tok");

    const s = await ac.setConfigurationSetting({ key: "app:k", label: "prod", value: "v" });
    expect(createSecret).toHaveBeenCalledTimes(1);
    expect(createSecret.mock.calls[0]?.[0].parent).toBe("projects/prod-proj");
    expect(addSecretVersionForAc).toHaveBeenCalledTimes(1);

    // Clone shares projectId and reads persisted state from Secret Manager
    expect(await actorAc.getConfigurationSetting("app:k", "prod", s.etag)).toBeUndefined();
    const fetched = await actorAc.getConfigurationSetting("app:k", "prod");
    expect(fetched?.value).toBe("v");

    await expect(actorAc.setConfigurationSetting({ key: "app:k", label: "prod", value: "v2" }, "wrong-etag")).rejects.toThrow(SecretsKmsError);
    await actorAc.setReadOnly("app:k", "prod", true);
    await expect(ac.setConfigurationSetting({ key: "app:k", label: "prod", value: "v2" })).rejects.toThrow(SecretsKmsError);
    await expect(ac.deleteConfigurationSetting("app:k", "prod")).rejects.toThrow(SecretsKmsError);

    await actorAc.setReadOnly("app:k", "prod", false);
    const delRes = await ac.deleteConfigurationSetting("app:k", "prod");
    expect(delRes).toEqual({ key: "app:k", label: "prod" });
    expect(deleteSecret).toHaveBeenCalledTimes(1);
    await expect(ac.getConfigurationSetting("app:k", "prod")).rejects.toThrow(SecretsKmsError);
  });

  it("requires projectId without hardcoded e2e-project defaults", () => {
    const prevGcp = process.env["GOOGLE_CLOUD_PROJECT"];
    const prevProj = process.env["GCP_PROJECT"];
    delete process.env["GOOGLE_CLOUD_PROJECT"];
    delete process.env["GCP_PROJECT"];
    try {
      const mockSm = {} as unknown as SecretManagerServiceClient;
      expect(() => new SecretsManagerClient(mockSm)).toThrow(/projectId is required/);
      expect(() => new ConfigurationClient(mockSm)).toThrow(/projectId is required/);
    } finally {
      if (prevGcp !== undefined) process.env["GOOGLE_CLOUD_PROJECT"] = prevGcp;
      if (prevProj !== undefined) process.env["GCP_PROJECT"] = prevProj;
    }
  });
});

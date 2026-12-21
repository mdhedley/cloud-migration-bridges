import { inspect } from "node:util";
import type { KeyManagementServiceClient } from "@google-cloud/kms";
import type { SecretManagerServiceClient } from "@google-cloud/secret-manager";
import { describe, expect, it, vi } from "vitest";
import {
  ConfigurationClient,
  KMSClient,
  PrincipalCache,
  SSMClient,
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
    const cb = base.forAuditActor({ actor: "tenant-analytics-denied@corp.com", oidcToken: "tok-secret-b" });

    expect(JSON.stringify(ca)).not.toContain("tok-secret-a");
    expect(inspect(ca, { depth: 5 })).not.toContain("tok-secret-a");

    await ca.getSecretValue({ SecretId: "e2e/tenant-a-secret" });
    await ca.getSecretValue({ SecretId: "e2e/tenant-a-secret" });
    expect(accessSecretVersion).toHaveBeenCalledTimes(1);
    expect(accessSecretVersion.mock.calls[0]?.[1]?.otherArgs?.headers?.["x-goog-request-reason"]).toContain("tenant-a@corp.com");

    // Non-matching or "denied"-substring actors are NOT blocked client-side; server IAM decides.
    await cb.getSecretValue({ SecretId: "e2e/tenant-a-secret" });
    expect(accessSecretVersion).toHaveBeenCalledTimes(2);
    expect(accessSecretVersion.mock.calls[1]?.[1]?.otherArgs?.headers?.["x-goog-request-reason"]).toContain("tenant-analytics-denied@corp.com");

    // Server-side gRPC PermissionDenied (code 7) maps to SecretsKmsError("AccessDeniedException", ..., 403).
    accessSecretVersion.mockRejectedValueOnce(Object.assign(new Error("iam denied"), { code: 7 }));
    await expect(cb.getSecretValue({ SecretId: "restricted" })).rejects.toMatchObject({
      code: "AccessDeniedException",
      statusCode: 403,
    });

    await ca.putSecretValue({ SecretId: "e2e/tenant-a-secret", SecretString: "v2" });
    expect(addSecretVersion.mock.calls[0]?.[1]?.otherArgs?.headers?.["x-goog-request-reason"]).toContain("tenant-a@corp.com");
    await ca.getSecretValue({ SecretId: "e2e/tenant-a-secret" });
    expect(accessSecretVersion).toHaveBeenCalledTimes(4);

    const mockKms = {
      encrypt: vi.fn().mockResolvedValue([{ ciphertext: Buffer.from("ct") }]),
      decrypt: vi.fn().mockResolvedValue([{ plaintext: Buffer.from("pt") }]),
    } as unknown as KeyManagementServiceClient;
    const kc = new KMSClient(mockKms).forAuditActor({ actor: "kms@corp.com", oidcToken: "kms-secret-tok" });
    expect(JSON.stringify(kc)).not.toContain("kms-secret-tok");
    expect(inspect(kc, { depth: 5 })).not.toContain("kms-secret-tok");

    const enc = await kc.encrypt({ KeyId: "projects/p/locations/global/keyRings/r/cryptoKeys/k", Plaintext: Buffer.from("pt"), EncryptionContext: { a: "1" } });
    expect((mockKms.encrypt as ReturnType<typeof vi.fn>).mock.calls[0]?.[1]?.otherArgs?.headers?.["x-goog-request-reason"]).toContain("kms@corp.com");
    const dec = await kc.decrypt({ CiphertextBlob: enc.CiphertextBlob, EncryptionContext: { a: "1" } });
    expect((mockKms.decrypt as ReturnType<typeof vi.fn>).mock.calls[0]?.[1]?.otherArgs?.headers?.["x-goog-request-reason"]).toContain("kms@corp.com");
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

  it("returns plaintext for SSM String parameters when WithDecryption=false and never synthesizes ENC:<name>", async () => {
    const store = new Map<string, { labels: Record<string, string>; versions: Array<{ data: Buffer; state: string }> }>();
    const makeErr = (msg: string, code: number): Error & { code: number } => {
      const e = new Error(msg) as Error & { code: number };
      e.code = code;
      return e;
    };
    const fakeSm = {
      createSecret: vi.fn(async (req: { parent: string; secretId: string; secret?: { labels?: Record<string, string> } }) => {
        const name = `${req.parent}/secrets/${req.secretId}`;
        if (store.has(name)) throw makeErr("ALREADY_EXISTS", 6);
        store.set(name, { labels: { ...(req.secret?.labels ?? {}) }, versions: [] });
        return [{ name }];
      }),
      getSecret: vi.fn(async (req: { name: string }) => {
        const entry = store.get(req.name);
        if (!entry) throw makeErr("NOT_FOUND", 5);
        return [{ name: req.name, labels: entry.labels }];
      }),
      addSecretVersion: vi.fn(async (req: { parent: string; payload: { data: Buffer } }) => {
        const entry = store.get(req.parent);
        if (!entry) throw makeErr("NOT_FOUND", 5);
        entry.versions.push({ data: Buffer.from(req.payload.data), state: "ENABLED" });
        return [{ name: `${req.parent}/versions/${entry.versions.length}` }];
      }),
      listSecretVersions: vi.fn(async (req: { parent: string }) => {
        const entry = store.get(req.parent);
        if (!entry) throw makeErr("NOT_FOUND", 5);
        return [
          entry.versions.map((v, idx) => ({ name: `${req.parent}/versions/${idx + 1}`, state: v.state })).reverse(),
        ];
      }),
      accessSecretVersion: vi.fn(async (req: { name: string }) => {
        const [secretName, verRef] = req.name.split("/versions/");
        const entry = store.get(secretName!);
        if (!entry || entry.versions.length === 0) throw makeErr("NOT_FOUND", 5);
        if (verRef === "latest") {
          const enabled = [...entry.versions].reverse().find((v) => v.state === "ENABLED");
          if (!enabled) throw makeErr("NOT_FOUND", 5);
          return [{ payload: { data: enabled.data } }];
        }
        const idx = Number.parseInt(verRef!, 10) - 1;
        const found = entry.versions[idx];
        if (!found || found.state !== "ENABLED") throw makeErr("NOT_FOUND", 5);
        return [{ payload: { data: found.data } }];
      }),
      updateSecret: vi.fn(async (req: { secret: { name: string; labels?: Record<string, string> } }) => {
        const entry = store.get(req.secret.name);
        if (!entry) throw makeErr("NOT_FOUND", 5);
        entry.labels = { ...(req.secret.labels ?? {}) };
        return [{ name: req.secret.name }];
      }),
      deleteSecret: vi.fn(async (req: { name: string }) => {
        if (!store.has(req.name)) throw makeErr("NOT_FOUND", 5);
        store.delete(req.name);
        return [{}];
      }),
    } as unknown as SecretManagerServiceClient;

    const ssm = new SSMClient(fakeSm, { projectId: "prod-proj" });
    await ssm.putParameter({ Name: "/prod/api/endpoint", Value: "https://api.example.com", Type: "String" });

    // WithDecryption omitted or false MUST return the real value for String parameters (never synthetic ENC:<name>)
    const pDefault = await ssm.getParameter({ Name: "/prod/api/endpoint" });
    const pFalse = await ssm.getParameter({ Name: "/prod/api/endpoint", WithDecryption: false });
    expect((pDefault["Parameter"] as Record<string, unknown>)["Value"]).toBe("https://api.example.com");
    expect((pFalse["Parameter"] as Record<string, unknown>)["Value"]).toBe("https://api.example.com");
    expect(String((pFalse["Parameter"] as Record<string, unknown>)["Value"])).not.toBe(
      Buffer.from("ENC:/prod/api/endpoint").toString("base64"),
    );

    // Cold client (no in-memory paramTypes) still reads plain String parameter value when WithDecryption=false
    const coldSsm = new SSMClient(fakeSm, { projectId: "prod-proj" });
    const pCold = await coldSsm.getParameter({ Name: "/prod/api/endpoint", WithDecryption: false });
    expect((pCold["Parameter"] as Record<string, unknown>)["Value"]).toBe("https://api.example.com");

    // SecureString with WithDecryption=false rejects explicitly instead of fabricating synthetic ENC:<name>
    await ssm.putParameter({ Name: "/prod/db/password", Value: "s3cr3t", Type: "SecureString" });
    await expect(
      coldSsm.getParameter({ Name: "/prod/db/password", WithDecryption: false }),
    ).rejects.toThrow(SecretsKmsError);
    const pDec = await coldSsm.getParameter({ Name: "/prod/db/password", WithDecryption: true });
    expect((pDec["Parameter"] as Record<string, unknown>)["Value"]).toBe("s3cr3t");

    // SecretsManagerClient AWSPREVIOUS resolution & recovery-window deleteSecret
    const sm = new SecretsManagerClient(fakeSm, { projectId: "prod-proj" });
    store.set("projects/prod-proj/secrets/rot_--_key", {
      labels: {},
      versions: [{ data: Buffer.from("v1"), state: "ENABLED" }],
    });
    await expect(sm.getSecretValue({ SecretId: "rot/key", VersionStage: "AWSPREVIOUS" })).rejects.toThrow(
      SecretsKmsError,
    );
    await sm.putSecretValue({ SecretId: "rot/key", SecretString: "v2" });
    const prev = await sm.getSecretValue({ SecretId: "rot/key", VersionStage: "AWSPREVIOUS" });
    expect(prev["SecretString"]).toBe("v1");
    expect(prev["VersionId"]).toBe("1");

    await sm.deleteSecret({ SecretId: "rot/key", RecoveryWindowInDays: 14 });
    expect(fakeSm.deleteSecret).not.toHaveBeenCalled();
    expect(fakeSm.updateSecret).toHaveBeenCalledTimes(1);
    await expect(sm.getSecretValue({ SecretId: "rot/key" })).rejects.toThrow(SecretsKmsError);

    await sm.deleteSecret({ SecretId: "rot/key", ForceDeleteWithoutRecovery: true });
    expect(fakeSm.deleteSecret).toHaveBeenCalledTimes(1);
  });
});

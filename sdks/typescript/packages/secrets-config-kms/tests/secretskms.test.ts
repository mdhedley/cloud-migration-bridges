import { createHash, generateKeyPairSync, sign as cryptoSign, verify as cryptoVerify } from "node:crypto";
import { inspect } from "node:util";
import type { KeyManagementServiceClient } from "@google-cloud/kms";
import type { SecretManagerServiceClient } from "@google-cloud/secret-manager";
import { describe, expect, it, vi } from "vitest";
import {
  CertificateClient,
  ConfigurationClient,
  KMSClient,
  KeyClient,
  KeyVaultError,
  PrincipalCache,
  SSMClient,
  SecretClient,
  SecretsKmsError,
  SecretsManagerClient,
  canonicalAad,
  computeX5tThumbprint,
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
    expect((pDec["Parameter"] as Record<string, unknown>)["Type"]).toBe("SecureString");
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

  it("supports SecretsManagerClient.createSecret with duplicate ResourceExistsException, cache invalidation, and audit headers", async () => {
    const store = new Map<string, Array<{ data: Buffer; state: string }>>();
    const makeErr = (msg: string, code: number): Error & { code: number } =>
      Object.assign(new Error(msg), { code });
    const capturedReasons: string[] = [];

    const createSecret = vi.fn(
      async (
        req: { parent: string; secretId: string },
        opts?: { otherArgs?: { headers?: Record<string, string> } },
      ) => {
        capturedReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
        const name = `${req.parent}/secrets/${req.secretId}`;
        if (store.has(name)) {
          throw makeErr("ALREADY_EXISTS", 6);
        }
        store.set(name, []);
        return [{ name }];
      },
    );
    const addSecretVersion = vi.fn(
      async (
        req: { parent: string; payload: { data: Buffer } },
        opts?: { otherArgs?: { headers?: Record<string, string> } },
      ) => {
        capturedReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
        const vers = store.get(req.parent);
        if (!vers) throw makeErr("NOT_FOUND", 5);
        vers.push({ data: Buffer.from(req.payload.data), state: "ENABLED" });
        return [{ name: `${req.parent}/versions/${vers.length}` }];
      },
    );
    const accessSecretVersion = vi.fn(async (req: { name: string }) => {
      const [secretName] = req.name.split("/versions/");
      const vers = store.get(secretName ?? "");
      if (!vers || vers.length === 0) throw makeErr("NOT_FOUND", 5);
      return [{ payload: { data: vers[vers.length - 1]!.data } }];
    });
    const updateSecret = vi.fn(async () => [{}]);
    const deleteSecret = vi.fn(async (req: { name: string }) => {
      if (!store.has(req.name)) throw makeErr("NOT_FOUND", 5);
      store.delete(req.name);
      return [{}];
    });

    const fakeSm = {
      createSecret,
      addSecretVersion,
      accessSecretVersion,
      updateSecret,
      deleteSecret,
    } as unknown as SecretManagerServiceClient;

    const cache = new PrincipalCache<Record<string, unknown>>({ bootKey: Buffer.alloc(32, 3) });
    const base = new SecretsManagerClient(fakeSm, { projectId: "ga-proj", cache });
    const actorClient = base.forAuditActor({
      actor: "creator@corp.com",
      oidcToken: "create-oidc-secret",
    });

    const created = await actorClient.createSecret({
      Name: "prod/api/token",
      SecretString: "tok-v1",
      Description: "API token",
    });
    expect(created).toEqual({
      ARN: "arn:aws:secretsmanager:us-east-1:000000000000:secret:prod/api/token-000001",
      Name: "prod/api/token",
      VersionId: "1",
    });
    expect(capturedReasons).toHaveLength(2);
    expect(capturedReasons[0]).toContain("actor=creator@corp.com");
    expect(capturedReasons[0]).toContain("src=secretsmanager.CreateSecret");
    expect(capturedReasons[1]).toContain("src=secretsmanager.CreateSecret");

    // Duplicate createSecret maps gRPC ALREADY_EXISTS (6) -> ResourceExistsException (400), not AlreadyExists (409)
    await expect(
      actorClient.createSecret({ Name: "prod/api/token", SecretString: "tok-dup" }),
    ).rejects.toMatchObject({
      code: "ResourceExistsException",
      statusCode: 400,
    });

    // Populate cache, soft-delete, then recreate via force-delete + createSecret -> clears scheduledDeletions & invalidates cache
    const read1 = await actorClient.getSecretValue({ SecretId: "prod/api/token" });
    expect(read1["SecretString"]).toBe("tok-v1");
    expect(accessSecretVersion).toHaveBeenCalledTimes(1);

    await actorClient.deleteSecret({ SecretId: "prod/api/token", RecoveryWindowInDays: 7 });
    await expect(actorClient.getSecretValue({ SecretId: "prod/api/token" })).rejects.toMatchObject({
      code: "InvalidRequestException",
      statusCode: 400,
    });

    // Force delete removes underlying store entry; createSecret clears scheduledDeletions & cache
    await actorClient.deleteSecret({ SecretId: "prod/api/token", ForceDeleteWithoutRecovery: true });
    const recreated = await actorClient.createSecret({
      Name: "prod/api/token",
      SecretString: "tok-v2",
    });
    expect(recreated.VersionId).toBe("1");
    const read2 = await actorClient.getSecretValue({ SecretId: "prod/api/token" });
    expect(read2["SecretString"]).toBe("tok-v2");
    expect(accessSecretVersion).toHaveBeenCalledTimes(2);
  });

  it("supports KMSClient.sign (RAW SHA-256/384/512 and DIGEST), generateDataKey, and KMS error mapping", async () => {
    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
    const asymmetricSign = vi.fn(
      async (
        req: {
          name: string;
          digest?: { sha256?: Buffer; sha384?: Buffer; sha512?: Buffer };
        },
        _opts?: { otherArgs?: { headers?: Record<string, string> } },
      ) => {
        const msgDigest = req.digest?.sha256 ?? req.digest?.sha384 ?? req.digest?.sha512 ?? Buffer.alloc(0);
        // Sign the incoming digest bytes directly with our real EC key for verifiable signatures
        const sig = cryptoSign(null, msgDigest, privateKey);
        return [{ signature: sig }];
      },
    );
    const encrypt = vi.fn(async (req: { plaintext: Buffer; additionalAuthenticatedData?: Buffer }) => [
      {
        ciphertext: Buffer.concat([Buffer.from("sealed:"), req.additionalAuthenticatedData ?? Buffer.alloc(0), Buffer.from("|"), req.plaintext]),
      },
    ]);
    const decrypt = vi.fn(async (req: { ciphertext: Buffer; additionalAuthenticatedData?: Buffer }) => {
      const rest = req.ciphertext.subarray("sealed:".length);
      const sep = rest.indexOf("|");
      const aad = rest.subarray(0, sep);
      if (!aad.equals(req.additionalAuthenticatedData ?? Buffer.alloc(0))) {
        throw Object.assign(new Error("INVALID_ARGUMENT: AAD mismatch"), { code: 3 });
      }
      return [{ plaintext: rest.subarray(sep + 1) }];
    });

    const fakeKms = {
      encrypt,
      decrypt,
      asymmetricSign,
    } as unknown as KeyManagementServiceClient;

    const keyId = "projects/p/locations/global/keyRings/r/cryptoKeys/signing-key/cryptoKeyVersions/1";
    const kms = new KMSClient(fakeKms).forAuditActor({
      actor: "signer@corp.com",
      oidcToken: "kms-sign-secret",
    });

    const payload = Buffer.from("hello-kms-sign", "utf8");
    const raw256 = await kms.sign({ KeyId: keyId, Message: payload });
    expect(raw256.KeyId).toBe(keyId);
    expect(raw256.SigningAlgorithm).toBe("ECDSA_SHA_256");

    const call0Args = asymmetricSign.mock.calls[0];
    expect(call0Args?.[0]?.digest?.sha256).toEqual(createHash("sha256").update(payload).digest());
    expect(call0Args?.[1]?.otherArgs?.headers?.["x-goog-request-reason"]).toContain("actor=signer@corp.com");
    expect(call0Args?.[1]?.otherArgs?.headers?.["x-goog-request-reason"]).toContain("src=kms.Sign");
    expect(
      cryptoVerify(null, createHash("sha256").update(payload).digest(), publicKey, raw256.Signature),
    ).toBe(true);

    // SHA-384 and SHA-512 selection based on SigningAlgorithm
    await kms.sign({ KeyId: keyId, Message: payload, SigningAlgorithm: "ECDSA_SHA_384" });
    expect(asymmetricSign.mock.calls[1]?.[0]?.digest?.sha384).toEqual(
      createHash("sha384").update(payload).digest(),
    );

    await kms.sign({ KeyId: keyId, Message: payload, SigningAlgorithm: "RSASSA_PSS_SHA_512" });
    expect(asymmetricSign.mock.calls[2]?.[0]?.digest?.sha512).toEqual(
      createHash("sha512").update(payload).digest(),
    );

    // Pre-hashed DIGEST passes bytes through untouched
    const preDigest = createHash("sha256").update("prehashed").digest();
    const digRes = await kms.sign({ KeyId: keyId, Message: preDigest, MessageType: "DIGEST" });
    expect(asymmetricSign.mock.calls[3]?.[0]?.digest?.sha256).toEqual(preDigest);
    expect(cryptoVerify(null, preDigest, publicKey, digRes.Signature)).toBe(true);

    // generateDataKey returns 16B for AES_128 and 32B for AES_256 and round-trips through decrypt
    const dek128 = await kms.generateDataKey({ KeyId: keyId, KeySpec: "AES_128", EncryptionContext: { env: "prod" } });
    expect(dek128.Plaintext).toHaveLength(16);
    const decDek = await kms.decrypt({ CiphertextBlob: dek128.CiphertextBlob, EncryptionContext: { env: "prod" } });
    expect(decDek.Plaintext).toEqual(dek128.Plaintext);
    await expect(
      kms.decrypt({ CiphertextBlob: dek128.CiphertextBlob, EncryptionContext: { env: "dev" } }),
    ).rejects.toMatchObject({
      code: "InvalidCiphertextException",
      statusCode: 400,
    });

    // KMS gRPC error mapping
    asymmetricSign.mockRejectedValueOnce(Object.assign(new Error("bad digest"), { code: 3 }));
    await expect(kms.sign({ KeyId: keyId, Message: payload })).rejects.toMatchObject({
      code: "InvalidCiphertextException",
      statusCode: 400,
    });
    asymmetricSign.mockRejectedValueOnce(Object.assign(new Error("missing key"), { code: 5 }));
    await expect(kms.sign({ KeyId: keyId, Message: payload })).rejects.toMatchObject({
      code: "NotFound",
      statusCode: 404,
    });
    asymmetricSign.mockRejectedValueOnce(Object.assign(new Error("denied"), { code: 7 }));
    await expect(kms.sign({ KeyId: keyId, Message: payload })).rejects.toMatchObject({
      code: "AccessDeniedException",
      statusCode: 403,
    });
    asymmetricSign.mockRejectedValueOnce(Object.assign(new Error("disabled"), { code: 9 }));
    await expect(kms.sign({ KeyId: keyId, Message: payload })).rejects.toMatchObject({
      code: "KMSInvalidStateException",
      statusCode: 400,
    });
  });

  it("supports Azure Key Vault SecretClient, KeyClient, CertificateClient, KeyVaultError, and SSMClient.deleteParameter", async () => {
    const store = new Map<string, Buffer[]>();
    const makeErr = (msg: string, code: number): Error & { code: number } =>
      Object.assign(new Error(msg), { code });
    const smReasons: string[] = [];

    const fakeSm = {
      createSecret: vi.fn(
        async (
          req: { parent: string; secretId: string },
          opts?: { otherArgs?: { headers?: Record<string, string> } },
        ) => {
          smReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
          const name = `${req.parent}/secrets/${req.secretId}`;
          if (store.has(name)) throw makeErr("ALREADY_EXISTS", 6);
          store.set(name, []);
          return [{ name }];
        },
      ),
      addSecretVersion: vi.fn(
        async (
          req: { parent: string; payload: { data: Buffer } },
          opts?: { otherArgs?: { headers?: Record<string, string> } },
        ) => {
          smReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
          const vers = store.get(req.parent);
          if (!vers) throw makeErr("NOT_FOUND", 5);
          vers.push(Buffer.from(req.payload.data));
          return [{ name: `${req.parent}/versions/${vers.length}` }];
        },
      ),
      accessSecretVersion: vi.fn(
        async (
          req: { name: string },
          opts?: { otherArgs?: { headers?: Record<string, string> } },
        ) => {
          smReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
          const [secretName] = req.name.split("/versions/");
          const vers = store.get(secretName ?? "");
          if (!vers || vers.length === 0) throw makeErr("NOT_FOUND", 5);
          return [{ payload: { data: vers[vers.length - 1] } }];
        },
      ),
      deleteSecret: vi.fn(
        async (
          req: { name: string },
          opts?: { otherArgs?: { headers?: Record<string, string> } },
        ) => {
          smReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
          if (!store.has(req.name)) throw makeErr("NOT_FOUND", 5);
          store.delete(req.name);
          return [{}];
        },
      ),
    } as unknown as SecretManagerServiceClient;

    // projectId required for SecretClient and CertificateClient
    const prevGcp = process.env["GOOGLE_CLOUD_PROJECT"];
    const prevProj = process.env["GCP_PROJECT"];
    delete process.env["GOOGLE_CLOUD_PROJECT"];
    delete process.env["GCP_PROJECT"];
    try {
      expect(() => new SecretClient(fakeSm)).toThrow(/projectId is required/);
      expect(() => new CertificateClient(fakeSm)).toThrow(/projectId is required/);
    } finally {
      if (prevGcp !== undefined) process.env["GOOGLE_CLOUD_PROJECT"] = prevGcp;
      if (prevProj !== undefined) process.env["GCP_PROJECT"] = prevProj;
    }

    // SecretClient: setSecret (idempotent overwrite), getSecret, 404 KeyVaultError("SecretNotFound", 404), OIDC redaction
    const kvSecrets = new SecretClient(fakeSm, { projectId: "kv-proj" }).forAuditActor({
      actor: "kv-secret@corp.com",
      oidcToken: "kv-secret-tok",
    });
    expect(kvSecrets).toBeInstanceOf(SecretClient);
    expect(JSON.stringify(kvSecrets)).not.toContain("kv-secret-tok");
    expect(inspect(kvSecrets, { depth: 5 })).not.toContain("kv-secret-tok");

    expect(await kvSecrets.setSecret("db-pass", "v1")).toEqual({ name: "db-pass", value: "v1" });
    expect(await kvSecrets.setSecret("db-pass", "v2")).toEqual({ name: "db-pass", value: "v2" });
    expect(await kvSecrets.getSecret("db-pass")).toEqual({ name: "db-pass", value: "v2" });
    expect(store.has("projects/kv-proj/secrets/kv_--_db-pass")).toBe(true);
    expect(smReasons.some((r) => r.includes("actor=kv-secret@corp.com") && r.includes("src=keyvault.SetSecret"))).toBe(true);
    expect(smReasons.some((r) => r.includes("actor=kv-secret@corp.com") && r.includes("src=keyvault.GetSecret"))).toBe(true);

    await expect(kvSecrets.getSecret("missing-secret")).rejects.toSatisfy((err: unknown) => {
      return err instanceof KeyVaultError && err instanceof SecretsKmsError && err.code === "SecretNotFound" && err.statusCode === 404;
    });

    // CertificateClient: cert/<name>, SHA-1 x5t digest, 404 KeyVaultError("CertificateNotFound", 404), OIDC redaction
    const certDer = Buffer.from("3082010a0282010100deadbeef", "hex");
    store.set("projects/kv-proj/secrets/cert_--_api-tls", [certDer]);
    const kvCerts = new CertificateClient(fakeSm, { projectId: "kv-proj" }).forAuditActor({
      actor: "kv-cert@corp.com",
      oidcToken: "kv-cert-tok",
    });
    expect(kvCerts).toBeInstanceOf(CertificateClient);
    expect(JSON.stringify(kvCerts)).not.toContain("kv-cert-tok");
    expect(inspect(kvCerts, { depth: 5 })).not.toContain("kv-cert-tok");

    const cert = await kvCerts.getCertificate("api-tls");
    expect(cert.name).toBe("api-tls");
    expect(cert.cer).toEqual(certDer);
    // Precomputed 20-byte SHA-1 digest of certDer ("3082010a0282010100deadbeef")
    expect(cert.x5t).toEqual(Buffer.from("85c2654fc14e816f7e24d9df9d145be8a668fb2e", "hex"));
    expect(smReasons.some((r) => r.includes("actor=kv-cert@corp.com") && r.includes("src=keyvault.GetCertificate"))).toBe(true);

    await expect(kvCerts.getCertificate("missing-cert")).rejects.toSatisfy((err: unknown) => {
      return err instanceof KeyVaultError && err instanceof SecretsKmsError && err.code === "CertificateNotFound" && err.statusCode === 404;
    });

    // KeyClient: getKey, sign, OIDC redaction, 404 KeyNotFound
    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "prime256v1" });
    const publicPem = publicKey.export({ type: "spki", format: "pem" }).toString();
    const kmsReasons: string[] = [];
    const fakeKms = {
      getPublicKey: vi.fn(
        async (req: { name: string }, opts?: { otherArgs?: { headers?: Record<string, string> } }) => {
          kmsReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
          if (req.name.includes("missing")) throw makeErr("NOT_FOUND", 5);
          return [{ name: req.name, pem: publicPem }];
        },
      ),
      asymmetricSign: vi.fn(
        async (
          req: { name: string; digest?: { sha256?: Buffer } },
          opts?: { otherArgs?: { headers?: Record<string, string> } },
        ) => {
          kmsReasons.push(opts?.otherArgs?.headers?.["x-goog-request-reason"] ?? "");
          if (req.name.includes("missing")) throw makeErr("NOT_FOUND", 5);
          const sig = cryptoSign(null, req.digest?.sha256 ?? Buffer.alloc(0), privateKey);
          return [{ signature: sig }];
        },
      ),
    } as unknown as KeyManagementServiceClient;

    const kvKeys = new KeyClient(fakeKms).forAuditActor({
      actor: "kv-key@corp.com",
      oidcToken: "kv-key-tok",
    });
    expect(kvKeys).toBeInstanceOf(KeyClient);
    expect(JSON.stringify(kvKeys)).not.toContain("kv-key-tok");
    expect(inspect(kvKeys, { depth: 5 })).not.toContain("kv-key-tok");

    const keyName = "projects/kv-proj/locations/global/keyRings/r/cryptoKeys/k/cryptoKeyVersions/1";
    const pub = await kvKeys.getKey(keyName);
    expect(pub).toEqual({ name: keyName, pem: publicPem });
    const digest = createHash("sha256").update("kv-sign-payload").digest();
    const kvSig = await kvKeys.sign(keyName, digest);
    expect(cryptoVerify(null, digest, pub.pem, kvSig)).toBe(true);
    expect(kmsReasons.some((r) => r.includes("actor=kv-key@corp.com") && r.includes("src=keyvault.GetKey"))).toBe(true);
    expect(kmsReasons.some((r) => r.includes("actor=kv-key@corp.com") && r.includes("src=keyvault.Sign"))).toBe(true);

    await expect(kvKeys.getKey("projects/kv-proj/locations/global/keyRings/r/cryptoKeys/missing")).rejects.toSatisfy(
      (err: unknown) => err instanceof KeyVaultError && err.code === "KeyNotFound" && err.statusCode === 404,
    );

    // SSMClient.deleteParameter removes parameter, invalidates cache, and maps missing to ParameterNotFound (404)
    const ssm = new SSMClient(fakeSm, { projectId: "kv-proj" }).forAuditActor({
      actor: "ssm-ops@corp.com",
      oidcToken: "ssm-tok",
    });
    expect(JSON.stringify(ssm)).not.toContain("ssm-tok");
    await ssm.putParameter({ Name: "/svc/endpoint", Value: "https://svc.local", Type: "String" });
    await ssm.getParameter({ Name: "/svc/endpoint" });
    await ssm.deleteParameter({ Name: "/svc/endpoint" });
    expect(smReasons.some((r) => r.includes("actor=ssm-ops@corp.com") && r.includes("src=ssm.DeleteParameter"))).toBe(true);
    await expect(ssm.getParameter({ Name: "/svc/endpoint" })).rejects.toMatchObject({
      code: "ParameterNotFound",
      statusCode: 404,
    });
    await expect(ssm.deleteParameter({ Name: "/svc/endpoint" })).rejects.toMatchObject({
      code: "ParameterNotFound",
      statusCode: 404,
    });
  });

  it("reports SecureString on cold getParameter(WithDecryption=true), updates bridge_type on Overwrite=true, and decodes Uint8Array payloads", async () => {
    const store = new Map<string, { labels: Record<string, string>; versions: Array<{ data: Uint8Array; state: string }> }>();
    const makeErr = (msg: string, code: number): Error & { code: number } =>
      Object.assign(new Error(msg), { code });

    const createSecret = vi.fn(
      async (req: { parent: string; secretId: string; secret?: { labels?: Record<string, string> } }) => {
        const name = `${req.parent}/secrets/${req.secretId}`;
        if (store.has(name)) throw makeErr("ALREADY_EXISTS", 6);
        store.set(name, { labels: { ...(req.secret?.labels ?? {}) }, versions: [] });
        return [{ name }];
      },
    );
    const getSecret = vi.fn(async (req: { name: string }) => {
      const entry = store.get(req.name);
      if (!entry) throw makeErr("NOT_FOUND", 5);
      return [{ name: req.name, labels: entry.labels }];
    });
    const updateSecret = vi.fn(
      async (req: { secret: { name: string; labels?: Record<string, string> }; updateMask?: { paths?: string[] } }) => {
        const entry = store.get(req.secret.name);
        if (!entry) throw makeErr("NOT_FOUND", 5);
        if (req.updateMask?.paths?.includes("labels") && req.secret.labels) {
          entry.labels = { ...req.secret.labels };
        }
        return [{ name: req.secret.name, labels: entry.labels }];
      },
    );
    const addSecretVersion = vi.fn(async (req: { parent: string; payload: { data: Uint8Array } }) => {
      const entry = store.get(req.parent);
      if (!entry) throw makeErr("NOT_FOUND", 5);
      entry.versions.push({ data: Buffer.from(req.payload.data), state: "ENABLED" });
      return [{ name: `${req.parent}/versions/${entry.versions.length}` }];
    });
    const accessSecretVersion = vi.fn(async (req: { name: string }) => {
      const [secretName] = req.name.split("/versions/");
      const entry = store.get(secretName ?? "");
      if (!entry || entry.versions.length === 0) throw makeErr("NOT_FOUND", 5);
      return [{ payload: { data: entry.versions[entry.versions.length - 1]!.data } }];
    });

    const fakeSm = {
      createSecret,
      getSecret,
      updateSecret,
      addSecretVersion,
      accessSecretVersion,
    } as unknown as SecretManagerServiceClient;

    // 1. Cold SSMClient.getParameter(..., { WithDecryption: true }) returns Type: "SecureString" and caches paramType
    const writer = new SSMClient(fakeSm, { projectId: "prod-proj" });
    await writer.putParameter({ Name: "/cold/sec", Value: "top-secret", Type: "SecureString" });

    const coldReader = new SSMClient(fakeSm, { projectId: "prod-proj" });
    const coldSec = await coldReader.getParameter({ Name: "/cold/sec", WithDecryption: true });
    expect(coldSec["Parameter"]).toEqual({
      Name: "/cold/sec",
      Type: "SecureString",
      Value: "top-secret",
      Version: 1,
    });
    expect(getSecret).toHaveBeenCalledTimes(1);

    // Subsequent call on the same client uses cached paramType (no extra getSecret call) and rejects WithDecryption=false
    await expect(coldReader.getParameter({ Name: "/cold/sec", WithDecryption: false })).rejects.toMatchObject({
      code: "UnsupportedOperationException",
      statusCode: 400,
    });
    expect(getSecret).toHaveBeenCalledTimes(1);

    // 2. Overwrite=true transitioning String -> SecureString updates bridge_type label and enforces rejection on cold client
    await writer.putParameter({ Name: "/trans/param", Value: "plain-v1", Type: "String" });
    await writer.putParameter({
      Name: "/trans/param",
      Value: "secret-v2",
      Type: "SecureString",
      Overwrite: true,
    });
    expect(updateSecret).toHaveBeenCalledWith(
      {
        secret: {
          name: "projects/prod-proj/secrets/ssm_--_trans_--_param",
          labels: { bridge_type: "secure_string" },
        },
        updateMask: { paths: ["labels"] },
      },
      expect.objectContaining({
        otherArgs: expect.objectContaining({
          headers: expect.objectContaining({
            "x-goog-request-reason": expect.stringContaining("src=ssm.PutParameter"),
          }),
        }),
      }),
    );

    const coldAfterTransition = new SSMClient(fakeSm, { projectId: "prod-proj" });
    await expect(
      coldAfterTransition.getParameter({ Name: "/trans/param", WithDecryption: false }),
    ).rejects.toMatchObject({
      code: "UnsupportedOperationException",
      statusCode: 400,
    });
    const decryptedAfterTransition = await coldAfterTransition.getParameter({
      Name: "/trans/param",
      WithDecryption: true,
    });
    expect(decryptedAfterTransition["Parameter"]).toEqual({
      Name: "/trans/param",
      Type: "SecureString",
      Value: "secret-v2",
      Version: 1,
    });

    // Transitioning back SecureString -> String with Overwrite=true allows cold WithDecryption=false reads
    await writer.putParameter({
      Name: "/trans/param",
      Value: "plain-v3",
      Type: "String",
      Overwrite: true,
    });
    const coldBackToString = new SSMClient(fakeSm, { projectId: "prod-proj" });
    const plainAfterTransition = await coldBackToString.getParameter({
      Name: "/trans/param",
      WithDecryption: false,
    });
    expect(plainAfterTransition["Parameter"]).toEqual({
      Name: "/trans/param",
      Type: "String",
      Value: "plain-v3",
      Version: 1,
    });

    // 3. PERMISSION_DENIED on metadata calls falls back / proceeds cleanly; non-PERMISSION_DENIED updateSecret errors propagate
    getSecret.mockRejectedValueOnce(makeErr("PERMISSION_DENIED", 7));
    const coldDeniedMeta = new SSMClient(fakeSm, { projectId: "prod-proj" });
    const fallbackParam = await coldDeniedMeta.getParameter({ Name: "/cold/sec", WithDecryption: true });
    expect((fallbackParam["Parameter"] as Record<string, unknown>)["Type"]).toBe("String");
    expect((fallbackParam["Parameter"] as Record<string, unknown>)["Value"]).toBe("top-secret");

    updateSecret.mockRejectedValueOnce(makeErr("PERMISSION_DENIED", 7));
    await writer.putParameter({
      Name: "/trans/param",
      Value: "plain-v4",
      Type: "String",
      Overwrite: true,
    });

    const addCallsBeforeErr = addSecretVersion.mock.calls.length;
    updateSecret.mockRejectedValueOnce(makeErr("INTERNAL", 13));
    await expect(
      writer.putParameter({
        Name: "/trans/param",
        Value: "should-fail",
        Type: "SecureString",
        Overwrite: true,
      }),
    ).rejects.toThrow("INTERNAL");
    expect(addSecretVersion).toHaveBeenCalledTimes(addCallsBeforeErr);

    // 4. SecretsManagerClient.getSecretValue decodes non-Buffer Uint8Array payloads consistently via decodePayloadText
    const rawUint8 = new TextEncoder().encode("uint8-payload-value");
    store.set("projects/prod-proj/secrets/uint8-secret", {
      labels: {},
      versions: [{ data: rawUint8, state: "ENABLED" }],
    });
    const smClient = new SecretsManagerClient(fakeSm, { projectId: "prod-proj" });
    const smResp = await smClient.getSecretValue({ SecretId: "uint8-secret" });
    expect(smResp["SecretString"]).toBe("uint8-payload-value");
  });

  it("computes FIPS 180-4 / RFC 3174 SHA-1 x5t thumbprints across standard vectors and padding boundaries", () => {
    const vectors: Array<{ label: string; input: Uint8Array; expectedHex: string }> = [
      {
        label: "empty",
        input: Buffer.alloc(0),
        expectedHex: "da39a3ee5e6b4b0d3255bfef95601890afd80709",
      },
      {
        label: "abc",
        input: Buffer.from("abc", "utf8"),
        expectedHex: "a9993e364706816aba3e25717850c26c9cd0d89d",
      },
      {
        label: "448-bit RFC 3174 multi-block boundary",
        input: Buffer.from("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq", "utf8"),
        expectedHex: "84983e441c3bd26ebaae4aa1f95129e5e54670f1",
      },
      {
        label: "55-byte single-block padding boundary (0x80)",
        input: Buffer.alloc(55, 0x80),
        expectedHex: "31792935405f75ca6a9af2280f3cba26fde11c85",
      },
      {
        label: "56-byte two-block padding boundary (0x80)",
        input: Buffer.alloc(56, 0x80),
        expectedHex: "416a603b399ddd4c9482b30c7fd75e217c03664f",
      },
      {
        label: "64-byte full-block boundary (0xff)",
        input: Buffer.alloc(64, 0xff),
        expectedHex: "ffc6261e487efa8c7442069f71acfc4aa826993d",
      },
      {
        label: "non-zero byteOffset Uint8Array subarray",
        input: Uint8Array.from([0x00, 0x61, 0x62, 0x63, 0xff]).subarray(1, 4),
        expectedHex: "a9993e364706816aba3e25717850c26c9cd0d89d",
      },
    ];

    for (const { label, input, expectedHex } of vectors) {
      const digest = computeX5tThumbprint(input);
      expect(Buffer.isBuffer(digest), label).toBe(true);
      expect(digest, label).toHaveLength(20);
      expect(digest.toString("hex"), label).toBe(expectedHex);
    }
  });
});

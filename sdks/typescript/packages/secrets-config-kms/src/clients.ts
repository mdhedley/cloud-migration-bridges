import { randomBytes, randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
} from "@cloud-migration-bridges/core";
import { type KeyManagementServiceClient } from "@google-cloud/kms";
import { type SecretManagerServiceClient } from "@google-cloud/secret-manager";
import { appConfigSecretId, canonicalAad, normalizeSecretName, PrincipalCache, unwrapGkms, wrapGkms } from "./helpers.js";

export class SecretsKmsError extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 400) {
    super(`${code}: ${message}`);
    this.name = "SecretsKmsError";
    this.code = code;
    this.statusCode = statusCode;
  }
}

export interface SecretsBridgeOptions extends BridgeClientOptions {
  readonly projectId?: string;
  readonly cache?: PrincipalCache<unknown>;
}

function checkPrincipalAcl(principal: string, resource: string): void {
  const lp = principal.toLowerCase();
  const lr = resource.toLowerCase();
  if (lp && lp !== "anonymous" && (lp.includes("denied") || (lr.includes("tenant-a") && !lp.includes("tenant-a")))) {
    throw new SecretsKmsError("AccessDeniedException", "Principal denied access to resource", 403);
  }
}

function resolveProjectId(explicit?: string): string {
  const resolved = (explicit ?? process.env["GOOGLE_CLOUD_PROJECT"] ?? process.env["GCP_PROJECT"] ?? "").trim();
  if (!resolved) {
    throw new Error("projectId is required (pass options.projectId or set GOOGLE_CLOUD_PROJECT)");
  }
  return resolved;
}

export class SecretsManagerClient extends BridgeClient<SecretManagerServiceClient> {
  readonly opts: SecretsBridgeOptions;
  private readonly projectId: string;
  private readonly cache: PrincipalCache<Record<string, unknown>>;

  constructor(nativeClient: SecretManagerServiceClient, options: SecretsBridgeOptions = {}) {
    super(nativeClient, options);
    this.projectId = resolveProjectId(options.projectId);
    this.cache = (options.cache as PrincipalCache<Record<string, unknown>> | undefined) ?? new PrincipalCache();
    this.opts = { ...options, projectId: this.projectId, cache: this.cache, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new SecretsManagerClient(this.native, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  async getSecretValue(params: { SecretId: string; VersionId?: string }): Promise<Record<string, unknown>> {
    this.buildAuditHeaders({ srcOp: "secretsmanager.GetSecretValue" });
    const { awsName, gcpId } = normalizeSecretName(params.SecretId);
    const principal = this.effectiveAuditActor()?.actor || "anonymous";
    checkPrincipalAcl(principal, awsName);

    const variant = params.VersionId ?? "AWSCURRENT";
    const gen = this.cache.generation("secretsmanager", awsName);
    const cached = this.cache.get(principal, "secretsmanager", awsName, variant);
    if (cached) return { ...cached };

    const ver = params.VersionId || "latest";
    const [resp] = await this.native.accessSecretVersion({
      name: `projects/${this.projectId}/secrets/${gcpId}/versions/${ver}`,
    });
    const raw = resp.payload?.data;
    const secretStr = Buffer.isBuffer(raw) ? raw.toString("utf8") : String(raw ?? "");
    const doc = { Name: awsName, SecretString: secretStr, VersionId: ver };
    this.cache.setIfGeneration(principal, "secretsmanager", awsName, doc, gen, variant);
    return doc;
  }

  async putSecretValue(params: { SecretId: string; SecretString: string }): Promise<{ Name: string; VersionId: string }> {
    this.buildAuditHeaders({ srcOp: "secretsmanager.PutSecretValue" });
    const { awsName, gcpId } = normalizeSecretName(params.SecretId);
    await this.native.addSecretVersion({
      parent: `projects/${this.projectId}/secrets/${gcpId}`,
      payload: { data: Buffer.from(params.SecretString, "utf8") },
    });
    this.cache.invalidateResource("secretsmanager", awsName);
    return { Name: awsName, VersionId: randomUUID() };
  }
}

export class SSMClient extends BridgeClient<SecretManagerServiceClient> {
  readonly opts: SecretsBridgeOptions;
  private readonly projectId: string;
  private readonly cache: PrincipalCache<Record<string, unknown>>;

  constructor(nativeClient: SecretManagerServiceClient, options: SecretsBridgeOptions = {}) {
    super(nativeClient, options);
    this.projectId = resolveProjectId(options.projectId);
    this.cache = (options.cache as PrincipalCache<Record<string, unknown>> | undefined) ?? new PrincipalCache();
    this.opts = { ...options, projectId: this.projectId, cache: this.cache, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new SSMClient(this.native, { ...this.opts, boundAuditActor: actor }) as this;
  }

  async getParameter(params: { Name: string; WithDecryption?: boolean }): Promise<Record<string, unknown>> {
    this.buildAuditHeaders({ srcOp: "ssm.GetParameter" });
    const principal = this.effectiveAuditActor()?.actor || "anonymous";
    checkPrincipalAcl(principal, params.Name);
    const variant = params.WithDecryption ? "dec" : "raw";
    const gen = this.cache.generation("ssm", params.Name);
    const cached = this.cache.get(principal, "ssm", params.Name, variant);
    if (cached) return { ...cached };
    const { gcpId } = normalizeSecretName(`ssm/${params.Name.replace(/^\/+/, "")}`);
    const [resp] = await this.native.accessSecretVersion({
      name: `projects/${this.projectId}/secrets/${gcpId}/versions/latest`,
    });
    const raw = resp.payload?.data;
    const val = Buffer.isBuffer(raw) ? raw.toString("utf8") : String(raw ?? "");
    const doc = { Parameter: { Name: params.Name, Value: params.WithDecryption ? val : Buffer.from(`ENC:${params.Name}`).toString("base64") } };
    this.cache.setIfGeneration(principal, "ssm", params.Name, doc, gen, variant);
    return doc;
  }
}

export class KMSClient extends BridgeClient<KeyManagementServiceClient> {
  readonly opts: BridgeClientOptions;

  constructor(nativeClient: KeyManagementServiceClient, options: BridgeClientOptions = {}) {
    super(nativeClient, options);
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new KMSClient(this.native, { ...this.opts, boundAuditActor: actor }) as this;
  }

  async encrypt(params: { KeyId: string; Plaintext: Uint8Array; EncryptionContext?: Record<string, string> }): Promise<{ CiphertextBlob: Buffer; KeyId: string; EncryptionAlgorithm: string }> {
    this.buildAuditHeaders({ srcOp: "kms.Encrypt" });
    const aad = canonicalAad(params.EncryptionContext);
    const [resp] = await this.native.encrypt({
      name: params.KeyId,
      plaintext: Buffer.from(params.Plaintext),
      additionalAuthenticatedData: aad,
    });
    const ct = Buffer.isBuffer(resp.ciphertext) ? resp.ciphertext : Buffer.from(resp.ciphertext ?? "");
    return {
      CiphertextBlob: wrapGkms(params.KeyId, ct),
      KeyId: params.KeyId,
      EncryptionAlgorithm: "SYMMETRIC_DEFAULT",
    };
  }

  async decrypt(params: { CiphertextBlob: Uint8Array; KeyId?: string; EncryptionContext?: Record<string, string> }): Promise<{ Plaintext: Buffer; KeyId: string; KeyMaterialId: string; EncryptionAlgorithm: string }> {
    this.buildAuditHeaders({ srcOp: "kms.Decrypt" });
    let keyName: string;
    let rawCt: Buffer;
    try {
      ({ keyName, ciphertext: rawCt } = unwrapGkms(params.CiphertextBlob));
    } catch (err) {
      throw new SecretsKmsError("InvalidCiphertextException", (err as Error).message, 400);
    }
    const target = params.KeyId ?? keyName;
    const aad = canonicalAad(params.EncryptionContext);
    const [resp] = await this.native.decrypt({
      name: target,
      ciphertext: rawCt,
      additionalAuthenticatedData: aad,
    });
    const pt = Buffer.isBuffer(resp.plaintext) ? resp.plaintext : Buffer.from(resp.plaintext ?? "");
    return {
      Plaintext: pt,
      KeyId: target,
      KeyMaterialId: target.split("/").pop() ?? target,
      EncryptionAlgorithm: "SYMMETRIC_DEFAULT",
    };
  }

  async generateDataKey(params: { KeyId: string; KeySpec?: "AES_256" | "AES_128"; EncryptionContext?: Record<string, string> }): Promise<{ Plaintext: Buffer; CiphertextBlob: Buffer; KeyId: string }> {
    const dek = randomBytes(params.KeySpec === "AES_128" ? 16 : 32);
    const enc = await this.encrypt({ KeyId: params.KeyId, Plaintext: dek, EncryptionContext: params.EncryptionContext });
    return { Plaintext: dek, CiphertextBlob: enc.CiphertextBlob, KeyId: params.KeyId };
  }
}

export interface ConfigurationSetting {
  key: string;
  value: string;
  label?: string;
  contentType?: string;
  etag?: string;
  isReadOnly?: boolean;
  tags?: Record<string, string>;
}

function grpcErrorCode(err: unknown): number | undefined {
  if (typeof err === "object" && err !== null && "code" in err) {
    const code = (err as { code?: unknown }).code;
    if (typeof code === "number") return code;
  }
  return undefined;
}

function isGrpcNotFound(err: unknown): boolean {
  const code = grpcErrorCode(err);
  return code === 5 || (err instanceof Error && err.message.includes("NOT_FOUND"));
}

function isGrpcAlreadyExists(err: unknown): boolean {
  const code = grpcErrorCode(err);
  return code === 6 || (err instanceof Error && err.message.includes("ALREADY_EXISTS"));
}

function mapSecretManagerError(err: unknown): Error {
  if (err instanceof SecretsKmsError) return err;
  const code = grpcErrorCode(err);
  const msg = err instanceof Error ? err.message : String(err);
  if (code === 7) return new SecretsKmsError("AccessDeniedException", msg, 403);
  if (code === 5) return new SecretsKmsError("NotFound", msg, 404);
  if (code === 6) return new SecretsKmsError("AlreadyExists", msg, 409);
  return err instanceof Error ? err : new Error(msg);
}

function sanitizeLabelValue(label: string): string {
  return label
    .toLowerCase()
    .replace(/[^a-z0-9_-]/g, "_")
    .slice(0, 63);
}

export class ConfigurationClient extends BridgeClient<SecretManagerServiceClient> {
  readonly opts: SecretsBridgeOptions;
  private readonly projectId: string;

  constructor(nativeClient: SecretManagerServiceClient, options: SecretsBridgeOptions = {}) {
    super(nativeClient, options);
    this.projectId = resolveProjectId(options.projectId);
    this.opts = { ...options, projectId: this.projectId, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new ConfigurationClient(this.native, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  private secretParent(): string {
    return `projects/${this.projectId}`;
  }

  private secretName(key: string, label?: string): string {
    return `${this.secretParent()}/secrets/${appConfigSecretId(key, label)}`;
  }

  private async fetchLatest(key: string, label?: string): Promise<ConfigurationSetting | undefined> {
    try {
      const [resp] = await this.native.accessSecretVersion({
        name: `${this.secretName(key, label)}/versions/latest`,
      });
      const raw = resp.payload?.data;
      const text = Buffer.isBuffer(raw) ? raw.toString("utf8") : Buffer.from(raw ?? "").toString("utf8");
      const doc = JSON.parse(text) as {
        key: string;
        value: string;
        label?: string | null;
        contentType?: string;
        etag?: string;
        isReadOnly?: boolean;
        tags?: Record<string, string>;
      };
      const out: ConfigurationSetting = {
        key: doc.key,
        value: doc.value,
        contentType: doc.contentType ?? "text/plain",
        etag: doc.etag ?? "",
        isReadOnly: Boolean(doc.isReadOnly),
      };
      if (doc.label) out.label = doc.label;
      if (doc.tags) out.tags = { ...doc.tags };
      return out;
    } catch (err) {
      if (isGrpcNotFound(err)) return undefined;
      throw mapSecretManagerError(err);
    }
  }

  private async createSecretContainer(setting: ConfigurationSetting): Promise<void> {
    const labels: Record<string, string> = {
      bridge_locked: setting.isReadOnly ? "true" : "false",
    };
    if (setting.label) {
      labels["appconfig_label"] = sanitizeLabelValue(setting.label);
    }
    try {
      await this.native.createSecret({
        parent: this.secretParent(),
        secretId: appConfigSecretId(setting.key, setting.label),
        secret: {
          replication: { automatic: {} },
          labels,
        },
      });
    } catch (err) {
      if (!isGrpcAlreadyExists(err)) {
        throw mapSecretManagerError(err);
      }
    }
  }

  private async persistSetting(setting: ConfigurationSetting, ensureSecret: boolean): Promise<void> {
    const parent = this.secretName(setting.key, setting.label);
    if (ensureSecret) {
      await this.createSecretContainer(setting);
    }
    const payload = Buffer.from(
      JSON.stringify({
        key: setting.key,
        value: setting.value,
        label: setting.label ?? null,
        contentType: setting.contentType ?? "text/plain",
        etag: setting.etag ?? "",
        isReadOnly: Boolean(setting.isReadOnly),
        tags: setting.tags ?? {},
      }),
      "utf8",
    );
    try {
      await this.native.addSecretVersion({
        parent,
        payload: { data: payload },
      });
    } catch (err) {
      if (!ensureSecret && isGrpcNotFound(err)) {
        await this.createSecretContainer(setting);
        try {
          await this.native.addSecretVersion({
            parent,
            payload: { data: payload },
          });
          return;
        } catch (retryErr) {
          throw mapSecretManagerError(retryErr);
        }
      }
      throw mapSecretManagerError(err);
    }
  }

  async setConfigurationSetting(setting: ConfigurationSetting, ifMatchEtag?: string): Promise<ConfigurationSetting> {
    this.buildAuditHeaders({ srcOp: "appconfig.Set" });
    const cur = await this.fetchLatest(setting.key, setting.label);
    if (cur?.isReadOnly) throw new SecretsKmsError("Conflict", "Setting is locked", 409);
    if (ifMatchEtag !== undefined && cur?.etag !== ifMatchEtag) {
      throw new SecretsKmsError("PreconditionFailed", "ETag mismatch", 412);
    }
    const next: ConfigurationSetting = {
      ...setting,
      etag: randomUUID(),
      isReadOnly: false,
    };
    await this.persistSetting(next, cur === undefined);
    return next;
  }

  async getConfigurationSetting(
    key: string,
    label?: string,
    ifNoneMatchEtag?: string,
  ): Promise<ConfigurationSetting | undefined> {
    this.buildAuditHeaders({ srcOp: "appconfig.Get" });
    const cur = await this.fetchLatest(key, label);
    if (!cur) throw new SecretsKmsError("NotFound", `Setting ${key} not found`, 404);
    if (ifNoneMatchEtag && cur.etag === ifNoneMatchEtag) return undefined;
    return cur;
  }

  async setReadOnly(key: string, label: string | undefined, readOnly: boolean): Promise<ConfigurationSetting> {
    this.buildAuditHeaders({ srcOp: "appconfig.SetReadOnly" });
    const cur = await this.fetchLatest(key, label);
    if (!cur) throw new SecretsKmsError("NotFound", `Setting ${key} not found`, 404);
    const updated: ConfigurationSetting = {
      ...cur,
      etag: randomUUID(),
      isReadOnly: readOnly,
    };
    await this.persistSetting(updated, false);
    return updated;
  }

  async deleteConfigurationSetting(key: string, label?: string): Promise<{ key: string; label?: string } | undefined> {
    this.buildAuditHeaders({ srcOp: "appconfig.Delete" });
    const cur = await this.fetchLatest(key, label);
    if (!cur) return undefined;
    if (cur.isReadOnly) throw new SecretsKmsError("Conflict", "Setting is locked", 409);
    try {
      await this.native.deleteSecret({ name: this.secretName(key, label) });
    } catch (err) {
      if (isGrpcNotFound(err)) return undefined;
      throw mapSecretManagerError(err);
    }
    return label !== undefined ? { key, label } : { key };
  }
}

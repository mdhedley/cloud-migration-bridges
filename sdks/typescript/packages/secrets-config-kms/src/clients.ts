import { createHash, randomBytes, randomUUID } from "node:crypto";
import {
  type AuditActor,
  BridgeClient,
  type BridgeClientOptions,
} from "@cloud-migration-bridges/core";
import { type KeyManagementServiceClient } from "@google-cloud/kms";
import { type SecretManagerServiceClient } from "@google-cloud/secret-manager";
import {
  appConfigSecretId,
  canonicalAad,
  computeX5tThumbprint,
  normalizeSecretName,
  PrincipalCache,
  resolveSecretVersionRef,
  unwrapGkms,
  validateDeleteSecretWindow,
  wrapGkms,
} from "./helpers.js";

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

type AuditCallOptions = {
  otherArgs: {
    headers: {
      "x-goog-request-reason": string;
    };
  };
};

function auditCallOptions(hdrs: { readonly requestReason: string }): AuditCallOptions {
  return {
    otherArgs: {
      headers: {
        "x-goog-request-reason": hdrs.requestReason,
      },
    },
  };
}

function resolveProjectId(explicit?: string): string {
  const resolved = (explicit ?? process.env["GOOGLE_CLOUD_PROJECT"] ?? process.env["GCP_PROJECT"] ?? "").trim();
  if (!resolved) {
    throw new Error("projectId is required (pass options.projectId or set GOOGLE_CLOUD_PROJECT)");
  }
  return resolved;
}

export type SSMParameterType = "String" | "StringList" | "SecureString";

function isVersionEnabled(ver: { readonly state?: unknown }): boolean {
  const s = ver.state;
  if (s === undefined || s === null) return true;
  if (typeof s === "number") return s === 1;
  if (typeof s === "string") return s.toUpperCase() === "ENABLED";
  return false;
}

function extractVersionId(verResp: { readonly name?: string | null } | undefined): string {
  const verName = verResp?.name;
  return typeof verName === "string" && verName.includes("/versions/")
    ? verName.slice(verName.lastIndexOf("/versions/") + "/versions/".length)
    : randomUUID();
}

function decodePayloadText(raw: unknown): string {
  if (typeof raw === "string") return raw;
  if (Buffer.isBuffer(raw)) return raw.toString("utf8");
  if (raw instanceof Uint8Array) return Buffer.from(raw).toString("utf8");
  return String(raw ?? "");
}

export class SecretsManagerClient extends BridgeClient<SecretManagerServiceClient> {
  readonly opts: SecretsBridgeOptions;
  private readonly projectId: string;
  private readonly cache: PrincipalCache<Record<string, unknown>>;
  private readonly scheduledDeletions: Map<string, Date>;

  constructor(
    nativeClient: SecretManagerServiceClient,
    options: SecretsBridgeOptions = {},
    scheduledDeletions?: Map<string, Date>,
  ) {
    super(nativeClient, options);
    this.projectId = resolveProjectId(options.projectId);
    this.cache = (options.cache as PrincipalCache<Record<string, unknown>> | undefined) ?? new PrincipalCache();
    this.scheduledDeletions = scheduledDeletions ?? new Map<string, Date>();
    this.opts = { ...options, projectId: this.projectId, cache: this.cache, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new SecretsManagerClient(
      this.native,
      {
        ...this.opts,
        boundAuditActor: actor,
      },
      this.scheduledDeletions,
    ) as this;
  }

  async createSecret(params: {
    Name: string;
    SecretString: string;
    Description?: string;
  }): Promise<{ ARN: string; Name: string; VersionId: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "secretsmanager.CreateSecret" }));
    const { awsName, gcpId } = normalizeSecretName(params.Name);
    const parent = `projects/${this.projectId}`;
    try {
      await this.native.createSecret(
        {
          parent,
          secretId: gcpId,
          secret: { replication: { automatic: {} } },
        },
        callOpts,
      );
    } catch (err) {
      if (isGrpcAlreadyExists(err)) {
        throw new SecretsKmsError("ResourceExistsException", `Secret '${awsName}' already exists`, 400);
      }
      throw mapSecretManagerError(err);
    }
    let verResp: { name?: string | null } | undefined;
    try {
      [verResp] = await this.native.addSecretVersion(
        {
          parent: `${parent}/secrets/${gcpId}`,
          payload: { data: Buffer.from(params.SecretString, "utf8") },
        },
        callOpts,
      );
    } catch (err) {
      throw mapSecretManagerError(err);
    }
    this.scheduledDeletions.delete(awsName);
    this.cache.invalidateResource("secretsmanager", awsName);
    return {
      ARN: `arn:aws:secretsmanager:us-east-1:000000000000:secret:${awsName}-000001`,
      Name: awsName,
      VersionId: extractVersionId(verResp),
    };
  }

  async getSecretValue(params: {
    SecretId: string;
    VersionId?: string;
    VersionStage?: string;
  }): Promise<Record<string, unknown>> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "secretsmanager.GetSecretValue" }));
    const { awsName, gcpId } = normalizeSecretName(params.SecretId);
    const principal = this.effectiveAuditActor()?.actor || "anonymous";
    if (this.scheduledDeletions.has(awsName)) {
      throw new SecretsKmsError(
        "InvalidRequestException",
        `You can't perform this operation on the secret '${awsName}' because it was marked for deletion.`,
        400,
      );
    }

    const stage = params.VersionStage || "AWSCURRENT";
    const variant = params.VersionId || stage;
    const gen = this.cache.generation("secretsmanager", awsName);
    const cached = this.cache.get(principal, "secretsmanager", awsName, variant);
    if (cached) return { ...cached };

    let enabledVersions: string[] = [];
    if (!params.VersionId?.trim() && stage.trim() === "AWSPREVIOUS") {
      try {
        const [vers] = await this.native.listSecretVersions(
          {
            parent: `projects/${this.projectId}/secrets/${gcpId}`,
          },
          callOpts,
        );
        enabledVersions = (vers ?? [])
          .filter((v) => isVersionEnabled(v))
          .map((v) => v.name ?? "")
          .filter((n): n is string => n.length > 0);
      } catch (err) {
        throw mapSecretManagerError(err);
      }
    }
    let ver: string;
    try {
      ver = resolveSecretVersionRef(params.VersionId ?? "", stage, enabledVersions);
    } catch (err) {
      throw new SecretsKmsError("ResourceNotFoundException", (err as Error).message, 404);
    }
    let raw: unknown;
    try {
      const [resp] = await this.native.accessSecretVersion(
        {
          name: `projects/${this.projectId}/secrets/${gcpId}/versions/${ver}`,
        },
        callOpts,
      );
      raw = resp.payload?.data;
    } catch (err) {
      throw mapSecretManagerError(err);
    }
    const secretStr = decodePayloadText(raw);
    const doc = { Name: awsName, SecretString: secretStr, VersionId: ver, VersionStages: [stage] };
    this.cache.setIfGeneration(principal, "secretsmanager", awsName, doc, gen, variant);
    return doc;
  }

  async putSecretValue(params: { SecretId: string; SecretString: string }): Promise<{ Name: string; VersionId: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "secretsmanager.PutSecretValue" }));
    const { awsName, gcpId } = normalizeSecretName(params.SecretId);
    if (this.scheduledDeletions.has(awsName)) {
      throw new SecretsKmsError(
        "InvalidRequestException",
        `You can't perform this operation on the secret '${awsName}' because it was marked for deletion.`,
        400,
      );
    }
    let verResp: { name?: string | null } | undefined;
    try {
      [verResp] = await this.native.addSecretVersion(
        {
          parent: `projects/${this.projectId}/secrets/${gcpId}`,
          payload: { data: Buffer.from(params.SecretString, "utf8") },
        },
        callOpts,
      );
    } catch (err) {
      throw mapSecretManagerError(err);
    }
    this.cache.invalidateResource("secretsmanager", awsName);
    return { Name: awsName, VersionId: extractVersionId(verResp) };
  }

  async deleteSecret(params: {
    SecretId: string;
    ForceDeleteWithoutRecovery?: boolean;
    RecoveryWindowInDays?: number;
  }): Promise<{ Name: string; ARN: string; DeletionDate: Date }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "secretsmanager.DeleteSecret" }));
    let days: number;
    try {
      days = validateDeleteSecretWindow(
        Boolean(params.ForceDeleteWithoutRecovery),
        params.RecoveryWindowInDays,
      );
    } catch (err) {
      throw new SecretsKmsError("InvalidParameterException", (err as Error).message, 400);
    }
    const { awsName, gcpId } = normalizeSecretName(params.SecretId);
    const secretPath = `projects/${this.projectId}/secrets/${gcpId}`;
    const now = new Date();
    let deletionDate = now;
    if (params.ForceDeleteWithoutRecovery) {
      try {
        await this.native.deleteSecret({ name: secretPath }, callOpts);
      } catch (err) {
        throw mapSecretManagerError(err);
      }
      this.scheduledDeletions.delete(awsName);
    } else {
      deletionDate = new Date(now.getTime() + days * 24 * 60 * 60 * 1000);
      try {
        await this.native.updateSecret(
          {
            secret: {
              name: secretPath,
              expireTime: { seconds: Math.floor(deletionDate.getTime() / 1000), nanos: 0 },
              labels: { bridge_deleted: "true" },
            },
            updateMask: { paths: ["expire_time", "labels"] },
          },
          callOpts,
        );
      } catch (err) {
        throw mapSecretManagerError(err);
      }
      this.scheduledDeletions.set(awsName, deletionDate);
    }
    this.cache.invalidateResource("secretsmanager", awsName);
    return {
      Name: awsName,
      ARN: `arn:aws:secretsmanager:us-east-1:000000000000:secret:${awsName}-000001`,
      DeletionDate: deletionDate,
    };
  }
}

export class SSMClient extends BridgeClient<SecretManagerServiceClient> {
  readonly opts: SecretsBridgeOptions;
  private readonly projectId: string;
  private readonly cache: PrincipalCache<Record<string, unknown>>;
  private readonly paramTypes: Map<string, SSMParameterType>;

  constructor(
    nativeClient: SecretManagerServiceClient,
    options: SecretsBridgeOptions = {},
    paramTypes?: Map<string, SSMParameterType>,
  ) {
    super(nativeClient, options);
    this.projectId = resolveProjectId(options.projectId);
    this.cache = (options.cache as PrincipalCache<Record<string, unknown>> | undefined) ?? new PrincipalCache();
    this.paramTypes = paramTypes ?? new Map<string, SSMParameterType>();
    this.opts = { ...options, projectId: this.projectId, cache: this.cache, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new SSMClient(this.native, { ...this.opts, boundAuditActor: actor }, this.paramTypes) as this;
  }

  async putParameter(params: {
    Name: string;
    Value: string;
    Type?: SSMParameterType;
    Overwrite?: boolean;
  }): Promise<{ Version: number; Tier: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "ssm.PutParameter" }));
    const paramType: SSMParameterType = params.Type ?? "String";
    const { gcpId } = normalizeSecretName(`ssm/${params.Name.replace(/^\/+/, "")}`);
    const parent = `projects/${this.projectId}`;
    const bridgeType =
      paramType === "SecureString"
        ? "secure_string"
        : paramType === "StringList"
          ? "string_list"
          : "string";
    try {
      await this.native.createSecret(
        {
          parent,
          secretId: gcpId,
          secret: { replication: { automatic: {} }, labels: { bridge_type: bridgeType } },
        },
        callOpts,
      );
    } catch (err) {
      if (isGrpcAlreadyExists(err)) {
        if (!params.Overwrite) {
          throw new SecretsKmsError("ParameterAlreadyExists", `Parameter '${params.Name}' already exists`, 400);
        }
        if (typeof this.native.updateSecret === "function") {
          try {
            await this.native.updateSecret(
              {
                secret: {
                  name: `${parent}/secrets/${gcpId}`,
                  labels: { bridge_type: bridgeType },
                },
                updateMask: { paths: ["labels"] },
              },
              callOpts,
            );
          } catch (updateErr) {
            // Ignore PERMISSION_DENIED if caller only holds version-add IAM without secret-metadata update.
            if (!isGrpcPermissionDenied(updateErr)) {
              throw mapSecretManagerError(updateErr);
            }
          }
        }
      } else {
        throw mapSecretManagerError(err);
      }
    }
    try {
      await this.native.addSecretVersion(
        {
          parent: `${parent}/secrets/${gcpId}`,
          payload: { data: Buffer.from(params.Value, "utf8") },
        },
        callOpts,
      );
    } catch (err) {
      throw mapSecretManagerError(err);
    }
    this.paramTypes.set(params.Name, paramType);
    this.cache.invalidateResource("ssm", params.Name);
    return { Version: 1, Tier: "Standard" };
  }

  async getParameter(params: { Name: string; WithDecryption?: boolean }): Promise<Record<string, unknown>> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "ssm.GetParameter" }));
    const principal = this.effectiveAuditActor()?.actor || "anonymous";
    const withDecryption = Boolean(params.WithDecryption);
    const variant = withDecryption ? "dec" : "raw";
    const gen = this.cache.generation("ssm", params.Name);
    const cached = this.cache.get(principal, "ssm", params.Name, variant);
    if (cached) return { ...cached };
    const { gcpId } = normalizeSecretName(`ssm/${params.Name.replace(/^\/+/, "")}`);
    let paramType: SSMParameterType | undefined = this.paramTypes.get(params.Name);
    if (paramType === undefined && typeof this.native.getSecret === "function") {
      try {
        const [sec] = await this.native.getSecret(
          {
            name: `projects/${this.projectId}/secrets/${gcpId}`,
          },
          callOpts,
        );
        const label = sec?.labels?.["bridge_type"];
        if (label === "secure_string") paramType = "SecureString";
        else if (label === "string_list") paramType = "StringList";
        else if (label === "string") paramType = "String";
        if (paramType !== undefined) {
          this.paramTypes.set(params.Name, paramType);
        }
      } catch (err) {
        if (isGrpcNotFound(err)) {
          throw new SecretsKmsError("ParameterNotFound", `Parameter '${params.Name}' not found`, 404);
        }
        // If caller only has version-access IAM without secret-metadata read, fall through to accessSecretVersion.
        if (!isGrpcPermissionDenied(err)) {
          throw mapSecretManagerError(err);
        }
      }
    }
    const resolvedType: SSMParameterType = paramType ?? "String";
    if (resolvedType === "SecureString" && !withDecryption) {
      throw new SecretsKmsError(
        "UnsupportedOperationException",
        "GCP Secret Manager does not expose raw ciphertext for SecureString parameters; call getParameter with WithDecryption: true",
        400,
      );
    }
    let val: string;
    try {
      const [resp] = await this.native.accessSecretVersion(
        {
          name: `projects/${this.projectId}/secrets/${gcpId}/versions/latest`,
        },
        callOpts,
      );
      val = decodePayloadText(resp.payload?.data);
    } catch (err) {
      if (isGrpcNotFound(err)) {
        throw new SecretsKmsError("ParameterNotFound", `Parameter '${params.Name}' not found`, 404);
      }
      throw mapSecretManagerError(err);
    }
    const doc = { Parameter: { Name: params.Name, Type: resolvedType, Value: val, Version: 1 } };
    this.cache.setIfGeneration(principal, "ssm", params.Name, doc, gen, variant);
    return doc;
  }

  async deleteParameter(params: { Name: string }): Promise<Record<string, never>> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "ssm.DeleteParameter" }));
    const { gcpId } = normalizeSecretName(`ssm/${params.Name.replace(/^\/+/, "")}`);
    try {
      await this.native.deleteSecret({ name: `projects/${this.projectId}/secrets/${gcpId}` }, callOpts);
    } catch (err) {
      if (isGrpcNotFound(err)) {
        throw new SecretsKmsError("ParameterNotFound", `Parameter '${params.Name}' not found`, 404);
      }
      throw mapSecretManagerError(err);
    }
    this.paramTypes.delete(params.Name);
    this.cache.invalidateResource("ssm", params.Name);
    return {};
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
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "kms.Encrypt" }));
    const aad = canonicalAad(params.EncryptionContext);
    try {
      const [resp] = await this.native.encrypt(
        {
          name: params.KeyId,
          plaintext: Buffer.from(params.Plaintext),
          additionalAuthenticatedData: aad,
        },
        callOpts,
      );
      const ct = Buffer.isBuffer(resp.ciphertext) ? resp.ciphertext : Buffer.from(resp.ciphertext ?? "");
      return {
        CiphertextBlob: wrapGkms(params.KeyId, ct),
        KeyId: params.KeyId,
        EncryptionAlgorithm: "SYMMETRIC_DEFAULT",
      };
    } catch (err) {
      throw mapKmsError(err);
    }
  }

  async decrypt(params: { CiphertextBlob: Uint8Array; KeyId?: string; EncryptionContext?: Record<string, string> }): Promise<{ Plaintext: Buffer; KeyId: string; KeyMaterialId: string; EncryptionAlgorithm: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "kms.Decrypt" }));
    let keyName: string;
    let rawCt: Buffer;
    try {
      ({ keyName, ciphertext: rawCt } = unwrapGkms(params.CiphertextBlob));
    } catch (err) {
      throw new SecretsKmsError("InvalidCiphertextException", (err as Error).message, 400);
    }
    const target = params.KeyId ?? keyName;
    const aad = canonicalAad(params.EncryptionContext);
    try {
      const [resp] = await this.native.decrypt(
        {
          name: target,
          ciphertext: rawCt,
          additionalAuthenticatedData: aad,
        },
        callOpts,
      );
      const pt = Buffer.isBuffer(resp.plaintext) ? resp.plaintext : Buffer.from(resp.plaintext ?? "");
      return {
        Plaintext: pt,
        KeyId: target,
        KeyMaterialId: target.split("/").pop() ?? target,
        EncryptionAlgorithm: "SYMMETRIC_DEFAULT",
      };
    } catch (err) {
      throw mapKmsError(err);
    }
  }

  async generateDataKey(params: { KeyId: string; KeySpec?: "AES_256" | "AES_128"; EncryptionContext?: Record<string, string> }): Promise<{ Plaintext: Buffer; CiphertextBlob: Buffer; KeyId: string }> {
    const dek = randomBytes(params.KeySpec === "AES_128" ? 16 : 32);
    const enc = await this.encrypt({ KeyId: params.KeyId, Plaintext: dek, EncryptionContext: params.EncryptionContext });
    return { Plaintext: dek, CiphertextBlob: enc.CiphertextBlob, KeyId: params.KeyId };
  }

  async sign(params: {
    KeyId: string;
    Message: Uint8Array;
    MessageType?: "RAW" | "DIGEST";
    SigningAlgorithm?: string;
  }): Promise<{ KeyId: string; Signature: Buffer; SigningAlgorithm: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "kms.Sign" }));
    const alg = params.SigningAlgorithm ?? "ECDSA_SHA_256";
    const digestField: "sha256" | "sha384" | "sha512" = alg.includes("512")
      ? "sha512"
      : alg.includes("384")
        ? "sha384"
        : "sha256";
    const digestBytes =
      params.MessageType === "DIGEST"
        ? Buffer.from(params.Message)
        : createHash(digestField).update(params.Message).digest();
    const digest =
      digestField === "sha512"
        ? { sha512: digestBytes }
        : digestField === "sha384"
          ? { sha384: digestBytes }
          : { sha256: digestBytes };
    try {
      const [resp] = await this.native.asymmetricSign(
        {
          name: params.KeyId,
          digest,
        },
        callOpts,
      );
      const signature = Buffer.isBuffer(resp.signature) ? resp.signature : Buffer.from(resp.signature ?? "");
      return {
        KeyId: params.KeyId,
        Signature: signature,
        SigningAlgorithm: alg,
      };
    } catch (err) {
      throw mapKmsError(err);
    }
  }
}

export class KeyVaultError extends SecretsKmsError {
  constructor(code: string, message: string, statusCode = 400) {
    super(code, message, statusCode);
    this.name = "KeyVaultError";
  }
}

export class SecretClient extends BridgeClient<SecretManagerServiceClient> {
  readonly opts: SecretsBridgeOptions;
  private readonly projectId: string;

  constructor(nativeClient: SecretManagerServiceClient, options: SecretsBridgeOptions = {}) {
    super(nativeClient, options);
    this.projectId = resolveProjectId(options.projectId);
    this.opts = { ...options, projectId: this.projectId, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new SecretClient(this.native, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  async setSecret(name: string, value: string): Promise<{ name: string; value: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "keyvault.SetSecret" }));
    const { gcpId } = normalizeSecretName(`kv/${name}`);
    const parent = `projects/${this.projectId}`;
    try {
      await this.native.createSecret(
        {
          parent,
          secretId: gcpId,
          secret: { replication: { automatic: {} } },
        },
        callOpts,
      );
    } catch (err) {
      if (!isGrpcAlreadyExists(err)) {
        throw mapSecretManagerError(err);
      }
    }
    try {
      await this.native.addSecretVersion(
        {
          parent: `${parent}/secrets/${gcpId}`,
          payload: { data: Buffer.from(value, "utf8") },
        },
        callOpts,
      );
    } catch (err) {
      throw mapSecretManagerError(err);
    }
    return { name, value };
  }

  async getSecret(name: string): Promise<{ name: string; value: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "keyvault.GetSecret" }));
    const { gcpId } = normalizeSecretName(`kv/${name}`);
    try {
      const [resp] = await this.native.accessSecretVersion(
        {
          name: `projects/${this.projectId}/secrets/${gcpId}/versions/latest`,
        },
        callOpts,
      );
      return { name, value: decodePayloadText(resp.payload?.data) };
    } catch (err) {
      if (isGrpcNotFound(err)) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new KeyVaultError("SecretNotFound", msg, 404);
      }
      throw mapSecretManagerError(err);
    }
  }
}

export class KeyClient extends BridgeClient<KeyManagementServiceClient> {
  readonly opts: BridgeClientOptions;

  constructor(nativeClient: KeyManagementServiceClient, options: BridgeClientOptions = {}) {
    super(nativeClient, options);
    this.opts = { ...options, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new KeyClient(this.native, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  async sign(keyName: string, digest: Uint8Array): Promise<Buffer> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "keyvault.Sign" }));
    try {
      const [resp] = await this.native.asymmetricSign(
        {
          name: keyName,
          digest: { sha256: Buffer.from(digest) },
        },
        callOpts,
      );
      return Buffer.isBuffer(resp.signature) ? resp.signature : Buffer.from(resp.signature ?? "");
    } catch (err) {
      if (isGrpcNotFound(err)) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new KeyVaultError("KeyNotFound", msg, 404);
      }
      throw mapKmsError(err);
    }
  }

  async getKey(keyName: string): Promise<{ name: string; pem: string }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "keyvault.GetKey" }));
    try {
      const [pub] = await this.native.getPublicKey({ name: keyName }, callOpts);
      return { name: keyName, pem: pub.pem ?? "" };
    } catch (err) {
      if (isGrpcNotFound(err)) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new KeyVaultError("KeyNotFound", msg, 404);
      }
      throw mapKmsError(err);
    }
  }
}

export class CertificateClient extends BridgeClient<SecretManagerServiceClient> {
  readonly opts: SecretsBridgeOptions;
  private readonly projectId: string;

  constructor(nativeClient: SecretManagerServiceClient, options: SecretsBridgeOptions = {}) {
    super(nativeClient, options);
    this.projectId = resolveProjectId(options.projectId);
    this.opts = { ...options, projectId: this.projectId, boundAuditActor: this.boundAuditActor };
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new CertificateClient(this.native, {
      ...this.opts,
      boundAuditActor: actor,
    }) as this;
  }

  async getCertificate(name: string): Promise<{ name: string; cer: Buffer; x5t: Buffer }> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "keyvault.GetCertificate" }));
    const { gcpId } = normalizeSecretName(`cert/${name}`);
    try {
      const [resp] = await this.native.accessSecretVersion(
        {
          name: `projects/${this.projectId}/secrets/${gcpId}/versions/latest`,
        },
        callOpts,
      );
      const raw = resp.payload?.data;
      const cer = Buffer.isBuffer(raw) ? raw : Buffer.from(raw ?? "");
      const x5t = computeX5tThumbprint(cer);
      return { name, cer, x5t };
    } catch (err) {
      if (isGrpcNotFound(err)) {
        const msg = err instanceof Error ? err.message : String(err);
        throw new KeyVaultError("CertificateNotFound", msg, 404);
      }
      throw mapSecretManagerError(err);
    }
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

function isGrpcPermissionDenied(err: unknown): boolean {
  const code = grpcErrorCode(err);
  return code === 7 || (err instanceof Error && err.message.includes("PERMISSION_DENIED"));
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

function mapKmsError(err: unknown): Error {
  if (err instanceof SecretsKmsError) return err;
  const code = grpcErrorCode(err);
  const msg = err instanceof Error ? err.message : String(err);
  if (code === 3) return new SecretsKmsError("InvalidCiphertextException", msg, 400);
  if (code === 5) return new SecretsKmsError("NotFound", msg, 404);
  if (code === 7) return new SecretsKmsError("AccessDeniedException", msg, 403);
  if (code === 9) return new SecretsKmsError("KMSInvalidStateException", msg, 400);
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

  private async fetchLatest(key: string, label: string | undefined, callOpts: AuditCallOptions): Promise<ConfigurationSetting | undefined> {
    try {
      const [resp] = await this.native.accessSecretVersion(
        {
          name: `${this.secretName(key, label)}/versions/latest`,
        },
        callOpts,
      );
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

  private async createSecretContainer(setting: ConfigurationSetting, callOpts: AuditCallOptions): Promise<void> {
    const labels: Record<string, string> = {
      bridge_locked: setting.isReadOnly ? "true" : "false",
    };
    if (setting.label) {
      labels["appconfig_label"] = sanitizeLabelValue(setting.label);
    }
    try {
      await this.native.createSecret(
        {
          parent: this.secretParent(),
          secretId: appConfigSecretId(setting.key, setting.label),
          secret: {
            replication: { automatic: {} },
            labels,
          },
        },
        callOpts,
      );
    } catch (err) {
      if (!isGrpcAlreadyExists(err)) {
        throw mapSecretManagerError(err);
      }
    }
  }

  private async persistSetting(setting: ConfigurationSetting, ensureSecret: boolean, callOpts: AuditCallOptions): Promise<void> {
    const parent = this.secretName(setting.key, setting.label);
    if (ensureSecret) {
      await this.createSecretContainer(setting, callOpts);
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
      await this.native.addSecretVersion(
        {
          parent,
          payload: { data: payload },
        },
        callOpts,
      );
    } catch (err) {
      if (!ensureSecret && isGrpcNotFound(err)) {
        await this.createSecretContainer(setting, callOpts);
        try {
          await this.native.addSecretVersion(
            {
              parent,
              payload: { data: payload },
            },
            callOpts,
          );
          return;
        } catch (retryErr) {
          throw mapSecretManagerError(retryErr);
        }
      }
      throw mapSecretManagerError(err);
    }
  }

  async setConfigurationSetting(setting: ConfigurationSetting, ifMatchEtag?: string): Promise<ConfigurationSetting> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "appconfig.Set" }));
    const cur = await this.fetchLatest(setting.key, setting.label, callOpts);
    if (cur?.isReadOnly) throw new SecretsKmsError("Conflict", "Setting is locked", 409);
    if (ifMatchEtag !== undefined && cur?.etag !== ifMatchEtag) {
      throw new SecretsKmsError("PreconditionFailed", "ETag mismatch", 412);
    }
    const next: ConfigurationSetting = {
      ...setting,
      etag: randomUUID(),
      isReadOnly: false,
    };
    await this.persistSetting(next, cur === undefined, callOpts);
    return next;
  }

  async getConfigurationSetting(
    key: string,
    label?: string,
    ifNoneMatchEtag?: string,
  ): Promise<ConfigurationSetting | undefined> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "appconfig.Get" }));
    const cur = await this.fetchLatest(key, label, callOpts);
    if (!cur) throw new SecretsKmsError("NotFound", `Setting ${key} not found`, 404);
    if (ifNoneMatchEtag && cur.etag === ifNoneMatchEtag) return undefined;
    return cur;
  }

  async setReadOnly(key: string, label: string | undefined, readOnly: boolean): Promise<ConfigurationSetting> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "appconfig.SetReadOnly" }));
    const cur = await this.fetchLatest(key, label, callOpts);
    if (!cur) throw new SecretsKmsError("NotFound", `Setting ${key} not found`, 404);
    const updated: ConfigurationSetting = {
      ...cur,
      etag: randomUUID(),
      isReadOnly: readOnly,
    };
    await this.persistSetting(updated, false, callOpts);
    return updated;
  }

  async deleteConfigurationSetting(key: string, label?: string): Promise<{ key: string; label?: string } | undefined> {
    const callOpts = auditCallOptions(this.buildAuditHeaders({ srcOp: "appconfig.Delete" }));
    const cur = await this.fetchLatest(key, label, callOpts);
    if (!cur) return undefined;
    if (cur.isReadOnly) throw new SecretsKmsError("Conflict", "Setting is locked", 409);
    try {
      await this.native.deleteSecret({ name: this.secretName(key, label) }, callOpts);
    } catch (err) {
      if (isGrpcNotFound(err)) return undefined;
      throw mapSecretManagerError(err);
    }
    return label !== undefined ? { key, label } : { key };
  }
}

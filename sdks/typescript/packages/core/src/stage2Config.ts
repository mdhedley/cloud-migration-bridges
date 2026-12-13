import { readFileSync } from "node:fs";
import type { AuditActor, AuditHeaders } from "./audit.js";
import { BridgeClient, type BridgeClientOptions } from "./client.js";

import { setOwnProperty } from "./batchCodec.js";

export interface Stage2SdkConfig {
  readonly bridge_slug: string;
  readonly project_id: string;
  readonly region: string;
  readonly name_prefix: string;
  readonly backend_profile: string;
  readonly schema_mode: string;
  readonly auth_mode: string;
  readonly audit_profile: string;
  readonly audit_schema_version: string;
  readonly audit_log_raw_keys: boolean;
  readonly auto_provision_dev: boolean;
  readonly immutable_audit_retention_days: number;
  readonly workload_sa_email: string;
  readonly workforce_identity_pool_id: string;
  readonly workload_identity_pool_id: string;
  readonly workforce_principal_set: string;
  readonly oidc_jwks_uri: string;
  readonly oidc_issuer: string;
  readonly sts_session_kms_key_id: string;
  readonly direct_path_enabled: boolean;
  readonly gcp_resource_ids: Readonly<Record<string, string>>;
  readonly labels: Readonly<Record<string, string>>;
  readonly extra: Readonly<Record<string, unknown>>;
}

function asString(val: unknown, fallback = ""): string {
  return typeof val === "string" ? val : val == null ? fallback : String(val);
}

function asBool(val: unknown, fallback = false): boolean {
  if (typeof val === "boolean") return val;
  if (typeof val === "string") {
    const norm = val.trim().toLowerCase();
    return norm === "1" || norm === "true" || norm === "yes" || norm === "on";
  }
  return fallback;
}

function asNumber(val: unknown, fallback: number): number {
  if (typeof val === "number" && Number.isFinite(val)) return Math.trunc(val);
  if (typeof val === "string" && val.trim() !== "") {
    const parsed = Number.parseInt(val.trim(), 10);
    if (Number.isFinite(parsed)) return parsed;
  }
  return fallback;
}

function asStringMap(val: unknown): Record<string, string> {
  if (typeof val !== "object" || val === null || Array.isArray(val)) return {};
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(val)) {
    setOwnProperty(out, k, String(v));
  }
  return out;
}

function asUnknownMap(val: unknown): Record<string, unknown> {
  if (typeof val !== "object" || val === null || Array.isArray(val)) return {};
  return { ...(val as Record<string, unknown>) };
}

export function parseStage2SdkConfig(raw: Record<string, unknown> = {}): Stage2SdkConfig {
  return Object.freeze({
    bridge_slug: asString(raw["bridge_slug"]),
    project_id: asString(raw["project_id"]),
    region: asString(raw["region"], "us-central1"),
    name_prefix: asString(raw["name_prefix"]),
    backend_profile: asString(raw["backend_profile"]),
    schema_mode: asString(raw["schema_mode"], "BILINGUAL_NATIVE"),
    auth_mode: asString(raw["auth_mode"], "FEDERATED_PRINCIPAL"),
    audit_profile: asString(raw["audit_profile"], "mutations_and_denials"),
    audit_schema_version: asString(raw["audit_schema_version"], "bridge.audit.v1"),
    audit_log_raw_keys: asBool(raw["audit_log_raw_keys"], false),
    auto_provision_dev: asBool(raw["auto_provision_dev"], false),
    immutable_audit_retention_days: asNumber(raw["immutable_audit_retention_days"], 365),
    workload_sa_email: asString(raw["workload_sa_email"]),
    workforce_identity_pool_id: asString(raw["workforce_identity_pool_id"]),
    workload_identity_pool_id: asString(raw["workload_identity_pool_id"]),
    workforce_principal_set: asString(raw["workforce_principal_set"]),
    oidc_jwks_uri: asString(raw["oidc_jwks_uri"]),
    oidc_issuer: asString(raw["oidc_issuer"]),
    sts_session_kms_key_id: asString(raw["sts_session_kms_key_id"]),
    direct_path_enabled: asBool(raw["direct_path_enabled"], false),
    gcp_resource_ids: Object.freeze(asStringMap(raw["gcp_resource_ids"])),
    labels: Object.freeze(asStringMap(raw["labels"])),
    extra: Object.freeze(asUnknownMap(raw["extra"])),
  });
}

export function loadStage2SdkConfigFromJson(rawJson: string): Stage2SdkConfig {
  const parsed: unknown = JSON.parse(rawJson);
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    throw new TypeError("stage2_sdk_config JSON root must be an object");
  }
  return parseStage2SdkConfig(parsed as Record<string, unknown>);
}

export function loadStage2SdkConfigFromFile(filePath: string): Stage2SdkConfig {
  return loadStage2SdkConfigFromJson(readFileSync(filePath, "utf8"));
}

export function loadStage2SdkConfigFromEnv(
  env: Readonly<Record<string, string | undefined>> = process.env,
): Stage2SdkConfig {
  const rawJson = env["STAGE2_SDK_CONFIG_JSON"]?.trim();
  if (rawJson) {
    return loadStage2SdkConfigFromJson(rawJson);
  }
  return parseStage2SdkConfig({
    bridge_slug: env["BRIDGE_SLUG"] ?? "",
    project_id: env["GCP_PROJECT_ID"] ?? "",
    region: env["GCP_REGION"] ?? "us-central1",
    name_prefix: env["NAME_PREFIX"] ?? "",
    backend_profile: env["BACKEND_PROFILE"] ?? "",
    schema_mode: env["SCHEMA_MODE"] ?? "BILINGUAL_NATIVE",
    auth_mode: env["AUTH_MODE"] ?? "FEDERATED_PRINCIPAL",
    audit_profile: env["AUDIT_PROFILE"] ?? "mutations_and_denials",
    audit_schema_version: env["AUDIT_SCHEMA_VERSION"] ?? "bridge.audit.v1",
    audit_log_raw_keys: env["AUDIT_LOG_RAW_KEYS"],
    auto_provision_dev: env["AUTO_PROVISION_DEV"],
    immutable_audit_retention_days: env["IMMUTABLE_AUDIT_RETENTION_DAYS"],
    workload_sa_email: env["WORKLOAD_SA_EMAIL"] ?? "",
    workforce_identity_pool_id: env["WORKFORCE_IDENTITY_POOL_ID"] ?? "",
    workload_identity_pool_id: env["WORKLOAD_IDENTITY_POOL_ID"] ?? "",
    workforce_principal_set: env["WORKFORCE_PRINCIPAL_SET"] ?? "",
    oidc_jwks_uri: env["OIDC_JWKS_URI"] ?? "",
    oidc_issuer: env["OIDC_ISSUER"] ?? "",
    sts_session_kms_key_id: env["STS_SESSION_KMS_KEY_ID"] ?? "",
    direct_path_enabled: env["DIRECT_PATH_ENABLED"],
  });
}

export interface Stage2EnvelopeOptions extends BridgeClientOptions {
  readonly config?: Stage2SdkConfig;
}

export class Stage2Envelope<TNative> extends BridgeClient<TNative> {
  readonly config: Stage2SdkConfig;

  constructor(nativeClient: TNative, options: Stage2EnvelopeOptions = {}) {
    const cfg = options.config ?? parseStage2SdkConfig({});
    super(nativeClient, {
      schemaMode: options.schemaMode ?? cfg.schema_mode,
      boundAuditActor: options.boundAuditActor,
    });
    this.config = cfg;
  }

  protected override cloneWithActor(actor: Readonly<AuditActor>): this {
    return new Stage2Envelope(this.native, {
      config: this.config,
      schemaMode: this.schemaMode,
      boundAuditActor: actor,
    }) as this;
  }

  invoke<TResult>(
    operation: string,
    handler: (nativeClient: TNative, headers: AuditHeaders) => TResult,
    traceId = "",
  ): TResult {
    const headers = this.buildAuditHeaders({ srcOp: operation, traceId });
    return handler(this.native, headers);
  }
}

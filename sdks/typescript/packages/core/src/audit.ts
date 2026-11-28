import { createHmac } from "node:crypto";
import { META_HEADER_AUDIT_ACTOR } from "./schemaMode.js";
import { normalizeTraceId } from "./trace.js";
import { trimGoSpace } from "./whitespace.js";

export const DEFAULT_MAX_REQUEST_REASON_LEN = 256;
export const HARD_MAX_REQUEST_REASON_LEN = 512;
export const MAX_GCS_CUSTOM_AUDIT_VALUE_LEN = 256;
export const MAX_SPANNER_REQUEST_TAG_LEN = 256;
export const MAX_PUBSUB_AUDIT_ATTR_LEN = 256;

export const HEADER_REQUEST_REASON = "X-Goog-Request-Reason";
export const METADATA_REQUEST_REASON = "x-goog-request-reason";

export const HEADER_GCS_AUDIT_ACTOR = "x-goog-custom-audit-actor";
export const HEADER_GCS_AUDIT_OID = "x-goog-custom-audit-oid";
export const HEADER_GCS_AUDIT_SRC_OP = "x-goog-custom-audit-src-op";
export const HEADER_GCS_AUDIT_TENANT = "x-goog-custom-audit-tenant";

export const ATTR_CE_ACTOR_SUBJECT = "ce-actorsubject";
export const ATTR_BRIDGE_AUDIT_ACTOR = META_HEADER_AUDIT_ACTOR;

export const AUDIT_SCHEMA_VERSION_V1 = "bridge.audit.v1";

export const AuthMode = {
  FEDERATED_PRINCIPAL: "FEDERATED_PRINCIPAL",
  VERIFIED_HMAC_MAPPING: "VERIFIED_HMAC_MAPPING",
  WORKLOAD_PASSTHROUGH: "WORKLOAD_PASSTHROUGH",
} as const;
export type AuthMode = (typeof AuthMode)[keyof typeof AuthMode];

export const AuditProfile = {
  MUTATIONS_AND_DENIALS: "mutations_and_denials",
  COMPLIANCE_STRICT: "compliance_strict",
  MINIMAL: "minimal",
} as const;
export type AuditProfile = (typeof AuditProfile)[keyof typeof AuditProfile];

export const AuditDecision = {
  ALLOW: "ALLOW",
  DENY: "DENY",
} as const;
export type AuditDecision = (typeof AuditDecision)[keyof typeof AuditDecision];

export const OperationCategory = {
  DATA_READ: "DATA_READ",
  DATA_WRITE: "DATA_WRITE",
  ADMIN_READ: "ADMIN_READ",
  ADMIN_WRITE: "ADMIN_WRITE",
  AUTH: "AUTH",
  DENY: "DENY",
} as const;
export type OperationCategory = (typeof OperationCategory)[keyof typeof OperationCategory];

export const GCPIdentityType = {
  WORKFORCE_FEDERATION: "WORKFORCE_FEDERATION",
  WORKLOAD_FEDERATION: "WORKLOAD_FEDERATION",
  SA_IMPERSONATION: "SA_IMPERSONATION",
  WORKLOAD_ADC: "WORKLOAD_ADC",
  NONE: "NONE",
} as const;
export type GCPIdentityType = (typeof GCPIdentityType)[keyof typeof GCPIdentityType];

export function parseAuditProfile(raw?: string | null): AuditProfile {
  if (!raw || trimGoSpace(raw) === "") {
    return AuditProfile.MUTATIONS_AND_DENIALS;
  }
  const trimmed = trimGoSpace(raw).toLowerCase();
  if (
    trimmed === AuditProfile.MUTATIONS_AND_DENIALS ||
    trimmed === AuditProfile.COMPLIANCE_STRICT ||
    trimmed === AuditProfile.MINIMAL
  ) {
    return trimmed;
  }
  throw new Error(`invalid AUDIT_PROFILE "${raw}"`);
}

export interface AuditActorInput {
  readonly actor?: string;
  readonly oid?: string;
  readonly reason?: string;
  readonly oidcToken?: string;
  readonly tenant?: string;
  readonly srcOp?: string;
  readonly traceId?: string;
  readonly authMode?: AuthMode;
  readonly actorVerified?: boolean;
  readonly cloud?: string;
  readonly arn?: string;
  readonly accessKeyId?: string;
}

export interface AuditActor {
  readonly actor: string;
  readonly oid: string;
  readonly reason: string;
  readonly oidcToken: string;
  readonly tenant: string;
  readonly srcOp: string;
  readonly traceId: string;
  readonly authMode: AuthMode;
  readonly actorVerified: boolean;
  readonly cloud: string;
  readonly arn: string;
  readonly accessKeyId: string;
  toString(): string;
  toJSON(): Record<string, unknown>;
}

const INSPECT_CUSTOM = Symbol.for("nodejs.util.inspect.custom");

export function createAuditActor(input: AuditActorInput): Readonly<AuditActor> {
  const actor = input.actor ?? "";
  const oid = input.oid ?? "";
  const reason = input.reason ?? "";
  const oidcToken = input.oidcToken ?? "";
  const tenant = input.tenant ?? "";
  const srcOp = input.srcOp ?? "";
  const traceId = input.traceId ?? "";
  const authMode = input.authMode ?? AuthMode.FEDERATED_PRINCIPAL;
  const actorVerified = input.actorVerified ?? false;
  const cloud = input.cloud ?? "";
  const arn = input.arn ?? "";
  const accessKeyId = input.accessKeyId ?? "";

  const formatRedacted = (): string => {
    const tokenDisplay = oidcToken ? "[REDACTED]" : "";
    return `AuditActor(actor=${JSON.stringify(actor)}, oid=${JSON.stringify(oid)}, reason=${JSON.stringify(reason)}, oidcToken=${JSON.stringify(tokenDisplay)}, tenant=${JSON.stringify(tenant)}, srcOp=${JSON.stringify(srcOp)}, traceId=${JSON.stringify(traceId)}, authMode=${JSON.stringify(authMode)}, actorVerified=${String(actorVerified)})`;
  };

  const toJSON = (): Record<string, unknown> => {
    const out: Record<string, unknown> = {
      authMode,
      actorVerified,
    };
    if (actor) out["actor"] = actor;
    if (oid) out["oid"] = oid;
    if (reason) out["reason"] = reason;
    if (tenant) out["tenant"] = tenant;
    if (srcOp) out["srcOp"] = srcOp;
    if (traceId) out["traceId"] = traceId;
    if (cloud) out["cloud"] = cloud;
    if (arn) out["arn"] = arn;
    if (accessKeyId) out["accessKeyId"] = accessKeyId;
    return out;
  };

  const obj: AuditActor & { [INSPECT_CUSTOM](): string } = {
    actor,
    oid,
    reason,
    oidcToken,
    tenant,
    srcOp,
    traceId,
    authMode,
    actorVerified,
    cloud,
    arn,
    accessKeyId,
    toString: formatRedacted,
    toJSON,
    [INSPECT_CUSTOM]: formatRedacted,
  };
  return Object.freeze(obj);
}

export function sanitizeHeaderValue(s: string, maxLen = 0): string {
  if (!s) return "";
  let out = "";
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c >= 0x20 && c <= 0x7e) {
      out += s[i]!;
    }
  }
  let start = 0;
  let end = out.length;
  while (start < end && out.charCodeAt(start) === 0x20) start++;
  while (end > start && out.charCodeAt(end - 1) === 0x20) end--;
  out = out.slice(start, end);

  if (maxLen > 0 && out.length > maxLen) {
    out = out.slice(0, maxLen);
    let trimEnd = out.length;
    while (trimEnd > 0 && out.charCodeAt(trimEnd - 1) === 0x20) trimEnd--;
    out = out.slice(0, trimEnd);
  }
  return out;
}

export function sanitizeKVValue(s: string, maxLen = 0): string {
  if (!s) return "";
  let out = "";
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    if (c < 0x20 || c >= 0x7f) {
      continue;
    }
    if (c === 0x3b || c === 0x3d || c === 0x20) {
      out += "_";
    } else {
      out += s[i]!;
    }
  }
  if (maxLen > 0 && out.length > maxLen) {
    out = out.slice(0, maxLen);
  }
  return out;
}

function clampRequestReasonMax(maxLen: number): number {
  if (maxLen <= 0) return DEFAULT_MAX_REQUEST_REASON_LEN;
  if (maxLen > HARD_MAX_REQUEST_REASON_LEN) return HARD_MAX_REQUEST_REASON_LEN;
  return maxLen;
}

function joinNonEmpty(sep: string, ...parts: string[]): string {
  return parts.filter((p) => p !== "").join(sep);
}

function trimSlashes(s: string): string {
  let out = trimGoSpace(s);
  while (out.startsWith("/")) out = out.slice(1);
  while (out.endsWith("/")) out = out.slice(0, -1);
  return out;
}

export function formatWorkforcePrincipal(workforcePoolId: string, subject: string): string {
  const pool = trimSlashes(workforcePoolId);
  const sub = sanitizeHeaderValue(subject, 256);
  if (!pool || !sub) return "";
  if (pool.startsWith("principal://")) {
    return pool.includes("/subject/") ? pool : `${pool}/subject/${sub}`;
  }
  if (pool.startsWith("iam.googleapis.com/")) {
    return `principal://${pool}/subject/${sub}`;
  }
  if (pool.includes("workforcePools/")) {
    return `principal://iam.googleapis.com/${pool}/subject/${sub}`;
  }
  return `principal://iam.googleapis.com/locations/global/workforcePools/${pool}/subject/${sub}`;
}

export function formatWorkloadPrincipal(workloadPoolId: string, subject: string): string {
  const pool = trimSlashes(workloadPoolId);
  const sub = sanitizeHeaderValue(subject, 256);
  if (!pool || !sub) return "";
  if (pool.startsWith("principal://")) {
    return pool.includes("/subject/") ? pool : `${pool}/subject/${sub}`;
  }
  if (pool.startsWith("iam.googleapis.com/")) {
    return `principal://${pool}/subject/${sub}`;
  }
  return `principal://iam.googleapis.com/${pool}/subject/${sub}`;
}

export function formatRequestReason(
  actor: string,
  srcOp: string,
  traceId: string,
  maxLen = DEFAULT_MAX_REQUEST_REASON_LEN,
): string {
  const limit = clampRequestReasonMax(maxLen);
  const cleanActor = sanitizeKVValue(actor, 0);
  const cleanSrc = sanitizeKVValue(srcOp, 0);
  const cleanTrace = sanitizeKVValue(traceId, 0);

  const tracePart = cleanTrace ? `trace=${cleanTrace}` : "";
  const srcPart = cleanSrc ? `src=${cleanSrc}` : "";
  const actorPart = cleanActor ? `actor=${cleanActor}` : "";

  const full = joinNonEmpty(";", actorPart, srcPart, tracePart);
  if (full.length <= limit) {
    return full;
  }

  if (tracePart.length > limit) {
    return tracePart.slice(0, limit);
  }

  let tail = tracePart;
  if (srcPart) {
    const candidate = joinNonEmpty(";", srcPart, tracePart);
    if (candidate.length <= limit) {
      tail = candidate;
    } else {
      const sepLen = tracePart ? 1 : 0;
      const availSrc = limit - tracePart.length - sepLen;
      if (availSrc > "src=".length) {
        tail = joinNonEmpty(";", srcPart.slice(0, availSrc), tracePart);
      }
    }
  }

  if (!actorPart) {
    return tail;
  }

  const sepLen = tail ? 1 : 0;
  const availActor = limit - tail.length - sepLen;
  if (availActor <= "actor=".length) {
    return tail;
  }
  return joinNonEmpty(";", actorPart.slice(0, availActor), tail);
}

export interface GCSAuditInfo {
  readonly actor?: string;
  readonly oid?: string;
  readonly srcOp?: string;
  readonly tenant?: string;
}

export function gcsCustomAuditHeaders(info: GCSAuditInfo): Record<string, string> {
  const out: Record<string, string> = {};
  const actor = sanitizeHeaderValue(info.actor ?? "", MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
  if (actor) out[HEADER_GCS_AUDIT_ACTOR] = actor;
  const oid = sanitizeHeaderValue(info.oid ?? "", MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
  if (oid) out[HEADER_GCS_AUDIT_OID] = oid;
  const srcOp = sanitizeHeaderValue(info.srcOp ?? "", MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
  if (srcOp) out[HEADER_GCS_AUDIT_SRC_OP] = srcOp;
  const tenant = sanitizeHeaderValue(info.tenant ?? "", MAX_GCS_CUSTOM_AUDIT_VALUE_LEN);
  if (tenant) out[HEADER_GCS_AUDIT_TENANT] = tenant;
  return out;
}

export interface SpannerTagInfo {
  readonly actor?: string;
  readonly operation?: string;
  readonly traceId?: string;
  readonly table?: string;
  readonly collection?: string;
}

export function formatSpannerRequestTag(
  info: SpannerTagInfo,
  maxLen = MAX_SPANNER_REQUEST_TAG_LEN,
): string {
  const limit = maxLen <= 0 ? MAX_SPANNER_REQUEST_TAG_LEN : maxLen;
  const parts: string[] = [];
  const actor = sanitizeKVValue(info.actor ?? "", 0);
  if (actor) parts.push(`actor=${actor}`);
  const op = sanitizeKVValue(info.operation ?? "", 0);
  if (op) parts.push(`op=${op}`);
  const trace = sanitizeKVValue(info.traceId ?? "", 0);
  if (trace) parts.push(`trace=${trace}`);
  const table = sanitizeKVValue(info.table ?? "", 0);
  if (table) parts.push(`table=${table}`);
  const coll = sanitizeKVValue(info.collection ?? "", 0);
  if (coll) parts.push(`coll=${coll}`);
  const tag = parts.join(";");
  return tag.length > limit ? tag.slice(0, limit) : tag;
}

export function pubsubAuditAttributes(actor: string): Record<string, string> {
  const clean = sanitizeHeaderValue(actor, MAX_PUBSUB_AUDIT_ATTR_LEN);
  if (!clean) return {};
  return {
    [ATTR_CE_ACTOR_SUBJECT]: clean,
    [ATTR_BRIDGE_AUDIT_ACTOR]: clean,
  };
}

export function injectPubSubAuditAttributes(
  attrs: Readonly<Record<string, string>> | undefined,
  actor: string,
): Record<string, string> {
  return {
    ...(attrs ?? {}),
    ...pubsubAuditAttributes(actor),
  };
}

export function extractPubSubActorSubject(
  attrs?: Readonly<Record<string, string | undefined>> | null,
): string {
  if (!attrs) return "";
  const ce = trimGoSpace(attrs[ATTR_CE_ACTOR_SUBJECT] ?? "");
  if (ce) return ce;
  return trimGoSpace(attrs[ATTR_BRIDGE_AUDIT_ACTOR] ?? "");
}

export function computeKeyHash(rawKey: string, salt: Uint8Array | Buffer | string): string {
  if (rawKey === "") return "";
  const saltBuf = typeof salt === "string" ? Buffer.from(salt, "utf8") : Buffer.from(salt);
  if (saltBuf.length === 0) {
    throw new Error("keyHash salt must be non-empty");
  }
  const digest = createHmac("sha256", saltBuf).update(rawKey, "utf8").digest("hex");
  return `sha256:${digest}`;
}

export interface ShouldEmitOptions {
  readonly profile: AuditProfile | string;
  readonly decision: AuditDecision;
  readonly category?: OperationCategory | "";
  readonly forceEmit?: boolean;
  readonly dataReadSampleRate?: number;
  readonly randFloat?: () => number;
}

export function shouldEmitAuditRecord(opts: ShouldEmitOptions): boolean {
  const profile = parseAuditProfile(opts.profile);
  if (opts.decision === AuditDecision.DENY) return true;
  if (opts.forceEmit) return true;
  if (profile === AuditProfile.COMPLIANCE_STRICT) return true;
  if (profile === AuditProfile.MINIMAL) {
    return (
      opts.category === OperationCategory.ADMIN_READ ||
      opts.category === OperationCategory.ADMIN_WRITE
    );
  }
  if (opts.category === OperationCategory.DATA_READ) {
    const rate = opts.dataReadSampleRate ?? 0;
    if (rate <= 0) return false;
    if (rate >= 1) return true;
    return opts.randFloat ? opts.randFloat() < rate : false;
  }
  return true;
}

export interface DelegationHop {
  readonly principalSubject?: string;
  readonly serviceAccountEmail?: string;
}

export interface SourcePrincipal {
  readonly cloud?: string;
  readonly arn?: string;
  readonly accessKeyId?: string;
  readonly oid?: string;
  readonly federatedSubject?: string;
  readonly tenantId?: string;
}

export interface GCPIdentity {
  readonly type?: GCPIdentityType;
  readonly principal?: string;
  readonly delegationInfo?: readonly DelegationHop[];
}

export interface SourceOperation {
  readonly service: string;
  readonly action: string;
  readonly resource?: string;
  readonly keyHash?: string;
  readonly rawKey?: string;
}

export interface GCPTarget {
  readonly service?: string;
  readonly resource?: string;
}

export interface AuditRecordInput {
  readonly decision?: AuditDecision;
  readonly category?: OperationCategory;
  readonly authMode?: AuthMode;
  readonly actorVerified?: boolean;
  readonly sourcePrincipal?: SourcePrincipal;
  readonly gcpIdentity?: GCPIdentity;
  readonly sourceOperation: SourceOperation;
  readonly gcpTarget?: GCPTarget;
  readonly traceId?: string;
  readonly reason?: string;
  readonly errorCode?: string;
  readonly cacheHit?: boolean;
  readonly severity?: string;
  readonly timestamp?: string;
}

export interface BuildAuditRecordOptions {
  readonly salt?: Uint8Array | Buffer | string;
  readonly logRawKeys?: boolean;
}

export interface AuditRecord {
  readonly schemaVersion: typeof AUDIT_SCHEMA_VERSION_V1;
  readonly timestamp: string;
  readonly severity: string;
  readonly decision: AuditDecision;
  readonly category?: OperationCategory;
  readonly authMode: AuthMode;
  readonly actorVerified: boolean;
  readonly sourcePrincipal: SourcePrincipal;
  readonly gcpIdentity: {
    readonly type: GCPIdentityType;
    readonly principal?: string;
    readonly delegationInfo?: readonly DelegationHop[];
  };
  readonly sourceOperation: SourceOperation;
  readonly gcpTarget?: GCPTarget;
  readonly traceId?: string;
  readonly reason?: string;
  readonly errorCode?: string;
  readonly cacheHit?: boolean;
}

function cleanSourcePrincipal(sp?: SourcePrincipal): SourcePrincipal {
  const out: Record<string, string> = {};
  if (sp?.cloud) out["cloud"] = sp.cloud;
  if (sp?.arn) out["arn"] = sp.arn;
  if (sp?.accessKeyId) out["accessKeyId"] = sp.accessKeyId;
  if (sp?.oid) out["oid"] = sp.oid;
  if (sp?.federatedSubject) out["federatedSubject"] = sp.federatedSubject;
  if (sp?.tenantId) out["tenantId"] = sp.tenantId;
  return out;
}

export function buildAuditRecord(
  input: AuditRecordInput,
  opts: BuildAuditRecordOptions = {},
): AuditRecord {
  const decision = input.decision ?? AuditDecision.ALLOW;
  const timestamp = input.timestamp || new Date().toISOString();
  const severity = decision === AuditDecision.DENY ? "WARNING" : input.severity || "NOTICE";
  const category =
    input.category ?? (decision === AuditDecision.DENY ? OperationCategory.DENY : undefined);
  const authMode = input.authMode ?? AuthMode.FEDERATED_PRINCIPAL;

  const gcpIdOut: {
    type: GCPIdentityType;
    principal?: string;
    delegationInfo?: readonly DelegationHop[];
  } = {
    type: input.gcpIdentity?.type ?? GCPIdentityType.NONE,
  };
  if (input.gcpIdentity?.principal) {
    gcpIdOut.principal = input.gcpIdentity.principal;
  }
  if (input.gcpIdentity?.delegationInfo && input.gcpIdentity.delegationInfo.length > 0) {
    gcpIdOut.delegationInfo = input.gcpIdentity.delegationInfo.map((h) => {
      const hop: Record<string, string> = {};
      if (h.principalSubject) hop["principalSubject"] = h.principalSubject;
      if (h.serviceAccountEmail) hop["serviceAccountEmail"] = h.serviceAccountEmail;
      return hop;
    });
  }

  let keyHash = input.sourceOperation.keyHash ?? "";
  let rawKey = input.sourceOperation.rawKey ?? "";
  if (rawKey) {
    if (!keyHash) {
      keyHash = computeKeyHash(rawKey, opts.salt ?? "");
    }
    if (!opts.logRawKeys) {
      rawKey = "";
    }
  }
  const sourceOpOut: {
    service: string;
    action: string;
    resource?: string;
    keyHash?: string;
    rawKey?: string;
  } = {
    service: input.sourceOperation.service,
    action: input.sourceOperation.action,
  };
  if (input.sourceOperation.resource) sourceOpOut.resource = input.sourceOperation.resource;
  if (keyHash) sourceOpOut.keyHash = keyHash;
  if (rawKey) sourceOpOut.rawKey = rawKey;

  const out: Record<string, unknown> = {
    schemaVersion: AUDIT_SCHEMA_VERSION_V1,
    timestamp,
    severity,
    decision,
  };
  if (category) out["category"] = category;
  out["authMode"] = authMode;
  out["actorVerified"] = Boolean(input.actorVerified);
  out["sourcePrincipal"] = cleanSourcePrincipal(input.sourcePrincipal);
  out["gcpIdentity"] = gcpIdOut;
  out["sourceOperation"] = sourceOpOut;

  if (input.gcpTarget && (input.gcpTarget.service || input.gcpTarget.resource)) {
    const tgt: Record<string, string> = {};
    if (input.gcpTarget.service) tgt["service"] = input.gcpTarget.service;
    if (input.gcpTarget.resource) tgt["resource"] = input.gcpTarget.resource;
    out["gcpTarget"] = tgt;
  }
  if (input.traceId) out["traceId"] = input.traceId;
  if (input.reason) out["reason"] = input.reason;
  if (input.errorCode) out["errorCode"] = input.errorCode;
  if (input.cacheHit) out["cacheHit"] = true;

  return out as unknown as AuditRecord;
}

export function serializeAuditRecord(rec: AuditRecord): string {
  return JSON.stringify(rec);
}

export interface AuditHeaders {
  readonly requestReason: string;
  readonly gcsHeaders: Readonly<Record<string, string>>;
  readonly spannerRequestTag: string;
  readonly pubsubAttributes: Readonly<Record<string, string>>;
  readonly traceId: string;
  toHTTPHeaders(includeGcs?: boolean): Record<string, string>;
  toGRPCMetadata(includeGcs?: boolean): Record<string, string>;
}

export interface BuildAuditHeadersOptions {
  readonly actor?: AuditActor;
  readonly srcOp?: string;
  readonly gcsSrcOp?: string;
  readonly traceId?: string;
  readonly table?: string;
  readonly collection?: string;
  readonly maxReasonLen?: number;
}

export function buildAuditHeaders(opts: BuildAuditHeadersOptions = {}): AuditHeaders {
  const eff = opts.actor ?? createAuditActor({});
  const srcOp = opts.srcOp || eff.srcOp;
  const gcsSrcOp = opts.gcsSrcOp || srcOp;
  const rawTrace = opts.traceId || eff.traceId;
  const traceId = normalizeTraceId(rawTrace) || sanitizeKVValue(rawTrace, 64);

  const requestReason = formatRequestReason(
    eff.actor,
    srcOp,
    traceId,
    opts.maxReasonLen ?? DEFAULT_MAX_REQUEST_REASON_LEN,
  );
  const gcsHeaders = Object.freeze(
    gcsCustomAuditHeaders({
      actor: eff.actor,
      oid: eff.oid,
      srcOp: gcsSrcOp,
      tenant: eff.tenant,
    }),
  );
  const spannerRequestTag = formatSpannerRequestTag({
    actor: eff.actor,
    operation: srcOp,
    traceId,
    table: opts.table,
    collection: opts.collection,
  });
  const pubsubAttributes = Object.freeze(pubsubAuditAttributes(eff.actor));

  return Object.freeze({
    requestReason,
    gcsHeaders,
    spannerRequestTag,
    pubsubAttributes,
    traceId,
    toHTTPHeaders(includeGcs = false): Record<string, string> {
      const out: Record<string, string> = {};
      if (requestReason) out[HEADER_REQUEST_REASON] = requestReason;
      if (includeGcs) Object.assign(out, gcsHeaders);
      return out;
    },
    toGRPCMetadata(includeGcs = false): Record<string, string> {
      const out: Record<string, string> = {};
      if (requestReason) out[METADATA_REQUEST_REASON] = requestReason;
      if (includeGcs) Object.assign(out, gcsHeaders);
      return out;
    },
  });
}

import crypto from "node:crypto";
import {
  SchemaMode,
  evalChunkedResidualScan,
  evalCosmosPatch,
  rawJson,
  setOwnProperty,
} from "@cloud-migration-bridges/core";
import {
  CosmosBadRequestError,
  CosmosPayloadTooLargeError,
  CosmosPreconditionFailedError,
  mapKernelErrorToCosmos,
} from "./errors.js";

export const MAX_COSMOS_ITEM_BYTES = 2 * 1024 * 1024;
export const FIRESTORE_NATIVE_LIMIT_BYTES = 1048576;
export const OVERFLOW_COLLECTION = "_cosmos_overflow";
export const OVERFLOW_CHUNK_SIZE = 700 * 1024;
export const OVERFLOW_COUNT_FIELD = "_cosmos_overflow_chunks";
export const OVERFLOW_SIZE_FIELD = "_cosmos_overflow_bytes";
export const MAX_PATCH_OPS = 10;
export const SYSTEM_FIELDS = new Set(["_rid", "_self", "_etag", "_ts", "_attachments"]);
export const STRICT_RAW_FIELD = "_cosmos_raw";
export const STRICT_PK_FIELD = "_cosmos_pk";
export const STRICT_VER_FIELD = "_cosmos_schema_v";
export const EXPIRE_AT_FIELD = "_bridge_expire_at";

export interface PatchOperation {
  readonly op: "add" | "set" | "replace" | "remove" | "incr" | "move";
  readonly path: string;
  readonly from?: string;
  readonly value?: unknown;
}

export function isPlainSafeKey(input: string): boolean {
  const bytes = Buffer.from(input, "utf8");
  if (bytes.length === 0 || bytes.length > 256) {
    return false;
  }
  if (input === "." || input === ".." || (input.startsWith("__") && input.endsWith("__"))) {
    return false;
  }
  for (const c of bytes) {
    const isAlnum = (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57);
    if (isAlnum || c === 95 || c === 45 || c === 35 || c === 58 || c === 64 || c === 46) {
      continue;
    }
    return false;
  }
  return true;
}

export function encodeDocKeyComponent(val: string): string {
  if (isPlainSafeKey(val)) {
    return val;
  }
  return `~b64u~${Buffer.from(val, "utf8").toString("base64url")}`;
}

export function encodeOrderedStringKey(val: string): string {
  if (isPlainSafeKey(val)) {
    return val;
  }
  return `~x~${Buffer.from(val, "utf8").toString("hex")}`;
}

export function cosmosDocId(partitionKey: unknown, itemId: string): string {
  const pkStr = partitionKey === undefined || partitionKey === null ? "__undefined__" : String(partitionKey);
  return `${encodeDocKeyComponent(pkStr)}#~#${encodeDocKeyComponent(itemId)}`;
}

export function tableDocId(partitionKey: string, rowKey: string): string {
  return `${encodeDocKeyComponent(partitionKey)}#~#${encodeOrderedStringKey(rowKey)}`;
}

export function overflowChunkId(containerId: string, docId: string, idx: number): string {
  return `${containerId}__${docId}__${String(idx).padStart(4, "0")}`;
}

export function formatCosmosEtag(tsNs: bigint): string {
  return `"${tsNs.toString().padStart(20, "0")}"`;
}

export function parseCosmosEtag(etag: string): bigint {
  let clean = etag.trim();
  if (clean.startsWith("W/")) clean = clean.slice(2).trim();
  let start = 0;
  let end = clean.length;
  while (start < end && clean.charCodeAt(start) === 34) start++;
  while (end > start && clean.charCodeAt(end - 1) === 34) end--;
  clean = clean.slice(start, end);
  if (!/^\d+$/.test(clean)) {
    throw new CosmosPreconditionFailedError(`Invalid Cosmos ETag: ${etag}`);
  }
  return BigInt(clean);
}

export function formatAzureTableEtag(gen: bigint): string {
  const masked = BigInt.asUintN(64, gen);
  return `"0x${masked.toString(16).toUpperCase().padStart(16, "0")}"`;
}

function encodeRidBytes(raw: Uint8Array): string {
  // Azure Cosmos ResourceId strings use standard padded Base64 with '/' replaced by '-'.
  return Buffer.from(raw).toString("base64").replace(/\//g, "-");
}

function ridDbBytes(db: string): Uint8Array {
  const h = crypto.createHash("sha256").update(`db\0${db}`).digest();
  const b = Uint8Array.from(h.subarray(0, 4));
  b[0] = (b[0] ?? 0) | 1; // non-zero database id
  b[3] = (b[3] ?? 0) & 0x7f; // positive int32 in little-endian
  return b;
}

function ridCollBytes(db: string, coll: string): Uint8Array {
  const h = crypto.createHash("sha256").update(`coll\0${db}\0${coll}`).digest();
  const b = Uint8Array.from(h.subarray(0, 4));
  b[0] = (b[0] ?? 0) | 0x81; // non-zero with DocumentCollection flag bit
  return b;
}

function ridDocBytes(db: string, coll: string, docId: string): Uint8Array {
  const h = crypto.createHash("sha256").update(`doc\0${db}\0${coll}\0${docId}`).digest();
  const b = Uint8Array.from(h.subarray(0, 8));
  b[0] = (b[0] ?? 0) | 1;
  b[7] = (b[7] ?? 0) & 0x0f; // top nibble 0x0 denotes Document in Cosmos ResourceId
  return b;
}

export function deterministicRid(...parts: string[]): string {
  if (parts.length >= 2 && parts[0] === "db") {
    return encodeRidBytes(ridDbBytes(parts[1] ?? ""));
  }
  if (parts.length >= 3 && parts[0] === "coll") {
    const raw = new Uint8Array(8);
    raw.set(ridDbBytes(parts[1] ?? ""), 0);
    raw.set(ridCollBytes(parts[1] ?? "", parts[2] ?? ""), 4);
    return encodeRidBytes(raw);
  }
  if (parts.length >= 4 && parts[0] === "doc") {
    const raw = new Uint8Array(16);
    raw.set(ridDbBytes(parts[1] ?? ""), 0);
    raw.set(ridCollBytes(parts[1] ?? "", parts[2] ?? ""), 4);
    raw.set(ridDocBytes(parts[1] ?? "", parts[2] ?? "", parts[3] ?? ""), 8);
    return encodeRidBytes(raw);
  }
  const digest = crypto.createHash("sha256").update(parts.join("\0")).digest();
  const raw = Uint8Array.from(digest.subarray(0, 16));
  raw[0] = (raw[0] ?? 0) | 1;
  raw[3] = (raw[3] ?? 0) & 0x7f;
  raw[4] = (raw[4] ?? 0) | 0x81;
  raw[8] = (raw[8] ?? 0) | 1;
  raw[15] = (raw[15] ?? 0) & 0x0f;
  return encodeRidBytes(raw);
}

export function stripSystemFields(doc: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(doc)) {
    if (!SYSTEM_FIELDS.has(k)) {
      setOwnProperty(out, k, structuredClone(v));
    }
  }
  return out;
}

export function isDocExpired(fields: Record<string, unknown> | undefined, now = new Date()): boolean {
  if (!fields) return false;
  const exp = fields[EXPIRE_AT_FIELD];
  if (exp === undefined || exp === null) return false;
  if (exp instanceof Date) {
    return exp.getTime() <= now.getTime();
  }
  if (typeof exp === "object") {
    const maybeTs = exp as { toDate?: () => Date; seconds?: number; nanoseconds?: number };
    if (typeof maybeTs.toDate === "function") {
      return maybeTs.toDate().getTime() <= now.getTime();
    }
    if (typeof maybeTs.seconds === "number") {
      const ms = maybeTs.seconds * 1000 + Math.floor((maybeTs.nanoseconds ?? 0) / 1_000_000);
      return ms <= now.getTime();
    }
  }
  return false;
}

export function computeExpireAt(
  doc: Record<string, unknown>,
  defaultTtlSeconds = 0,
  now = new Date(),
): Date | undefined {
  if ("ttl" in doc && doc["ttl"] !== undefined && doc["ttl"] !== null) {
    const ttl = doc["ttl"];
    if (typeof ttl !== "number" || !Number.isInteger(ttl)) {
      throw new CosmosBadRequestError("Document 'ttl' field must be an integer");
    }
    if (ttl === -1) return undefined;
    if (ttl <= 0) {
      throw new CosmosBadRequestError("Document 'ttl' must be -1 or a positive integer");
    }
    return new Date(now.getTime() + ttl * 1000);
  }
  if (defaultTtlSeconds > 0) {
    return new Date(now.getTime() + defaultTtlSeconds * 1000);
  }
  return undefined;
}

const MAX_SAFE_BIGINT = 9007199254740991n;
const MIN_SAFE_BIGINT = -9007199254740991n;
const MAX_INT64_BIGINT = 9223372036854775807n;
const MIN_INT64_BIGINT = -9223372036854775808n;

export function parseJsonPreservingUnsafeBigInt(raw: string): unknown {
  const parseWithCtx = JSON.parse as (
    text: string,
    reviver?: (this: unknown, key: string, value: unknown, context?: { source?: string }) => unknown,
  ) => unknown;
  return parseWithCtx(raw, (_key, val, ctx) => {
    if (typeof val === "number" && ctx?.source && /^-?(0|[1-9][0-9]*)$/.test(ctx.source)) {
      const bi = BigInt(ctx.source);
      if (bi >= MIN_SAFE_BIGINT && bi <= MAX_SAFE_BIGINT) {
        return val;
      }
      if (bi >= MIN_INT64_BIGINT && bi <= MAX_INT64_BIGINT) {
        return bi;
      }
    }
    return val;
  });
}

export function stringifyJsonWithBigInt(val: unknown, sortKeys = false): string {
  if (val === null) return "null";
  if (typeof val === "bigint") return val.toString();
  if (typeof val === "number") return Number.isFinite(val) ? String(val) : "null";
  if (typeof val === "boolean" || typeof val === "string") return JSON.stringify(val);
  if (Array.isArray(val)) {
    return "[" + val.map((item) => (item === undefined ? "null" : stringifyJsonWithBigInt(item, sortKeys))).join(",") + "]";
  }
  if (typeof val === "object") {
    if (val instanceof Date) return JSON.stringify(val.toISOString());
    const obj = val as Record<string, unknown>;
    const entries = Object.entries(obj).filter(([, v]) => v !== undefined);
    if (sortKeys) {
      entries.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    }
    return (
      "{" +
      entries
        .map(([k, v]) => `${JSON.stringify(k)}:${stringifyJsonWithBigInt(v, sortKeys)}`)
        .join(",") +
      "}"
    );
  }
  return "null";
}

export function normalizeDecodedFirestoreValue(val: unknown): unknown {
  if (typeof val === "bigint") {
    if (val >= MIN_SAFE_BIGINT && val <= MAX_SAFE_BIGINT) {
      return Number(val);
    }
    return val;
  }
  if (Array.isArray(val)) {
    return val.map(normalizeDecodedFirestoreValue);
  }
  if (val !== null && typeof val === "object") {
    const proto = Object.getPrototypeOf(val);
    if (proto === Object.prototype || proto === null) {
      const out: Record<string, unknown> = {};
      for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
        setOwnProperty(out, k, normalizeDecodedFirestoreValue(v));
      }
      return out;
    }
  }
  return val;
}

export function encodeCosmosDocumentWithOverflow(
  doc: Record<string, unknown>,
  partitionKey: unknown,
  containerId: string,
  docId: string,
  schemaMode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
  opts: { defaultTtl?: number; overflowMode?: "AUTO_CHUNK" | "REJECT_413"; strictLimit?: boolean; now?: Date } = {},
): { fields: Record<string, unknown>; overflowDocs: Array<{ id: string; fields: Record<string, unknown> }> } {
  const id = doc["id"];
  if (typeof id !== "string" || id.trim() === "") {
    throw new CosmosBadRequestError("Document must contain a non-empty string 'id'");
  }
  const cleaned = stripSystemFields(doc);
  const raw = stringifyJsonWithBigInt(cleaned);
  const rawBuf = Buffer.from(raw, "utf8");
  const rawBytes = rawBuf.length;
  if ((opts.strictLimit ?? true) && rawBytes > MAX_COSMOS_ITEM_BYTES) {
    throw new CosmosPayloadTooLargeError("Request size exceeds 2 MiB Cosmos item limit");
  }

  const expireAt = computeExpireAt(cleaned, opts.defaultTtl ?? 0, opts.now ?? new Date());
  const pkStr = partitionKey === undefined || partitionKey === null ? "__undefined__" : String(partitionKey);
  const overflowDocs: Array<{ id: string; fields: Record<string, unknown> }> = [];
  let fields: Record<string, unknown>;

  if (rawBytes > FIRESTORE_NATIVE_LIMIT_BYTES) {
    if (opts.overflowMode === "REJECT_413") {
      throw new CosmosPayloadTooLargeError("Request size exceeds 1 MiB under REJECT_413");
    }
    const numChunks = Math.ceil(rawBytes / OVERFLOW_CHUNK_SIZE);
    fields = {
      id,
      [OVERFLOW_COUNT_FIELD]: numChunks,
      [OVERFLOW_SIZE_FIELD]: rawBytes,
      [STRICT_PK_FIELD]: pkStr,
    };
    if ("ttl" in cleaned) {
      fields["ttl"] = cleaned["ttl"];
    }
    for (let i = 0; i < numChunks; i++) {
      const start = i * OVERFLOW_CHUNK_SIZE;
      const end = Math.min(start + OVERFLOW_CHUNK_SIZE, rawBytes);
      const chunkFields: Record<string, unknown> = {
        chunk: rawBuf.subarray(start, end).toString("base64"),
      };
      if (expireAt !== undefined) {
        chunkFields[EXPIRE_AT_FIELD] = expireAt;
      }
      overflowDocs.push({ id: overflowChunkId(containerId, docId, i), fields: chunkFields });
    }
  } else if (schemaMode === SchemaMode.STRICT_ENVELOPE) {
    fields = {
      id,
      [STRICT_RAW_FIELD]: raw,
      [STRICT_PK_FIELD]: pkStr,
      [STRICT_VER_FIELD]: 1,
    };
    if ("ttl" in cleaned) {
      fields["ttl"] = cleaned["ttl"];
    }
  } else {
    fields = cleaned;
  }

  if (expireAt !== undefined) {
    fields[EXPIRE_AT_FIELD] = expireAt;
  } else {
    delete fields[EXPIRE_AT_FIELD];
  }
  return { fields, overflowDocs };
}

export function cosmosItemToDocumentFields(
  doc: Record<string, unknown>,
  partitionKey: unknown,
  schemaMode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
  opts: { defaultTtl?: number; overflowMode?: "AUTO_CHUNK" | "REJECT_413"; strictLimit?: boolean; now?: Date } = {},
): Record<string, unknown> {
  return encodeCosmosDocumentWithOverflow(doc, partitionKey, "", "", schemaMode, opts).fields;
}

export async function documentFieldsToCosmosItemAsync(
  fields: Record<string, unknown>,
  meta: {
    databaseId: string;
    containerId: string;
    docId: string;
    updateTimeNs: bigint;
    fetchChunk?: (chunkId: string) => Promise<Record<string, unknown> | undefined>;
  },
): Promise<Record<string, unknown>> {
  let base: Record<string, unknown>;
  const nChunks = fields[OVERFLOW_COUNT_FIELD];
  if (typeof nChunks === "number" && Number.isInteger(nChunks) && nChunks > 0) {
    if (!meta.fetchChunk) {
      throw new CosmosBadRequestError("Overflow document requires chunk fetcher for reassembly");
    }
    const parts: Buffer[] = [];
    for (let i = 0; i < nChunks; i++) {
      const cid = overflowChunkId(meta.containerId, meta.docId, i);
      const chunkDoc = await meta.fetchChunk(cid);
      const b64 = chunkDoc?.["chunk"];
      if (typeof b64 !== "string") {
        throw new CosmosBadRequestError(`Missing overflow chunk ${cid}`);
      }
      parts.push(Buffer.from(b64, "base64"));
    }
    base = parseJsonPreservingUnsafeBigInt(Buffer.concat(parts).toString("utf8")) as Record<string, unknown>;
  } else {
    const rawStr = fields[STRICT_RAW_FIELD];
    if (typeof rawStr === "string") {
      base = parseJsonPreservingUnsafeBigInt(rawStr) as Record<string, unknown>;
    } else {
      base = {};
      for (const [k, v] of Object.entries(fields)) {
        if (k !== EXPIRE_AT_FIELD) {
          setOwnProperty(base, k, normalizeDecodedFirestoreValue(structuredClone(v)));
        }
      }
    }
  }
  const itemId = String(base["id"] ?? fields["id"] ?? "");
  base["id"] = itemId;
  base["_rid"] = deterministicRid("doc", meta.databaseId, meta.containerId, meta.docId);
  base["_self"] = `dbs/${encodeURIComponent(meta.databaseId)}/colls/${encodeURIComponent(meta.containerId)}/docs/${encodeURIComponent(itemId)}/`;
  base["_etag"] = formatCosmosEtag(meta.updateTimeNs);
  base["_ts"] = Number(meta.updateTimeNs / 1_000_000_000n);
  base["_attachments"] = "attachments/";
  return base;
}

export function documentFieldsToCosmosItem(
  fields: Record<string, unknown>,
  meta: { databaseId: string; containerId: string; docId: string; updateTimeNs: bigint },
): Record<string, unknown> {
  let base: Record<string, unknown>;
  const rawStr = fields[STRICT_RAW_FIELD];
  if (typeof rawStr === "string") {
    base = parseJsonPreservingUnsafeBigInt(rawStr) as Record<string, unknown>;
  } else {
    base = {};
    for (const [k, v] of Object.entries(fields)) {
      if (k !== EXPIRE_AT_FIELD) {
        setOwnProperty(base, k, normalizeDecodedFirestoreValue(structuredClone(v)));
      }
    }
  }
  const itemId = String(base["id"] ?? fields["id"] ?? "");
  base["id"] = itemId;
  base["_rid"] = deterministicRid("doc", meta.databaseId, meta.containerId, meta.docId);
  base["_self"] = `dbs/${encodeURIComponent(meta.databaseId)}/colls/${encodeURIComponent(meta.containerId)}/docs/${encodeURIComponent(itemId)}/`;
  base["_etag"] = formatCosmosEtag(meta.updateTimeNs);
  base["_ts"] = Number(meta.updateTimeNs / 1_000_000_000n);
  base["_attachments"] = "attachments/";
  return base;
}

export function applyCosmosPatch(
  doc: Record<string, unknown>,
  operations: readonly PatchOperation[],
  condition?: string,
): Record<string, unknown> {
  try {
    return evalCosmosPatch({
      doc: rawJson(stringifyJsonWithBigInt(doc)),
      ...(condition !== undefined ? { condition } : {}),
      operations: operations.map((op) => ({
        op: op.op,
        path: op.path,
        ...(op.from !== undefined ? { from: op.from } : {}),
        ...(op.value !== undefined ? { value: op.value } : {}),
      })),
    });
  } catch (err) {
    throw mapKernelErrorToCosmos(err);
  }
}

export function validateCosmosParameters(
  parameters?: readonly { name: string; value: unknown }[],
): Record<string, unknown> | undefined {
  if (!parameters || parameters.length === 0) {
    return undefined;
  }
  const params: Record<string, unknown> = {};
  for (const param of parameters) {
    if (!param || typeof param !== "object" || typeof param.name !== "string" || !("value" in param)) {
      throw new CosmosBadRequestError("Each SQL parameter must contain 'name' and 'value'");
    }
    params[param.name] = param.value;
  }
  return params;
}

export function executeCosmosSql(
  query: string,
  docs: readonly Record<string, unknown>[],
  parameters?: readonly { name: string; value: unknown }[],
): unknown[] {
  const params = validateCosmosParameters(parameters);
  try {
    return evalChunkedResidualScan({
      dialect: "cosmos-sql",
      query,
      params,
      docs,
    }).items;
  } catch (err) {
    throw mapKernelErrorToCosmos(err);
  }
}

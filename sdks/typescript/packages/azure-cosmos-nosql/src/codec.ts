import crypto from "node:crypto";
import { SchemaMode } from "@cloud-migration-bridges/core";
import {
  CosmosBadRequestError,
  CosmosPayloadTooLargeError,
  CosmosPreconditionFailedError,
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
  clean = clean.replace(/^"+|"+$/g, "");
  if (!/^\d+$/.test(clean)) {
    throw new CosmosPreconditionFailedError(`Invalid Cosmos ETag: ${etag}`);
  }
  return BigInt(clean);
}

export function formatAzureTableEtag(gen: bigint): string {
  const masked = BigInt.asUintN(64, gen);
  return `"0x${masked.toString(16).toUpperCase().padStart(16, "0")}"`;
}

export function deterministicRid(...parts: string[]): string {
  const digest = crypto.createHash("sha256").update(parts.join("\0")).digest();
  return digest.subarray(0, 9).toString("base64url");
}

export function stripSystemFields(doc: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(doc)) {
    if (!SYSTEM_FIELDS.has(k)) {
      out[k] = structuredClone(v);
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
        out[k] = normalizeDecodedFirestoreValue(v);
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
          base[k] = normalizeDecodedFirestoreValue(structuredClone(v));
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
        base[k] = normalizeDecodedFirestoreValue(structuredClone(v));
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
  if (operations.length === 0) {
    throw new CosmosBadRequestError("Patch requires at least 1 operation");
  }
  if (operations.length > MAX_PATCH_OPS) {
    throw new CosmosBadRequestError(`Patch exceeds maximum of ${MAX_PATCH_OPS} operations`);
  }
  if (condition && !evalCondition(condition, doc)) {
    throw new CosmosPreconditionFailedError("Patch condition evaluated to false");
  }
  const cur = structuredClone(doc);
  for (const opSpec of operations) {
    if (!opSpec.path.startsWith("/") || opSpec.path === "/") {
      throw new CosmosBadRequestError(`Invalid patch path ${opSpec.path}`);
    }
    const segs = opSpec.path.slice(1).split("/").map((s) => s.replace(/~1/g, "/").replace(/~0/g, "~"));
    const last = segs[segs.length - 1] ?? "";
    switch (opSpec.op) {
      case "add": {
        if (segs.length >= 2 && last === "-") {
          const { parent, leaf } = resolveParent(cur, segs.slice(0, -1));
          const pObj = parent as Record<string, unknown>;
          const arr = pObj[leaf];
          if (arr === undefined) {
            pObj[leaf] = [structuredClone(opSpec.value)];
          } else if (Array.isArray(arr)) {
            arr.push(structuredClone(opSpec.value));
          } else {
            throw new CosmosBadRequestError(`Field ${leaf} is not an array`);
          }
        } else {
          const { parent, leaf } = resolveParent(cur, segs);
          if (Array.isArray(parent)) {
            parent.splice(Number(leaf), 0, structuredClone(opSpec.value));
          } else {
            (parent as Record<string, unknown>)[leaf] = structuredClone(opSpec.value);
          }
        }
        break;
      }
      case "set": {
        const { parent, leaf } = resolveParent(cur, segs);
        if (Array.isArray(parent)) {
          parent[Number(leaf)] = structuredClone(opSpec.value);
        } else {
          (parent as Record<string, unknown>)[leaf] = structuredClone(opSpec.value);
        }
        break;
      }
      case "replace": {
        const { parent, leaf } = resolveParent(cur, segs);
        if (!Array.isArray(parent) && !(leaf in (parent as Record<string, unknown>))) {
          throw new CosmosBadRequestError(`Path ${opSpec.path} does not exist for replace`);
        }
        if (Array.isArray(parent)) {
          parent[Number(leaf)] = structuredClone(opSpec.value);
        } else {
          (parent as Record<string, unknown>)[leaf] = structuredClone(opSpec.value);
        }
        break;
      }
      case "remove": {
        const { parent, leaf } = resolveParent(cur, segs);
        if (Array.isArray(parent)) {
          parent.splice(Number(leaf), 1);
        } else {
          const pObj = parent as Record<string, unknown>;
          if (!(leaf in pObj)) {
            throw new CosmosBadRequestError(`Path ${opSpec.path} does not exist for remove`);
          }
          delete pObj[leaf];
        }
        break;
      }
      case "incr": {
        if (typeof opSpec.value !== "number") {
          throw new CosmosBadRequestError("Patch incr value must be numeric");
        }
        const { parent, leaf } = resolveParent(cur, segs);
        const pObj = parent as Record<string, unknown>;
        const prev = pObj[leaf] ?? 0;
        if (typeof prev !== "number") {
          throw new CosmosBadRequestError(`Field ${leaf} is not numeric`);
        }
        pObj[leaf] = prev + opSpec.value;
        break;
      }
      case "move": {
        if (!opSpec.from || !opSpec.from.startsWith("/") || opSpec.from === "/") {
          throw new CosmosBadRequestError(`Invalid patch from path ${String(opSpec.from)}`);
        }
        const fSegs = opSpec.from.slice(1).split("/").map((s) => s.replace(/~1/g, "/").replace(/~0/g, "~"));
        const { parent: fp, leaf: fl } = resolveParent(cur, fSegs);
        let movedVal: unknown;
        if (Array.isArray(fp)) {
          movedVal = fp.splice(Number(fl), 1)[0];
        } else {
          const fpObj = fp as Record<string, unknown>;
          if (!(fl in fpObj)) {
            throw new CosmosBadRequestError(`Source path ${opSpec.from} not found`);
          }
          movedVal = fpObj[fl];
          delete fpObj[fl];
        }
        if (segs.length >= 2 && last === "-") {
          const { parent: tp, leaf: tl } = resolveParent(cur, segs.slice(0, -1));
          const pObj = tp as Record<string, unknown>;
          const arr = pObj[tl];
          if (arr === undefined) {
            pObj[tl] = [movedVal];
          } else if (Array.isArray(arr)) {
            arr.push(movedVal);
          } else {
            throw new CosmosBadRequestError(`Field ${tl} is not an array`);
          }
        } else {
          const { parent: tp, leaf: tl } = resolveParent(cur, segs);
          if (Array.isArray(tp)) {
            tp.splice(Number(tl), 0, movedVal);
          } else {
            (tp as Record<string, unknown>)[tl] = movedVal;
          }
        }
        break;
      }
    }
  }
  return cur;
}

function resolveParent(root: Record<string, unknown>, segs: string[]): { parent: unknown; leaf: string } {
  let cur: unknown = root;
  for (let i = 0; i < segs.length - 1; i++) {
    const seg = segs[i]!;
    if (Array.isArray(cur)) {
      cur = cur[Number(seg)];
    } else if (cur && typeof cur === "object") {
      cur = (cur as Record<string, unknown>)[seg];
    } else {
      throw new CosmosBadRequestError(`Cannot traverse path segment ${seg}`);
    }
    if (cur === undefined) {
      throw new CosmosBadRequestError(`Path segment ${seg} does not exist`);
    }
  }
  return { parent: cur, leaf: segs[segs.length - 1] ?? "" };
}

// --- Cosmos SQL Recursive-Descent Parser & Evaluator ---

const UNDEF = Symbol("undef");

type SqlTokKind = "EOF" | "ID" | "STR" | "NUM" | "PARAM" | "OP" | "(" | ")" | "[" | "]" | "," | "." | "*";

interface SqlToken {
  kind: SqlTokKind;
  lit: string;
}

type SqlAst =
  | { kind: "lit"; val: unknown }
  | { kind: "param"; name: string }
  | { kind: "ident"; name: string }
  | { kind: "member"; obj: SqlAst; field: string }
  | { kind: "index"; obj: SqlAst; idx: SqlAst }
  | { kind: "unary"; op: string; expr: SqlAst }
  | { kind: "bin"; op: string; left: SqlAst; right: SqlAst }
  | { kind: "in"; left: SqlAst; list: SqlAst[]; not: boolean }
  | { kind: "between"; expr: SqlAst; low: SqlAst; high: SqlAst; not: boolean }
  | { kind: "call"; name: string; args: SqlAst[] };

const COSMOS_RESERVED_KEYWORDS = new Set([
  "AND",
  "AS",
  "ASC",
  "BETWEEN",
  "BY",
  "DESC",
  "DISTINCT",
  "EXISTS",
  "FALSE",
  "FROM",
  "GROUP",
  "IN",
  "JOIN",
  "LIKE",
  "LIMIT",
  "NOT",
  "NULL",
  "OFFSET",
  "OR",
  "ORDER",
  "SELECT",
  "TOP",
  "TRUE",
  "UDF",
  "UNDEFINED",
  "VALUE",
  "WHERE",
]);

const SUPPORTED_SQL_FUNCS = new Set([
  "IS_DEFINED",
  "IS_NULL",
  "IS_BOOL",
  "IS_NUMBER",
  "IS_STRING",
  "IS_ARRAY",
  "IS_OBJECT",
  "ARRAY_CONTAINS",
  "ARRAY_LENGTH",
  "STARTSWITH",
  "ENDSWITH",
  "CONTAINS",
  "STRINGEQUALS",
  "LOWER",
  "UPPER",
  "TRIM",
  "LENGTH",
]);

function tokenizeSql(sql: string): SqlToken[] {
  const out: SqlToken[] = [];
  let i = 0;
  const n = sql.length;
  while (i < n) {
    const c = sql[i]!;
    if (/\s/.test(c)) {
      i++;
      continue;
    }
    if (c === "-" && i + 1 < n && sql[i + 1] === "-") {
      while (i < n && sql[i] !== "\n") i++;
      continue;
    }
    const two = sql.slice(i, i + 2);
    if (two === "!=" || two === "<>" || two === "<=" || two === ">=" || two === "||" || two === "??") {
      out.push({ kind: "OP", lit: two });
      i += 2;
      continue;
    }
    if (c === "(" || c === ")" || c === "[" || c === "]" || c === "," || c === "." || c === "*") {
      out.push({ kind: c, lit: c });
      i++;
      continue;
    }
    if (c === "+" || c === "-" || c === "/" || c === "%" || c === "=" || c === "<" || c === ">") {
      out.push({ kind: "OP", lit: c });
      i++;
      continue;
    }
    if (c === "'" || c === '"') {
      const q = c;
      i++;
      let buf = "";
      let closed = false;
      while (i < n) {
        const ch = sql[i]!;
        if (ch === "\\" && i + 1 < n) {
          const nxt = sql[i + 1]!;
          buf += nxt === "n" ? "\n" : nxt === "t" ? "\t" : nxt === "r" ? "\r" : nxt;
          i += 2;
          continue;
        }
        if (ch === q) {
          i++;
          closed = true;
          break;
        }
        buf += ch;
        i++;
      }
      if (!closed) throw new CosmosBadRequestError("Unterminated string literal in SQL query");
      out.push({ kind: "STR", lit: buf });
      continue;
    }
    if (c === "@") {
      const start = i;
      i++;
      while (i < n && /[A-Za-z0-9_$]/.test(sql[i]!)) i++;
      if (i === start + 1) throw new CosmosBadRequestError("Invalid parameter '@'");
      out.push({ kind: "PARAM", lit: sql.slice(start, i) });
      continue;
    }
    if (c >= "0" && c <= "9") {
      const start = i;
      while (i < n && sql[i]! >= "0" && sql[i]! <= "9") i++;
      if (i < n && sql[i] === "." && i + 1 < n && sql[i + 1]! >= "0" && sql[i + 1]! <= "9") {
        i++;
        while (i < n && sql[i]! >= "0" && sql[i]! <= "9") i++;
      }
      if (i < n && (sql[i] === "e" || sql[i] === "E")) {
        i++;
        if (i < n && (sql[i] === "+" || sql[i] === "-")) i++;
        if (i >= n || sql[i]! < "0" || sql[i]! > "9") {
          throw new CosmosBadRequestError("Malformed scientific number in SQL");
        }
        while (i < n && sql[i]! >= "0" && sql[i]! <= "9") i++;
      }
      out.push({ kind: "NUM", lit: sql.slice(start, i) });
      continue;
    }
    if (/[A-Za-z_$]/.test(c)) {
      const start = i;
      i++;
      while (i < n && /[A-Za-z0-9_$]/.test(sql[i]!)) i++;
      out.push({ kind: "ID", lit: sql.slice(start, i) });
      continue;
    }
    throw new CosmosBadRequestError(`Unexpected character ${c} in SQL query`);
  }
  out.push({ kind: "EOF", lit: "" });
  return out;
}

class SqlParser {
  private pos = 0;
  constructor(private readonly toks: SqlToken[]) {}

  peek(): SqlToken {
    return this.toks[this.pos] ?? { kind: "EOF", lit: "" };
  }

  next(): SqlToken {
    const t = this.peek();
    if (this.pos < this.toks.length - 1) this.pos++;
    return t;
  }

  peekKw(kw: string): boolean {
    const t = this.peek();
    return t.kind === "ID" && t.lit.toUpperCase() === kw;
  }

  matchKw(kw: string): boolean {
    if (this.peekKw(kw)) {
      this.pos++;
      return true;
    }
    return false;
  }

  parseExpr(): SqlAst {
    return this.parseOr();
  }

  private parseOr(): SqlAst {
    let left = this.parseAnd();
    while (this.matchKw("OR")) {
      left = { kind: "bin", op: "OR", left, right: this.parseAnd() };
    }
    return left;
  }

  private parseAnd(): SqlAst {
    let left = this.parseNot();
    while (this.matchKw("AND")) {
      left = { kind: "bin", op: "AND", left, right: this.parseNot() };
    }
    return left;
  }

  private parseNot(): SqlAst {
    if (this.matchKw("NOT")) {
      return { kind: "unary", op: "NOT", expr: this.parseNot() };
    }
    return this.parseCmp();
  }

  private parseCmp(): SqlAst {
    let left = this.parseAdd();
    while (true) {
      if (this.peekKw("NOT") && this.pos + 1 < this.toks.length) {
        const nxt = this.toks[this.pos + 1]!;
        if (nxt.kind === "ID" && (nxt.lit.toUpperCase() === "IN" || nxt.lit.toUpperCase() === "BETWEEN" || nxt.lit.toUpperCase() === "LIKE")) {
          this.next();
          if (this.matchKw("IN")) {
            left = { kind: "in", left, list: this.parseInList(), not: true };
            continue;
          }
          if (this.matchKw("BETWEEN")) {
            const low = this.parseAdd();
            if (!this.matchKw("AND")) throw new CosmosBadRequestError("Expected AND in BETWEEN");
            const high = this.parseAdd();
            left = { kind: "between", expr: left, low, high, not: true };
            continue;
          }
          if (this.matchKw("LIKE")) {
            left = { kind: "unary", op: "NOT", expr: { kind: "bin", op: "LIKE", left, right: this.parseAdd() } };
            continue;
          }
        }
      }
      if (this.matchKw("IN")) {
        left = { kind: "in", left, list: this.parseInList(), not: false };
        continue;
      }
      if (this.matchKw("BETWEEN")) {
        const low = this.parseAdd();
        if (!this.matchKw("AND")) throw new CosmosBadRequestError("Expected AND in BETWEEN");
        const high = this.parseAdd();
        left = { kind: "between", expr: left, low, high, not: false };
        continue;
      }
      if (this.matchKw("LIKE")) {
        left = { kind: "bin", op: "LIKE", left, right: this.parseAdd() };
        continue;
      }
      const t = this.peek();
      if (t.kind === "OP" && (t.lit === "=" || t.lit === "!=" || t.lit === "<>" || t.lit === "<" || t.lit === "<=" || t.lit === ">" || t.lit === ">=")) {
        this.next();
        const op = t.lit === "<>" ? "!=" : t.lit;
        left = { kind: "bin", op, left, right: this.parseAdd() };
        continue;
      }
      break;
    }
    return left;
  }

  private parseInList(): SqlAst[] {
    if (this.next().kind !== "(") throw new CosmosBadRequestError("Expected '(' after IN");
    const items: SqlAst[] = [];
    if (this.peek().kind === ")") {
      this.next();
      return items;
    }
    while (true) {
      items.push(this.parseExpr());
      if (this.peek().kind === ",") {
        this.next();
        continue;
      }
      break;
    }
    if (this.next().kind !== ")") throw new CosmosBadRequestError("Expected ')' after IN list");
    return items;
  }

  private parseAdd(): SqlAst {
    let left = this.parseMul();
    while (this.peek().kind === "OP" && (this.peek().lit === "+" || this.peek().lit === "-" || this.peek().lit === "||" || this.peek().lit === "??")) {
      const op = this.next().lit;
      left = { kind: "bin", op, left, right: this.parseMul() };
    }
    return left;
  }

  private parseMul(): SqlAst {
    let left = this.parseUnary();
    while (this.peek().kind === "*" || (this.peek().kind === "OP" && (this.peek().lit === "/" || this.peek().lit === "%"))) {
      const op = this.next().lit;
      left = { kind: "bin", op, left, right: this.parseUnary() };
    }
    return left;
  }

  private parseUnary(): SqlAst {
    if (this.peek().kind === "OP" && (this.peek().lit === "-" || this.peek().lit === "+")) {
      const op = this.next().lit;
      return { kind: "unary", op, expr: this.parseUnary() };
    }
    return this.parsePrimary();
  }

  private parsePrimary(): SqlAst {
    const t = this.peek();
    let expr: SqlAst;
    if (t.kind === "(") {
      this.next();
      expr = this.parseExpr();
      if (this.next().kind !== ")") throw new CosmosBadRequestError("Expected ')' in SQL expression");
    } else if (t.kind === "STR") {
      this.next();
      expr = { kind: "lit", val: t.lit };
    } else if (t.kind === "NUM") {
      this.next();
      if (!/[.eE]/.test(t.lit)) {
        const bi = BigInt(t.lit);
        if (bi >= MIN_SAFE_BIGINT && bi <= MAX_SAFE_BIGINT) {
          expr = { kind: "lit", val: Number(t.lit) };
        } else if (bi >= MIN_INT64_BIGINT && bi <= MAX_INT64_BIGINT) {
          expr = { kind: "lit", val: bi };
        } else {
          const num = Number(t.lit);
          if (!Number.isFinite(num)) {
            throw new CosmosBadRequestError(`Numeric literal out of range: '${t.lit}'`);
          }
          expr = { kind: "lit", val: num };
        }
      } else {
        const num = Number(t.lit);
        if (!Number.isFinite(num)) {
          throw new CosmosBadRequestError(`Numeric literal out of range: '${t.lit}'`);
        }
        expr = { kind: "lit", val: num };
      }
    } else if (t.kind === "PARAM") {
      this.next();
      expr = { kind: "param", name: t.lit };
    } else if (t.kind === "ID") {
      this.next();
      const up = t.lit.toUpperCase();
      if (up === "TRUE") {
        expr = { kind: "lit", val: true };
      } else if (up === "FALSE") {
        expr = { kind: "lit", val: false };
      } else if (up === "NULL") {
        expr = { kind: "lit", val: null };
      } else if (this.peek().kind === "(") {
        this.next();
        const args: SqlAst[] = [];
        if (this.peek().kind !== ")") {
          while (true) {
            args.push(this.parseExpr());
            if (this.peek().kind === ",") {
              this.next();
              continue;
            }
            break;
          }
        }
        if (this.next().kind !== ")") throw new CosmosBadRequestError(`Expected ')' after ${t.lit}(...)`);
        expr = { kind: "call", name: up, args };
      } else {
        expr = { kind: "ident", name: t.lit };
      }
    } else {
      throw new CosmosBadRequestError(`Unexpected token '${t.lit}' in SQL expression`);
    }

    while (true) {
      if (this.peek().kind === ".") {
        this.next();
        const ft = this.next();
        if (ft.kind !== "ID") throw new CosmosBadRequestError(`Expected field after '.', got '${ft.lit}'`);
        if (COSMOS_RESERVED_KEYWORDS.has(ft.lit.toUpperCase())) {
          throw new CosmosBadRequestError(`Reserved keyword '${ft.lit}' after '.' must be bracket-quoted`);
        }
        expr = { kind: "member", obj: expr, field: ft.lit };
      } else if (this.peek().kind === "[") {
        this.next();
        const idx = this.parseExpr();
        if (this.next().kind !== "]") throw new CosmosBadRequestError("Expected ']'");
        expr = { kind: "index", obj: expr, idx };
      } else {
        break;
      }
    }
    return expr;
  }
}

function validateAst(node: SqlAst): void {
  switch (node.kind) {
    case "call":
      if (!SUPPORTED_SQL_FUNCS.has(node.name)) {
        throw new CosmosBadRequestError(`Unsupported Cosmos SQL function: ${node.name}`);
      }
      for (const a of node.args) validateAst(a);
      break;
    case "bin":
      validateAst(node.left);
      validateAst(node.right);
      break;
    case "unary":
      validateAst(node.expr);
      break;
    case "member":
      validateAst(node.obj);
      break;
    case "index":
      validateAst(node.obj);
      validateAst(node.idx);
      break;
    case "in":
      validateAst(node.left);
      for (const e of node.list) validateAst(e);
      break;
    case "between":
      validateAst(node.expr);
      validateAst(node.low);
      validateAst(node.high);
      break;
    default:
      break;
  }
}

function isTruthy(v: unknown): boolean {
  if (v === UNDEF || v === null || v === undefined) return false;
  if (typeof v === "boolean") return v;
  if (typeof v === "number") return v !== 0;
  if (typeof v === "bigint") return v !== 0n;
  if (typeof v === "string") return v !== "";
  return true;
}

function compareNumbersAndBigInts(a: number | bigint, b: number | bigint): number | undefined {
  if (typeof a === "number" && typeof b === "number") {
    if (Number.isNaN(a) || Number.isNaN(b)) return undefined;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "bigint" && typeof b === "bigint") {
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (typeof a === "bigint" && typeof b === "number") {
    if (Number.isNaN(b)) return undefined;
    if (!Number.isFinite(b)) return b > 0 ? -1 : 1;
    if (Number.isInteger(b)) {
      const bb = BigInt(b);
      return a < bb ? -1 : a > bb ? 1 : 0;
    }
    const fl = BigInt(Math.floor(b));
    return a <= fl ? -1 : 1;
  }
  if (typeof a === "number" && typeof b === "bigint") {
    const c = compareNumbersAndBigInts(b, a);
    return c === undefined ? undefined : -c;
  }
  return undefined;
}

function sqlValuesEqual(a: unknown, b: unknown): boolean {
  if (a === UNDEF || b === UNDEF) return false;
  if (a === null && b === null) return true;
  if (a === null || b === null) return false;
  if ((typeof a === "number" || typeof a === "bigint") && (typeof b === "number" || typeof b === "bigint")) {
    return compareNumbersAndBigInts(a, b) === 0;
  }
  if (typeof a === "object" && typeof b === "object") {
    return stringifyJsonWithBigInt(a) === stringifyJsonWithBigInt(b);
  }
  return a === b;
}

function compareSqlValues(a: unknown, b: unknown): number | undefined {
  if (a === UNDEF || b === UNDEF || a === null || b === null) return undefined;
  if ((typeof a === "number" || typeof a === "bigint") && (typeof b === "number" || typeof b === "bigint")) {
    return compareNumbersAndBigInts(a, b);
  }
  if (typeof a === "string" && typeof b === "string") return a < b ? -1 : a > b ? 1 : 0;
  return undefined;
}

function evalAst(node: SqlAst, env: Record<string, unknown>, params: Record<string, unknown>): unknown {
  switch (node.kind) {
    case "lit":
      return node.val;
    case "param":
      return node.name in params ? params[node.name] : UNDEF;
    case "ident":
      return node.name in env ? env[node.name] : UNDEF;
    case "member": {
      const obj = evalAst(node.obj, env, params);
      if (obj && typeof obj === "object" && !Array.isArray(obj) && node.field in (obj as Record<string, unknown>)) {
        return (obj as Record<string, unknown>)[node.field];
      }
      return UNDEF;
    }
    case "index": {
      const obj = evalAst(node.obj, env, params);
      const idx = evalAst(node.idx, env, params);
      if (Array.isArray(obj) && typeof idx === "number" && Number.isInteger(idx) && idx >= 0 && idx < obj.length) {
        return obj[idx];
      }
      if (obj && typeof obj === "object" && typeof idx === "string" && idx in (obj as Record<string, unknown>)) {
        return (obj as Record<string, unknown>)[idx];
      }
      return UNDEF;
    }
    case "unary": {
      const v = evalAst(node.expr, env, params);
      if (node.op === "NOT") return v === UNDEF ? UNDEF : !isTruthy(v);
      if (node.op === "-") {
        if (typeof v === "number") return -v;
        if (typeof v === "bigint") {
          const neg = -v;
          return neg >= MIN_SAFE_BIGINT && neg <= MAX_SAFE_BIGINT ? Number(neg) : neg;
        }
        return UNDEF;
      }
      return v;
    }
    case "bin": {
      if (node.op === "AND") {
        return isTruthy(evalAst(node.left, env, params)) && isTruthy(evalAst(node.right, env, params));
      }
      if (node.op === "OR") {
        return isTruthy(evalAst(node.left, env, params)) || isTruthy(evalAst(node.right, env, params));
      }
      if (node.op === "??") {
        const lv = evalAst(node.left, env, params);
        return lv !== UNDEF ? lv : evalAst(node.right, env, params);
      }
      const lv = evalAst(node.left, env, params);
      const rv = evalAst(node.right, env, params);
      if (lv === UNDEF || rv === UNDEF) return UNDEF;
      switch (node.op) {
        case "=":
          return sqlValuesEqual(lv, rv);
        case "!=":
          return !sqlValuesEqual(lv, rv);
        case "<":
        case "<=":
        case ">":
        case ">=": {
          const c = compareSqlValues(lv, rv);
          if (c === undefined) return UNDEF;
          return node.op === "<" ? c < 0 : node.op === "<=" ? c <= 0 : node.op === ">" ? c > 0 : c >= 0;
        }
        case "||":
          return `${String(lv)}${String(rv)}`;
        case "LIKE": {
          if (typeof lv !== "string" || typeof rv !== "string") return false;
          const esc = rv.replace(/[.*+?^${}()|[\]\\]/g, "\\$&").replace(/%/g, ".*").replace(/_/g, ".");
          return new RegExp(`^${esc}$`).test(lv);
        }
        case "+":
        case "-":
        case "*":
        case "/":
        case "%": {
          if (
            (typeof lv !== "number" && typeof lv !== "bigint") ||
            (typeof rv !== "number" && typeof rv !== "bigint")
          ) {
            return UNDEF;
          }
          const ln = typeof lv === "bigint" ? Number(lv) : lv;
          const rn = typeof rv === "bigint" ? Number(rv) : rv;
          if (node.op === "+") return ln + rn;
          if (node.op === "-") return ln - rn;
          if (node.op === "*") return ln * rn;
          if (rn === 0) return UNDEF;
          return node.op === "/" ? ln / rn : ln % rn;
        }
      }
      return UNDEF;
    }
    case "in": {
      const lv = evalAst(node.left, env, params);
      if (lv === UNDEF) return false;
      const matched = node.list.some((el) => sqlValuesEqual(lv, evalAst(el, env, params)));
      return node.not ? !matched : matched;
    }
    case "between": {
      const ev = evalAst(node.expr, env, params);
      const lo = evalAst(node.low, env, params);
      const hi = evalAst(node.high, env, params);
      const c1 = compareSqlValues(ev, lo);
      const c2 = compareSqlValues(ev, hi);
      if (c1 === undefined || c2 === undefined) return false;
      const inR = c1 >= 0 && c2 <= 0;
      return node.not ? !inR : inR;
    }
    case "call": {
      const arg = (i: number) => (i < node.args.length ? evalAst(node.args[i]!, env, params) : UNDEF);
      switch (node.name) {
        case "IS_DEFINED":
          return node.args.length >= 1 && arg(0) !== UNDEF;
        case "IS_NULL":
          return arg(0) === null;
        case "IS_BOOL":
          return typeof arg(0) === "boolean";
        case "IS_NUMBER": {
          const v = arg(0);
          return typeof v === "number" || typeof v === "bigint";
        }
        case "IS_STRING":
          return typeof arg(0) === "string";
        case "IS_ARRAY":
          return Array.isArray(arg(0));
        case "IS_OBJECT": {
          const v = arg(0);
          return v !== null && typeof v === "object" && !Array.isArray(v);
        }
        case "ARRAY_CONTAINS": {
          const arr = arg(0);
          const tgt = arg(1);
          if (!Array.isArray(arr) || tgt === UNDEF) return false;
          const partial = node.args.length >= 3 && isTruthy(arg(2));
          if (partial && tgt && typeof tgt === "object" && !Array.isArray(tgt)) {
            const pObj = tgt as Record<string, unknown>;
            return arr.some(
              (el) =>
                el &&
                typeof el === "object" &&
                !Array.isArray(el) &&
                Object.entries(pObj).every(([k, pv]) => k in (el as Record<string, unknown>) && sqlValuesEqual((el as Record<string, unknown>)[k], pv)),
            );
          }
          return arr.some((el) => sqlValuesEqual(el, tgt));
        }
        case "ARRAY_LENGTH": {
          const arr = arg(0);
          return Array.isArray(arr) ? arr.length : UNDEF;
        }
        case "LENGTH": {
          const v = arg(0);
          if (typeof v === "string") return [...v].length;
          return UNDEF;
        }
        case "STARTSWITH":
        case "ENDSWITH":
        case "CONTAINS":
        case "STRINGEQUALS": {
          const s1 = arg(0);
          const s2 = arg(1);
          if (typeof s1 !== "string" || typeof s2 !== "string") return false;
          const ic = node.args.length >= 3 && isTruthy(arg(2));
          const a = ic ? s1.toLowerCase() : s1;
          const b = ic ? s2.toLowerCase() : s2;
          if (node.name === "STARTSWITH") return a.startsWith(b);
          if (node.name === "ENDSWITH") return a.endsWith(b);
          if (node.name === "CONTAINS") return a.includes(b);
          return a === b;
        }
        case "LOWER": {
          const v = arg(0);
          return typeof v === "string" ? v.toLowerCase() : UNDEF;
        }
        case "UPPER": {
          const v = arg(0);
          return typeof v === "string" ? v.toUpperCase() : UNDEF;
        }
        case "TRIM": {
          const v = arg(0);
          return typeof v === "string" ? v.trim() : UNDEF;
        }
      }
      return UNDEF;
    }
  }
}

function evalCondition(condition: string, doc: Record<string, unknown>): boolean {
  const m = condition.match(/^\s*from\s+(\w+)\s+where\s+(.+)$/i);
  const alias = m?.[1] ?? "c";
  const expr = m?.[2] ?? condition;
  return evalSimplePredicate(expr, { [alias]: doc }, {});
}

export function evalSimplePredicate(
  expr: string,
  env: Record<string, unknown>,
  params: Record<string, unknown>,
): boolean {
  const parser = new SqlParser(tokenizeSql(expr));
  const ast = parser.parseExpr();
  if (parser.peek().kind !== "EOF") {
    throw new CosmosBadRequestError(`Unexpected token '${parser.peek().lit}' in SQL WHERE clause`);
  }
  validateAst(ast);
  return isTruthy(evalAst(ast, env, params));
}

export function resolveSqlValue(
  tok: string,
  env: Record<string, unknown>,
  params: Record<string, unknown>,
): unknown {
  const parser = new SqlParser(tokenizeSql(tok));
  const ast = parser.parseExpr();
  if (parser.peek().kind !== "EOF") {
    throw new CosmosBadRequestError(`Unexpected token '${parser.peek().lit}' in SQL expression`);
  }
  validateAst(ast);
  return evalAst(ast, env, params);
}

export function isSqlUndefined(v: unknown): boolean {
  return v === UNDEF;
}

function projectionName(ast: SqlAst, alias: string, idx: number): string {
  if (alias) return alias;
  if (ast.kind === "member") return ast.field;
  if (ast.kind === "ident") return ast.name;
  return `$${idx + 1}`;
}

function parseSqlNonNegativeInt(t: SqlToken, clause: string): number {
  if (t.kind !== "NUM") {
    throw new CosmosBadRequestError(`Expected non-negative integer after ${clause}`);
  }
  const val = Number(t.lit);
  if (!Number.isFinite(val) || !Number.isInteger(val) || val < 0 || val > 0x7fffffff) {
    throw new CosmosBadRequestError(`Expected non-negative integer after ${clause}`);
  }
  return val;
}

export function executeCosmosSql(
  query: string,
  docs: readonly Record<string, unknown>[],
  parameters?: readonly { name: string; value: unknown }[],
): unknown[] {
  const params: Record<string, unknown> = {};
  for (const param of parameters ?? []) {
    if (!param || typeof param !== "object" || typeof param.name !== "string" || !("value" in param)) {
      throw new CosmosBadRequestError("Each SQL parameter must contain 'name' and 'value'");
    }
    params[param.name] = param.value;
  }

  const p = new SqlParser(tokenizeSql(query));
  if (!p.matchKw("SELECT")) {
    throw new CosmosBadRequestError(`Unsupported Cosmos SQL query: ${query}`);
  }
  let topN: number | undefined;
  if (p.matchKw("TOP")) {
    topN = parseSqlNonNegativeInt(p.next(), "TOP");
  }
  let isValue = false;
  let selectStar = false;
  let valueExpr: SqlAst | undefined;
  const projections: Array<{ expr: SqlAst; alias: string }> = [];
  if (p.matchKw("VALUE")) {
    isValue = true;
    valueExpr = p.parseExpr();
    validateAst(valueExpr);
  } else if (p.peek().kind === "*") {
    p.next();
    selectStar = true;
  } else {
    while (true) {
      const expr = p.parseExpr();
      validateAst(expr);
      let alias = "";
      if (p.matchKw("AS")) {
        const ak = p.next();
        if (ak.kind !== "ID") throw new CosmosBadRequestError("Expected alias after AS");
        alias = ak.lit;
      } else if (
        p.peek().kind === "ID" &&
        !["FROM", "WHERE", "ORDER", "GROUP", "OFFSET", "JOIN"].some((kw) => p.peekKw(kw))
      ) {
        alias = p.next().lit;
      }
      projections.push({ expr, alias });
      if (p.peek().kind === ",") {
        p.next();
        continue;
      }
      break;
    }
  }

  let rootAlias = "c";
  if (p.matchKw("FROM")) {
    const rt = p.next();
    if (rt.kind !== "ID") throw new CosmosBadRequestError("Expected root alias after FROM");
    rootAlias = rt.lit;
    if (
      p.peek().kind === "ID" &&
      !["JOIN", "WHERE", "ORDER", "GROUP", "OFFSET"].some((kw) => p.peekKw(kw))
    ) {
      rootAlias = p.next().lit;
    }
  }

  const joins: Array<{ alias: string; path: SqlAst }> = [];
  while (p.matchKw("JOIN")) {
    const jt = p.next();
    if (jt.kind !== "ID" || !p.matchKw("IN")) {
      throw new CosmosBadRequestError("Expected JOIN <alias> IN <path>");
    }
    const path = p.parseExpr();
    validateAst(path);
    joins.push({ alias: jt.lit, path });
  }

  let whereAst: SqlAst | undefined;
  if (p.matchKw("WHERE")) {
    whereAst = p.parseExpr();
    validateAst(whereAst);
  }

  const orderBy: Array<{ expr: SqlAst; desc: boolean }> = [];
  if (p.matchKw("ORDER")) {
    if (!p.matchKw("BY")) throw new CosmosBadRequestError("Expected BY after ORDER");
    while (true) {
      const oe = p.parseExpr();
      validateAst(oe);
      let desc = false;
      if (p.matchKw("DESC")) desc = true;
      else p.matchKw("ASC");
      orderBy.push({ expr: oe, desc });
      if (p.peek().kind === ",") {
        p.next();
        continue;
      }
      break;
    }
  }

  let offsetN: number | undefined;
  let limitN: number | undefined;
  if (p.matchKw("OFFSET")) {
    offsetN = parseSqlNonNegativeInt(p.next(), "OFFSET");
    if (p.matchKw("LIMIT")) {
      limitN = parseSqlNonNegativeInt(p.next(), "LIMIT");
    }
  }

  if (p.peek().kind !== "EOF") {
    throw new CosmosBadRequestError(`Unexpected token '${p.peek().lit}' in SQL query`);
  }

  const envs: Record<string, unknown>[] = [];
  for (const d of docs) {
    let rowEnvs: Record<string, unknown>[] = [{ [rootAlias]: d }];
    for (const jc of joins) {
      const nextEnvs: Record<string, unknown>[] = [];
      for (const cur of rowEnvs) {
        const arr = evalAst(jc.path, cur, params);
        if (Array.isArray(arr)) {
          for (const el of arr) {
            nextEnvs.push({ ...cur, [jc.alias]: el });
          }
        }
      }
      rowEnvs = nextEnvs;
    }
    envs.push(...rowEnvs);
  }

  const filtered = envs.filter((env) => !whereAst || isTruthy(evalAst(whereAst, env, params)));

  if (orderBy.length > 0) {
    filtered.sort((a, b) => {
      for (const ob of orderBy) {
        const va = evalAst(ob.expr, a, params);
        const vb = evalAst(ob.expr, b, params);
        const cmp = compareSqlValues(va, vb);
        if (cmp !== undefined && cmp !== 0) {
          return ob.desc ? -cmp : cmp;
        }
      }
      return 0;
    });
  }

  let out: unknown[] = [];
  for (const env of filtered) {
    if (isValue && valueExpr) {
      const val = evalAst(valueExpr, env, params);
      if (val !== UNDEF) out.push(structuredClone(val));
    } else if (selectStar) {
      out.push(structuredClone(env[rootAlias]));
    } else {
      const row: Record<string, unknown> = {};
      for (let i = 0; i < projections.length; i++) {
        const proj = projections[i]!;
        const val = evalAst(proj.expr, env, params);
        if (val !== UNDEF) {
          row[projectionName(proj.expr, proj.alias, i)] = structuredClone(val);
        }
      }
      out.push(row);
    }
  }

  if (topN !== undefined) out = out.slice(0, topN);
  if (offsetN !== undefined) out = out.slice(offsetN);
  if (limitN !== undefined) out = out.slice(0, limitN);
  return out;
}

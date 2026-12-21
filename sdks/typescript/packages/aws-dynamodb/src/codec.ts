import { SchemaMode, setOwnProperty } from "@cloud-migration-bridges/core";
import { ValidationException } from "./errors.js";

export const MAX_DYNAMODB_ITEM_BYTES = 400 * 1024;
export const STRICT_RAW_FIELD = "_ddb_raw";
export const STRICT_VER_FIELD = "_ddb_schema_v";
export const DDB_META_FIELD = "_ddb_meta";

export type DynamoAttributeValue =
  | { readonly S: string }
  | { readonly N: string }
  | { readonly B: Uint8Array | string }
  | { readonly BOOL: boolean }
  | { readonly NULL: boolean }
  | { readonly L: readonly DynamoAttributeValue[] }
  | { readonly M: Readonly<Record<string, DynamoAttributeValue>> }
  | { readonly SS: readonly string[] }
  | { readonly NS: readonly string[] }
  | { readonly BS: readonly (Uint8Array | string)[] };

export type AttributeValueMap = Record<string, DynamoAttributeValue>;

const NUM_RE = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/;
const ELEN_EXP_OFFSET = 500;
const ELEN_PRECISION = 38;
const MIN_DYNAMODB_EXP = -130;
const MAX_DYNAMODB_EXP = 126;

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

export function encodeDocKeyComponent(input: string): string {
  if (isPlainSafeKey(input)) {
    return input;
  }
  return `~b64u~${Buffer.from(input, "utf8").toString("base64url")}`;
}

export function encodeOrderedStringKey(input: string): string {
  if (isPlainSafeKey(input)) {
    return input;
  }
  return `~x~${Buffer.from(input, "utf8").toString("hex")}`;
}

function complementDigits(digits: string): string {
  let out = "";
  for (let i = 0; i < digits.length; i++) {
    const c = digits.charCodeAt(i);
    out += String.fromCharCode(48 + 57 - c);
  }
  return out;
}

export function encodeElen(rawNum: string | number | bigint): string {
  const s = String(rawNum).trim();
  if (!s || !NUM_RE.test(s)) {
    throw new ValidationException(`Invalid DynamoDB number ${String(rawNum)}`);
  }
  let neg = false;
  let body = s;
  if (body.startsWith("-")) {
    neg = true;
    body = body.slice(1);
  } else if (body.startsWith("+")) {
    body = body.slice(1);
  }
  let expAdjust = 0;
  const eIdx = body.search(/[eE]/);
  if (eIdx >= 0) {
    expAdjust = Number.parseInt(body.slice(eIdx + 1), 10);
    if (Math.abs(expAdjust) > 10000) {
      throw new ValidationException(`Exponent ${expAdjust} out of ELEN range`);
    }
    body = body.slice(0, eIdx);
  }
  const dotIdx = body.indexOf(".");
  let combined = dotIdx >= 0 ? body.slice(0, dotIdx) + body.slice(dotIdx + 1) : body;
  const intLen = dotIdx >= 0 ? dotIdx : body.length;

  let leadingZeros = 0;
  while (leadingZeros < combined.length && combined[leadingZeros] === "0") {
    leadingZeros++;
  }
  if (leadingZeros === combined.length) {
    return "1";
  }
  combined = combined.slice(leadingZeros);
  let trailingZeros = 0;
  while (combined.length > trailingZeros && combined[combined.length - 1 - trailingZeros] === "0") {
    trailingZeros++;
  }
  const sigDigits = combined.slice(0, combined.length - trailingZeros);
  if (sigDigits.length > ELEN_PRECISION) {
    throw new ValidationException(`Number exceeds ${ELEN_PRECISION} significant digits: ${s}`);
  }
  const exp = intLen - leadingZeros + expAdjust;
  if (exp < MIN_DYNAMODB_EXP || exp > MAX_DYNAMODB_EXP + 1) {
    throw new ValidationException(`Exponent ${exp} out of DynamoDB range`);
  }
  const shiftedExp = exp + ELEN_EXP_OFFSET;
  if (shiftedExp < 0 || shiftedExp > 999) {
    throw new ValidationException(`Exponent ${exp} out of ELEN range`);
  }
  if (!neg) {
    return `2${String(shiftedExp).padStart(3, "0")}${sigDigits}`;
  }
  const compExp = 999 - shiftedExp;
  return `0${String(compExp).padStart(3, "0")}${complementDigits(sigDigits)}~`;
}

const BASE64_RE = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

export function bytesFromValue(val: unknown): Uint8Array {
  if (val instanceof Uint8Array) {
    return val;
  }
  if (typeof val !== "string" || !BASE64_RE.test(val)) {
    throw new ValidationException("Binary AttributeValue must be a Uint8Array or valid base64 string");
  }
  return new Uint8Array(Buffer.from(val, "base64"));
}

function isPlainObject(val: unknown): val is Record<string, unknown> {
  return val !== null && typeof val === "object" && !Array.isArray(val) && !(val instanceof Uint8Array);
}

function avByteSize(av: DynamoAttributeValue): number {
  if (!isPlainObject(av)) {
    throw new ValidationException("AttributeValue must be a plain object");
  }
  const keys = Object.keys(av);
  if (keys.length !== 1) {
    throw new ValidationException(`AttributeValue must contain exactly 1 key, got ${keys.join(",")}`);
  }
  const obj = av as Record<string, unknown>;
  if ("S" in obj) {
    if (typeof obj["S"] !== "string") {
      throw new ValidationException("AttributeValue 'S' must be a string");
    }
    return Buffer.byteLength(obj["S"], "utf8");
  }
  if ("N" in obj) {
    if (typeof obj["N"] !== "string" || !NUM_RE.test(obj["N"].trim())) {
      throw new ValidationException("AttributeValue 'N' must be a valid number string");
    }
    return Buffer.byteLength(obj["N"], "utf8");
  }
  if ("B" in obj) return bytesFromValue(obj["B"]).byteLength;
  if ("BOOL" in obj) {
    if (typeof obj["BOOL"] !== "boolean") {
      throw new ValidationException("AttributeValue 'BOOL' must be a boolean");
    }
    return 1;
  }
  if ("NULL" in obj) {
    if (obj["NULL"] !== true) {
      throw new ValidationException("NULL attribute value cannot be false");
    }
    return 1;
  }
  if ("L" in obj) {
    const arr = obj["L"];
    if (!Array.isArray(arr)) {
      throw new ValidationException("AttributeValue 'L' must be an array");
    }
    return 3 + arr.reduce((acc, el) => acc + 1 + avByteSize(el as DynamoAttributeValue), 0);
  }
  if ("M" in obj) {
    const m = obj["M"];
    if (!isPlainObject(m)) {
      throw new ValidationException("AttributeValue 'M' must be a plain object");
    }
    return (
      3 +
      Object.entries(m).reduce(
        (acc, [k, v]) => acc + Buffer.byteLength(k, "utf8") + avByteSize(v as DynamoAttributeValue),
        0,
      )
    );
  }
  if ("SS" in obj) {
    const ss = obj["SS"];
    if (!Array.isArray(ss) || ss.length === 0) {
      throw new ValidationException("An AttributeValue of type SS must be a non-empty array");
    }
    if (!ss.every((s) => typeof s === "string")) {
      throw new ValidationException("An AttributeValue of type SS must contain only strings");
    }
    return ss.reduce((acc, s) => acc + Buffer.byteLength(s, "utf8"), 0);
  }
  if ("NS" in obj) {
    const ns = obj["NS"];
    if (!Array.isArray(ns) || ns.length === 0) {
      throw new ValidationException("An AttributeValue of type NS must be a non-empty array");
    }
    if (!ns.every((n) => typeof n === "string" && NUM_RE.test(n.trim()))) {
      throw new ValidationException("An AttributeValue of type NS must contain only valid number strings");
    }
    return ns.reduce((acc, n) => acc + Buffer.byteLength(n, "utf8"), 0);
  }
  if ("BS" in obj) {
    const bs = obj["BS"];
    if (!Array.isArray(bs) || bs.length === 0) {
      throw new ValidationException("An AttributeValue of type BS must be a non-empty array");
    }
    return bs.reduce((acc, b) => acc + bytesFromValue(b).byteLength, 0);
  }
  throw new ValidationException(`Unsupported AttributeValue keys: ${keys.join(",")}`);
}

export function isReservedAttributeName(name: string): boolean {
  return (
    name === DDB_META_FIELD ||
    name === STRICT_RAW_FIELD ||
    name === STRICT_VER_FIELD ||
    name.startsWith("_bridge_")
  );
}

export function validateTypedItem(item: AttributeValueMap, strictItemLimit = true): number {
  if (!isPlainObject(item)) {
    throw new ValidationException("Item must be a plain object");
  }
  let total = 0;
  for (const [k, v] of Object.entries(item)) {
    if (k === "") {
      throw new ValidationException("Attribute name cannot be empty");
    }
    if (isReservedAttributeName(k)) {
      throw new ValidationException(`Attribute name '${k}' is reserved for internal bridge metadata`);
    }
    total += Buffer.byteLength(k, "utf8") + avByteSize(v);
  }
  if (strictItemLimit && total > MAX_DYNAMODB_ITEM_BYTES) {
    throw new ValidationException(
      `Item size ${total} bytes exceeds maximum allowed ${MAX_DYNAMODB_ITEM_BYTES} bytes`,
    );
  }
  return total;
}

export function formatFloatGoG(val: number): string {
  if (Number.isNaN(val)) return "NaN";
  if (!Number.isFinite(val)) return val > 0 ? "+Inf" : "-Inf";
  if (val === 0) return "0";
  const neg = val < 0;
  const s = String(Math.abs(val));
  const eIdx = s.search(/[eE]/);
  let expAdjust = 0;
  let mantissa = s;
  if (eIdx >= 0) {
    expAdjust = Number.parseInt(s.slice(eIdx + 1), 10);
    mantissa = s.slice(0, eIdx);
  }
  const dotIdx = mantissa.indexOf(".");
  const intLen = dotIdx >= 0 ? dotIdx : mantissa.length;
  const combined = dotIdx >= 0 ? mantissa.slice(0, dotIdx) + mantissa.slice(dotIdx + 1) : mantissa;
  let lead = 0;
  while (lead < combined.length && combined[lead] === "0") {
    lead++;
  }
  const exp = expAdjust + intLen - lead - 1;
  let end = combined.length;
  while (end > lead && combined[end - 1] === "0") {
    end--;
  }
  const digits = combined.slice(lead, end);
  const sign = neg ? "-" : "";
  if (exp < -4 || exp >= 6) {
    const mant = digits.length === 1 ? digits : `${digits[0]}.${digits.slice(1)}`;
    const expSign = exp >= 0 ? "+" : "-";
    const expStr = String(Math.abs(exp)).padStart(2, "0");
    return `${sign}${mant}e${expSign}${expStr}`;
  }
  if (exp < 0) {
    return `${sign}0.${"0".repeat(-exp - 1)}${digits}`;
  }
  if (exp + 1 >= digits.length) {
    return `${sign}${digits}${"0".repeat(exp + 1 - digits.length)}`;
  }
  return `${sign}${digits.slice(0, exp + 1)}.${digits.slice(exp + 1)}`;
}

function formatNativeNumber(val: number | bigint): string {
  if (typeof val === "bigint") return val.toString();
  if (Number.isSafeInteger(val)) return String(val);
  return formatFloatGoG(val);
}

function encodeNativeNumber(raw: string): number | string | undefined {
  if (/^-?(?:0|[1-9]\d*)$/.test(raw)) {
    const n = Number(raw);
    if (Number.isSafeInteger(n) && String(n) === raw) {
      return n;
    }
  }
  if (/[.eE]/.test(raw)) {
    const f = Number(raw);
    if (Number.isFinite(f) && !Number.isSafeInteger(f) && formatFloatGoG(f) === raw) {
      return f;
    }
  }
  return undefined;
}

function dedupNumericStrings(values: readonly string[]): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of values) {
    let key: string;
    try {
      key = encodeElen(raw);
    } catch {
      key = raw;
    }
    if (!seen.has(key)) {
      seen.add(key);
      out.push(raw);
    }
  }
  return out;
}

function dedupBuffers(values: readonly Buffer[]): Buffer[] {
  const seen = new Set<string>();
  const out: Buffer[] = [];
  for (const buf of values) {
    const key = buf.toString("base64");
    if (!seen.has(key)) {
      seen.add(key);
      out.push(buf);
    }
  }
  return out;
}

function nsExactMatchesLive(exact: readonly string[], liveNums: readonly string[], liveIsStr: readonly boolean[]): boolean {
  if (exact.length === 0 || exact.length !== liveNums.length) {
    return false;
  }
  for (let i = 0; i < exact.length; i++) {
    const ex = exact[i]!;
    const lv = liveNums[i]!;
    if (liveIsStr[i]) {
      if (lv !== ex) return false;
      continue;
    }
    try {
      if (encodeElen(ex) !== encodeElen(lv)) return false;
    } catch {
      return false;
    }
  }
  return true;
}

function extractNumberSet(val: unknown): { nums: string[]; isStr: boolean[] } | undefined {
  if (!Array.isArray(val) || val.length === 0) {
    return undefined;
  }
  const nums: string[] = [];
  const isStr: boolean[] = [];
  for (const el of val) {
    if (typeof el === "number") {
      if (!Number.isFinite(el)) return undefined;
      nums.push(formatNativeNumber(el));
      isStr.push(false);
    } else if (typeof el === "bigint") {
      nums.push(el.toString());
      isStr.push(false);
    } else if (typeof el === "string") {
      if (!NUM_RE.test(el.trim())) return undefined;
      nums.push(el);
      isStr.push(true);
    } else {
      return undefined;
    }
  }
  return { nums, isStr };
}

interface BilingualMetaCollector {
  readonly sets: Record<string, string>;
  readonly bigNums: Record<string, string>;
  readonly nsExact: Record<string, string[]>;
}

export function escapeMetaPathSegment(seg: string): string {
  return seg
    .replaceAll("~", "~0")
    .replaceAll(".", "~1")
    .replaceAll("[", "~2")
    .replaceAll("]", "~3");
}

function avToNative(path: string, av: DynamoAttributeValue, meta: BilingualMetaCollector): unknown {
  const obj = av as Record<string, unknown>;
  if ("S" in obj) return String(obj["S"]);
  if ("N" in obj) {
    const raw = String(obj["N"]);
    const native = encodeNativeNumber(raw);
    if (native !== undefined) {
      return native;
    }
    setOwnProperty(meta.bigNums, path, raw);
    return raw;
  }
  if ("B" in obj) return Buffer.from(bytesFromValue(obj["B"] as Uint8Array | string));
  if ("BOOL" in obj) return Boolean(obj["BOOL"]);
  if ("NULL" in obj) return null;
  if ("L" in obj) {
    const arr = obj["L"] as readonly DynamoAttributeValue[];
    return arr.map((el, idx) => avToNative(`${path}[${idx}]`, el, meta));
  }
  if ("M" in obj) {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(obj["M"] as Record<string, DynamoAttributeValue>)) {
      setOwnProperty(out, k, avToNative(`${path}.${escapeMetaPathSegment(k)}`, v, meta));
    }
    return out;
  }
  if ("SS" in obj) {
    setOwnProperty(meta.sets, path, "SS");
    return Array.from(new Set((obj["SS"] as string[]).map(String))).sort();
  }
  if ("NS" in obj) {
    setOwnProperty(meta.sets, path, "NS");
    const dedup = dedupNumericStrings((obj["NS"] as string[]).map(String));
    setOwnProperty(meta.nsExact, path, dedup);
    return dedup.map((raw) => encodeNativeNumber(raw) ?? raw);
  }
  if ("BS" in obj) {
    setOwnProperty(meta.sets, path, "BS");
    return dedupBuffers((obj["BS"] as (Uint8Array | string)[]).map((b) => Buffer.from(bytesFromValue(b))));
  }
  throw new ValidationException("Unsupported AttributeValue");
}

interface BilingualMetaRead {
  readonly sets: Record<string, string>;
  readonly bigNums: Record<string, string>;
  readonly nsExact: Record<string, string[]>;
}

function nativeToAv(path: string, val: unknown, meta?: BilingualMetaRead): DynamoAttributeValue {
  const setType =
    meta && Object.prototype.hasOwnProperty.call(meta.sets, path) ? meta.sets[path] : undefined;
  if (setType === "SS") {
    if (Array.isArray(val) && val.length > 0 && val.every((x) => typeof x === "string")) {
      return { SS: Array.from(new Set(val as string[])).sort() };
    }
  } else if (setType === "NS") {
    const extracted = extractNumberSet(val);
    if (extracted !== undefined) {
      const exact =
        meta && Object.prototype.hasOwnProperty.call(meta.nsExact, path)
          ? meta.nsExact[path]
          : undefined;
      if (exact && nsExactMatchesLive(exact, extracted.nums, extracted.isStr)) {
        return { NS: dedupNumericStrings(exact) };
      }
      return { NS: dedupNumericStrings(extracted.nums) };
    }
  } else if (setType === "BS") {
    if (Array.isArray(val) && val.length > 0 && val.every((x) => x instanceof Uint8Array)) {
      const dedup = dedupBuffers((val as Uint8Array[]).map((b) => Buffer.from(b)));
      return {
        BS: dedup.map((b) => b.toString("base64")),
      };
    }
  }
  const exactBig =
    meta && Object.prototype.hasOwnProperty.call(meta.bigNums, path)
      ? meta.bigNums[path]
      : undefined;
  if (exactBig !== undefined && typeof val === "string" && val === exactBig) {
    return { N: exactBig };
  }

  if (val === null || val === undefined) return { NULL: true };
  if (typeof val === "boolean") return { BOOL: val };
  if (typeof val === "number" || typeof val === "bigint") return { N: formatNativeNumber(val) };
  if (val instanceof Uint8Array) return { B: Buffer.from(val).toString("base64") };
  if (typeof val === "string") return { S: val };
  if (val instanceof Set) {
    const entries = Array.from(val);
    if (entries.every((x) => typeof x === "number" || typeof x === "bigint")) {
      return { NS: entries.map(String) };
    }
    if (entries.every((x) => x instanceof Uint8Array)) {
      return { BS: entries.map((x) => Buffer.from(x as Uint8Array).toString("base64")) };
    }
    return { SS: entries.map(String).sort() };
  }
  if (Array.isArray(val)) {
    return { L: val.map((v, idx) => nativeToAv(`${path}[${idx}]`, v, meta)) };
  }
  if (typeof val === "object") {
    const m: AttributeValueMap = {};
    for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
      setOwnProperty(m, k, nativeToAv(`${path}.${escapeMetaPathSegment(k)}`, v, meta));
    }
    return { M: m };
  }
  return { S: String(val) };
}

function canonicalStrictJson(item: AttributeValueMap): string {
  const norm = (val: unknown): unknown => {
    if (val instanceof Uint8Array) {
      return Buffer.from(val).toString("base64");
    }
    if (Array.isArray(val)) return val.map(norm);
    if (val && typeof val === "object") {
      const sorted: Record<string, unknown> = {};
      for (const k of Object.keys(val).sort()) {
        setOwnProperty(sorted, k, norm((val as Record<string, unknown>)[k]));
      }
      return sorted;
    }
    return val;
  };
  return JSON.stringify(norm(item));
}

export function itemToDocumentFields(
  item: AttributeValueMap,
  schemaMode: SchemaMode = SchemaMode.BILINGUAL_NATIVE,
  strictItemLimit = true,
): Record<string, unknown> {
  validateTypedItem(item, strictItemLimit);
  if (schemaMode === SchemaMode.STRICT_ENVELOPE) {
    const fields: Record<string, unknown> = {
      [STRICT_RAW_FIELD]: canonicalStrictJson(item),
      [STRICT_VER_FIELD]: 1,
    };
    for (const k of ["PK", "SK"] as const) {
      const av = item[k] as Record<string, unknown> | undefined;
      if (av) {
        if (typeof av["S"] === "string") fields[k] = av["S"];
        else if (typeof av["N"] === "string") fields[k] = av["N"];
      }
    }
    return fields;
  }

  const meta: BilingualMetaCollector = { sets: {}, bigNums: {}, nsExact: {} };
  const fields: Record<string, unknown> = {};
  for (const [k, av] of Object.entries(item)) {
    setOwnProperty(fields, k, avToNative(escapeMetaPathSegment(k), av, meta));
  }
  const metaOut: Record<string, unknown> = {};
  if (Object.keys(meta.sets).length > 0) metaOut["sets"] = meta.sets;
  if (Object.keys(meta.bigNums).length > 0) metaOut["big_nums"] = meta.bigNums;
  if (Object.keys(meta.nsExact).length > 0) metaOut["ns_exact"] = meta.nsExact;
  if (Object.keys(metaOut).length > 0) {
    fields[DDB_META_FIELD] = metaOut;
  }
  return fields;
}

export function documentFieldsToItem(
  fields: Record<string, unknown>,
): AttributeValueMap {
  if (typeof fields[STRICT_RAW_FIELD] === "string") {
    return JSON.parse(fields[STRICT_RAW_FIELD]) as AttributeValueMap;
  }
  const rawMeta = fields[DDB_META_FIELD] as Record<string, unknown> | undefined;
  const meta: BilingualMetaRead = {
    sets: (rawMeta?.["sets"] as Record<string, string> | undefined) ?? {},
    bigNums: (rawMeta?.["big_nums"] as Record<string, string> | undefined) ?? {},
    nsExact: (rawMeta?.["ns_exact"] as Record<string, string[]> | undefined) ?? {},
  };
  const out: AttributeValueMap = {};
  for (const [k, v] of Object.entries(fields)) {
    if (
      k === DDB_META_FIELD ||
      k === STRICT_RAW_FIELD ||
      k === STRICT_VER_FIELD ||
      k.startsWith("_bridge_")
    ) {
      continue;
    }
    setOwnProperty(out, k, nativeToAv(escapeMetaPathSegment(k), v, meta));
  }
  return out;
}

export function marshalDocumentItem(plain: Record<string, unknown>): AttributeValueMap {
  const out: AttributeValueMap = {};
  for (const [k, v] of Object.entries(plain)) {
    setOwnProperty(out, k, nativeToAv(escapeMetaPathSegment(k), v));
  }
  return out;
}

function unmarshalAv(av: DynamoAttributeValue): unknown {
  const obj = av as Record<string, unknown>;
  if ("S" in obj) return String(obj["S"]);
  if ("N" in obj) {
    const raw = String(obj["N"]);
    if (/^-?(?:0|[1-9]\d*)$/.test(raw)) {
      const n = Number(raw);
      if (Number.isSafeInteger(n) && String(n) === raw) {
        return n;
      }
    }
    const f = Number(raw);
    return Number.isFinite(f) ? f : raw;
  }
  if ("B" in obj) return Buffer.from(bytesFromValue(obj["B"] as Uint8Array | string));
  if ("BOOL" in obj) return Boolean(obj["BOOL"]);
  if ("NULL" in obj) return null;
  if ("L" in obj) return (obj["L"] as readonly DynamoAttributeValue[]).map(unmarshalAv);
  if ("M" in obj) {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(obj["M"] as Record<string, DynamoAttributeValue>)) {
      setOwnProperty(out, k, unmarshalAv(v));
    }
    return out;
  }
  if ("SS" in obj) return new Set((obj["SS"] as string[]).map(String));
  if ("NS" in obj) return new Set((obj["NS"] as string[]).map((x) => Number(x)));
  if ("BS" in obj) return new Set((obj["BS"] as (Uint8Array | string)[]).map((b) => Buffer.from(bytesFromValue(b))));
  return undefined;
}

export function unmarshalTypedItem(item: AttributeValueMap): Record<string, unknown> {
  validateTypedItem(item, false);
  const out: Record<string, unknown> = {};
  for (const [k, av] of Object.entries(item)) {
    setOwnProperty(out, k, unmarshalAv(av));
  }
  return out;
}

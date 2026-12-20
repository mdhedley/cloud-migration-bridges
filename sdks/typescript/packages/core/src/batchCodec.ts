import { Buffer } from "node:buffer";

export const MAX_NESTING_DEPTH = 128;
export const WIRE_VERSION = 0x01;

export const ValueKind = {
  Null: 0x00,
  Bool: 0x01,
  Int64: 0x02,
  Uint64: 0x03,
  Float64: 0x04,
  String: 0x05,
  Bytes: 0x06,
  RawJSON: 0x07,
  Array: 0x08,
  Object: 0x09,
} as const;

export type ValueKind = (typeof ValueKind)[keyof typeof ValueKind];

export const SelectKind = {
  FullDoc: 0,
  Projected: 1,
  Scalar: 2,
  Aggregate: 3,
  Value: 4,
} as const;

export type SelectKind = (typeof SelectKind)[keyof typeof SelectKind];

export interface BatchField {
  readonly key: string;
  readonly value: BatchValue;
}

export type BatchValue =
  | { readonly kind: typeof ValueKind.Null }
  | { readonly kind: typeof ValueKind.Bool; readonly value: boolean }
  | { readonly kind: typeof ValueKind.Int64; readonly value: bigint }
  | { readonly kind: typeof ValueKind.Uint64; readonly value: bigint }
  | { readonly kind: typeof ValueKind.Float64; readonly value: number }
  | { readonly kind: typeof ValueKind.String; readonly value: string }
  | { readonly kind: typeof ValueKind.Bytes; readonly value: Uint8Array }
  | { readonly kind: typeof ValueKind.RawJSON; readonly value: Uint8Array }
  | { readonly kind: typeof ValueKind.Array; readonly value: readonly BatchValue[] }
  | { readonly kind: typeof ValueKind.Object; readonly value: readonly BatchField[] };

export class RawJsonValue {
  readonly bytes: Uint8Array;

  constructor(input: string | Uint8Array) {
    this.bytes = typeof input === "string" ? Buffer.from(input, "utf8") : input;
  }

  toString(): string {
    return Buffer.from(this.bytes).toString("utf8");
  }
}

export function rawJson(input: string | Uint8Array): RawJsonValue {
  return new RawJsonValue(input);
}

export function batchNull(): BatchValue {
  return { kind: ValueKind.Null };
}
export function batchBool(value: boolean): BatchValue {
  return { kind: ValueKind.Bool, value };
}
export function batchInt64(value: bigint | number): BatchValue {
  return { kind: ValueKind.Int64, value: typeof value === "bigint" ? value : BigInt(Math.trunc(value)) };
}
export function batchUint64(value: bigint | number): BatchValue {
  return { kind: ValueKind.Uint64, value: typeof value === "bigint" ? value : BigInt(Math.trunc(value)) };
}
export function batchFloat64(value: number): BatchValue {
  return { kind: ValueKind.Float64, value };
}
export function batchString(value: string): BatchValue {
  return { kind: ValueKind.String, value };
}
export function batchBytes(value: Uint8Array): BatchValue {
  return { kind: ValueKind.Bytes, value };
}
export function batchRawJson(value: string | Uint8Array): BatchValue {
  return {
    kind: ValueKind.RawJSON,
    value: typeof value === "string" ? Buffer.from(value, "utf8") : value,
  };
}
export function batchArray(value: readonly BatchValue[]): BatchValue {
  return { kind: ValueKind.Array, value };
}
export function batchObject(value: readonly BatchField[] | Readonly<Record<string, BatchValue>>): BatchValue {
  if (Array.isArray(value)) {
    return { kind: ValueKind.Object, value };
  }
  const fields: BatchField[] = [];
  for (const [k, v] of Object.entries(value)) {
    fields.push({ key: k, value: v });
  }
  return { kind: ValueKind.Object, value: fields };
}

export function batchObjectGet(v: BatchValue, key: string): BatchValue | undefined {
  if (v.kind !== ValueKind.Object) return undefined;
  for (const f of v.value) {
    if (f.key === key) return f.value;
  }
  return undefined;
}

const MAX_SAFE_BIGINT = 9007199254740991n;
const MIN_SAFE_BIGINT = -9007199254740991n;
const MIN_INT64_BIGINT = -9223372036854775808n;
const MAX_INT64_BIGINT = 9223372036854775807n;
const MAX_UINT64_BIGINT = 18446744073709551615n;

export function parseJsonLossless(raw: string): unknown {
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
      if (bi >= MIN_INT64_BIGINT && bi <= MAX_UINT64_BIGINT) {
        return bi;
      }
    }
    return val;
  });
}

export function stringifyJsonLossless(val: unknown, sortKeys = false): string {
  if (val === null) return "null";
  if (typeof val === "bigint") return val.toString();
  if (typeof val === "number") return Number.isFinite(val) ? String(val) : "null";
  if (typeof val === "boolean" || typeof val === "string") return JSON.stringify(val);
  if (val instanceof RawJsonValue) return val.toString();
  if (val instanceof Uint8Array) return JSON.stringify(Buffer.from(val).toString("base64"));
  if (Array.isArray(val)) {
    return (
      "[" +
      val
        .map((item) => (item === undefined ? "null" : stringifyJsonLossless(item, sortKeys)))
        .join(",") +
      "]"
    );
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
      entries.map(([k, v]) => `${JSON.stringify(k)}:${stringifyJsonLossless(v, sortKeys)}`).join(",") +
      "}"
    );
  }
  return "null";
}

export function jsToBatchValue(val: unknown, depth = 0): BatchValue {
  if (depth > MAX_NESTING_DEPTH) {
    throw new Error("batchcodec: maximum nesting depth exceeded");
  }
  if (val === null || val === undefined) {
    return batchNull();
  }
  if (val instanceof RawJsonValue) {
    return { kind: ValueKind.RawJSON, value: val.bytes };
  }
  if (typeof val === "boolean") {
    return batchBool(val);
  }
  if (typeof val === "bigint") {
    if (val >= MIN_INT64_BIGINT && val <= MAX_INT64_BIGINT) {
      return { kind: ValueKind.Int64, value: val };
    }
    if (val >= 0n && val <= MAX_UINT64_BIGINT) {
      return { kind: ValueKind.Uint64, value: val };
    }
    return batchRawJson(val.toString());
  }
  if (typeof val === "number") {
    if (Number.isInteger(val) && Number.isSafeInteger(val) && !Object.is(val, -0)) {
      return { kind: ValueKind.Int64, value: BigInt(val) };
    }
    return { kind: ValueKind.Float64, value: val };
  }
  if (typeof val === "string") {
    return { kind: ValueKind.String, value: val };
  }
  if (val instanceof Uint8Array) {
    return { kind: ValueKind.Bytes, value: val };
  }
  if (val instanceof Date) {
    return { kind: ValueKind.String, value: val.toISOString() };
  }
  if (val instanceof Set) {
    const arr: BatchValue[] = [];
    for (const item of val) {
      arr.push(jsToBatchValue(item, depth + 1));
    }
    return { kind: ValueKind.Array, value: arr };
  }
  if (Array.isArray(val)) {
    const arr = new Array<BatchValue>(val.length);
    for (let i = 0; i < val.length; i++) {
      arr[i] = jsToBatchValue(val[i], depth + 1);
    }
    return { kind: ValueKind.Array, value: arr };
  }
  if (typeof val === "object") {
    const obj = val as Record<string, unknown>;
    const fields: BatchField[] = [];
    for (const [k, v] of Object.entries(obj)) {
      if (v === undefined) continue;
      fields.push({ key: k, value: jsToBatchValue(v, depth + 1) });
    }
    return { kind: ValueKind.Object, value: fields };
  }
  throw new Error(`batchcodec: unsupported value type ${typeof val}`);
}

export function setOwnProperty<V>(obj: Record<string, V>, key: string, val: V): void {
  if (key === "__proto__") {
    Object.defineProperty(obj, key, {
      value: val,
      enumerable: true,
      configurable: true,
      writable: true,
    });
  } else {
    obj[key] = val;
  }
}

export function batchValueToJs(val: BatchValue, depth = 0): unknown {
  if (depth > MAX_NESTING_DEPTH) {
    throw new Error("batchcodec: maximum nesting depth exceeded");
  }
  switch (val.kind) {
    case ValueKind.Null:
      return null;
    case ValueKind.Bool:
      return val.value;
    case ValueKind.Int64:
      if (val.value >= MIN_SAFE_BIGINT && val.value <= MAX_SAFE_BIGINT) {
        return Number(val.value);
      }
      return val.value;
    case ValueKind.Uint64:
      if (val.value <= MAX_SAFE_BIGINT) {
        return Number(val.value);
      }
      return val.value;
    case ValueKind.Float64:
      return val.value;
    case ValueKind.String:
      return val.value;
    case ValueKind.Bytes:
      return Buffer.from(val.value);
    case ValueKind.RawJSON:
      return parseJsonLossless(Buffer.from(val.value).toString("utf8"));
    case ValueKind.Array:
      return val.value.map((el) => batchValueToJs(el, depth + 1));
    case ValueKind.Object: {
      const out: Record<string, unknown> = {};
      for (const f of val.value) {
        setOwnProperty(out, f.key, batchValueToJs(f.value, depth + 1));
      }
      return out;
    }
  }
}

const textDecoder = new TextDecoder("utf-8");
const textEncoder = new TextEncoder();

class ByteWriter {
  private buf: Uint8Array;
  private view: DataView;
  private pos = 0;

  constructor(initialCapacity = 4096) {
    this.buf = new Uint8Array(initialCapacity);
    this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
  }

  reset(): void {
    this.pos = 0;
  }

  private ensure(extra: number): void {
    const needed = this.pos + extra;
    if (needed <= this.buf.byteLength) return;
    let nextCap = this.buf.byteLength * 2;
    while (nextCap < needed) {
      nextCap *= 2;
    }
    const next = new Uint8Array(nextCap);
    next.set(this.buf.subarray(0, this.pos), 0);
    this.buf = next;
    this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
  }

  writeByte(b: number): void {
    this.ensure(1);
    this.buf[this.pos++] = b & 0xff;
  }

  writeBytesRaw(bytes: Uint8Array): void {
    if (bytes.byteLength === 0) return;
    this.ensure(bytes.byteLength);
    this.buf.set(bytes, this.pos);
    this.pos += bytes.byteLength;
  }

  writeUvarint(n: number): void {
    let v = n >>> 0;
    while (v >= 0x80) {
      this.writeByte((v & 0x7f) | 0x80);
      v >>>= 7;
    }
    this.writeByte(v);
  }

  writeUint32LE(n: number): void {
    this.ensure(4);
    this.view.setUint32(this.pos, n >>> 0, true);
    this.pos += 4;
  }

  writeInt32LE(n: number): void {
    this.ensure(4);
    this.view.setInt32(this.pos, n | 0, true);
    this.pos += 4;
  }

  writeInt64LE(n: bigint): void {
    this.ensure(8);
    this.view.setBigInt64(this.pos, n, true);
    this.pos += 8;
  }

  writeUint64LE(n: bigint): void {
    this.ensure(8);
    this.view.setBigUint64(this.pos, n, true);
    this.pos += 8;
  }

  writeFloat64LE(n: number): void {
    this.ensure(8);
    this.view.setFloat64(this.pos, n, true);
    this.pos += 8;
  }

  writeInt64SafeNumLE(n: number): void {
    this.ensure(8);
    const lo = n | 0;
    const hi = Math.floor(n / 4294967296) | 0;
    const p = this.pos;
    this.buf[p] = lo & 0xff;
    this.buf[p + 1] = (lo >>> 8) & 0xff;
    this.buf[p + 2] = (lo >>> 16) & 0xff;
    this.buf[p + 3] = (lo >>> 24) & 0xff;
    this.buf[p + 4] = hi & 0xff;
    this.buf[p + 5] = (hi >>> 8) & 0xff;
    this.buf[p + 6] = (hi >>> 16) & 0xff;
    this.buf[p + 7] = (hi >>> 24) & 0xff;
    this.pos = p + 8;
  }

  writeString(s: string): void {
    const slen = s.length;
    if (slen === 0) {
      this.writeByte(0);
      return;
    }
    // Fast ASCII check: avoids Buffer.byteLength + TextEncoder.encodeInto + subarray
    let isAscii = true;
    for (let i = 0; i < slen; i++) {
      if (s.charCodeAt(i) >= 0x80) {
        isAscii = false;
        break;
      }
    }
    if (isAscii) {
      this.writeUvarint(slen);
      this.ensure(slen);
      const buf = this.buf;
      let p = this.pos;
      for (let i = 0; i < slen; i++) {
        buf[p++] = s.charCodeAt(i);
      }
      this.pos = p;
      return;
    }
    const byteLen = Buffer.byteLength(s, "utf8");
    this.writeUvarint(byteLen);
    this.ensure(byteLen);
    textEncoder.encodeInto(s, this.buf.subarray(this.pos, this.pos + byteLen));
    this.pos += byteLen;
  }

  finish(): Uint8Array {
    return this.buf.subarray(0, this.pos);
  }
}

const sharedWriter = new ByteWriter(8192);

function appendJsDirectly(w: ByteWriter, val: unknown, depth: number): void {
  if (depth > MAX_NESTING_DEPTH) {
    throw new Error("batchcodec: maximum nesting depth exceeded");
  }
  if (val === null || val === undefined) {
    w.writeByte(ValueKind.Null);
    return;
  }
  const t = typeof val;
  if (t === "string") {
    w.writeByte(ValueKind.String);
    w.writeString(val as string);
    return;
  }
  if (t === "number") {
    const n = val as number;
    if (Number.isInteger(n) && Number.isSafeInteger(n) && !Object.is(n, -0)) {
      w.writeByte(ValueKind.Int64);
      w.writeInt64SafeNumLE(n);
    } else {
      w.writeByte(ValueKind.Float64);
      w.writeFloat64LE(n);
    }
    return;
  }
  if (t === "boolean") {
    w.writeByte(ValueKind.Bool);
    w.writeByte(val ? 1 : 0);
    return;
  }
  if (t === "bigint") {
    const b = val as bigint;
    if (b >= MIN_INT64_BIGINT && b <= MAX_INT64_BIGINT) {
      w.writeByte(ValueKind.Int64);
      w.writeInt64LE(b);
    } else if (b >= 0n && b <= MAX_UINT64_BIGINT) {
      w.writeByte(ValueKind.Uint64);
      w.writeUint64LE(b);
    } else {
      w.writeByte(ValueKind.RawJSON);
      const raw = Buffer.from(b.toString(), "utf8");
      w.writeUvarint(raw.byteLength);
      w.writeBytesRaw(raw);
    }
    return;
  }
  if (val instanceof RawJsonValue) {
    w.writeByte(ValueKind.RawJSON);
    w.writeUvarint(val.bytes.byteLength);
    w.writeBytesRaw(val.bytes);
    return;
  }
  if (val instanceof Uint8Array) {
    w.writeByte(ValueKind.Bytes);
    w.writeUvarint(val.byteLength);
    w.writeBytesRaw(val);
    return;
  }
  if (val instanceof Date) {
    w.writeByte(ValueKind.String);
    w.writeString(val.toISOString());
    return;
  }
  if (Array.isArray(val)) {
    w.writeByte(ValueKind.Array);
    w.writeUvarint(val.length);
    for (let i = 0; i < val.length; i++) {
      appendJsDirectly(w, val[i], depth + 1);
    }
    return;
  }
  if (val instanceof Set) {
    w.writeByte(ValueKind.Array);
    w.writeUvarint(val.size);
    for (const item of val) {
      appendJsDirectly(w, item, depth + 1);
    }
    return;
  }
  if (t === "object") {
    const obj = val as Record<string, unknown>;
    let count = 0;
    for (const k in obj) {
      if (Object.prototype.hasOwnProperty.call(obj, k) && obj[k] !== undefined) {
        count++;
      }
    }
    w.writeByte(ValueKind.Object);
    w.writeUvarint(count);
    for (const k in obj) {
      if (!Object.prototype.hasOwnProperty.call(obj, k)) continue;
      const v = obj[k];
      if (v === undefined) continue;
      w.writeString(k);
      appendJsDirectly(w, v, depth + 1);
    }
    return;
  }
  throw new Error(`batchcodec: unsupported value type ${t}`);
}

export function encodeJsValueShared(val: unknown): Uint8Array {
  sharedWriter.reset();
  appendJsDirectly(sharedWriter, val, 0);
  return sharedWriter.finish();
}

function appendValueToWriter(w: ByteWriter, v: BatchValue, depth: number): void {
  if (depth > MAX_NESTING_DEPTH) {
    throw new Error("batchcodec: maximum nesting depth exceeded");
  }
  switch (v.kind) {
    case ValueKind.Null:
      w.writeByte(ValueKind.Null);
      return;
    case ValueKind.Bool:
      w.writeByte(ValueKind.Bool);
      w.writeByte(v.value ? 1 : 0);
      return;
    case ValueKind.Int64:
      w.writeByte(ValueKind.Int64);
      w.writeInt64LE(v.value);
      return;
    case ValueKind.Uint64:
      w.writeByte(ValueKind.Uint64);
      w.writeUint64LE(v.value);
      return;
    case ValueKind.Float64:
      w.writeByte(ValueKind.Float64);
      w.writeFloat64LE(v.value);
      return;
    case ValueKind.String:
      w.writeByte(ValueKind.String);
      w.writeString(v.value);
      return;
    case ValueKind.Bytes:
      w.writeByte(ValueKind.Bytes);
      w.writeUvarint(v.value.byteLength);
      w.writeBytesRaw(v.value);
      return;
    case ValueKind.RawJSON:
      w.writeByte(ValueKind.RawJSON);
      w.writeUvarint(v.value.byteLength);
      w.writeBytesRaw(v.value);
      return;
    case ValueKind.Array:
      w.writeByte(ValueKind.Array);
      w.writeUvarint(v.value.length);
      for (const el of v.value) {
        appendValueToWriter(w, el, depth + 1);
      }
      return;
    case ValueKind.Object:
      w.writeByte(ValueKind.Object);
      w.writeUvarint(v.value.length);
      for (const f of v.value) {
        w.writeString(f.key);
        appendValueToWriter(w, f.value, depth + 1);
      }
      return;
  }
}

class ByteReader {
  private view: DataView | null = null;
  pos: number;
  private readonly end: number;

  constructor(
    private readonly buf: Uint8Array,
    start = 0,
    end = buf.byteLength,
  ) {
    this.pos = start;
    this.end = end;
  }

  private getView(): DataView {
    if (this.view === null) {
      this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
    }
    return this.view;
  }

  get remaining(): number {
    return this.end - this.pos;
  }

  readByte(): number {
    if (this.pos >= this.end) {
      throw new Error("batchcodec: corrupt or truncated payload");
    }
    return this.buf[this.pos++]!;
  }

  readUvarintLen(): number {
    let result = 0;
    let shift = 0;
    for (let i = 0; i < 10; i++) {
      if (this.pos >= this.end) {
        throw new Error("batchcodec: truncated uvarint");
      }
      const b = this.buf[this.pos++]!;
      if (i === 9 && b > 1) {
        throw new Error("batchcodec: uvarint overflow");
      }
      result += (b & 0x7f) * 2 ** shift;
      if ((b & 0x80) === 0) {
        if (result > this.remaining || !Number.isSafeInteger(result)) {
          throw new Error("batchcodec: length exceeds remaining payload");
        }
        return result;
      }
      shift += 7;
    }
    throw new Error("batchcodec: uvarint overflow");
  }

  readUint32LE(): number {
    if (this.remaining < 4) throw new Error("batchcodec: truncated uint32");
    const p = this.pos;
    const b = this.buf;
    this.pos = p + 4;
    return (b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24)) >>> 0;
  }

  readInt32LE(): number {
    if (this.remaining < 4) throw new Error("batchcodec: truncated int32");
    const p = this.pos;
    const b = this.buf;
    this.pos = p + 4;
    return b[p]! | (b[p + 1]! << 8) | (b[p + 2]! << 16) | (b[p + 3]! << 24);
  }

  readInt64LE(): bigint {
    if (this.remaining < 8) throw new Error("batchcodec: truncated int64");
    const v = this.getView().getBigInt64(this.pos, true);
    this.pos += 8;
    return v;
  }

  readUint64LE(): bigint {
    if (this.remaining < 8) throw new Error("batchcodec: truncated uint64");
    const v = this.getView().getBigUint64(this.pos, true);
    this.pos += 8;
    return v;
  }

  readFloat64LE(): number {
    if (this.remaining < 8) throw new Error("batchcodec: truncated float64");
    const v = this.getView().getFloat64(this.pos, true);
    this.pos += 8;
    return v;
  }

  readString(): string {
    const len = this.readUvarintLen();
    if (len === 0) return "";
    const p = this.pos;
    this.pos = p + len;
    if (len <= 48) {
      let ascii = true;
      for (let i = 0; i < len; i++) {
        if (this.buf[p + i]! >= 0x80) {
          ascii = false;
          break;
        }
      }
      if (ascii) {
        let s = "";
        for (let i = 0; i < len; i++) {
          s += String.fromCharCode(this.buf[p + i]!);
        }
        return s;
      }
    }
    return textDecoder.decode(this.buf.subarray(p, p + len));
  }

  readBytesCopy(): Uint8Array {
    const len = this.readUvarintLen();
    const copy = this.buf.slice(this.pos, this.pos + len);
    this.pos += len;
    return copy;
  }

  readJsValue(depth = 0): unknown {
    if (depth > MAX_NESTING_DEPTH) {
      throw new Error("batchcodec: maximum nesting depth exceeded");
    }
    const kind = this.readByte();
    switch (kind) {
      case ValueKind.Null:
        return null;
      case ValueKind.Bool:
        return this.readByte() !== 0;
      case ValueKind.Int64: {
        const v = this.readInt64LE();
        return v >= MIN_SAFE_BIGINT && v <= MAX_SAFE_BIGINT ? Number(v) : v;
      }
      case ValueKind.Uint64: {
        const v = this.readUint64LE();
        return v <= MAX_SAFE_BIGINT ? Number(v) : v;
      }
      case ValueKind.Float64:
        return this.readFloat64LE();
      case ValueKind.String:
        return this.readString();
      case ValueKind.Bytes:
        return Buffer.from(this.readBytesCopy());
      case ValueKind.RawJSON: {
        const len = this.readUvarintLen();
        const slice = this.buf.subarray(this.pos, this.pos + len);
        this.pos += len;
        return parseJsonLossless(textDecoder.decode(slice));
      }
      case ValueKind.Array: {
        const cnt = this.readUvarintLen();
        if (cnt > this.remaining) {
          throw new Error("batchcodec: corrupt array length");
        }
        const arr = new Array<unknown>(cnt);
        for (let i = 0; i < cnt; i++) {
          arr[i] = this.readJsValue(depth + 1);
        }
        return arr;
      }
      case ValueKind.Object: {
        const cnt = this.readUvarintLen();
        if (cnt * 2 > this.remaining) {
          throw new Error("batchcodec: corrupt object length");
        }
        const out: Record<string, unknown> = {};
        for (let i = 0; i < cnt; i++) {
          const key = this.readString();
          const val = this.readJsValue(depth + 1);
          setOwnProperty(out, key, val);
        }
        return out;
      }
      default:
        throw new Error(`batchcodec: invalid ValueKind tag 0x${kind.toString(16).padStart(2, "0")}`);
    }
  }

  readValue(depth = 0): BatchValue {
    if (depth > MAX_NESTING_DEPTH) {
      throw new Error("batchcodec: maximum nesting depth exceeded");
    }
    const kind = this.readByte();
    switch (kind) {
      case ValueKind.Null:
        return batchNull();
      case ValueKind.Bool:
        return batchBool(this.readByte() !== 0);
      case ValueKind.Int64:
        return { kind: ValueKind.Int64, value: this.readInt64LE() };
      case ValueKind.Uint64:
        return { kind: ValueKind.Uint64, value: this.readUint64LE() };
      case ValueKind.Float64:
        return { kind: ValueKind.Float64, value: this.readFloat64LE() };
      case ValueKind.String:
        return { kind: ValueKind.String, value: this.readString() };
      case ValueKind.Bytes:
        return { kind: ValueKind.Bytes, value: this.readBytesCopy() };
      case ValueKind.RawJSON:
        return { kind: ValueKind.RawJSON, value: this.readBytesCopy() };
      case ValueKind.Array: {
        const cnt = this.readUvarintLen();
        if (cnt > this.remaining) {
          throw new Error("batchcodec: corrupt array length");
        }
        const arr = new Array<BatchValue>(cnt);
        for (let i = 0; i < cnt; i++) {
          arr[i] = this.readValue(depth + 1);
        }
        return { kind: ValueKind.Array, value: arr };
      }
      case ValueKind.Object: {
        const cnt = this.readUvarintLen();
        if (cnt * 2 > this.remaining) {
          throw new Error("batchcodec: corrupt object length");
        }
        const fields = new Array<BatchField>(cnt);
        for (let i = 0; i < cnt; i++) {
          const key = this.readString();
          const value = this.readValue(depth + 1);
          fields[i] = { key, value };
        }
        return { kind: ValueKind.Object, value: fields };
      }
      default:
        throw new Error(`batchcodec: invalid ValueKind tag 0x${kind.toString(16).padStart(2, "0")}`);
    }
  }
}

export function encodeBatchValue(val: BatchValue): Uint8Array {
  const w = new ByteWriter(512);
  appendValueToWriter(w, val, 0);
  return w.finish();
}

export function decodeBatchValue(src: Uint8Array): BatchValue {
  const r = new ByteReader(src);
  const v = r.readValue(0);
  if (r.remaining !== 0) {
    throw new Error(`batchcodec: ${r.remaining} trailing bytes`);
  }
  return v;
}

export function decodeBatchValueJsRange(src: Uint8Array, start: number, end: number): unknown {
  const r = new ByteReader(src, start, end);
  const v = r.readJsValue(0);
  if (r.remaining !== 0) {
    throw new Error(`batchcodec: ${r.remaining} trailing bytes`);
  }
  return v;
}

export function decodeBatchValueRange(src: Uint8Array, start: number, end: number): BatchValue {
  const r = new ByteReader(src, start, end);
  const v = r.readValue(0);
  if (r.remaining !== 0) {
    throw new Error(`batchcodec: ${r.remaining} trailing bytes`);
  }
  return v;
}

export function encodeBatch(docs: readonly BatchValue[]): Uint8Array {
  const w = new ByteWriter(Math.max(512, docs.length * 64));
  w.writeByte(0x51); // 'Q'
  w.writeByte(0x42); // 'B'
  w.writeByte(WIRE_VERSION);
  w.writeByte(0x00);
  w.writeUvarint(docs.length);
  for (const doc of docs) {
    appendValueToWriter(w, doc, 0);
  }
  return w.finish();
}

export function decodeBatchRange(src: Uint8Array, start: number, end: number): BatchValue[] {
  const len = end - start;
  if (len < 5 || src[start] !== 0x51 || src[start + 1] !== 0x42 || src[start + 2] !== WIRE_VERSION) {
    throw new Error("batchcodec: invalid QB batch header");
  }
  const r = new ByteReader(src, start + 4, end);
  const cnt = r.readUvarintLen();
  if (cnt > r.remaining) {
    throw new Error("batchcodec: corrupt QB batch count");
  }
  const docs = new Array<BatchValue>(cnt);
  for (let i = 0; i < cnt; i++) {
    docs[i] = r.readValue(0);
  }
  if (r.remaining !== 0) {
    throw new Error(`batchcodec: ${r.remaining} trailing bytes in QB batch`);
  }
  return docs;
}

export function decodeBatch(src: Uint8Array): BatchValue[] {
  return decodeBatchRange(src, 0, src.byteLength);
}

export function encodeMatchedIndices(indices: readonly number[]): Uint8Array {
  const w = new ByteWriter(8 + indices.length * 4);
  w.writeByte(0x51); // 'Q'
  w.writeByte(0x49); // 'I'
  w.writeByte(WIRE_VERSION);
  w.writeByte(0x00);
  w.writeUint32LE(indices.length);
  for (const idx of indices) {
    w.writeInt32LE(idx);
  }
  return w.finish();
}

export function decodeMatchedIndicesRange(src: Uint8Array, start: number, end: number): number[] {
  const len = end - start;
  if (len < 8 || src[start] !== 0x51 || src[start + 1] !== 0x49 || src[start + 2] !== WIRE_VERSION) {
    throw new Error("batchcodec: invalid QI matched indices header");
  }
  const p = start + 4;
  const cnt = (src[p]! | (src[p + 1]! << 8) | (src[p + 2]! << 16) | (src[p + 3]! << 24)) >>> 0;
  if (8 + cnt * 4 !== len) {
    throw new Error("batchcodec: corrupt QI matched indices length");
  }
  const out = new Array<number>(cnt);
  let off = start + 8;
  for (let i = 0; i < cnt; i++) {
    out[i] = src[off]! | (src[off + 1]! << 8) | (src[off + 2]! << 16) | (src[off + 3]! << 24);
    off += 4;
  }
  return out;
}

export function decodeMatchedIndices(src: Uint8Array): number[] {
  return decodeMatchedIndicesRange(src, 0, src.byteLength);
}

export interface KeyRange {
  readonly collection: string;
  readonly prefixId: string;
  readonly startAt: string;
  readonly afterId: string;
  readonly startAfter: string;
  readonly endAt: string;
  readonly endBefore: string;
  readonly limit: number;
  readonly descending: boolean;
}

export interface FieldFilter {
  readonly path: string;
  readonly op: string;
  readonly value: unknown;
}

export interface SortClause {
  readonly path: string;
  readonly descending: boolean;
}

export interface StructuredQuery {
  readonly collection: string;
  readonly keyRange: KeyRange;
  readonly filters: readonly FieldFilter[];
  readonly orderBy: readonly SortClause[];
  readonly limit: number;
  readonly maxScanDocs: number;
}

export interface PushdownPlan {
  readonly query: StructuredQuery;
  readonly hasResidual: boolean;
  readonly canPushLimit: boolean;
  readonly fallbackReason: string;
  readonly supplementalXRange?: KeyRange;
}

export interface CompileQueryErrorInfo {
  readonly httpStatus: number;
  readonly subStatus: number;
  readonly hasSubStatus: boolean;
  readonly originStrict: boolean;
  readonly code: string;
  readonly kind: string;
  readonly message: string;
}

export interface CompileResult {
  readonly hasResidual: boolean;
  readonly selectKind: SelectKind;
  readonly astKey: string;
  readonly referencedFields: readonly string[];
  readonly diagnostics: readonly string[];
  readonly pushdownPlan: PushdownPlan;
  readonly error?: CompileQueryErrorInfo;
}

function readKeyRange(r: ByteReader): KeyRange {
  const collection = r.readString();
  const prefixId = r.readString();
  const startAt = r.readString();
  const afterId = r.readString();
  const startAfter = r.readString();
  const endAt = r.readString();
  const endBefore = r.readString();
  const limit = Number(r.readInt64LE());
  const descending = r.readByte() !== 0;
  return {
    collection,
    prefixId,
    startAt,
    afterId,
    startAfter,
    endAt,
    endBefore,
    limit,
    descending,
  };
}

function readStructuredQuery(r: ByteReader): StructuredQuery {
  const collection = r.readString();
  const keyRange = readKeyRange(r);
  const filterCnt = r.readUvarintLen();
  const filters: FieldFilter[] = new Array<FieldFilter>(filterCnt);
  for (let i = 0; i < filterCnt; i++) {
    const path = r.readString();
    const op = r.readString();
    const val = r.readJsValue(0);
    filters[i] = { path, op, value: val };
  }
  const sortCnt = r.readUvarintLen();
  const orderBy: SortClause[] = new Array<SortClause>(sortCnt);
  for (let i = 0; i < sortCnt; i++) {
    const path = r.readString();
    const descending = r.readByte() !== 0;
    orderBy[i] = { path, descending };
  }
  const limit = Number(r.readInt64LE());
  const maxScanDocs = Number(r.readInt64LE());
  return {
    collection,
    keyRange,
    filters,
    orderBy,
    limit,
    maxScanDocs,
  };
}

export function decodeCompileResultRange(src: Uint8Array, start: number, end: number): CompileResult {
  const len = end - start;
  if (len < 7 || src[start] !== 0x51 || src[start + 1] !== 0x43 || src[start + 2] !== WIRE_VERSION) {
    throw new Error("batchcodec: invalid QC compile result header");
  }
  const flags = src[start + 4]!;
  const hasResidual = (flags & (1 << 0)) !== 0;
  const planHasResidual = (flags & (1 << 1)) !== 0;
  const canPushLimit = (flags & (1 << 2)) !== 0;
  const hasSupRange = (flags & (1 << 3)) !== 0;
  const hasErr = (flags & (1 << 4)) !== 0;
  const selectKind = src[start + 5]! as SelectKind;

  const r = new ByteReader(src, start + 6, end);
  const astKey = r.readString();

  const refCnt = r.readUvarintLen();
  const referencedFields = new Array<string>(refCnt);
  for (let i = 0; i < refCnt; i++) {
    referencedFields[i] = r.readString();
  }

  const diagCnt = r.readUvarintLen();
  const diagnostics = new Array<string>(diagCnt);
  for (let i = 0; i < diagCnt; i++) {
    diagnostics[i] = r.readString();
  }

  const fallbackReason = r.readString();
  const query = readStructuredQuery(r);
  const supplementalXRange = hasSupRange ? readKeyRange(r) : undefined;

  let error: CompileQueryErrorInfo | undefined;
  if (hasErr) {
    const httpStatus = r.readInt32LE();
    const subStatus = r.readInt32LE();
    const errFlags = r.readByte();
    const code = r.readString();
    const kind = r.readString();
    const message = r.readString();
    error = {
      httpStatus,
      subStatus,
      hasSubStatus: (errFlags & (1 << 0)) !== 0,
      originStrict: (errFlags & (1 << 1)) !== 0,
      code,
      kind,
      message,
    };
  }

  if (r.remaining !== 0) {
    throw new Error(`batchcodec: ${r.remaining} trailing bytes in QC compile result`);
  }

  return {
    hasResidual,
    selectKind,
    astKey,
    referencedFields,
    diagnostics,
    pushdownPlan: {
      query,
      hasResidual: planHasResidual,
      canPushLimit,
      fallbackReason,
      ...(supplementalXRange ? { supplementalXRange } : {}),
    },
    ...(error ? { error } : {}),
  };
}

export function decodeCompileResult(src: Uint8Array): CompileResult {
  return decodeCompileResultRange(src, 0, src.byteLength);
}

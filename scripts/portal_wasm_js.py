"""Deterministic Browser Wasm Query & Pushdown Translator JS asset generator.

Emits `docs/portal/wasm_translator.js`, which loads the compiled Go 1.24
`sdks/wasm/bridge-kernel.wasm` (synced deterministically to
`docs/portal/bridge-kernel.wasm.gz`) directly inside any modern browser using
standard `WebAssembly`, `DecompressionStream("gzip")`, and a minimal pure-JS
`wasi_snapshot_preview1` reactor shim — zero backend server required.
"""

from __future__ import annotations


def render_wasm_translator_js() -> str:
    return r"""/* Live In-Browser Wasm Query & Pushdown Translator for cloud-migration-bridges
 *
 * Loads the real compiled Go 1.24 Sans-I/O kernel (bridge-kernel.wasm.gz) via
 * browser-native WebAssembly + DecompressionStream("gzip") + a minimal pure-JS
 * WASI preview1 reactor shim (all 16 Go wasip1 imports). Zero backend required.
 */
(function (root) {
  "use strict";

  const WIRE_VERSION = 0x01;
  const MAX_NESTING_DEPTH = 128;
  const SCRATCH_BUFFER_SIZE = 65536;
  const STATUS_OK = 0x00;
  const STATUS_ERR = 0x01;

  const ValueKind = Object.freeze({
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
  });

  const SELECT_KIND_NAMES = Object.freeze([
    "FullDoc",
    "Projected",
    "Scalar",
    "Aggregate",
    "Value",
  ]);

  const MIN_SAFE_BIGINT = -9007199254740991n;
  const MAX_SAFE_BIGINT = 9007199254740991n;
  const MIN_INT64_BIGINT = -9223372036854775808n;
  const MAX_INT64_BIGINT = 9223372036854775807n;
  const MAX_UINT64_BIGINT = 18446744073709551615n;

  const textEncoder = new TextEncoder();
  const textDecoder = new TextDecoder("utf-8");

  function setSafeProp(obj, key, val) {
    if (key === "__proto__" || key === "constructor" || key === "prototype") {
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

  function bytesToBase64(bytes) {
    let bin = "";
    for (let i = 0; i < bytes.byteLength; i++) {
      bin += String.fromCharCode(bytes[i]);
    }
    if (typeof btoa === "function") {
      return btoa(bin);
    }
    if (typeof Buffer !== "undefined") {
      return Buffer.from(bytes).toString("base64");
    }
    return bin;
  }

  class RawJsonValue {
    constructor(input) {
      this.bytes =
        typeof input === "string" ? textEncoder.encode(input) : new Uint8Array(input);
    }
    toString() {
      return textDecoder.decode(this.bytes);
    }
  }

  class ByteWriter {
    constructor(initialCapacity) {
      this.buf = new Uint8Array(initialCapacity || 4096);
      this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
      this.pos = 0;
    }
    ensure(extra) {
      const needed = this.pos + extra;
      if (needed <= this.buf.byteLength) return;
      let nextCap = this.buf.byteLength * 2;
      while (nextCap < needed) nextCap *= 2;
      const next = new Uint8Array(nextCap);
      next.set(this.buf.subarray(0, this.pos), 0);
      this.buf = next;
      this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
    }
    writeByte(b) {
      this.ensure(1);
      this.buf[this.pos++] = b & 0xff;
    }
    writeBytesRaw(bytes) {
      if (bytes.byteLength === 0) return;
      this.ensure(bytes.byteLength);
      this.buf.set(bytes, this.pos);
      this.pos += bytes.byteLength;
    }
    writeUvarint(n) {
      let v = n >>> 0;
      while (v >= 0x80) {
        this.writeByte((v & 0x7f) | 0x80);
        v >>>= 7;
      }
      this.writeByte(v);
    }
    writeInt64LE(n) {
      this.ensure(8);
      this.view.setBigInt64(this.pos, n, true);
      this.pos += 8;
    }
    writeUint64LE(n) {
      this.ensure(8);
      this.view.setBigUint64(this.pos, n, true);
      this.pos += 8;
    }
    writeFloat64LE(n) {
      this.ensure(8);
      this.view.setFloat64(this.pos, n, true);
      this.pos += 8;
    }
    writeString(s) {
      const encoded = textEncoder.encode(s);
      this.writeUvarint(encoded.byteLength);
      this.writeBytesRaw(encoded);
    }
    finish() {
      return this.buf.subarray(0, this.pos);
    }
  }

  function appendJsValue(w, val, depth) {
    if (depth > MAX_NESTING_DEPTH) {
      throw new Error("batchcodec: maximum nesting depth exceeded");
    }
    if (val === null || typeof val === "undefined") {
      w.writeByte(ValueKind.Null);
      return;
    }
    if (val instanceof RawJsonValue) {
      w.writeByte(ValueKind.RawJSON);
      w.writeUvarint(val.bytes.byteLength);
      w.writeBytesRaw(val.bytes);
      return;
    }
    const t = typeof val;
    if (t === "string") {
      w.writeByte(ValueKind.String);
      w.writeString(val);
      return;
    }
    if (t === "boolean") {
      w.writeByte(ValueKind.Bool);
      w.writeByte(val ? 1 : 0);
      return;
    }
    if (t === "bigint") {
      if (val >= MIN_INT64_BIGINT && val <= MAX_INT64_BIGINT) {
        w.writeByte(ValueKind.Int64);
        w.writeInt64LE(val);
      } else if (val >= 0n && val <= MAX_UINT64_BIGINT) {
        w.writeByte(ValueKind.Uint64);
        w.writeUint64LE(val);
      } else {
        const raw = textEncoder.encode(val.toString());
        w.writeByte(ValueKind.RawJSON);
        w.writeUvarint(raw.byteLength);
        w.writeBytesRaw(raw);
      }
      return;
    }
    if (t === "number") {
      if (Number.isInteger(val) && Number.isSafeInteger(val) && !Object.is(val, -0)) {
        w.writeByte(ValueKind.Int64);
        w.writeInt64LE(BigInt(val));
      } else {
        w.writeByte(ValueKind.Float64);
        w.writeFloat64LE(val);
      }
      return;
    }
    if (val instanceof Uint8Array) {
      w.writeByte(ValueKind.Bytes);
      w.writeUvarint(val.byteLength);
      w.writeBytesRaw(val);
      return;
    }
    if (Array.isArray(val)) {
      w.writeByte(ValueKind.Array);
      w.writeUvarint(val.length);
      for (let i = 0; i < val.length; i++) {
        appendJsValue(w, val[i], depth + 1);
      }
      return;
    }
    if (t === "object") {
      const keys = Object.keys(val).filter(function (k) {
        return typeof val[k] !== "undefined";
      });
      w.writeByte(ValueKind.Object);
      w.writeUvarint(keys.length);
      for (let i = 0; i < keys.length; i++) {
        w.writeString(keys[i]);
        appendJsValue(w, val[keys[i]], depth + 1);
      }
      return;
    }
    throw new Error("batchcodec: unsupported value type " + t);
  }

  function encodeJsValue(val) {
    const w = new ByteWriter(4096);
    appendJsValue(w, val, 0);
    return w.finish();
  }

  class ByteReader {
    constructor(buf, start, end) {
      this.buf = buf;
      this.pos = start || 0;
      this.end = typeof end === "number" ? end : buf.byteLength;
      this.view = null;
    }
    getView() {
      if (this.view === null) {
        this.view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
      }
      return this.view;
    }
    get remaining() {
      return this.end - this.pos;
    }
    readByte() {
      if (this.pos >= this.end) throw new Error("batchcodec: truncated payload");
      return this.buf[this.pos++];
    }
    readUvarintLen() {
      let result = 0;
      let shift = 0;
      for (let i = 0; i < 10; i++) {
        if (this.pos >= this.end) throw new Error("batchcodec: truncated uvarint");
        const b = this.buf[this.pos++];
        if (i === 9 && b > 1) throw new Error("batchcodec: uvarint overflow");
        result += (b & 0x7f) * Math.pow(2, shift);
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
    readInt32LE() {
      if (this.remaining < 4) throw new Error("batchcodec: truncated int32");
      const p = this.pos;
      this.pos = p + 4;
      return (
        this.buf[p] |
        (this.buf[p + 1] << 8) |
        (this.buf[p + 2] << 16) |
        (this.buf[p + 3] << 24)
      );
    }
    readInt64LE() {
      if (this.remaining < 8) throw new Error("batchcodec: truncated int64");
      const v = this.getView().getBigInt64(this.pos, true);
      this.pos += 8;
      return v;
    }
    readUint64LE() {
      if (this.remaining < 8) throw new Error("batchcodec: truncated uint64");
      const v = this.getView().getBigUint64(this.pos, true);
      this.pos += 8;
      return v;
    }
    readFloat64LE() {
      if (this.remaining < 8) throw new Error("batchcodec: truncated float64");
      const v = this.getView().getFloat64(this.pos, true);
      this.pos += 8;
      return v;
    }
    readString() {
      const len = this.readUvarintLen();
      if (len === 0) return "";
      const slice = this.buf.subarray(this.pos, this.pos + len);
      this.pos += len;
      return textDecoder.decode(slice);
    }
    readBytesCopy() {
      const len = this.readUvarintLen();
      const copy = this.buf.slice(this.pos, this.pos + len);
      this.pos += len;
      return copy;
    }
    readJsValue(depth) {
      const d = depth || 0;
      if (d > MAX_NESTING_DEPTH) {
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
          return v >= MIN_SAFE_BIGINT && v <= MAX_SAFE_BIGINT ? Number(v) : v.toString();
        }
        case ValueKind.Uint64: {
          const v = this.readUint64LE();
          return v <= MAX_SAFE_BIGINT ? Number(v) : v.toString();
        }
        case ValueKind.Float64:
          return this.readFloat64LE();
        case ValueKind.String:
          return this.readString();
        case ValueKind.Bytes:
          return bytesToBase64(this.readBytesCopy());
        case ValueKind.RawJSON: {
          const len = this.readUvarintLen();
          const txt = textDecoder.decode(this.buf.subarray(this.pos, this.pos + len));
          this.pos += len;
          try {
            return JSON.parse(txt);
          } catch (_err) {
            return txt;
          }
        }
        case ValueKind.Array: {
          const cnt = this.readUvarintLen();
          const arr = new Array(cnt);
          for (let i = 0; i < cnt; i++) {
            arr[i] = this.readJsValue(d + 1);
          }
          return arr;
        }
        case ValueKind.Object: {
          const cnt = this.readUvarintLen();
          const out = {};
          for (let i = 0; i < cnt; i++) {
            const key = this.readString();
            const val = this.readJsValue(d + 1);
            setSafeProp(out, key, val);
          }
          return out;
        }
        default:
          throw new Error("batchcodec: invalid ValueKind tag 0x" + kind.toString(16));
      }
    }
  }

  function decodeJsValueRange(src, start, end) {
    const r = new ByteReader(src, start, end);
    const val = r.readJsValue(0);
    if (r.remaining !== 0) {
      throw new Error("batchcodec: trailing bytes " + r.remaining);
    }
    return val;
  }

  function decodeBatchJsRange(src, start, end) {
    const len = end - start;
    if (len < 5 || src[start] !== 0x51 || src[start + 1] !== 0x42 || src[start + 2] !== WIRE_VERSION) {
      throw new Error("batchcodec: invalid QB batch header");
    }
    const r = new ByteReader(src, start + 4, end);
    const cnt = r.readUvarintLen();
    const out = new Array(cnt);
    for (let i = 0; i < cnt; i++) {
      out[i] = r.readJsValue(0);
    }
    return out;
  }

  function decodeMatchedIndicesRange(src, start, end) {
    const len = end - start;
    if (len < 8 || src[start] !== 0x51 || src[start + 1] !== 0x49 || src[start + 2] !== WIRE_VERSION) {
      throw new Error("batchcodec: invalid QI indices header");
    }
    const p = start + 4;
    const cnt = (src[p] | (src[p + 1] << 8) | (src[p + 2] << 16) | (src[p + 3] << 24)) >>> 0;
    if (8 + cnt * 4 !== len) {
      throw new Error("batchcodec: corrupt QI indices length");
    }
    const out = new Array(cnt);
    let off = start + 8;
    for (let i = 0; i < cnt; i++) {
      out[i] = src[off] | (src[off + 1] << 8) | (src[off + 2] << 16) | (src[off + 3] << 24);
      off += 4;
    }
    return out;
  }

  function readKeyRange(r) {
    return {
      collection: r.readString(),
      prefixId: r.readString(),
      startAt: r.readString(),
      afterId: r.readString(),
      startAfter: r.readString(),
      endAt: r.readString(),
      endBefore: r.readString(),
      limit: Number(r.readInt64LE()),
      descending: r.readByte() !== 0,
    };
  }

  function readStructuredQuery(r) {
    const collection = r.readString();
    const keyRange = readKeyRange(r);
    const filterCnt = r.readUvarintLen();
    const filters = new Array(filterCnt);
    for (let i = 0; i < filterCnt; i++) {
      filters[i] = {
        path: r.readString(),
        op: r.readString(),
        value: r.readJsValue(0),
      };
    }
    const sortCnt = r.readUvarintLen();
    const orderBy = new Array(sortCnt);
    for (let i = 0; i < sortCnt; i++) {
      orderBy[i] = {
        path: r.readString(),
        descending: r.readByte() !== 0,
      };
    }
    const limit = Number(r.readInt64LE());
    const maxScanDocs = Number(r.readInt64LE());
    return {
      collection: collection,
      keyRange: keyRange,
      filters: filters,
      orderBy: orderBy,
      limit: limit,
      maxScanDocs: maxScanDocs,
    };
  }

  function decodeCompileResultRange(src, start, end) {
    const len = end - start;
    if (len < 7 || src[start] !== 0x51 || src[start + 1] !== 0x43 || src[start + 2] !== WIRE_VERSION) {
      throw new Error("batchcodec: invalid QC compile result header");
    }
    const flags = src[start + 4];
    const hasResidual = (flags & (1 << 0)) !== 0;
    const planHasResidual = (flags & (1 << 1)) !== 0;
    const canPushLimit = (flags & (1 << 2)) !== 0;
    const hasSupRange = (flags & (1 << 3)) !== 0;
    const hasErr = (flags & (1 << 4)) !== 0;
    const selectKindCode = src[start + 5];

    const r = new ByteReader(src, start + 6, end);
    const astKey = r.readString();

    const refCnt = r.readUvarintLen();
    const referencedFields = new Array(refCnt);
    for (let i = 0; i < refCnt; i++) {
      referencedFields[i] = r.readString();
    }

    const diagCnt = r.readUvarintLen();
    const diagnostics = new Array(diagCnt);
    for (let i = 0; i < diagCnt; i++) {
      diagnostics[i] = r.readString();
    }

    const fallbackReason = r.readString();
    const query = readStructuredQuery(r);
    const supplementalXRange = hasSupRange ? readKeyRange(r) : null;

    let errorInfo = null;
    if (hasErr) {
      const httpStatus = r.readInt32LE();
      const subStatus = r.readInt32LE();
      const errFlags = r.readByte();
      errorInfo = {
        httpStatus: httpStatus,
        subStatus: subStatus,
        hasSubStatus: (errFlags & (1 << 0)) !== 0,
        originStrict: (errFlags & (1 << 1)) !== 0,
        code: r.readString(),
        kind: r.readString(),
        message: r.readString(),
      };
    }

    return {
      hasResidual: hasResidual,
      selectKind: SELECT_KIND_NAMES[selectKindCode] || String(selectKindCode),
      selectKindCode: selectKindCode,
      astKey: astKey,
      referencedFields: referencedFields,
      diagnostics: diagnostics,
      pushdownPlan: {
        query: query,
        hasResidual: planHasResidual,
        canPushLimit: canPushLimit,
        fallbackReason: fallbackReason,
        supplementalXRange: supplementalXRange,
      },
      error: errorInfo,
    };
  }

  class BridgeKernelError extends Error {
    constructor(init) {
      super(init.message || "Bridge kernel error");
      this.name = "BridgeKernelError";
      this.httpStatus = init.httpStatus || 400;
      this.code = init.code || "BadRequest";
      this.subStatus = init.subStatus || 0;
      this.hasSubStatus = Boolean(init.hasSubStatus);
      this.errorOrigin = init.errorOrigin || "";
      this.kind = init.kind || "invalid_argument";
    }
  }

  function createBrowserWasiShim(getMemory) {
    const envEntries = ["GOGC=500", "GOMEMLIMIT=64MiB"];
    const envEncoded = envEntries.map(function (s) {
      return textEncoder.encode(s + "\0");
    });
    const envBufSize = envEncoded.reduce(function (sum, b) {
      return sum + b.byteLength;
    }, 0);
    const logs = [];

    function memViews() {
      const buf = getMemory().buffer;
      return { u8: new Uint8Array(buf), dv: new DataView(buf) };
    }

    function fillRandom(target) {
      if (typeof crypto !== "undefined" && typeof crypto.getRandomValues === "function") {
        let offset = 0;
        while (offset < target.byteLength) {
          const chunk = Math.min(65536, target.byteLength - offset);
          crypto.getRandomValues(target.subarray(offset, offset + chunk));
          offset += chunk;
        }
        return;
      }
      for (let i = 0; i < target.byteLength; i++) {
        target[i] = (i * 31 + 17) & 0xff;
      }
    }

    return {
      logs: logs,
      imports: {
        wasi_snapshot_preview1: {
          sched_yield: function () {
            return 0;
          },
          proc_exit: function (code) {
            throw new Error("WASI proc_exit(" + code + ")");
          },
          args_sizes_get: function (argcPtr, argvBufSizePtr) {
            const v = memViews();
            v.dv.setUint32(argcPtr, 0, true);
            v.dv.setUint32(argvBufSizePtr, 0, true);
            return 0;
          },
          args_get: function () {
            return 0;
          },
          environ_sizes_get: function (countPtr, bufSizePtr) {
            const v = memViews();
            v.dv.setUint32(countPtr, envEncoded.length, true);
            v.dv.setUint32(bufSizePtr, envBufSize, true);
            return 0;
          },
          environ_get: function (environPtr, environBufPtr) {
            const v = memViews();
            let ptrOff = environPtr;
            let bufOff = environBufPtr;
            for (let i = 0; i < envEncoded.length; i++) {
              v.dv.setUint32(ptrOff, bufOff, true);
              ptrOff += 4;
              v.u8.set(envEncoded[i], bufOff);
              bufOff += envEncoded[i].byteLength;
            }
            return 0;
          },
          clock_time_get: function (_id, _precision, outPtr) {
            const v = memViews();
            const nowNs = BigInt(Date.now()) * 1000000n;
            v.dv.setBigUint64(outPtr, nowNs, true);
            return 0;
          },
          random_get: function (bufPtr, bufLen) {
            const v = memViews();
            fillRandom(v.u8.subarray(bufPtr, bufPtr + bufLen));
            return 0;
          },
          poll_oneoff: function (_inPtr, _outPtr, _nsubscriptions, neventsPtr) {
            const v = memViews();
            v.dv.setUint32(neventsPtr, 0, true);
            return 0;
          },
          fd_write: function (fd, iovsPtr, iovsLen, nwrittenPtr) {
            const v = memViews();
            let written = 0;
            for (let i = 0; i < iovsLen; i++) {
              const ptr = v.dv.getUint32(iovsPtr + i * 8, true);
              const len = v.dv.getUint32(iovsPtr + i * 8 + 4, true);
              if (len > 0 && (fd === 1 || fd === 2)) {
                const txt = textDecoder.decode(v.u8.subarray(ptr, ptr + len));
                if (logs.length < 32) logs.push(txt);
              }
              written += len;
            }
            v.dv.setUint32(nwrittenPtr, written, true);
            return 0;
          },
          fd_read: function (_fd, _iovsPtr, _iovsLen, nreadPtr) {
            const v = memViews();
            v.dv.setUint32(nreadPtr, 0, true);
            return 0;
          },
          fd_close: function () {
            return 0;
          },
          fd_fdstat_get: function (fd, statPtr) {
            if (fd < 0 || fd > 2) return 8; // EBADF
            const v = memViews();
            v.u8.fill(0, statPtr, statPtr + 24);
            v.u8[statPtr] = 2; // CHARACTER_DEVICE
            return 0;
          },
          fd_fdstat_set_flags: function () {
            return 0;
          },
          fd_prestat_get: function () {
            return 8; // EBADF
          },
          fd_prestat_dir_name: function () {
            return 8; // EBADF
          },
        },
      },
    };
  }

  class BridgeKernelClient {
    constructor(instance, loadInfo) {
      this.exports = instance.exports;
      this.scratchPtr = this.exports.get_scratch_buf() >>> 0;
      this.loadInfo = loadInfo || {};
      if (!this.scratchPtr) {
        throw new Error("bridge-kernel: get_scratch_buf() returned 0");
      }
    }

    liveAllocCount() {
      return this.exports.live_alloc_count() >>> 0;
    }

    callOp(opName, reqObj, decodeFn) {
      const fn = this.exports[opName];
      if (typeof fn !== "function") {
        throw new Error("bridge-kernel: missing export " + opName);
      }
      const reqBytes = encodeJsValue(reqObj);
      const reqLen = reqBytes.byteLength;
      let packed;

      if (reqLen <= SCRATCH_BUFFER_SIZE) {
        if (reqLen > 0) {
          new Uint8Array(this.exports.memory.buffer).set(reqBytes, this.scratchPtr);
        }
        packed = fn(this.scratchPtr, reqLen);
      } else {
        const inPtr = this.exports.alloc(reqLen) >>> 0;
        if (!inPtr) {
          throw new Error("bridge-kernel: alloc(" + reqLen + ") returned 0");
        }
        try {
          new Uint8Array(this.exports.memory.buffer).set(reqBytes, inPtr);
          packed = fn(inPtr, reqLen);
        } finally {
          this.exports.free(inPtr);
        }
      }

      const outPtr = Number((packed >> 32n) & 0xffffffffn);
      const outLen = Number(packed & 0xffffffffn);
      try {
        if (outLen === 0) {
          throw new Error("bridge-kernel: empty response from " + opName);
        }
        const mem = new Uint8Array(this.exports.memory.buffer);
        const status = mem[outPtr];
        if (status === STATUS_OK) {
          return decodeFn(mem, outPtr + 1, outPtr + outLen);
        }
        if (status === STATUS_ERR) {
          const errObj = decodeJsValueRange(mem, outPtr + 1, outPtr + outLen);
          throw new BridgeKernelError(errObj || {});
        }
        throw new Error("bridge-kernel: unknown status 0x" + status.toString(16));
      } finally {
        if (outPtr !== this.scratchPtr && outPtr !== 0) {
          this.exports.free(outPtr);
        }
      }
    }

    compileQuery(req) {
      return this.callOp("compile_query", req, decodeCompileResultRange);
    }

    evalResidualBatch(req) {
      return this.callOp("eval_residual_batch", req, function (mem, start, end) {
        if (end - start >= 4 && mem[start] === 0x51 && mem[start + 1] === 0x49) {
          return {
            kind: "indices",
            indices: decodeMatchedIndicesRange(mem, start, end),
          };
        }
        return {
          kind: "items",
          items: decodeBatchJsRange(mem, start, end),
        };
      });
    }

    evalCosmosPatch(req) {
      return this.callOp("eval_cosmos_patch", req, decodeJsValueRange);
    }

    evalSnsFilter(req) {
      if (req.op === "batch") {
        return this.callOp("eval_sns_filter", req, decodeMatchedIndicesRange);
      }
      return this.callOp("eval_sns_filter", req, decodeJsValueRange);
    }

    evalSbSqlFilter(req) {
      if (req.op === "batch") {
        return this.callOp("eval_sb_sql_filter", req, decodeMatchedIndicesRange);
      }
      return this.callOp("eval_sb_sql_filter", req, decodeJsValueRange);
    }
  }

  async function instantiateFromBytes(wasmBytes, loadInfo) {
    let instanceRef = null;
    const wasi = createBrowserWasiShim(function () {
      return instanceRef.exports.memory;
    });
    const compiled = await WebAssembly.instantiate(wasmBytes, wasi.imports);
    instanceRef = compiled.instance || compiled;
    if (typeof instanceRef.exports._initialize === "function") {
      instanceRef.exports._initialize();
    }
    return new BridgeKernelClient(instanceRef, loadInfo);
  }

  async function gunzipBytes(gzBytes) {
    if (typeof DecompressionStream !== "function") {
      throw new Error("Browser DecompressionStream('gzip') API is unavailable");
    }
    const ds = new DecompressionStream("gzip");
    const stream = new Blob([gzBytes]).stream().pipeThrough(ds);
    const ab = await new Response(stream).arrayBuffer();
    return new Uint8Array(ab);
  }

  let singletonPromise = null;

  async function loadBridgeKernel(options) {
    if (options && options.wasmBytes) {
      return instantiateFromBytes(options.wasmBytes, {
        source: "inline-bytes",
        rawBytes: options.wasmBytes.byteLength,
      });
    }
    if (singletonPromise) return singletonPromise;
    singletonPromise = (async function () {
      const t0 = typeof performance !== "undefined" ? performance.now() : Date.now();
      const candidates = (options && options.urls) || [
        "./bridge-kernel.wasm.gz",
        "./bridge-kernel.wasm",
        "../../sdks/wasm/bridge-kernel.wasm",
      ];
      let lastErr = null;
      for (let i = 0; i < candidates.length; i++) {
        const url = candidates[i];
        try {
          const resp = await fetch(url);
          if (!resp.ok) {
            lastErr = new Error("HTTP " + resp.status + " fetching " + url);
            continue;
          }
          const rawBuf = new Uint8Array(await resp.arrayBuffer());
          const isGzip = rawBuf.byteLength >= 2 && rawBuf[0] === 0x1f && rawBuf[1] === 0x8b;
          const wasmBytes = isGzip ? await gunzipBytes(rawBuf) : rawBuf;
          const client = await instantiateFromBytes(wasmBytes, {
            source: url,
            transferBytes: rawBuf.byteLength,
            rawBytes: wasmBytes.byteLength,
            loadMs: Math.round(
              (typeof performance !== "undefined" ? performance.now() : Date.now()) - t0
            ),
          });
          return client;
        } catch (err) {
          lastErr = err;
        }
      }
      singletonPromise = null;
      throw lastErr || new Error("Unable to load bridge-kernel.wasm");
    })();
    return singletonPromise;
  }

  // ---- GCP Backend Pushdown Previews (matching bridges/internal/nosqlstore/) ----

  function formatSpannerJsonPath(fieldPath) {
    const segs = String(fieldPath || "")
      .split(".")
      .filter(Boolean);
    if (segs.length === 0) return "$";
    return (
      "$" +
      segs
        .map(function (s) {
          return /^[A-Za-z_][A-Za-z0-9_]*$/.test(s) ? "." + s : '["' + s.replace(/"/g, '\\"') + '"]';
        })
        .join("")
    );
  }

  function hasKeyRangeBounds(kr) {
    if (!kr) return false;
    return Boolean(
      kr.prefixId || kr.startAt || kr.afterId || kr.startAfter || kr.endAt || kr.endBefore
    );
  }

  function buildFirestorePreview(compileRes) {
    const plan = compileRes.pushdownPlan;
    const q = plan.query;
    const kr = q.keyRange || {};
    const coll = q.collection || kr.collection || "<collection>";
    const isShadowIdx = coll.indexOf("__idx__") === 0;
    const lines = [];
    lines.push('q := client.Collection("' + coll + '")' + (isShadowIdx ? "  // Sparse GSI/LSI shadow index" : ""));

    if (kr.prefixId) {
      lines.push(
        '  .WherePath(DocumentID, ">=", ' +
          JSON.stringify(kr.prefixId) +
          ')  // KeyRange PK prefix pushdown'
      );
      lines.push(
        '  .WherePath(DocumentID, "<",  ' +
          JSON.stringify(kr.prefixId + "\\uffff") +
          ")"
      );
    }
    if (kr.startAt) {
      lines.push('  .WherePath(DocumentID, ">=", ' + JSON.stringify(kr.startAt) + ")  // KeyRange startAt");
    }
    if (kr.startAfter || kr.afterId) {
      lines.push(
        '  .WherePath(DocumentID, ">",  ' +
          JSON.stringify(kr.startAfter || kr.afterId) +
          ")  // KeyRange startAfter"
      );
    }
    if (kr.endAt) {
      lines.push('  .WherePath(DocumentID, "<=", ' + JSON.stringify(kr.endAt) + ")  // KeyRange endAt");
    }
    if (kr.endBefore) {
      lines.push('  .WherePath(DocumentID, "<",  ' + JSON.stringify(kr.endBefore) + ")  // KeyRange endBefore");
    }

    const opMap = {
      "==": "==",
      "!=": "!=",
      "<": "<",
      "<=": "<=",
      ">": ">",
      ">=": ">=",
      in: "in",
      "array-contains": "array-contains",
    };

    (q.filters || []).forEach(function (ff) {
      if (ff.op === "prefix") {
        lines.push(
          "  .WherePath(" +
            JSON.stringify(ff.path) +
            ', ">=", ' +
            JSON.stringify(ff.value) +
            ").WherePath(" +
            JSON.stringify(ff.path) +
            ', "<", ' +
            JSON.stringify(String(ff.value) + "\\uf8ff") +
            ")  // Pushed prefix range"
        );
      } else {
        lines.push(
          "  .WherePath(" +
            JSON.stringify(ff.path) +
            ", " +
            JSON.stringify(opMap[ff.op] || ff.op) +
            ", " +
            JSON.stringify(ff.value) +
            ")  // Pushed field predicate"
        );
      }
    });

    if (q.orderBy && q.orderBy.length > 0) {
      q.orderBy.forEach(function (ob) {
        lines.push(
          "  .OrderByPath(" +
            JSON.stringify(ob.path) +
            ", " +
            (ob.descending ? "firestore.Desc" : "firestore.Asc") +
            ")"
        );
      });
    } else {
      lines.push("  .OrderBy(DocumentID, " + (kr.descending ? "firestore.Desc" : "firestore.Asc") + ")");
    }

    const effLimit = q.limit || kr.limit || 0;
    if (plan.canPushLimit && effLimit > 0) {
      lines.push("  .Limit(" + (effLimit + 1) + ")  // Limit pushed down (O(limit) reads!)");
    } else if (q.maxScanDocs > 0) {
      lines.push(
        "  .Limit(" +
          (q.maxScanDocs + 1) +
          ")  // BRIDGE_MAX_RESIDUAL_SCAN_DOCS guard cap"
      );
    }

    if (compileRes.hasResidual) {
      lines.push(
        "// + Residual in-bridge Wasm filter/projection over referencedFields=" +
          JSON.stringify(compileRes.referencedFields)
      );
    }
    return lines.join("\n");
  }

  function buildSpannerPreview(compileRes) {
    const plan = compileRes.pushdownPlan;
    const q = plan.query;
    const kr = q.keyRange || {};
    const coll = q.collection || kr.collection || "<collection>";
    const clauses = ["collection = @coll"];
    const params = { coll: coll };
    let idx = 0;

    function addParam(val) {
      const name = "p" + idx++;
      params[name] = val;
      return "@" + name;
    }

    if (kr.prefixId) {
      clauses.push("STARTS_WITH(doc_id, " + addParam(kr.prefixId) + ")");
    }
    if (kr.startAt) {
      clauses.push("doc_id >= " + addParam(kr.startAt));
    }
    if (kr.startAfter || kr.afterId) {
      clauses.push("doc_id > " + addParam(kr.startAfter || kr.afterId));
    }
    if (kr.endAt) {
      clauses.push("doc_id <= " + addParam(kr.endAt));
    }
    if (kr.endBefore) {
      clauses.push("doc_id < " + addParam(kr.endBefore));
    }

    (q.filters || []).forEach(function (ff) {
      const jp = formatSpannerJsonPath(ff.path);
      if (ff.op === "prefix") {
        clauses.push("STARTS_WITH(JSON_VALUE(fields_json, '" + jp + "'), " + addParam(ff.value) + ")");
      } else if (ff.op === "in") {
        const isNum = Array.isArray(ff.value) && ff.value.length > 0 && typeof ff.value[0] === "number";
        if (isNum) {
          clauses.push(
            "SAFE_CAST(JSON_VALUE(fields_json, '" + jp + "') AS FLOAT64) IN UNNEST(" + addParam(ff.value) + ")"
          );
        } else {
          clauses.push("JSON_VALUE(fields_json, '" + jp + "') IN UNNEST(" + addParam(ff.value) + ")");
        }
      } else if (ff.op === "array-contains") {
        const expr =
          typeof ff.value === "number"
            ? "SAFE_CAST(JSON_VALUE(el, '$') AS FLOAT64) = " + addParam(ff.value)
            : "JSON_VALUE(el, '$') = " + addParam(ff.value);
        clauses.push(
          "EXISTS(SELECT 1 FROM UNNEST(JSON_QUERY_ARRAY(fields_json, '" + jp + "')) AS el WHERE " + expr + ")"
        );
      } else {
        const sqlOp = ff.op === "==" ? "=" : ff.op;
        if (typeof ff.value === "number") {
          clauses.push(
            "SAFE_CAST(JSON_VALUE(fields_json, '" + jp + "') AS FLOAT64) " + sqlOp + " " + addParam(ff.value)
          );
        } else if (typeof ff.value === "boolean") {
          clauses.push(
            "SAFE_CAST(JSON_VALUE(fields_json, '" + jp + "') AS BOOL) " + sqlOp + " " + addParam(ff.value)
          );
        } else {
          clauses.push("JSON_VALUE(fields_json, '" + jp + "') " + sqlOp + " " + addParam(ff.value));
        }
      }
    });

    const dir = kr.descending ? "DESC" : "ASC";
    const effLimit = q.limit || kr.limit || 0;
    let limitClause = "";
    if (plan.canPushLimit && effLimit > 0) {
      limitClause = "\nLIMIT " + (effLimit + 1) + "  -- Limit pushed down";
    } else if (q.maxScanDocs > 0) {
      limitClause = "\nLIMIT " + (q.maxScanDocs + 1) + "  -- BRIDGE_MAX_RESIDUAL_SCAN_DOCS cap";
    }

    return (
      "SELECT doc_id, fields_json, update_time, lsn, expire_at\n" +
      "FROM bridge_docs\n" +
      "WHERE " +
      clauses.join("\n  AND ") +
      "\nORDER BY doc_id " +
      dir +
      limitClause +
      "\n\n-- Bind Parameters:\n-- " +
      JSON.stringify(params)
    );
  }

  function buildBigtablePreview(compileRes) {
    const plan = compileRes.pushdownPlan;
    const q = plan.query;
    const kr = q.keyRange || {};
    const coll = q.collection || kr.collection || "<collection>";
    const prefix = coll + "#";
    const startKey = prefix + (kr.startAt || kr.startAfter || kr.afterId || kr.prefixId || "");
    const endKey = kr.endAt
      ? prefix + kr.endAt + "\\x00"
      : kr.endBefore
      ? prefix + kr.endBefore
      : kr.prefixId
      ? prefix + kr.prefixId + "\\xff"
      : prefix + "\\xff";

    const lines = [
      "// Row-key prefix/range scan on Cloud Bigtable (ReadRows)",
      'rr := bigtable.NewRange(' + JSON.stringify(startKey) + ", " + JSON.stringify(endKey) + ")",
    ];
    const effLimit = q.limit || kr.limit || 0;
    if (plan.canPushLimit && effLimit > 0 && !kr.descending && (q.filters || []).length === 0) {
      lines.push("opts := []bigtable.ReadOption{bigtable.LimitRows(" + (effLimit + 1) + ")}  // Pushed row limit");
    } else if (q.maxScanDocs > 0) {
      lines.push("opts := []bigtable.ReadOption{bigtable.LimitRows(" + (q.maxScanDocs + 1) + ")}  // Residual scan cap");
    }
    lines.push("err := table.ReadRows(ctx, rr, handleRow, opts...)");
    if ((q.filters || []).length > 0 || compileRes.hasResidual) {
      lines.push(
        "// Note: Bigtable pushes key-range bounds; secondary field filters (" +
          (q.filters || []).length +
          ") & residual expressions evaluate in-bridge with BRIDGE_MAX_RESIDUAL_SCAN_DOCS guard."
      );
    }
    return lines.join("\n");
  }

  function classifyPushdownStatus(compileRes) {
    if (compileRes.error) {
      return {
        level: "unsupported",
        label: compileRes.error.originStrict
          ? "Strict-Mode Rejected (bridge-semantic-strict)"
          : "Validation Error",
        summary: compileRes.error.code + " (HTTP " + compileRes.error.httpStatus + "): " + compileRes.error.message,
      };
    }
    const plan = compileRes.pushdownPlan;
    const q = plan.query;
    const kr = q.keyRange || {};
    const hasKeyPush = hasKeyRangeBounds(kr);
    const hasFilterPush = (q.filters || []).length > 0;
    const isGSI = (q.collection || "").indexOf("__idx__") === 0;

    if (isGSI && !compileRes.hasResidual) {
      return {
        level: "full_pushdown",
        label: "Full Sparse GSI Shadow-Index Pushdown",
        summary: "Reads O(matched) rows directly from atomic shadow index " + q.collection + " with zero residual scan.",
      };
    }
    if ((hasKeyPush || hasFilterPush) && !compileRes.hasResidual) {
      return {
        level: "full_pushdown",
        label: plan.canPushLimit ? "Full Pushdown (Key/Filter + Limit)" : "Full Backend Predicate Pushdown",
        summary: "All predicates execute natively in Firestore/Spanner/Bigtable with O(matched) backend reads.",
      };
    }
    if (hasKeyPush || hasFilterPush) {
      return {
        level: "hybrid_pushdown",
        label: isGSI ? "GSI Pushdown + Residual Wasm Filter" : "Hybrid Pushdown + Residual Wasm Filter",
        summary:
          "Backend narrows candidates via " +
          (isGSI ? "shadow index " + q.collection : hasKeyPush ? "KeyRange" : "WherePath/JSON_VALUE") +
          "; Wasm kernel evaluates residual predicates over referencedFields=" +
          JSON.stringify(compileRes.referencedFields) +
          ".",
      };
    }
    return {
      level: "residual_scan",
      label: "Residual Collection Scan (Guarded)",
      summary:
        "No selective key or index predicate pushed down (fallbackReason: " +
        (plan.fallbackReason || "unbounded_scan") +
        "). Protected by BRIDGE_MAX_RESIDUAL_SCAN_DOCS=" +
        (q.maxScanDocs || 10000) +
        ".",
    };
  }

  // ---- Curated Interactive Presets Across DynamoDB, Cosmos, OData, Patch, SNS, Service Bus ----

  const QUERY_PRESETS = [
    {
      id: "ddb-pk-sk-pushdown",
      bridgeId: "aws-dynamodb",
      mode: "ddb-expr",
      title: "DynamoDB Query: PK + SK Range + Limit (Full Pushdown)",
      badge: "Full Pushdown",
      badgeKind: "supported",
      description:
        "Pushes partition key, sort key prefix (begins_with), and Limit directly into nosqlstore KeyRange — O(limit) reads on Firestore, Spanner, and Bigtable.",
      tableSchema: {
        name: "orders",
        pk: { name: "pk", type: "S" },
        sk: { name: "sk", type: "S" },
        gsis: {
          StatusCreatedIndex: {
            name: "StatusCreatedIndex",
            pk: { name: "status", type: "S" },
            sk: { name: "createdAt", type: "S" },
            projectionType: "ALL",
          },
        },
      },
      indexName: "",
      keyCondition: "pk = :pk AND begins_with(sk, :skPrefix)",
      query: "",
      projection: "",
      names: {},
      values: {
        ":pk": { S: "CUST#42" },
        ":skPrefix": { S: "ORD#2026-" },
      },
      limit: 10,
      scanForward: true,
      sampleDocs: [
        { pk: "CUST#42", sk: "ORD#2026-01", status: "SHIPPED", amount: 149.5 },
        { pk: "CUST#42", sk: "ORD#2026-02", status: "PENDING", amount: 42.0 },
        { pk: "CUST#42", sk: "PROFILE", status: "ACTIVE", amount: 0 },
      ],
    },
    {
      id: "ddb-gsi-shadow",
      bridgeId: "aws-dynamodb",
      mode: "ddb-expr",
      title: "DynamoDB Query: Sparse GSI Shadow Index + Residual Filter",
      badge: "GSI Pushdown + Residual",
      badgeKind: "discovery_only",
      description:
        "Routes IndexName='StatusCreatedIndex' to atomic shadow collection __idx__orders__StatusCreatedIndex with KeyRange bounds, then evaluates FilterExpression + Projection in Wasm.",
      tableSchema: {
        name: "orders",
        pk: { name: "pk", type: "S" },
        sk: { name: "sk", type: "S" },
        gsis: {
          StatusCreatedIndex: {
            name: "StatusCreatedIndex",
            pk: { name: "status", type: "S" },
            sk: { name: "createdAt", type: "S" },
            projectionType: "ALL",
          },
        },
      },
      indexName: "StatusCreatedIndex",
      keyCondition: "#st = :st AND createdAt >= :since",
      query: "amount > :minAmt",
      projection: "pk, sk, amount, #st",
      names: { "#st": "status" },
      values: {
        ":st": { S: "SHIPPED" },
        ":since": { S: "2026-10-01" },
        ":minAmt": { N: "100" },
      },
      limit: 25,
      scanForward: false,
      sampleDocs: [
        { pk: "CUST#42", sk: "ORD#101", status: "SHIPPED", createdAt: "2026-10-15", amount: 240 },
        { pk: "CUST#42", sk: "ORD#102", status: "SHIPPED", createdAt: "2026-10-20", amount: 55 },
        { pk: "CUST#99", sk: "ORD#103", status: "SHIPPED", createdAt: "2026-11-02", amount: 310 },
      ],
    },
    {
      id: "ddb-partiql-pk",
      bridgeId: "aws-dynamodb",
      mode: "ddb-partiql",
      title: "DynamoDB PartiQL: ExecuteStatement with PK Routing + Projection",
      badge: "PartiQL PK Pushdown",
      badgeKind: "supported",
      description:
        "Extracts partition-key equality from PartiQL WHERE clause to push a direct KeyRange lookup instead of a full table scan, while projecting selected attributes.",
      tableSchema: {
        name: "orders",
        pk: { name: "pk", type: "S" },
        sk: { name: "sk", type: "S" },
      },
      query: 'SELECT pk, sk, amount FROM "orders" WHERE pk = ? AND amount >= ?',
      params: [{ S: "CUST#42" }, { N: "100" }],
      sampleDocs: [
        { pk: "CUST#42", sk: "ORD#101", amount: 240, region: "us-central1" },
        { pk: "CUST#42", sk: "ORD#102", amount: 55, region: "us-central1" },
        { pk: "CUST#99", sk: "ORD#103", amount: 310, region: "us-east1" },
      ],
    },
    {
      id: "ddb-unindexed-scan",
      bridgeId: "aws-dynamodb",
      mode: "ddb-expr",
      title: "DynamoDB Scan: Unindexed Filter (Residual Scan Guard)",
      badge: "Residual Scan Guard",
      badgeKind: "dev_only",
      description:
        "Demonstrates an unindexed DynamoDB Scan without a KeyCondition — highlights BRIDGE_MAX_RESIDUAL_SCAN_DOCS protection and referencedFields projection split.",
      tableSchema: {
        name: "orders",
        pk: { name: "pk", type: "S" },
        sk: { name: "sk", type: "S" },
      },
      indexName: "",
      keyCondition: "",
      query: "contains(tags, :tag) AND amount >= :min",
      projection: "",
      names: {},
      values: { ":tag": { S: "priority" }, ":min": { N: "100" } },
      limit: 0,
      scanForward: true,
      sampleDocs: [
        { pk: "CUST#42", sk: "ORD#1", tags: "priority,express", amount: 180 },
        { pk: "CUST#42", sk: "ORD#2", tags: "standard", amount: 220 },
      ],
    },
    {
      id: "cosmos-sql-pushdown",
      bridgeId: "azure-cosmos-nosql",
      mode: "cosmos-sql",
      title: "Cosmos DB SQL: WherePath / JSON_VALUE Pushdown + ORDER BY",
      badge: "SQL Predicate Pushdown",
      badgeKind: "supported",
      description:
        "Compiles parameterized Cosmos SQL predicates into native Firestore WherePath() and Cloud Spanner JSON_VALUE(fields_json, '$.path') SQL pushdown clauses.",
      containerId: "orders",
      partitionKeyPaths: ["/tenantId"],
      partitionKey: "tenant-acme",
      hasPartitionKey: true,
      query: "SELECT * FROM c WHERE c.status = @st AND c.total >= @min ORDER BY c.total DESC",
      params: { "@st": "paid", "@min": 100 },
      maxItemCount: 20,
      sampleDocs: [
        { id: "o-1", tenantId: "tenant-acme", status: "paid", total: 250, tier: "enterprise" },
        { id: "o-2", tenantId: "tenant-acme", status: "paid", total: 75, tier: "starter" },
        { id: "o-3", tenantId: "tenant-acme", status: "paid", total: 420, tier: "enterprise" },
        { id: "o-4", tenantId: "tenant-acme", status: "cancelled", total: 500, tier: "enterprise" },
      ],
    },
    {
      id: "cosmos-sql-array-residual",
      bridgeId: "azure-cosmos-nosql",
      mode: "cosmos-sql",
      title: "Cosmos DB SQL: ARRAY_CONTAINS Pushdown + Aggregate / Residual",
      badge: "Hybrid Pushdown",
      badgeKind: "discovery_only",
      description:
        "Pushes ARRAY_CONTAINS to Firestore array-contains / Spanner UNNEST(JSON_QUERY_ARRAY(...)) and evaluates residual expressions + field projection in Wasm.",
      containerId: "catalog",
      partitionKeyPaths: ["/category"],
      partitionKey: "",
      hasPartitionKey: false,
      query: "SELECT c.id, c.name, c.price FROM c WHERE ARRAY_CONTAINS(c.tags, @tag) AND CONTAINS(c.name, @kw)",
      params: { "@tag": "cloud", "@kw": "Bridge" },
      maxItemCount: 50,
      sampleDocs: [
        { id: "p-1", category: "infra", name: "Cloud Bridge Core", price: 0, tags: ["cloud", "wasm"] },
        { id: "p-2", category: "infra", name: "Legacy Adapter", price: 99, tags: ["cloud"] },
        { id: "p-3", category: "infra", name: "Local Bridge CLI", price: 0, tags: ["cli"] },
      ],
    },
    {
      id: "cosmos-sql-strict-reject",
      bridgeId: "azure-cosmos-nosql",
      mode: "cosmos-sql",
      title: "Cosmos DB SQL: Unsupported ST_DISTANCE (Strict Mode 400 / 1001)",
      badge: "Unsupported (Strict)",
      badgeKind: "unsupported",
      description:
        "Demonstrates fail-loudly BRIDGE_SEMANTIC_MODE=strict rejection for unsupported spatial builtins — returns HTTP 400 SubStatus 1001 with X-Bridge-Error-Origin: bridge-semantic-strict.",
      containerId: "stores",
      partitionKeyPaths: ["/region"],
      partitionKey: "",
      hasPartitionKey: false,
      query: "SELECT * FROM c WHERE ST_DISTANCE(c.location, @origin) < 5000",
      params: { "@origin": { type: "Point", coordinates: [-122.4, 37.7] } },
      maxItemCount: 10,
      sampleDocs: [
        { id: "s-1", region: "us-west", location: { type: "Point", coordinates: [-122.41, 37.78] } },
      ],
    },
    {
      id: "cosmos-table-odata",
      bridgeId: "azure-cosmos-nosql",
      mode: "table-odata",
      title: "Azure Table API: OData $filter PK/RK KeyRange Pushdown",
      badge: "KeyRange Pushdown",
      badgeKind: "supported",
      description:
        "Compiles Azure Table Storage / Cosmos Table OData $filter predicates on PartitionKey and RowKey into bounded KeyRange scans plus residual numeric evaluation.",
      table: "shipments",
      query: "PartitionKey eq 'us-west' and RowKey ge 'shp-002' and weightKg gt 10",
      selectFields: ["PartitionKey", "RowKey", "weightKg", "carrier"],
      sampleDocs: [
        { PartitionKey: "us-west", RowKey: "shp-001", weightKg: 25, carrier: "fast" },
        { PartitionKey: "us-west", RowKey: "shp-002", weightKg: 18, carrier: "fast" },
        { PartitionKey: "us-west", RowKey: "shp-003", weightKg: 6, carrier: "eco" },
        { PartitionKey: "us-west", RowKey: "shp-004", weightKg: 32, carrier: "air" },
      ],
    },
    {
      id: "cosmos-json-patch",
      bridgeId: "azure-cosmos-nosql",
      mode: "cosmos-patch",
      title: "Cosmos DB PatchItem: Conditional JSON Patch (BigInt-Safe Wasm)",
      badge: "Wasm JSON Patch",
      badgeKind: "supported",
      description:
        "Evaluates conditional Cosmos DB PatchItem operations (incr, set, add, remove) inside bridge-kernel.wasm while preserving >2^53 int64 precision.",
      condition: "from c where c.seq >= 9007199254740992",
      doc: { id: "acct-7", seq: 9007199254740992, status: "pending", retries: 1 },
      operations: [
        { op: "incr", path: "/retries", value: 1 },
        { op: "set", path: "/status", value: "processed" },
      ],
    },
    {
      id: "sns-filter-pubsub",
      bridgeId: "aws-sqs-sns",
      mode: "sns-filter",
      title: "AWS SNS FilterPolicy -> GCP Pub/Sub Subscription Filter (Pushdown)",
      badge: "Pub/Sub Filter Pushdown",
      badgeKind: "supported",
      description:
        "Compiles an AWS SNS MessageAttributes FilterPolicy (exact match + prefix) into a native Google Cloud Pub/Sub Subscription Filter expression (<= 256B) and verifies live message matching in Wasm.",
      scope: "MessageAttributes",
      policy: {
        tier: ["gold", "platinum"],
        region: [{ prefix: "us-" }],
      },
      attributes: {
        tier: { DataType: "String", StringValue: "gold" },
        region: { DataType: "String", StringValue: "us-central1" },
      },
    },
    {
      id: "sns-filter-numeric-residual",
      bridgeId: "aws-sqs-sns",
      mode: "sns-filter",
      title: "AWS SNS FilterPolicy: Numeric Range (Bridge-Side Residual Fallback)",
      badge: "Residual Filter",
      badgeKind: "dev_only",
      description:
        "Pub/Sub subscription filters do not support numeric inequalities; the kernel reports ok=false for pushdown and safely evaluates the numeric range in-bridge with zero false negatives.",
      scope: "MessageAttributes",
      policy: {
        tier: ["gold"],
        amount: [{ numeric: [">=", 100] }],
      },
      attributes: {
        tier: { DataType: "String", StringValue: "gold" },
        amount: { DataType: "Number", StringValue: "250" },
      },
    },
    {
      id: "sb-sql-filter-pubsub",
      bridgeId: "azure-servicebus-queues",
      mode: "sb-sql",
      title: "Azure Service Bus SQL Filter + Action -> GCP Pub/Sub Filter",
      badge: "Pub/Sub Filter + Action",
      badgeKind: "supported",
      description:
        "Compiles an Azure Service Bus Subscription SQL Filter into a native GCP Pub/Sub Subscription Filter and executes a live Service Bus SQL Action mutation in Wasm.",
      expr: "sys.Subject = 'orders.created' AND priority = 'high'",
      action: "SET routed = 'gcp-pubsub'; SET attempts = attempts + 1",
      message: {
        messageId: "msg-901",
        subject: "orders.created",
        appProperties: { priority: "high", attempts: 2 },
      },
    },
  ];

  function filterUsedTokens(expr, mapObj) {
    const out = {};
    if (!mapObj || typeof mapObj !== "object") return out;
    const text = String(expr || "");
    Object.keys(mapObj).forEach(function (k) {
      if (text.indexOf(k) !== -1) {
        setSafeProp(out, k, mapObj[k]);
      }
    });
    return out;
  }

  root.BridgeWasmTranslator = Object.freeze({
    RawJsonValue: RawJsonValue,
    BridgeKernelError: BridgeKernelError,
    encodeJsValue: encodeJsValue,
    decodeCompileResultRange: decodeCompileResultRange,
    loadBridgeKernel: loadBridgeKernel,
    instantiateFromBytes: instantiateFromBytes,
    buildFirestorePreview: buildFirestorePreview,
    buildSpannerPreview: buildSpannerPreview,
    buildBigtablePreview: buildBigtablePreview,
    classifyPushdownStatus: classifyPushdownStatus,
    filterUsedTokens: filterUsedTokens,
    QUERY_PRESETS: QUERY_PRESETS,
  });
})(typeof globalThis !== "undefined" ? globalThis : window);
"""

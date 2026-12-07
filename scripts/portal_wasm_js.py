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
          return /^[A-Za-z_][A-Za-z0-9_]*$/.test(s)
            ? "." + s
            : '["' + s.replace(/\\/g, "\\\\").replace(/"/g, '\\"') + '"]';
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

  // ---- Paste-First Query Auto-Detector, Smart Inference & Repro Builder ----

  const DIALECT_META = Object.freeze({
    auto: {
      id: "auto",
      label: "Auto-Detect",
      bridgeId: "aws-dynamodb",
      placeholder:
        "Paste any Cosmos DB SQL, DynamoDB PartiQL, DynamoDB Query/Scan JSON, DynamoDB expression, Azure Table OData $filter, SNS FilterPolicy JSON, or Service Bus SQL filter...\n\nExample (Cosmos SQL):\nSELECT * FROM c WHERE c.status = 'paid' AND c.total >= 100 ORDER BY c.total DESC\n\nExample (DynamoDB PartiQL):\nSELECT pk, sk, amount FROM \"orders\" WHERE pk = 'CUST#42' AND amount >= 100",
    },
    "cosmos-sql": {
      id: "cosmos-sql",
      label: "Cosmos SQL",
      bridgeId: "azure-cosmos-nosql",
      opName: "QueryItems (cosmos-sql)",
      placeholder: "SELECT * FROM c WHERE c.status = 'paid' AND c.total >= @min ORDER BY c.total DESC",
    },
    "ddb-partiql": {
      id: "ddb-partiql",
      label: "DynamoDB PartiQL",
      bridgeId: "aws-dynamodb",
      opName: "ExecuteStatement (ddb-partiql)",
      placeholder: 'SELECT pk, sk, amount FROM "orders" WHERE pk = \'CUST#42\' AND amount >= 100',
    },
    "ddb-expr": {
      id: "ddb-expr",
      label: "DynamoDB Query / Expr",
      bridgeId: "aws-dynamodb",
      opName: "Query / Scan (ddb-expr)",
      placeholder:
        'Paste a DynamoDB Query/Scan JSON payload or expression, e.g.:\n{\n  "TableName": "orders",\n  "KeyConditionExpression": "pk = :pk AND begins_with(sk, :prefix)",\n  "ExpressionAttributeValues": { ":pk": "CUST#42", ":prefix": "ORD#2026-" }\n}\n-- or simply --\npk = :pk AND begins_with(sk, :prefix)',
    },
    "table-odata": {
      id: "table-odata",
      label: "Table OData",
      bridgeId: "azure-cosmos-nosql",
      opName: "QueryEntities (table-odata)",
      placeholder: "PartitionKey eq 'us-west' and RowKey ge 'shp-002' and weightKg gt 10",
    },
    "cosmos-patch": {
      id: "cosmos-patch",
      label: "Cosmos Patch",
      bridgeId: "azure-cosmos-nosql",
      opName: "PatchItem (cosmos-patch)",
      placeholder:
        '{\n  "condition": "from c where c.status = \'pending\'",\n  "operations": [{ "op": "incr", "path": "/retries", "value": 1 }, { "op": "set", "path": "/status", "value": "processed" }]\n}',
    },
    "sns-filter": {
      id: "sns-filter",
      label: "SNS FilterPolicy",
      bridgeId: "aws-sqs-sns",
      opName: "SetSubscriptionAttributes FilterPolicy (sns-filter)",
      placeholder: '{\n  "tier": ["gold", "platinum"],\n  "region": [{ "prefix": "us-" }]\n}',
    },
    "sb-sql": {
      id: "sb-sql",
      label: "Service Bus SQL",
      bridgeId: "azure-servicebus-queues",
      opName: "CreateRule SqlFilter (sb-sql)",
      placeholder: "sys.Subject = 'orders.created' AND priority = 'high'",
    },
  });

  function stripQuotedStrings(text) {
    const s = String(text || "");
    let out = "";
    let quote = "";
    for (let i = 0; i < s.length; i++) {
      const ch = s[i];
      if (quote) {
        if (ch === "\\" && i + 1 < s.length) {
          i++;
          out += "  ";
          continue;
        }
        if (ch === quote) {
          if (quote === "'" && i + 1 < s.length && s[i + 1] === "'") {
            i++;
            out += "  ";
            continue;
          }
          quote = "";
        }
        out += " ";
      } else {
        if (ch === "'" || ch === '"') {
          quote = ch;
          out += " ";
        } else {
          out += ch;
        }
      }
    }
    return out;
  }

  function isDdbAttributeValueObj(v) {
    if (!v || typeof v !== "object" || Array.isArray(v)) return false;
    const keys = Object.keys(v);
    if (keys.length !== 1) return false;
    const k = keys[0];
    return (
      k === "S" ||
      k === "N" ||
      k === "B" ||
      k === "BOOL" ||
      k === "NULL" ||
      k === "SS" ||
      k === "NS" ||
      k === "BS" ||
      k === "L" ||
      k === "M"
    );
  }

  function normalizeDdbAttrValue(v) {
    if (isDdbAttributeValueObj(v)) return v;
    if (v === null || v === undefined) return { NULL: true };
    if (typeof v === "boolean") return { BOOL: v };
    if (typeof v === "number") return { N: String(v) };
    if (typeof v === "string") return { S: v };
    if (Array.isArray(v)) {
      return { L: v.map(normalizeDdbAttrValue) };
    }
    if (typeof v === "object") {
      const m = {};
      Object.keys(v).forEach(function (k) {
        setSafeProp(m, k, normalizeDdbAttrValue(v[k]));
      });
      return { M: m };
    }
    return { S: String(v) };
  }

  function normalizeDdbValuesMap(raw) {
    const out = {};
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return out;
    Object.keys(raw).forEach(function (k) {
      const key = k.charAt(0) === ":" ? k : ":" + k;
      setSafeProp(out, key, normalizeDdbAttrValue(raw[k]));
    });
    return out;
  }

  function normalizeCosmosParams(raw) {
    const out = {};
    if (!raw) return out;
    if (Array.isArray(raw)) {
      raw.forEach(function (entry) {
        if (entry && typeof entry === "object" && typeof entry.name === "string") {
          const k = entry.name.charAt(0) === "@" ? entry.name : "@" + entry.name;
          setSafeProp(out, k, entry.value);
        }
      });
      return out;
    }
    if (typeof raw === "object") {
      Object.keys(raw).forEach(function (k) {
        const key = k.charAt(0) === "@" ? k : "@" + k;
        setSafeProp(out, key, raw[k]);
      });
    }
    return out;
  }

  function isNumericContext(unquoted, tokenIdx) {
    const before = unquoted.slice(Math.max(0, tokenIdx - 24), tokenIdx).trim();
    if (/(?:>=|<=|>|<|\bBETWEEN|\+|-|\*|\/)$/i.test(before)) {
      return true;
    }
    return false;
  }

  function inferDdbAttrType(attrVal) {
    if (attrVal && typeof attrVal === "object") {
      if (Object.prototype.hasOwnProperty.call(attrVal, "N")) return "N";
      if (Object.prototype.hasOwnProperty.call(attrVal, "B")) return "B";
    }
    return "S";
  }

  function inferDdbSchemaFromExpr(tableName, indexName, keyCond, namesMap, valuesMap) {
    const tbl = (tableName && String(tableName).trim()) || "orders";
    const resolved = String(keyCond || "").replace(/#[A-Za-z_][A-Za-z0-9_]*/g, function (m) {
      return namesMap && namesMap[m] ? String(namesMap[m]) : m.slice(1);
    });
    let pkName = "pk";
    let pkType = "S";
    let skName = "sk";
    let skType = "S";

    const eqMatch = /\b([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(:[A-Za-z_][A-Za-z0-9_]*)/.exec(resolved);
    if (eqMatch) {
      pkName = eqMatch[1];
      if (valuesMap && valuesMap[eqMatch[2]]) {
        pkType = inferDdbAttrType(valuesMap[eqMatch[2]]);
      }
    }
    const skPatterns = [
      /\bbegins_with\s*\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*,\s*(:[A-Za-z_][A-Za-z0-9_]*)/i,
      /\b([A-Za-z_][A-Za-z0-9_]*)\s+BETWEEN\s+(:[A-Za-z_][A-Za-z0-9_]*)/i,
      /\b([A-Za-z_][A-Za-z0-9_]*)\s*(?:>=|<=|>|<)\s*(:[A-Za-z_][A-Za-z0-9_]*)/i,
    ];
    for (let i = 0; i < skPatterns.length; i++) {
      const m = skPatterns[i].exec(resolved);
      if (m && m[1] !== pkName) {
        skName = m[1];
        if (valuesMap && valuesMap[m[2]]) {
          skType = inferDdbAttrType(valuesMap[m[2]]);
        }
        break;
      }
    }

    const schema = {
      name: tbl,
      pk: { name: indexName ? "pk" : pkName, type: indexName ? "S" : pkType },
      sk: { name: indexName ? "sk" : skName, type: indexName ? "S" : skType },
    };
    if (indexName) {
      const gsis = {};
      setSafeProp(gsis, indexName, {
        name: indexName,
        pk: { name: pkName, type: pkType },
        sk: { name: skName, type: skType },
        projectionType: "ALL",
      });
      schema.gsis = gsis;
    }
    return schema;
  }

  function inferPartiqlSchema(sql) {
    const clean = String(sql || "");
    let tableName = "orders";
    const fromQuoted = /\bFROM\s+"([^"]+)"/i.exec(clean);
    const fromBare = /\bFROM\s+([A-Za-z_][A-Za-z0-9_.-]*)/i.exec(clean);
    if (fromQuoted) {
      tableName = fromQuoted[1].split(".")[0];
    } else if (fromBare) {
      tableName = fromBare[1].split(".")[0];
    }

    const unquoted = stripQuotedStrings(clean);
    let pkName = "pk";
    let skName = "sk";
    const whereIdx = unquoted.search(/\bWHERE\b/i);
    if (whereIdx !== -1) {
      const wherePart = unquoted.slice(whereIdx + 5);
      const eqMatch = /\b([A-Za-z_][A-Za-z0-9_]*)\s*=/i.exec(wherePart);
      if (eqMatch) {
        pkName = eqMatch[1];
      }
      const rangeMatch = /\b([A-Za-z_][A-Za-z0-9_]*)\s*(?:>=|<=|>|<|BETWEEN)\b/i.exec(wherePart);
      if (rangeMatch && rangeMatch[1] !== pkName) {
        skName = rangeMatch[1];
      }
    }
    return {
      name: tableName,
      pk: { name: pkName, type: "S" },
      sk: { name: skName, type: "S" },
    };
  }

  function tryParseJson(text) {
    const s = String(text || "").trim();
    if (!s || (s[0] !== "{" && s[0] !== "[")) return null;
    try {
      return JSON.parse(s);
    } catch (_err) {
      return null;
    }
  }

  function detectQueryDialect(rawText, forcedDialect) {
    if (forcedDialect && forcedDialect !== "auto" && DIALECT_META[forcedDialect]) {
      return forcedDialect;
    }
    const trimmed = String(rawText || "").trim();
    if (!trimmed) return "cosmos-sql";

    const parsed = tryParseJson(trimmed);
    if (parsed !== null) {
      if (Array.isArray(parsed)) {
        if (parsed.length > 0 && parsed[0] && typeof parsed[0] === "object" && "op" in parsed[0]) {
          return "cosmos-patch";
        }
        return "cosmos-patch";
      }
      if (typeof parsed === "object") {
        if (typeof parsed.Statement === "string") return "ddb-partiql";
        if (
          "KeyConditionExpression" in parsed ||
          "FilterExpression" in parsed ||
          "ExpressionAttributeValues" in parsed ||
          "TableName" in parsed ||
          "IndexName" in parsed
        ) {
          return "ddb-expr";
        }
        if (typeof parsed.query === "string") return "cosmos-sql";
        if (Array.isArray(parsed.operations)) return "cosmos-patch";
        return "sns-filter";
      }
    }

    const unquoted = stripQuotedStrings(trimmed);
    if (/^\s*SELECT\b/i.test(unquoted)) {
      if (
        /\bFROM\s+(?:c|root)\b/i.test(unquoted) ||
        /\bc\.[A-Za-z_]/.test(unquoted) ||
        /@[A-Za-z_][A-Za-z0-9_]*/.test(unquoted) ||
        /\b(?:ARRAY_CONTAINS|ST_DISTANCE|ST_WITHIN|IS_DEFINED|STRINGEQUALS|VALUE\s+)/i.test(unquoted)
      ) {
        return "cosmos-sql";
      }
      return "ddb-partiql";
    }

    if (/^\s*\$filter\s*=/i.test(trimmed) || /\b(?:PartitionKey|RowKey)\b/.test(unquoted)) {
      return "table-odata";
    }
    if (/\b(?:eq|ne|gt|ge|lt|le)\b/.test(unquoted) && !/[=<>]/.test(unquoted)) {
      return "table-odata";
    }

    if (
      /\bsys\.[A-Za-z_]/i.test(unquoted) ||
      /\buser\.[A-Za-z_]/i.test(unquoted) ||
      /^\s*SET\s+/i.test(unquoted)
    ) {
      return "sb-sql";
    }

    if (
      /:[A-Za-z_][A-Za-z0-9_]*/.test(unquoted) ||
      /#[A-Za-z_][A-Za-z0-9_]*/.test(unquoted) ||
      /\b(?:begins_with|attribute_exists|attribute_not_exists|attribute_type|contains|size)\s*\(/i.test(
        unquoted
      )
    ) {
      return "ddb-expr";
    }

    if (/\bFROM\s+c\b/i.test(unquoted)) {
      return "cosmos-sql";
    }

    if (/[=<>]/.test(unquoted) && !/\bSELECT\b/i.test(unquoted)) {
      return "sb-sql";
    }

    return "cosmos-sql";
  }

  function formatPresetAsPrimaryInput(preset) {
    if (!preset) return "";
    if (preset.mode === "cosmos-sql" || preset.mode === "ddb-partiql" || preset.mode === "table-odata") {
      return preset.query || "";
    }
    if (preset.mode === "sb-sql") {
      return preset.expr || "";
    }
    if (preset.mode === "sns-filter") {
      return JSON.stringify(preset.policy || {}, null, 2);
    }
    if (preset.mode === "cosmos-patch") {
      return JSON.stringify(
        {
          condition: preset.condition || "",
          operations: preset.operations || [],
        },
        null,
        2
      );
    }
    if (preset.mode === "ddb-expr") {
      const payload = {
        TableName: (preset.tableSchema && preset.tableSchema.name) || "orders",
      };
      if (preset.indexName) payload.IndexName = preset.indexName;
      if (preset.keyCondition) payload.KeyConditionExpression = preset.keyCondition;
      if (preset.query) payload.FilterExpression = preset.query;
      if (preset.projection) payload.ProjectionExpression = preset.projection;
      if (preset.names && Object.keys(preset.names).length > 0) {
        payload.ExpressionAttributeNames = preset.names;
      }
      if (preset.values && Object.keys(preset.values).length > 0) {
        payload.ExpressionAttributeValues = preset.values;
      }
      if (preset.limit && preset.limit > 0) payload.Limit = preset.limit;
      if (preset.scanForward === false) payload.ScanIndexForward = false;
      return JSON.stringify(payload, null, 2);
    }
    return "";
  }

  function preparePastedQuery(rawText, options) {
    const opts = options || {};
    const trimmed = String(rawText || "").trim();
    if (!trimmed) {
      throw new Error("Paste a Cosmos SQL, DynamoDB, OData, SNS, or Service Bus query to translate.");
    }
    const mode = detectQueryDialect(trimmed, opts.dialect || "auto");
    const assumptions = [];
    const parsedJson = tryParseJson(trimmed);

    if (mode === "cosmos-sql") {
      let queryStr = trimmed;
      let embeddedParams = {};
      if (parsedJson && typeof parsedJson === "object" && typeof parsedJson.query === "string") {
        queryStr = parsedJson.query.trim();
        embeddedParams = normalizeCosmosParams(parsedJson.parameters || parsedJson.params);
      }
      if (queryStr.endsWith(";")) {
        queryStr = queryStr.slice(0, -1).trim();
      }
      const userParams = normalizeCosmosParams(opts.params);
      const params = Object.assign({}, embeddedParams, userParams);

      const unquoted = stripQuotedStrings(queryStr);
      const paramRe = /@[A-Za-z_][A-Za-z0-9_]*/g;
      let match;
      while ((match = paramRe.exec(unquoted)) !== null) {
        const tok = match[0];
        if (!Object.prototype.hasOwnProperty.call(params, tok)) {
          let inferredVal;
          const before = unquoted.slice(Math.max(0, match.index - 32), match.index);
          if (/ST_DISTANCE\s*\(/i.test(before)) {
            inferredVal = { type: "Point", coordinates: [-122.4, 37.7] };
          } else if (isNumericContext(unquoted, match.index)) {
            inferredVal = 100;
          } else {
            inferredVal = "sample_" + tok.slice(1);
          }
          setSafeProp(params, tok, inferredVal);
          assumptions.push("Auto-filled parameter " + tok + " = " + JSON.stringify(inferredVal));
        }
      }

      const containerId = (opts.containerId && String(opts.containerId).trim()) || "orders";
      const pk = (opts.partitionKey && String(opts.partitionKey).trim()) || "";
      const pkPaths =
        Array.isArray(opts.partitionKeyPaths) && opts.partitionKeyPaths.length > 0
          ? opts.partitionKeyPaths
          : ["/tenantId"];
      const maxItemCount = opts.limit > 0 ? opts.limit : 20;

      return {
        mode: "cosmos-sql",
        bridgeId: "azure-cosmos-nosql",
        label: DIALECT_META["cosmos-sql"].label,
        opName: DIALECT_META["cosmos-sql"].opName,
        rawQuery: queryStr,
        compileReq: {
          dialect: "cosmos-sql",
          query: queryStr,
          params: params,
          containerId: containerId,
          partitionKeyPaths: pkPaths,
          partitionKey: pk,
          hasPartitionKey: Boolean(pk),
          maxItemCount: maxItemCount,
        },
        evalBaseReq: {
          dialect: "cosmos-sql",
          query: queryStr,
          params: params,
        },
        assumptions: assumptions,
        sampleDocs: Array.isArray(opts.sampleDocs) ? opts.sampleDocs : [],
      };
    }

    if (mode === "ddb-partiql") {
      let queryStr = trimmed;
      let embeddedParams = [];
      if (parsedJson && typeof parsedJson === "object" && typeof parsedJson.Statement === "string") {
        queryStr = parsedJson.Statement.trim();
        embeddedParams = Array.isArray(parsedJson.Parameters)
          ? parsedJson.Parameters.map(normalizeDdbAttrValue)
          : [];
      }
      if (queryStr.endsWith(";")) {
        queryStr = queryStr.slice(0, -1).trim();
      }
      let params =
        Array.isArray(opts.params) && opts.params.length > 0
          ? opts.params.map(normalizeDdbAttrValue)
          : embeddedParams.slice();

      const unquoted = stripQuotedStrings(queryStr);
      let qIdx = 0;
      for (let i = 0; i < unquoted.length; i++) {
        if (unquoted[i] === "?") {
          if (qIdx >= params.length) {
            const val = isNumericContext(unquoted, i)
              ? { N: "100" }
              : { S: "sample-" + String(qIdx + 1) };
            params.push(val);
            assumptions.push("Auto-filled positional ?[" + qIdx + "] = " + JSON.stringify(val));
          }
          qIdx++;
        }
      }

      let schema = opts.tableSchema;
      if (!schema) {
        schema = inferPartiqlSchema(queryStr);
        assumptions.push(
          'Inferred TableSchema: table="' + schema.name + '", pk="' + schema.pk.name + '"'
        );
      }

      return {
        mode: "ddb-partiql",
        bridgeId: "aws-dynamodb",
        label: DIALECT_META["ddb-partiql"].label,
        opName: DIALECT_META["ddb-partiql"].opName,
        rawQuery: queryStr,
        compileReq: {
          dialect: "ddb-partiql",
          tableSchema: schema,
          query: queryStr,
          params: params,
        },
        evalBaseReq: {
          dialect: "ddb-partiql",
          query: queryStr,
          params: params,
        },
        assumptions: assumptions,
        sampleDocs: Array.isArray(opts.sampleDocs) ? opts.sampleDocs : [],
      };
    }

    if (mode === "ddb-expr") {
      let tableName = "orders";
      let indexName = (opts.indexName && String(opts.indexName).trim()) || "";
      let keyCond = "";
      let filterExpr = "";
      let projection = (opts.projection && String(opts.projection).trim()) || "";
      let limit = opts.limit > 0 ? opts.limit : 0;
      let scanForward = opts.scanForward !== false;
      let names = {};
      let values = {};

      if (parsedJson && typeof parsedJson === "object" && !Array.isArray(parsedJson)) {
        if (typeof parsedJson.TableName === "string" && parsedJson.TableName.trim()) {
          tableName = parsedJson.TableName.trim();
        }
        if (typeof parsedJson.IndexName === "string" && parsedJson.IndexName.trim() && !indexName) {
          indexName = parsedJson.IndexName.trim();
        }
        if (typeof parsedJson.KeyConditionExpression === "string") {
          keyCond = parsedJson.KeyConditionExpression.trim();
        }
        if (typeof parsedJson.FilterExpression === "string") {
          filterExpr = parsedJson.FilterExpression.trim();
        }
        if (typeof parsedJson.ProjectionExpression === "string" && !projection) {
          projection = parsedJson.ProjectionExpression.trim();
        }
        if (typeof parsedJson.Limit === "number" && parsedJson.Limit > 0 && !limit) {
          limit = parsedJson.Limit;
        }
        if (parsedJson.ScanIndexForward === false) {
          scanForward = false;
        }
        if (parsedJson.ExpressionAttributeNames && typeof parsedJson.ExpressionAttributeNames === "object") {
          Object.keys(parsedJson.ExpressionAttributeNames).forEach(function (k) {
            setSafeProp(names, k, parsedJson.ExpressionAttributeNames[k]);
          });
        }
        if (parsedJson.ExpressionAttributeValues && typeof parsedJson.ExpressionAttributeValues === "object") {
          values = normalizeDdbValuesMap(parsedJson.ExpressionAttributeValues);
        }
      } else {
        // Plain pasted DynamoDB expression: treat as KeyCondition if it begins with an equality
        // predicate (e.g. `pk = :pk AND begins_with(sk, :s)`), else as a Scan FilterExpression.
        const single = trimmed;
        if (/^(?:#?[A-Za-z_][A-Za-z0-9_]*)\s*=\s*:[A-Za-z_][A-Za-z0-9_]*/.test(single)) {
          const parts = single
            .split(/\bAND\b/i)
            .map(function (p) {
              return p.trim();
            })
            .filter(Boolean);
          if (parts.length > 2) {
            keyCond = parts.slice(0, 2).join(" AND ");
            filterExpr = parts.slice(2).join(" AND ");
            assumptions.push(
              "Split pasted expression into KeyConditionExpression + FilterExpression"
            );
          } else if (
            parts.length === 2 &&
            /\b(?:contains|attribute_exists|attribute_not_exists|attribute_type|size)\s*\(/i.test(
              parts[1]
            )
          ) {
            keyCond = parts[0];
            filterExpr = parts[1];
            assumptions.push(
              "Split key equality into KeyConditionExpression and non-key function into FilterExpression"
            );
          } else {
            keyCond = single;
          }
        } else {
          filterExpr = single;
          assumptions.push("No key equality detected — compiled as DynamoDB Scan FilterExpression");
        }
      }

      if (opts.names && typeof opts.names === "object") {
        Object.keys(opts.names).forEach(function (k) {
          setSafeProp(names, k, opts.names[k]);
        });
      }
      if (opts.params && typeof opts.params === "object" && !Array.isArray(opts.params)) {
        const userVals = normalizeDdbValuesMap(opts.params);
        Object.keys(userVals).forEach(function (k) {
          setSafeProp(values, k, userVals[k]);
        });
      }

      const combinedExpr = [keyCond, filterExpr, projection].filter(Boolean).join(" ");
      const unquoted = stripQuotedStrings(combinedExpr);

      const nameRe = /#[A-Za-z_][A-Za-z0-9_]*/g;
      let nm;
      while ((nm = nameRe.exec(unquoted)) !== null) {
        const tok = nm[0];
        if (!Object.prototype.hasOwnProperty.call(names, tok)) {
          setSafeProp(names, tok, tok.slice(1));
          assumptions.push("Auto-mapped " + tok + ' -> "' + tok.slice(1) + '"');
        }
      }

      const valRe = /:[A-Za-z_][A-Za-z0-9_]*/g;
      let vm;
      while ((vm = valRe.exec(unquoted)) !== null) {
        const tok = vm[0];
        if (!Object.prototype.hasOwnProperty.call(values, tok)) {
          const inferred = isNumericContext(unquoted, vm.index)
            ? { N: "100" }
            : { S: "sample_" + tok.slice(1) };
          setSafeProp(values, tok, inferred);
          assumptions.push("Auto-filled " + tok + " = " + JSON.stringify(inferred));
        }
      }

      let schema = opts.tableSchema;
      if (!schema) {
        schema = inferDdbSchemaFromExpr(tableName, indexName, keyCond, names, values);
        assumptions.push(
          'Inferred TableSchema: table="' +
            schema.name +
            '", pk="' +
            (indexName ? schema.gsis[indexName].pk.name : schema.pk.name) +
            '"' +
            (indexName ? ' (GSI "' + indexName + '")' : "")
        );
      }

      const effEvalExpr = [keyCond, filterExpr].filter(Boolean).join(" AND ");
      return {
        mode: "ddb-expr",
        bridgeId: "aws-dynamodb",
        label: DIALECT_META["ddb-expr"].label,
        opName: keyCond ? "Query (ddb-expr)" : "Scan (ddb-expr)",
        rawQuery: trimmed,
        compileReq: {
          dialect: "ddb-expr",
          tableSchema: schema,
          indexName: indexName,
          keyCondition: keyCond,
          query: filterExpr,
          projection: projection,
          names: names,
          values: values,
          limit: limit,
          scanForward: scanForward,
        },
        evalBaseReq: effEvalExpr
          ? {
              dialect: "ddb-expr",
              query: effEvalExpr,
              projection: projection,
              names: filterUsedTokens(effEvalExpr + " " + projection, names),
              values: filterUsedTokens(effEvalExpr, values),
            }
          : null,
        assumptions: assumptions,
        sampleDocs: Array.isArray(opts.sampleDocs) ? opts.sampleDocs : [],
      };
    }

    if (mode === "table-odata") {
      let expr = trimmed;
      if (/^\$filter\s*=/i.test(expr)) {
        expr = expr.replace(/^\$filter\s*=/i, "").trim();
      }
      const tbl = (opts.table && String(opts.table).trim()) || "shipments";
      const selectFields = Array.isArray(opts.selectFields) ? opts.selectFields : [];
      return {
        mode: "table-odata",
        bridgeId: "azure-cosmos-nosql",
        label: DIALECT_META["table-odata"].label,
        opName: DIALECT_META["table-odata"].opName,
        rawQuery: expr,
        compileReq: {
          dialect: "table-odata",
          table: tbl,
          query: expr,
          selectFields: selectFields,
        },
        evalBaseReq: {
          dialect: "table-odata",
          query: expr,
          selectFields: selectFields,
        },
        assumptions: assumptions,
        sampleDocs: Array.isArray(opts.sampleDocs) ? opts.sampleDocs : [],
      };
    }

    if (mode === "cosmos-patch") {
      let condition = "";
      let operations = [];
      let doc =
        opts.sampleDoc && typeof opts.sampleDoc === "object" && !Array.isArray(opts.sampleDoc)
          ? opts.sampleDoc
          : { id: "item-1", status: "pending", retries: 1 };
      if (Array.isArray(parsedJson)) {
        operations = parsedJson;
      } else if (parsedJson && typeof parsedJson === "object") {
        condition = typeof parsedJson.condition === "string" ? parsedJson.condition : "";
        operations = Array.isArray(parsedJson.operations) ? parsedJson.operations : [];
        if (parsedJson.doc && typeof parsedJson.doc === "object") {
          doc = parsedJson.doc;
        }
      } else {
        throw new Error(
          'Cosmos Patch expects JSON like {"condition": "from c where ...", "operations": [{"op":"set","path":"/status","value":"done"}]}'
        );
      }
      if (!opts.sampleDoc && !(parsedJson && parsedJson.doc)) {
        assumptions.push("Used default sample document " + JSON.stringify(doc));
      }
      return {
        mode: "cosmos-patch",
        bridgeId: "azure-cosmos-nosql",
        label: DIALECT_META["cosmos-patch"].label,
        opName: DIALECT_META["cosmos-patch"].opName,
        rawQuery: trimmed,
        patchReq: {
          doc: doc,
          condition: condition,
          operations: operations,
        },
        assumptions: assumptions,
        sampleDocs: [],
      };
    }

    if (mode === "sns-filter") {
      if (!parsedJson || typeof parsedJson !== "object" || Array.isArray(parsedJson)) {
        throw new Error(
          'SNS FilterPolicy expects a JSON object like {"tier": ["gold"], "region": [{"prefix": "us-"}]}'
        );
      }
      const scope = (opts.scope && String(opts.scope).trim()) || "MessageAttributes";
      const attrs =
        opts.sampleAttrs && typeof opts.sampleAttrs === "object"
          ? opts.sampleAttrs
          : {
              tier: { DataType: "String", StringValue: "gold" },
              region: { DataType: "String", StringValue: "us-central1" },
            };
      return {
        mode: "sns-filter",
        bridgeId: "aws-sqs-sns",
        label: DIALECT_META["sns-filter"].label,
        opName: DIALECT_META["sns-filter"].opName,
        rawQuery: JSON.stringify(parsedJson, null, 2),
        snsReq: {
          policyStr: JSON.stringify(parsedJson),
          scope: scope,
          attributes: attrs,
        },
        assumptions: assumptions,
        sampleDocs: [],
      };
    }

    // sb-sql
    let expr = trimmed;
    let action = (opts.action && String(opts.action).trim()) || "";
    const msg =
      opts.sampleMessage && typeof opts.sampleMessage === "object"
        ? opts.sampleMessage
        : {
            messageId: "msg-1",
            subject: "orders.created",
            appProperties: { priority: "high", attempts: 1 },
          };
    return {
      mode: "sb-sql",
      bridgeId: "azure-servicebus-queues",
      label: DIALECT_META["sb-sql"].label,
      opName: DIALECT_META["sb-sql"].opName,
      rawQuery: expr,
      sbReq: {
        expr: expr,
        action: action,
        message: msg,
      },
      assumptions: assumptions,
      sampleDocs: [],
    };
  }

  function buildIssueReport(ctx) {
    const c = ctx || {};
    const bridgeSlug = c.bridgeId || "aws-dynamodb";
    const dialect = c.mode || "unknown";
    const opName = c.opName || dialect;
    const isErr = Boolean(c.error);
    const errorOrigin = isErr
      ? (c.error && c.error.errorOrigin) || "bridge-validation"
      : "none (unexpected translation / pushdown)";

    const reproObj = {
      schemaVersion: "portal.query.repro.v1",
      bridgeSlug: bridgeSlug,
      dialect: dialect,
      rawInput: String(c.rawQuery || "").slice(0, 1800),
      assumptions: Array.isArray(c.assumptions) ? c.assumptions.slice(0, 8) : [],
      wasmKernelSha256: c.wasmSha256 || "",
    };
    if (c.error) {
      reproObj.error = {
        httpStatus: c.error.httpStatus || 400,
        code: c.error.code || "Error",
        subStatus: c.error.subStatus || 0,
        errorOrigin: errorOrigin,
        message: String(c.error.message || c.error),
      };
    } else if (c.pushdownSummary) {
      reproObj.pushdownSummary = c.pushdownSummary;
    }

    const reproJson = JSON.stringify(reproObj, null, 2);
    const shortSnippet =
      reproJson.length > 2600 ? reproJson.slice(0, 2600) + "\n... (truncated — click Copy Repro JSON for full payload)" : reproJson;

    const title = "[Bug]: [" + bridgeSlug + "] " + dialect + " query translation issue";
    const params = new URLSearchParams();
    params.set("template", "bug_report.yml");
    params.set("title", title);
    params.set("bridge_slug", bridgeSlug);
    params.set("sdk_language_and_version", "Portal In-Browser Wasm Kernel (v0.5.0)");
    params.set("operation_name", opName);
    params.set("error_origin_header", errorOrigin);
    params.set(
      "repro_snippet",
      "<!-- Reminder: remove any proprietary table names or secrets before submitting. -->\n```json\n" +
        shortSnippet +
        "\n```"
    );

    return {
      title: title,
      bridgeSlug: bridgeSlug,
      operationName: opName,
      errorOrigin: errorOrigin,
      reproJson: reproJson,
      githubUrl: "https://github.com/mdhedley/cloud-migration-bridges/issues/new?" + params.toString(),
    };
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
    DIALECT_META: DIALECT_META,
    detectQueryDialect: detectQueryDialect,
    formatPresetAsPrimaryInput: formatPresetAsPrimaryInput,
    preparePastedQuery: preparePastedQuery,
    buildIssueReport: buildIssueReport,
    QUERY_PRESETS: QUERY_PRESETS,
  });
})(typeof globalThis !== "undefined" ? globalThis : window);
"""

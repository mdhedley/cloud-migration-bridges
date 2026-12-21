import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WASI } from "node:wasi";
import {
  type BatchValue,
  type CompileResult,
  RawJsonValue,
  batchObjectGet,
  batchValueToJs,
  decodeBatchRange,
  decodeBatchValue,
  decodeBatchValueJsRange,
  decodeCompileResultRange,
  decodeMatchedIndicesRange,
  encodeJsValueShared,
} from "./batchCodec.js";

export const SCRATCH_BUFFER_SIZE = 65_536;
export const MAX_LIVE_ALLOC_BYTES = 64 * 1024 * 1024; // Mirrors abi.MaxLiveAllocBytes (64 MiB)
export const STATUS_OK = 0x00;
export const STATUS_ERR = 0x01;

export interface BridgeKernelErrorInit {
  readonly httpStatus: number;
  readonly code: string;
  readonly subStatus: number;
  readonly hasSubStatus: boolean;
  readonly errorOrigin: string;
  readonly kind: string;
  readonly message: string;
}

export class BridgeKernelError extends Error {
  readonly httpStatus: number;
  readonly code: string;
  readonly subStatus: number;
  readonly hasSubStatus: boolean;
  readonly errorOrigin: string;
  readonly kind: string;

  constructor(init: BridgeKernelErrorInit) {
    super(init.message);
    this.name = "BridgeKernelError";
    this.httpStatus = init.httpStatus;
    this.code = init.code;
    this.subStatus = init.subStatus;
    this.hasSubStatus = init.hasSubStatus;
    this.errorOrigin = init.errorOrigin;
    this.kind = init.kind;
  }
}

export type KernelOpName =
  | "compile_query"
  | "eval_residual_batch"
  | "eval_cosmos_patch"
  | "eval_sns_filter"
  | "eval_sb_sql_filter";

interface WasmKernelExports {
  readonly memory: WebAssembly.Memory;
  get_scratch_buf(): number;
  alloc(size: number): number;
  free(ptr: number): void;
  live_alloc_count(): number;
  compile_query(inPtr: number, inLen: number): bigint;
  eval_residual_batch(inPtr: number, inLen: number): bigint;
  eval_cosmos_patch(inPtr: number, inLen: number): bigint;
  eval_sns_filter(inPtr: number, inLen: number): bigint;
  eval_sb_sql_filter(inPtr: number, inLen: number): bigint;
}

export function resolveKernelWasmPath(explicitPath?: string): string {
  if (explicitPath) {
    if (!fs.existsSync(explicitPath)) {
      throw new Error(`bridge-kernel.wasm not found at explicit path: ${explicitPath}`);
    }
    return explicitPath;
  }

  const envPath = process.env["BRIDGE_KERNEL_WASM_PATH"]?.trim();
  if (envPath) {
    if (!fs.existsSync(envPath)) {
      throw new Error(`bridge-kernel.wasm not found at BRIDGE_KERNEL_WASM_PATH: ${envPath}`);
    }
    return envPath;
  }

  const candidates = [
    new URL("./wasm/bridge-kernel.wasm", import.meta.url),
    new URL("../../../wasm/bridge-kernel.wasm", import.meta.url),
    new URL("../../../../wasm/bridge-kernel.wasm", import.meta.url),
  ];

  for (const url of candidates) {
    const p = fileURLToPath(url);
    if (fs.existsSync(p)) {
      return p;
    }
  }

  let dir = path.dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 8; i++) {
    const direct = path.join(dir, "wasm", "bridge-kernel.wasm");
    if (fs.existsSync(direct)) {
      return direct;
    }
    const sdks = path.join(dir, "sdks", "wasm", "bridge-kernel.wasm");
    if (fs.existsSync(sdks)) {
      return sdks;
    }
    const parent = path.dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }

  throw new Error(
    "Unable to locate bridge-kernel.wasm (checked BRIDGE_KERNEL_WASM_PATH, dist/wasm/bridge-kernel.wasm, and sdks/wasm/bridge-kernel.wasm)",
  );
}

function decodeErrorEnvelope(errPayload: Uint8Array): BridgeKernelError {
  if (errPayload.byteLength === 0) {
    return new BridgeKernelError({
      httpStatus: 500,
      code: "InternalError",
      subStatus: 0,
      hasSubStatus: false,
      errorOrigin: "",
      kind: "internal",
      message: "kernel error encoding failed",
    });
  }
  const val = decodeBatchValue(errPayload);
  const httpStatusVal = batchObjectGet(val, "httpStatus");
  const codeVal = batchObjectGet(val, "code");
  const subStatusVal = batchObjectGet(val, "subStatus");
  const hasSubStatusVal = batchObjectGet(val, "hasSubStatus");
  const errorOriginVal = batchObjectGet(val, "errorOrigin");
  const kindVal = batchObjectGet(val, "kind");
  const messageVal = batchObjectGet(val, "message");

  const httpStatus =
    httpStatusVal && (httpStatusVal.kind === 0x02 || httpStatusVal.kind === 0x03)
      ? Number(httpStatusVal.value)
      : 400;
  const subStatus =
    subStatusVal && (subStatusVal.kind === 0x02 || subStatusVal.kind === 0x03)
      ? Number(subStatusVal.value)
      : 0;
  const hasSubStatus = hasSubStatusVal?.kind === 0x01 ? hasSubStatusVal.value : false;
  const code = codeVal?.kind === 0x05 ? codeVal.value : "BadRequest";
  const errorOrigin = errorOriginVal?.kind === 0x05 ? errorOriginVal.value : "";
  const kind = kindVal?.kind === 0x05 ? kindVal.value : "invalid_argument";
  const message = messageVal?.kind === 0x05 ? messageVal.value : "Bridge kernel error";

  return new BridgeKernelError({
    httpStatus,
    code,
    subStatus,
    hasSubStatus,
    errorOrigin,
    kind,
    message,
  });
}

export class KernelInstance {
  private readonly exports: WasmKernelExports;
  private readonly fnCompileQuery: (inPtr: number, inLen: number) => bigint;
  private readonly fnEvalResidualBatch: (inPtr: number, inLen: number) => bigint;
  private readonly fnEvalCosmosPatch: (inPtr: number, inLen: number) => bigint;
  private readonly fnEvalSnsFilter: (inPtr: number, inLen: number) => bigint;
  private readonly fnEvalSbSqlFilter: (inPtr: number, inLen: number) => bigint;
  private readonly fnAlloc: (size: number) => number;
  private readonly fnFree: (ptr: number) => void;
  private readonly fnLiveAllocCount: () => number;
  private memBuf: ArrayBuffer | null = null;
  private memU8: Uint8Array | null = null;
  readonly scratchPtr: number;

  constructor(compiledModule: WebAssembly.Module) {
    const wasi = new WASI({
      version: "preview1",
      env: {
        GOGC: "500",
        GOMEMLIMIT: "64MiB",
      },
    });
    const instance = new WebAssembly.Instance(
      compiledModule,
      wasi.getImportObject() as WebAssembly.Imports,
    );
    wasi.initialize(instance);
    this.exports = instance.exports as unknown as WasmKernelExports;
    this.fnCompileQuery = this.exports.compile_query;
    this.fnEvalResidualBatch = this.exports.eval_residual_batch;
    this.fnEvalCosmosPatch = this.exports.eval_cosmos_patch;
    this.fnEvalSnsFilter = this.exports.eval_sns_filter;
    this.fnEvalSbSqlFilter = this.exports.eval_sb_sql_filter;
    this.fnAlloc = this.exports.alloc;
    this.fnFree = this.exports.free;
    this.fnLiveAllocCount = this.exports.live_alloc_count;
    this.scratchPtr = this.exports.get_scratch_buf() >>> 0;
    if (this.scratchPtr === 0) {
      throw new Error("bridge-kernel: get_scratch_buf() returned 0");
    }
  }

  private getMemoryU8(): Uint8Array {
    const buf = this.exports.memory.buffer;
    if (buf !== this.memBuf || this.memU8 === null) {
      this.memBuf = buf;
      this.memU8 = new Uint8Array(buf);
    }
    return this.memU8;
  }

  private getOpFn(op: KernelOpName): (inPtr: number, inLen: number) => bigint {
    switch (op) {
      case "compile_query":
        return this.fnCompileQuery;
      case "eval_residual_batch":
        return this.fnEvalResidualBatch;
      case "eval_cosmos_patch":
        return this.fnEvalCosmosPatch;
      case "eval_sns_filter":
        return this.fnEvalSnsFilter;
      case "eval_sb_sql_filter":
        return this.fnEvalSbSqlFilter;
    }
  }

  liveAllocCount(): number {
    return this.fnLiveAllocCount() >>> 0;
  }

  callAndDecode<T>(
    op: KernelOpName,
    reqBytes: Uint8Array,
    decodePayload: (mem: Uint8Array, start: number, end: number) => T,
  ): T {
    const fn = this.getOpFn(op);
    const reqLen = reqBytes.byteLength;
    let packed: bigint;

    if (reqLen <= SCRATCH_BUFFER_SIZE) {
      if (reqLen > 0) {
        this.getMemoryU8().set(reqBytes, this.scratchPtr);
      }
      packed = fn(this.scratchPtr, reqLen);
    } else {
      if (reqLen > MAX_LIVE_ALLOC_BYTES) {
        throw new Error(
          `bridge-kernel: request size ${reqLen} exceeds ABI memory budget ${MAX_LIVE_ALLOC_BYTES}`,
        );
      }
      const inPtr = this.fnAlloc(reqLen) >>> 0;
      if (inPtr === 0) {
        throw new Error(`bridge-kernel: alloc(${reqLen}) returned 0 (ABI memory budget exceeded)`);
      }
      try {
        this.getMemoryU8().set(reqBytes, inPtr);
        packed = fn(inPtr, reqLen);
      } finally {
        this.fnFree(inPtr);
      }
    }

    const outPtr = Number((packed >> 32n) & 0xffffffffn);
    const outLen = Number(packed & 0xffffffffn);
    try {
      if (outLen === 0) {
        throw new Error(`bridge-kernel: empty response from ${op}`);
      }
      const mem = this.getMemoryU8();
      const status = mem[outPtr]!;
      if (status === STATUS_OK) {
        return decodePayload(mem, outPtr + 1, outPtr + outLen);
      }
      if (status === STATUS_ERR) {
        throw decodeErrorEnvelope(mem.slice(outPtr + 1, outPtr + outLen));
      }
      throw new Error(`bridge-kernel: unknown response status 0x${status.toString(16)}`);
    } finally {
      if (outPtr !== this.scratchPtr && outPtr !== 0) {
        this.fnFree(outPtr);
      }
    }
  }

  callRaw(op: KernelOpName, reqBytes: Uint8Array): Uint8Array {
    return this.callAndDecode(op, reqBytes, (mem, start, end) => mem.slice(start, end));
  }
}

export interface KernelPoolOptions {
  readonly wasmPath?: string;
  readonly maxInstances?: number;
}

export class KernelPool {
  readonly maxInstances: number;
  private readonly wasmPath?: string;
  private compiledModule?: WebAssembly.Module;
  private compilePromise?: Promise<WebAssembly.Module>;
  private readonly allInstances: KernelInstance[] = [];
  private readonly ownedInstances = new Set<KernelInstance>();
  private readonly inUse = new Set<KernelInstance>();
  private readonly idle: KernelInstance[] = [];
  private readonly waiters: Array<(inst: KernelInstance) => void> = [];

  constructor(options: KernelPoolOptions = {}) {
    const cpuCount = Math.max(1, os.cpus().length || 1);
    const rawMax = options.maxInstances;
    const requested =
      typeof rawMax === "number" && Number.isFinite(rawMax) ? Math.floor(rawMax) : cpuCount;
    this.maxInstances = Math.max(1, Math.min(requested, 8));
    this.wasmPath = options.wasmPath;
  }

  private getModuleSync(): WebAssembly.Module {
    if (!this.compiledModule) {
      const resolved = resolveKernelWasmPath(this.wasmPath);
      const bytes = fs.readFileSync(resolved);
      this.compiledModule = new WebAssembly.Module(bytes);
    }
    return this.compiledModule;
  }

  private async getModuleAsync(): Promise<WebAssembly.Module> {
    if (this.compiledModule) {
      return this.compiledModule;
    }
    if (!this.compilePromise) {
      const pending = (async () => {
        const resolved = resolveKernelWasmPath(this.wasmPath);
        const bytes = await fs.promises.readFile(resolved);
        const mod = await WebAssembly.compile(bytes);
        this.compiledModule = mod;
        return mod;
      })();
      this.compilePromise = pending;
      const clearPending = (): void => {
        if (this.compilePromise === pending) {
          this.compilePromise = undefined;
        }
      };
      void pending.then(clearPending, clearPending);
    }
    return this.compilePromise;
  }

  get instanceCount(): number {
    return this.allInstances.length;
  }

  get idleCount(): number {
    return this.idle.length;
  }

  get waitingCount(): number {
    return this.waiters.length;
  }

  liveAllocCount(): number {
    let total = 0;
    for (const inst of this.allInstances) {
      total += inst.liveAllocCount();
    }
    return total;
  }

  async warmup(count = 1): Promise<void> {
    const requested = typeof count === "number" && Number.isFinite(count) ? Math.floor(count) : 1;
    const target = Math.min(Math.max(1, requested), this.maxInstances);
    const mod = await this.getModuleAsync();
    while (this.allInstances.length < target) {
      const inst = new KernelInstance(mod);
      this.allInstances.push(inst);
      this.ownedInstances.add(inst);
      const nextWaiter = this.waiters.shift();
      if (nextWaiter) {
        this.inUse.add(inst);
        nextWaiter(inst);
      } else {
        this.idle.push(inst);
      }
    }
  }

  async acquire(): Promise<KernelInstance> {
    const existing = this.idle.pop();
    if (existing) {
      this.inUse.add(existing);
      return existing;
    }
    if (this.allInstances.length < this.maxInstances) {
      const mod = await this.getModuleAsync();
      // Re-check after await in case another caller freed an instance or filled the pool.
      const freed = this.idle.pop();
      if (freed) {
        this.inUse.add(freed);
        return freed;
      }
      if (this.allInstances.length < this.maxInstances) {
        const inst = new KernelInstance(mod);
        this.allInstances.push(inst);
        this.ownedInstances.add(inst);
        this.inUse.add(inst);
        return inst;
      }
    }
    return new Promise<KernelInstance>((resolve) => {
      this.waiters.push(resolve);
    });
  }

  release(inst: KernelInstance): void {
    if (!this.ownedInstances.has(inst)) {
      throw new Error("KernelPool: cannot release an instance not owned by this pool");
    }
    if (!this.inUse.has(inst)) {
      return;
    }
    const nextWaiter = this.waiters.shift();
    if (nextWaiter) {
      nextWaiter(inst);
      return;
    }
    this.inUse.delete(inst);
    this.idle.push(inst);
  }

  async withInstance<T>(fn: (inst: KernelInstance) => Promise<T> | T): Promise<T> {
    const inst = await this.acquire();
    try {
      return await fn(inst);
    } finally {
      this.release(inst);
    }
  }

  withInstanceSync<T>(fn: (inst: KernelInstance) => T): T {
    let inst = this.idle.pop();
    if (inst) {
      this.inUse.add(inst);
    } else if (this.allInstances.length < this.maxInstances) {
      const mod = this.getModuleSync();
      inst = new KernelInstance(mod);
      this.allInstances.push(inst);
      this.ownedInstances.add(inst);
      this.inUse.add(inst);
    } else {
      throw new Error(
        `KernelPool(${this.maxInstances}) has no idle instance for synchronous execution`,
      );
    }
    try {
      return fn(inst);
    } finally {
      this.release(inst);
    }
  }
}

let sharedPool: KernelPool | undefined;

export function getDefaultKernelPool(): KernelPool {
  sharedPool ??= new KernelPool();
  return sharedPool;
}

export type QueryDialect = "cosmos-sql" | "table-odata" | "ddb-expr" | "ddb-partiql";

export interface CompileQueryRequest {
  readonly dialect: QueryDialect;
  readonly query: string;
  readonly params?: unknown;
  readonly names?: Readonly<Record<string, string>>;
  readonly values?: Readonly<Record<string, unknown>>;
  readonly schemaMode?: string;
  readonly maxScanDocs?: number;
  readonly containerId?: string;
  readonly partitionKeyPaths?: readonly string[];
  readonly partitionKey?: string;
  readonly hasPartitionKey?: boolean;
  readonly maxItemCount?: number;
  readonly continuation?: string;
  readonly table?: string | Readonly<Record<string, unknown>>;
  readonly tableSchema?: Readonly<Record<string, unknown>>;
  readonly selectFields?: readonly string[];
  readonly nextPK?: string;
  readonly nextRK?: string;
  readonly indexName?: string;
  readonly keyCondition?: string;
  readonly projection?: string;
  readonly exclusiveStartKey?: Readonly<Record<string, unknown>>;
  readonly limit?: number;
  readonly scanForward?: boolean;
  readonly select?: string;
}

export function compileQuery(
  req: CompileQueryRequest,
  pool: KernelPool = getDefaultKernelPool(),
): CompileResult {
  const payload = encodeJsValueShared(req);
  return pool.withInstanceSync((inst) =>
    inst.callAndDecode("compile_query", payload, decodeCompileResultRange),
  );
}

export interface EvalResidualBatchRequest {
  readonly dialect: QueryDialect;
  readonly query: string;
  readonly docs: readonly unknown[] | Uint8Array;
  readonly params?: unknown;
  readonly names?: Readonly<Record<string, string>>;
  readonly values?: Readonly<Record<string, unknown>>;
  readonly schemaMode?: string;
  readonly selectFields?: readonly string[];
  readonly maxItemCount?: number;
  readonly continuation?: string;
  readonly wireItems?: boolean;
}

export type EvalResidualBatchResult =
  | { readonly kind: "indices"; readonly indices: number[] }
  | { readonly kind: "items"; readonly items: unknown[]; readonly rawValues: BatchValue[] };

export function evalResidualBatch(
  req: EvalResidualBatchRequest,
  pool: KernelPool = getDefaultKernelPool(),
): EvalResidualBatchResult {
  const payload = encodeJsValueShared(req);
  return pool.withInstanceSync((inst) =>
    inst.callAndDecode("eval_residual_batch", payload, (mem, start, end) => {
      if (end - start >= 4 && mem[start] === 0x51 && mem[start + 1] === 0x49) {
        return { kind: "indices", indices: decodeMatchedIndicesRange(mem, start, end) };
      }
      const rawValues = decodeBatchRange(mem, start, end);
      const items = rawValues.map((v) => batchValueToJs(v));
      return { kind: "items", items, rawValues };
    }),
  );
}

export interface EvalCosmosPatchRequest {
  readonly doc: Record<string, unknown> | RawJsonValue;
  readonly condition?: string;
  readonly operations: readonly {
    readonly op: string;
    readonly path: string;
    readonly from?: string;
    readonly value?: unknown;
  }[];
}

export function evalCosmosPatch(
  req: EvalCosmosPatchRequest,
  pool: KernelPool = getDefaultKernelPool(),
): Record<string, unknown> {
  const payload = encodeJsValueShared(req);
  const js = pool.withInstanceSync((inst) =>
    inst.callAndDecode("eval_cosmos_patch", payload, decodeBatchValueJsRange),
  );
  if (js === null || typeof js !== "object" || Array.isArray(js)) {
    throw new Error("evalCosmosPatch: kernel returned non-object document");
  }
  return js as Record<string, unknown>;
}

export type EvalSnsFilterRequest =
  | {
      readonly op: "match";
      readonly policy: string | RawJsonValue | Record<string, unknown>;
      readonly scope?: string;
      readonly body?: string | RawJsonValue | Uint8Array | Record<string, unknown>;
      readonly attributes?: Record<string, unknown>;
    }
  | {
      readonly op: "batch";
      readonly policy: string | RawJsonValue | Record<string, unknown>;
      readonly scope?: string;
      readonly docs: readonly unknown[] | Uint8Array;
    }
  | {
      readonly op: "compile";
      readonly policy: string | RawJsonValue | Record<string, unknown>;
      readonly scope?: string;
    };

export function evalSnsFilter(
  req: { op: "match" } & Omit<Extract<EvalSnsFilterRequest, { op: "match" }>, "op">,
  pool?: KernelPool,
): boolean;
export function evalSnsFilter(
  req: { op: "batch" } & Omit<Extract<EvalSnsFilterRequest, { op: "batch" }>, "op">,
  pool?: KernelPool,
): number[];
export function evalSnsFilter(
  req: { op: "compile" } & Omit<Extract<EvalSnsFilterRequest, { op: "compile" }>, "op">,
  pool?: KernelPool,
): { readonly compiled: string; readonly ok: boolean };
export function evalSnsFilter(
  req: EvalSnsFilterRequest,
  pool: KernelPool = getDefaultKernelPool(),
): boolean | number[] | { readonly compiled: string; readonly ok: boolean } {
  const payload = encodeJsValueShared(req);
  if (req.op === "batch") {
    return pool.withInstanceSync((inst) =>
      inst.callAndDecode("eval_sns_filter", payload, decodeMatchedIndicesRange),
    );
  }
  const decoded = pool.withInstanceSync((inst) =>
    inst.callAndDecode("eval_sns_filter", payload, decodeBatchValueJsRange),
  );
  if (req.op === "compile") {
    const obj = (decoded ?? {}) as { compiled?: unknown; ok?: unknown };
    return {
      compiled: typeof obj.compiled === "string" ? obj.compiled : "",
      ok: Boolean(obj.ok),
    };
  }
  return Boolean(decoded);
}

export type EvalSbSqlFilterRequest =
  | {
      readonly op: "match";
      readonly expr?: string;
      readonly rule?: Record<string, unknown>;
      readonly filterType?: string;
      readonly correlationFilter?: Record<string, unknown>;
      readonly message: Record<string, unknown>;
    }
  | {
      readonly op: "batch";
      readonly expr?: string;
      readonly rule?: Record<string, unknown>;
      readonly filterType?: string;
      readonly correlationFilter?: Record<string, unknown>;
      readonly messages: readonly Record<string, unknown>[] | Uint8Array;
    }
  | {
      readonly op: "action";
      readonly action: string;
      readonly rule?: Record<string, unknown>;
      readonly message: Record<string, unknown>;
    }
  | {
      readonly op: "compile";
      readonly expr?: string;
      readonly rule?: Record<string, unknown>;
      readonly filterType?: string;
      readonly correlationFilter?: Record<string, unknown>;
    };

export function evalSbSqlFilter(
  req: { op: "match" } & Omit<Extract<EvalSbSqlFilterRequest, { op: "match" }>, "op">,
  pool?: KernelPool,
): boolean;
export function evalSbSqlFilter(
  req: { op: "batch" } & Omit<Extract<EvalSbSqlFilterRequest, { op: "batch" }>, "op">,
  pool?: KernelPool,
): number[];
export function evalSbSqlFilter(
  req: { op: "action" } & Omit<Extract<EvalSbSqlFilterRequest, { op: "action" }>, "op">,
  pool?: KernelPool,
): Record<string, unknown>;
export function evalSbSqlFilter(
  req: { op: "compile" } & Omit<Extract<EvalSbSqlFilterRequest, { op: "compile" }>, "op">,
  pool?: KernelPool,
): { readonly compiled: string; readonly ok: boolean };
export function evalSbSqlFilter(
  req: EvalSbSqlFilterRequest,
  pool: KernelPool = getDefaultKernelPool(),
): boolean | number[] | Record<string, unknown> | { readonly compiled: string; readonly ok: boolean } {
  const payload = encodeJsValueShared(req);
  if (req.op === "batch") {
    return pool.withInstanceSync((inst) =>
      inst.callAndDecode("eval_sb_sql_filter", payload, decodeMatchedIndicesRange),
    );
  }
  const decoded = pool.withInstanceSync((inst) =>
    inst.callAndDecode("eval_sb_sql_filter", payload, decodeBatchValueJsRange),
  );
  if (req.op === "compile") {
    const obj = (decoded ?? {}) as { compiled?: unknown; ok?: unknown };
    return {
      compiled: typeof obj.compiled === "string" ? obj.compiled : "",
      ok: Boolean(obj.ok),
    };
  }
  if (req.op === "action") {
    return (decoded ?? {}) as Record<string, unknown>;
  }
  return Boolean(decoded);
}

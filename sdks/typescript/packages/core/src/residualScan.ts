import {
  type CompileResult,
  RawJsonValue,
  SelectKind,
  setOwnProperty,
} from "./batchCodec.js";
import {
  BridgeKernelError,
  type EvalResidualBatchRequest,
  type KernelPool,
  type QueryDialect,
  compileQuery,
  evalResidualBatch,
  getDefaultKernelPool,
} from "./wasmKernel.js";

export const ENV_MAX_RESIDUAL_SCAN_DOCS = "BRIDGE_MAX_RESIDUAL_SCAN_DOCS";
export const DEFAULT_MAX_RESIDUAL_SCAN_DOCS = 10_000;
export const MIN_RESIDUAL_CHUNK_SIZE = 128;
export const MAX_RESIDUAL_CHUNK_SIZE = 256;
export const DEFAULT_RESIDUAL_CHUNK_SIZE = 192;

export function getMaxResidualScanDocs(
  override?: number,
  env: Record<string, string | undefined> = process.env,
): number {
  if (override !== undefined) {
    return override <= 0 ? 0 : Math.floor(override);
  }
  const raw = env[ENV_MAX_RESIDUAL_SCAN_DOCS]?.trim();
  if (raw === undefined || raw === "") {
    return DEFAULT_MAX_RESIDUAL_SCAN_DOCS;
  }
  if (raw === "0") {
    return 0;
  }
  const parsed = Number.parseInt(raw, 10);
  if (Number.isFinite(parsed) && parsed > 0) {
    return parsed;
  }
  return DEFAULT_MAX_RESIDUAL_SCAN_DOCS;
}

export function normalizeResidualChunkSize(chunkSize?: number): number {
  if (chunkSize === undefined) {
    return DEFAULT_RESIDUAL_CHUNK_SIZE;
  }
  if (chunkSize < MIN_RESIDUAL_CHUNK_SIZE) {
    return MIN_RESIDUAL_CHUNK_SIZE;
  }
  if (chunkSize > MAX_RESIDUAL_CHUNK_SIZE) {
    return MAX_RESIDUAL_CHUNK_SIZE;
  }
  return Math.floor(chunkSize);
}

export function projectDocumentForResidual(
  doc: unknown,
  referencedFields: readonly string[],
): unknown {
  if (doc instanceof RawJsonValue) {
    return doc;
  }
  if (doc === null || typeof doc !== "object" || Array.isArray(doc)) {
    return doc;
  }
  if (referencedFields.includes("*")) {
    return doc;
  }
  const rec = doc as Record<string, unknown>;
  const projected: Record<string, unknown> = {};
  for (const field of referencedFields) {
    if (Object.prototype.hasOwnProperty.call(rec, field)) {
      setOwnProperty(projected, field, rec[field]);
    }
  }
  return projected;
}

function queryRequiresGlobalEvaluation(dialect: QueryDialect, query: string, compileRes: CompileResult): boolean {
  if (
    compileRes.selectKind === SelectKind.Aggregate ||
    compileRes.selectKind === SelectKind.Scalar
  ) {
    return true;
  }
  if (dialect === "cosmos-sql") {
    if (compileRes.referencedFields.includes("*")) {
      return true;
    }
    const upper = query.toUpperCase();
    if (
      /\bORDER\s+BY\b/.test(upper) ||
      /\bTOP\s+/.test(upper) ||
      /\bOFFSET\b/.test(upper) ||
      /\bLIMIT\b/.test(upper) ||
      /\bDISTINCT\b/.test(upper) ||
      /\bGROUP\s+BY\b/.test(upper)
    ) {
      return true;
    }
  }
  if (dialect === "ddb-partiql") {
    if (/\bORDER\s+BY\b/i.test(query)) {
      return true;
    }
  }
  return false;
}

export interface ChunkedResidualScanOptions {
  readonly dialect: QueryDialect;
  readonly query: string;
  readonly docs: readonly unknown[];
  readonly compileResult?: CompileResult;
  readonly params?: unknown;
  readonly names?: Readonly<Record<string, string>>;
  readonly values?: Readonly<Record<string, unknown>>;
  readonly schemaMode?: string;
  readonly selectFields?: readonly string[];
  readonly maxItemCount?: number;
  readonly continuation?: string;
  readonly wireItems?: boolean;
  readonly maxScanDocs?: number;
  readonly chunkSize?: number;
  readonly pool?: KernelPool;
}

export interface ChunkedResidualScanResult<T = unknown> {
  readonly items: T[];
  readonly matchedIndices: number[];
  readonly scannedDocs: number;
  readonly compileResult: CompileResult;
}

export function evalChunkedResidualScan<T = unknown>(
  options: ChunkedResidualScanOptions,
): ChunkedResidualScanResult<T> {
  const pool = options.pool ?? getDefaultKernelPool();
  const maxScanDocs = getMaxResidualScanDocs(options.maxScanDocs);
  const chunkSize = normalizeResidualChunkSize(options.chunkSize);

  const compiled =
    options.compileResult ??
    compileQuery(
      {
        dialect: options.dialect,
        query: options.query,
        params: options.params,
        names: options.names,
        values: options.values,
        schemaMode: options.schemaMode,
        selectFields: options.selectFields,
        maxItemCount: options.maxItemCount,
        continuation: options.continuation,
        maxScanDocs,
      },
      pool,
    );

  const docs = options.docs;
  const totalDocs = docs.length;
  if (maxScanDocs > 0 && totalDocs > maxScanDocs) {
    throw new BridgeKernelError({
      httpStatus: 400,
      code: "BadRequest",
      subStatus: 0,
      hasSubStatus: false,
      errorOrigin: "bridge-semantic-strict",
      kind: "invalid_argument",
      message: `Query residual scan exceeded ${ENV_MAX_RESIDUAL_SCAN_DOCS} (${maxScanDocs}); add a partition key or selective indexed predicate.`,
    });
  }

  const requiresGlobal =
    queryRequiresGlobalEvaluation(options.dialect, options.query, compiled) ||
    (options.maxItemCount !== undefined && options.maxItemCount > 0) ||
    Boolean(options.continuation);

  const baseReq: Omit<EvalResidualBatchRequest, "docs"> = {
    dialect: options.dialect,
    query: options.query,
    params: options.params,
    names: options.names,
    values: options.values,
    schemaMode: options.schemaMode,
    selectFields: options.selectFields,
    maxItemCount: options.maxItemCount,
    continuation: options.continuation,
    wireItems: options.wireItems,
  };

  if (totalDocs === 0) {
    if (compiled.selectKind === SelectKind.Aggregate || compiled.selectKind === SelectKind.Scalar) {
      const res = evalResidualBatch({ ...baseReq, docs: [] }, pool);
      return {
        items: res.kind === "items" ? (res.items as T[]) : [],
        matchedIndices: [],
        scannedDocs: 0,
        compileResult: compiled,
      };
    }
    return {
      items: [],
      matchedIndices: [],
      scannedDocs: 0,
      compileResult: compiled,
    };
  }

  if (requiresGlobal) {
    const projectedAll = new Array<unknown>(totalDocs);
    let scanned = 0;
    for (let start = 0; start < totalDocs; start += chunkSize) {
      const end = Math.min(start + chunkSize, totalDocs);
      scanned += end - start;
      if (maxScanDocs > 0 && scanned > maxScanDocs) {
        throw new BridgeKernelError({
          httpStatus: 400,
          code: "BadRequest",
          subStatus: 0,
          hasSubStatus: false,
          errorOrigin: "bridge-semantic-strict",
          kind: "invalid_argument",
          message: `Query residual scan exceeded ${ENV_MAX_RESIDUAL_SCAN_DOCS} (${maxScanDocs}); add a partition key or selective indexed predicate.`,
        });
      }
      for (let i = start; i < end; i++) {
        projectedAll[i] = projectDocumentForResidual(docs[i], compiled.referencedFields);
      }
    }

    const res = evalResidualBatch({ ...baseReq, docs: projectedAll }, pool);
    if (res.kind === "indices") {
      const items = res.indices.map((idx) => docs[idx] as T);
      return {
        items,
        matchedIndices: res.indices,
        scannedDocs: scanned,
        compileResult: compiled,
      };
    }
    return {
      items: res.items as T[],
      matchedIndices: [],
      scannedDocs: scanned,
      compileResult: compiled,
    };
  }

  const items: T[] = [];
  const matchedIndices: number[] = [];
  let scanned = 0;

  for (let start = 0; start < totalDocs; start += chunkSize) {
    const end = Math.min(start + chunkSize, totalDocs);
    scanned += end - start;
    if (maxScanDocs > 0 && scanned > maxScanDocs) {
      throw new BridgeKernelError({
        httpStatus: 400,
        code: "BadRequest",
        subStatus: 0,
        hasSubStatus: false,
        errorOrigin: "bridge-semantic-strict",
        kind: "invalid_argument",
        message: `Query residual scan exceeded ${ENV_MAX_RESIDUAL_SCAN_DOCS} (${maxScanDocs}); add a partition key or selective indexed predicate.`,
      });
    }

    const projectedChunk = new Array<unknown>(end - start);
    for (let i = start; i < end; i++) {
      projectedChunk[i - start] = projectDocumentForResidual(docs[i], compiled.referencedFields);
    }

    const res = evalResidualBatch({ ...baseReq, docs: projectedChunk }, pool);
    if (res.kind === "indices") {
      for (const localIdx of res.indices) {
        const globalIdx = start + localIdx;
        matchedIndices.push(globalIdx);
        items.push(docs[globalIdx] as T);
      }
    } else {
      for (const item of res.items) {
        items.push(item as T);
      }
    }
  }

  return {
    items,
    matchedIndices,
    scannedDocs: scanned,
    compileResult: compiled,
  };
}

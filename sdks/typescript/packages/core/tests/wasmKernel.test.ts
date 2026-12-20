import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import {
  BridgeKernelError,
  ENV_MAX_RESIDUAL_SCAN_DOCS,
  KernelPool,
  SCRATCH_BUFFER_SIZE,
  SelectKind,
  ValueKind,
  batchArray,
  batchBool,
  batchBytes,
  batchFloat64,
  batchInt64,
  batchNull,
  batchObject,
  batchRawJson,
  batchString,
  batchUint64,
  batchValueToJs,
  compileQuery,
  decodeBatch,
  decodeBatchValue,
  decodeMatchedIndices,
  encodeBatch,
  encodeBatchValue,
  encodeMatchedIndices,
  evalChunkedResidualScan,
  evalCosmosPatch,
  evalResidualBatch,
  evalSbSqlFilter,
  evalSnsFilter,
  getDefaultKernelPool,
  getMaxResidualScanDocs,
  jsToBatchValue,
  parseJsonLossless,
  projectDocumentForResidual,
  rawJson,
  resolveKernelWasmPath,
  stringifyJsonLossless,
} from "../src/index.js";

describe("@cloud-migration-bridges/core Wasm Kernel & batchcodec", () => {
  it("encodes and decodes all batchcodec tags (0x00..0x09), QB, and QI frames", () => {
    const sample = batchObject([
      { key: "null", value: batchNull() },
      { key: "bool", value: batchBool(true) },
      { key: "i64", value: batchInt64(-9007199254740993n) },
      { key: "u64", value: batchUint64(18446744073709551615n) },
      { key: "f64", value: batchFloat64(3.14159) },
      { key: "str", value: batchString("hello-🚀") },
      { key: "bytes", value: batchBytes(new Uint8Array([1, 2, 3, 4])) },
      { key: "raw", value: batchRawJson('{"big":9007199254740993}') },
      { key: "arr", value: batchArray([batchInt64(42), batchString("x")]) },
    ]);

    const encoded = encodeBatchValue(sample);
    const decoded = decodeBatchValue(encoded);
    expect(decoded.kind).toBe(ValueKind.Object);

    const js = batchValueToJs(decoded) as Record<string, unknown>;
    expect(js["null"]).toBeNull();
    expect(js["bool"]).toBe(true);
    expect(js["i64"]).toBe(-9007199254740993n);
    expect(js["u64"]).toBe(18446744073709551615n);
    expect(js["f64"]).toBeCloseTo(3.14159);
    expect(js["str"]).toBe("hello-🚀");
    expect(Buffer.from(js["bytes"] as Uint8Array)).toEqual(Buffer.from([1, 2, 3, 4]));
    expect((js["raw"] as Record<string, unknown>)["big"]).toBe(9007199254740993n);
    expect(js["arr"]).toEqual([42, "x"]);

    const qb = encodeBatch([jsToBatchValue({ a: 1 }), jsToBatchValue({ b: 9007199254740993n })]);
    const qbDecoded = decodeBatch(qb);
    expect(qbDecoded).toHaveLength(2);
    expect((batchValueToJs(qbDecoded[1]!) as Record<string, unknown>)["b"]).toBe(9007199254740993n);

    const qi = encodeMatchedIndices([0, 5, 42, 999]);
    expect(decodeMatchedIndices(qi)).toEqual([0, 5, 42, 999]);

    const parsed = parseJsonLossless(
      '{"safe":42,"pos":9007199254740993,"neg":-9007199254740993,"u64":18446744073709551615}',
    ) as Record<string, unknown>;
    expect(typeof parsed["safe"]).toBe("number");
    expect(parsed["pos"]).toBe(9007199254740993n);
    expect(parsed["neg"]).toBe(-9007199254740993n);
    expect(parsed["u64"]).toBe(18446744073709551615n);
    expect(stringifyJsonLossless(parsed)).toContain("18446744073709551615");
  });

  it("handles <=64 KiB scratch path, >64 KiB alloc/free fallback, and 0 live allocs over 1,500+ calls", () => {
    const pool = getDefaultKernelPool();

    // 1. Small <=64 KiB calls (1,200 calls)
    for (let i = 0; i < 1200; i++) {
      const res = evalSnsFilter(
        {
          op: "match",
          policy: { tier: ["gold"], n: [{ numeric: [">", 9007199254740992] }] },
          attributes: {
            tier: { DataType: "String", StringValue: "gold" },
            n: { DataType: "Number", StringValue: "9007199254740993" },
          },
        },
        pool,
      );
      expect(res).toBe(true);
    }
    expect(pool.liveAllocCount()).toBe(0);

    // 2. Large >64 KiB input & output fallback (400 calls -> total 1,600+ calls)
    const bigValue = "x".repeat(SCRATCH_BUFFER_SIZE + 8192);
    for (let i = 0; i < 400; i++) {
      const patched = evalCosmosPatch(
        {
          doc: rawJson(JSON.stringify({ id: `d-${i}`, big: bigValue, seq: "9007199254740992" })),
          operations: [{ op: "set", path: "/tag", value: "large-ok" }],
        },
        pool,
      );
      expect(patched["tag"]).toBe("large-ok");
      expect((patched["big"] as string).length).toBe(bigValue.length);
    }
    expect(pool.liveAllocCount()).toBe(0);
  });

  it("preserves >2^53 integers via KindRawJSON (0x07) across Cosmos SQL, Patch, DDB, and SNS", () => {
    // Cosmos SQL via KindRawJSON
    const docs = [
      rawJson('{"id":"d1","n":9007199254740992}'),
      rawJson('{"id":"d2","n":9007199254740993}'),
      rawJson('{"id":"d3","n":-9007199254740993}'),
    ];
    const idxRes = evalResidualBatch({
      dialect: "cosmos-sql",
      query: "SELECT * FROM c WHERE c.n = 9007199254740993",
      docs,
    });
    expect(idxRes.kind).toBe("indices");
    if (idxRes.kind === "indices") {
      expect(idxRes.indices).toEqual([1]);
    }

    const negRes = evalResidualBatch({
      dialect: "cosmos-sql",
      query: "SELECT c.id, c.n FROM c WHERE c.n = -9007199254740993",
      docs,
    });
    expect(negRes.kind).toBe("items");
    if (negRes.kind === "items") {
      expect(negRes.items).toEqual([{ id: "d3", n: -9007199254740993n }]);
    }

    // Cosmos Patch preserving >2^53 int64
    const patched = evalCosmosPatch({
      doc: rawJson('{"id":"p1","count":9007199254740992}'),
      condition: "from c where c.count = 9007199254740992",
      operations: [{ op: "incr", path: "/count", value: 1 }],
    });
    expect(patched["count"]).toBe(9007199254740993n);

    // DDB wireItems=true with >2^53
    const ddbRes = evalResidualBatch({
      dialect: "ddb-expr",
      query: "big = :target",
      wireItems: true,
      values: { ":target": { N: "9007199254740993" } },
      docs: [
        rawJson('{"pk":{"S":"1"},"big":{"N":"9007199254740992"}}'),
        rawJson('{"pk":{"S":"2"},"big":{"N":"9007199254740993"}}'),
      ],
    });
    expect(ddbRes).toEqual({ kind: "indices", indices: [1] });
  });

  it("enforces KernelPool maxInstances cap and async backpressure queueing", async () => {
    const pool = new KernelPool({ maxInstances: 2 });
    expect(pool.maxInstances).toBe(2);

    const events: string[] = [];
    let maxObservedActive = 0;
    let currentActive = 0;

    await Promise.all(
      Array.from({ length: 8 }, (_, idx) =>
        pool.withInstance(async (inst) => {
          currentActive++;
          if (currentActive > maxObservedActive) {
            maxObservedActive = currentActive;
          }
          events.push(`start-${idx}`);
          await new Promise((r) => setTimeout(r, 5));
          const payload = encodeBatchValue(
            jsToBatchValue({
              dialect: "cosmos-sql",
              query: "SELECT * FROM c WHERE c.a = 1",
            }),
          );
          const out = inst.callRaw("compile_query", payload);
          expect(out.byteLength).toBeGreaterThan(0);
          events.push(`end-${idx}`);
          currentActive--;
        }),
      ),
    );

    expect(maxObservedActive).toBeLessThanOrEqual(2);
    expect(pool.instanceCount).toBeLessThanOrEqual(2);
    expect(pool.idleCount).toBe(pool.instanceCount);
    expect(pool.waitingCount).toBe(0);
    expect(pool.liveAllocCount()).toBe(0);

    const defaultPool = new KernelPool();
    expect(defaultPool.maxInstances).toBe(Math.min(Math.max(1, os.cpus().length || 1), 8));
  });

  it("runs compileQuery, chunked projected residual scan, and enforces BRIDGE_MAX_RESIDUAL_SCAN_DOCS", () => {
    const compiled = compileQuery({
      dialect: "cosmos-sql",
      query: "SELECT * FROM c WHERE c.status = @st AND c.score >= 80",
      params: [{ name: "@st", value: "open" }],
    });
    expect(compiled.selectKind).toBe(SelectKind.FullDoc);
    expect([...compiled.referencedFields].sort()).toEqual(["score", "status"]);

    // 1,000 docs x 22 fields with only 2 referenced fields
    const docs = Array.from({ length: 1000 }, (_, i) => {
      const d: Record<string, unknown> = {
        id: `doc-${i}`,
        status: i % 10 === 0 ? "open" : "closed",
        score: i % 100,
      };
      for (let f = 0; f < 20; f++) {
        d[`unused_${f}`] = `payload-${i}-${f}`;
      }
      return d;
    });

    const scanRes = evalChunkedResidualScan<Record<string, unknown>>({
      dialect: "cosmos-sql",
      query: "SELECT * FROM c WHERE c.status = @st AND c.score >= 80",
      params: [{ name: "@st", value: "open" }],
      docs,
      chunkSize: 192,
    });
    expect(scanRes.scannedDocs).toBe(1000);
    expect(scanRes.items).toHaveLength(20);
    expect(scanRes.items[0]?.["id"]).toBe("doc-80");

    // Ceiling enforcement: strict 400 with errorOrigin "bridge-semantic-strict"
    expect(getMaxResidualScanDocs(undefined, {})).toBe(10_000);
    expect(getMaxResidualScanDocs(undefined, { [ENV_MAX_RESIDUAL_SCAN_DOCS]: "0" })).toBe(0);
    expect(getMaxResidualScanDocs(undefined, { [ENV_MAX_RESIDUAL_SCAN_DOCS]: "500" })).toBe(500);

    let caught: unknown;
    try {
      evalChunkedResidualScan({
        dialect: "cosmos-sql",
        query: "SELECT * FROM c WHERE c.status = 'open'",
        docs,
        maxScanDocs: 500,
      });
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(BridgeKernelError);
    const bke = caught as BridgeKernelError;
    expect(bke.httpStatus).toBe(400);
    expect(bke.errorOrigin).toBe("bridge-semantic-strict");

    // "0" means unlimited
    const prevEnv = process.env[ENV_MAX_RESIDUAL_SCAN_DOCS];
    try {
      process.env[ENV_MAX_RESIDUAL_SCAN_DOCS] = "0";
      const unlimited = evalChunkedResidualScan({
        dialect: "cosmos-sql",
        query: "SELECT * FROM c WHERE c.status = 'open'",
        docs,
      });
      expect(unlimited.items).toHaveLength(100);
    } finally {
      if (prevEnv === undefined) delete process.env[ENV_MAX_RESIDUAL_SCAN_DOCS];
      else process.env[ENV_MAX_RESIDUAL_SCAN_DOCS] = prevEnv;
    }
  });

  it("supports evalSbSqlFilter and BRIDGE_KERNEL_WASM_PATH override", () => {
    const matched = evalSbSqlFilter({
      op: "match",
      expr: "sys.Subject = 'OrderCreated' AND priority >= 5",
      message: {
        messageId: "m-1",
        subject: "OrderCreated",
        appProperties: { priority: 10 },
      },
    });
    expect(matched).toBe(true);

    const updated = evalSbSqlFilter({
      op: "action",
      action: "SET tier = 'gold'; SET priority = priority + 1",
      message: {
        messageId: "m-1",
        appProperties: { priority: 10 },
      },
    });
    expect((updated["appProperties"] as Record<string, unknown>)["tier"]).toBe("gold");
    expect((updated["appProperties"] as Record<string, unknown>)["priority"]).toBe(11);

    const compiled = evalSbSqlFilter({
      op: "compile",
      correlationFilter: { subject: "alerts" },
    });
    expect(compiled.ok).toBe(true);
    expect(compiled.compiled).toContain("attributes._sb_subject");

    const resolved = resolveKernelWasmPath();
    expect(fs.existsSync(resolved)).toBe(true);

    const tmpPath = path.join(os.tmpdir(), "nonexistent-bridge-kernel.wasm");
    const prev = process.env["BRIDGE_KERNEL_WASM_PATH"];
    try {
      process.env["BRIDGE_KERNEL_WASM_PATH"] = tmpPath;
      expect(() => resolveKernelWasmPath()).toThrow(/BRIDGE_KERNEL_WASM_PATH/);
    } finally {
      if (prev === undefined) delete process.env["BRIDGE_KERNEL_WASM_PATH"];
      else process.env["BRIDGE_KERNEL_WASM_PATH"] = prev;
    }
  });

  it("preserves __proto__ as an own property in projectDocumentForResidual without mutating prototype", () => {
    const doc = JSON.parse('{"id":"d1","__proto__":{"polluted":true},"keep":"ok"}') as Record<
      string,
      unknown
    >;
    const projected = projectDocumentForResidual(doc, ["id", "__proto__"]) as Record<
      string,
      unknown
    >;
    expect(Object.getPrototypeOf(projected)).toBe(Object.prototype);
    expect(Object.prototype.hasOwnProperty.call(projected, "__proto__")).toBe(true);
    expect(projected["__proto__"]).toEqual({ polluted: true });
    expect("polluted" in projected).toBe(false);
    expect(projected["id"]).toBe("d1");
  });

  it("hardens KernelPool against transient compile failure, duplicate/foreign release, waiter warmup, and non-finite maxInstances", async () => {
    // 1. Non-finite maxInstances falls back cleanly instead of becoming NaN.
    const nanPool = new KernelPool({ maxInstances: Number.NaN });
    expect(Number.isInteger(nanPool.maxInstances)).toBe(true);
    expect(nanPool.maxInstances).toBeGreaterThanOrEqual(1);
    expect(nanPool.maxInstances).toBeLessThanOrEqual(8);

    // 2. Transient async compile failure must not permanently poison compilePromise.
    const prevEnv = process.env["BRIDGE_KERNEL_WASM_PATH"];
    const retryPool = new KernelPool({ maxInstances: 1 });
    try {
      process.env["BRIDGE_KERNEL_WASM_PATH"] = path.join(os.tmpdir(), "missing-transient-kernel.wasm");
      await expect(retryPool.acquire()).rejects.toThrow(/BRIDGE_KERNEL_WASM_PATH/);

      // Restore valid path and verify the same pool recovers cleanly.
      if (prevEnv === undefined) delete process.env["BRIDGE_KERNEL_WASM_PATH"];
      else process.env["BRIDGE_KERNEL_WASM_PATH"] = prevEnv;

      const recovered = await retryPool.acquire();
      expect(retryPool.instanceCount).toBe(1);
      retryPool.release(recovered);
      expect(retryPool.idleCount).toBe(1);
    } finally {
      if (prevEnv === undefined) delete process.env["BRIDGE_KERNEL_WASM_PATH"];
      else process.env["BRIDGE_KERNEL_WASM_PATH"] = prevEnv;
    }

    // 3. Duplicate release is idempotent and foreign instance release throws.
    const poolA = new KernelPool({ maxInstances: 2 });
    const poolB = new KernelPool({ maxInstances: 1 });
    const instA = await poolA.acquire();
    const instB = await poolB.acquire();
    expect(() => poolA.release(instB)).toThrow(/not owned/);
    poolB.release(instB);

    poolA.release(instA);
    poolA.release(instA);
    expect(poolA.idleCount).toBe(1);
    expect(poolA.instanceCount).toBe(1);

    // 4. warmup() wakes waiting acquire() callers instead of stranding them while instances sit idle.
    const waiterPool = new KernelPool({ maxInstances: 2 });
    const first = await waiterPool.acquire();
    const second = await waiterPool.acquire();
    const pendingThird = waiterPool.acquire();
    expect(waiterPool.waitingCount).toBe(1);
    waiterPool.release(first);
    const third = await pendingThird;
    expect(third).toBe(first);
    waiterPool.release(second);
    waiterPool.release(third);
    expect(waiterPool.idleCount).toBe(2);
    expect(waiterPool.waitingCount).toBe(0);
  });
});

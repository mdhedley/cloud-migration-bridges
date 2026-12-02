#!/usr/bin/env node
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(here, "../../..");
const coreEntry = path.join(repoRoot, "sdks/typescript/packages/core/dist/index.js");

const {
  KernelPool,
  SelectKind,
  compileQuery,
  encodeBatchValue,
  evalChunkedResidualScan,
  evalCosmosPatch,
  evalResidualBatch,
  evalSbSqlFilter,
  evalSnsFilter,
  jsToBatchValue,
} = await import(coreEntry);

function readVmRssMib() {
  try {
    const status = fs.readFileSync("/proc/self/status", "utf8");
    for (const line of status.split("\n")) {
      if (line.startsWith("VmRSS:")) {
        const parts = line.trim().split(/\s+/);
        if (parts.length >= 2) {
          return Number.parseInt(parts[1], 10) / 1024.0;
        }
      }
    }
  } catch {
    // fallback
  }
  return process.memoryUsage().rss / (1024 * 1024);
}

function percentile(sortedVals, pct) {
  if (sortedVals.length === 0) return 0;
  const idx = Math.min(sortedVals.length - 1, Math.max(0, Math.floor((sortedVals.length - 1) * pct)));
  return sortedVals[idx];
}

function makeMassiveDocs(n = 1000) {
  const statuses = ["open", "closed", "pending", "open"];
  const regions = ["us-central1", "us-east1", "europe-west1", "us-central1"];
  const docs = new Array(n);
  for (let i = 0; i < n; i++) {
    const d = {
      id: `doc-${String(i).padStart(4, "0")}`,
      pk: `tenant-${i % 10}`,
      status: statuses[i % 4],
      region: regions[i % 4],
      priority: (i % 5) + 1,
    };
    for (let f = 0; f < 17; f++) {
      d[`extra_field_${String(f).padStart(2, "0")}`] = `payload-value-${i}-${f}-abcdefghij`;
    }
    docs[i] = d;
  }
  return docs;
}

async function runLatencyAndLeaks() {
  const pool = new KernelPool({ maxInstances: 1 });
  await pool.warmup(1);

  const compileReq = {
    dialect: "cosmos-sql",
    query: "SELECT * FROM c WHERE c.status = @status AND c.region = @region AND c.priority >= @minP",
    params: { "@status": "open", "@region": "us-central1", "@minP": 3 },
  };
  const snsReq = {
    op: "match",
    policy: { eventType: ["order_created", "order_updated"], priority: [{ numeric: [">=", 3] }] },
    attributes: {
      eventType: { DataType: "String", StringValue: "order_created" },
      priority: { DataType: "Number", StringValue: "5" },
    },
  };
  const sbReq = {
    op: "match",
    expr: "region = 'us-central1' AND priority >= 3",
    message: {
      messageId: "m-1",
      appProperties: { region: "us-central1", priority: 5 },
    },
  };
  const ddbReq = {
    dialect: "ddb-expr",
    query: "#s = :open AND #p >= :minP",
    names: { "#s": "status", "#p": "priority" },
    values: { ":open": { S: "open" }, ":minP": { N: "3" } },
    wireItems: false,
    docs: [{ pk: "id-1", status: "open", priority: 5 }],
  };

  for (let i = 0; i < 2000; i++) {
    compileQuery(compileReq, pool);
    evalSnsFilter(snsReq, pool);
    evalSbSqlFilter(sbReq, pool);
    evalResidualBatch(ddbReq, pool);
  }

  const lightOps = [
    ["compile_query", () => compileQuery(compileReq, pool)],
    ["eval_sns_filter", () => evalSnsFilter(snsReq, pool)],
    ["eval_sb_sql_filter", () => evalSbSqlFilter(sbReq, pool)],
    ["ddb_single_expr", () => evalResidualBatch(ddbReq, pool)],
  ];

  const lightStats = {};
  const allLightUs = [];
  for (const [name, fn] of lightOps) {
    const samplesUs = new Array(2000);
    for (let i = 0; i < 2000; i++) {
      const t0 = performance.now();
      fn();
      samplesUs[i] = (performance.now() - t0) * 1000.0;
    }
    samplesUs.sort((a, b) => a - b);
    allLightUs.push(...samplesUs);
    lightStats[name] = {
      p50_us: Number(percentile(samplesUs, 0.50).toFixed(2)),
      p99_us: Number(percentile(samplesUs, 0.99).toFixed(2)),
    };
  }
  allLightUs.sort((a, b) => a - b);

  // Massive 1,000-doc x 22-field chunked + projected + index-returning residual benchmark
  const docs = makeMassiveDocs(1000);
  const massiveQuery = "SELECT * FROM c WHERE c.status = 'open' AND c.region = 'us-central1' AND c.priority >= 3";
  const plan = compileQuery({ dialect: "cosmos-sql", query: massiveQuery }, pool);
  assert.equal(plan.selectKind, SelectKind.FullDoc);
  assert.equal(plan.referencedFields.length, 3);

  for (let i = 0; i < 5; i++) {
    const res = evalChunkedResidualScan({
      dialect: "cosmos-sql",
      query: massiveQuery,
      docs,
      compileResult: plan,
      chunkSize: 256,
      pool,
    });
    assert.equal(res.items.length, 300);
  }

  const massiveMs = new Array(30);
  for (let i = 0; i < 30; i++) {
    const t0 = performance.now();
    const res = evalChunkedResidualScan({
      dialect: "cosmos-sql",
      query: massiveQuery,
      docs,
      compileResult: plan,
      chunkSize: 256,
      pool,
    });
    massiveMs[i] = performance.now() - t0;
    assert.equal(res.items.length, 300);
  }
  massiveMs.sort((a, b) => a - b);

  // 10,000 sustained calls (9,500 <=64KiB + 500 >64KiB fallback)
  const largePatchReq = {
    doc: { id: "big-1", blob: "x".repeat(72000) },
    operations: [{ op: "set", path: "/status", value: "patched" }],
  };
  for (let i = 0; i < 9500; i++) {
    const mod = i & 3;
    if (mod === 0) compileQuery(compileReq, pool);
    else if (mod === 1) evalSnsFilter(snsReq, pool);
    else if (mod === 2) evalSbSqlFilter(sbReq, pool);
    else evalResidualBatch(ddbReq, pool);
  }
  for (let i = 0; i < 500; i++) {
    const out = evalCosmosPatch(largePatchReq, pool);
    assert.equal(out.status, "patched");
  }

  const leaked = pool.liveAllocCount();
  const maxP99 = Math.max(...Object.values(lightStats).map((x) => x.p99_us));

  return {
    light_ops: lightStats,
    light_p50_us: Number(percentile(allLightUs, 0.50).toFixed(2)),
    light_p99_us: Number(maxP99.toFixed(2)),
    massive_1k_p50_ms: Number(percentile(massiveMs, 0.50).toFixed(3)),
    massive_1k_p99_ms: Number(percentile(massiveMs, 0.99).toFixed(3)),
    sustained_calls: 10000,
    leaked_allocs: leaked,
  };
}

async function runRssProbe() {
  const pool1 = new KernelPool({ maxInstances: 1 });
  await pool1.warmup(1);
  const req = {
    op: "match",
    policy: { eventType: ["order_created"] },
    attributes: { eventType: { DataType: "String", StringValue: "order_created" } },
  };
  for (let i = 0; i < 200; i++) {
    evalSnsFilter(req, pool1);
  }
  const rss1 = readVmRssMib();

  const pool8 = new KernelPool({ maxInstances: 8 });
  await pool8.warmup(8);
  const payload = encodeBatchValue(jsToBatchValue(req));
  await Promise.all(
    Array.from({ length: 8 }, () =>
      pool8.withInstance(async (inst) => {
        for (let i = 0; i < 200; i++) {
          inst.callRaw("eval_sns_filter", payload);
        }
      }),
    ),
  );
  assert.equal(pool8.instanceCount, 8);
  const rss8 = readVmRssMib();
  const leaked8 = pool8.liveAllocCount();

  return {
    rss_1_mib: Number(rss1.toFixed(2)),
    rss_8_mib: Number(rss8.toFixed(2)),
    rss_delta_mib: Number((rss8 - rss1).toFixed(2)),
    pool8_instances: pool8.instanceCount,
    pool8_leaked_allocs: leaked8,
  };
}

const mode = process.argv.includes("--rss") ? "rss" : "full";
const result = mode === "rss" ? await runRssProbe() : await runLatencyAndLeaks();
console.log(JSON.stringify(result));

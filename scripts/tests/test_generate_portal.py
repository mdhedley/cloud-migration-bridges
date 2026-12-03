#!/usr/bin/env python3
"""Unit and live-Wasm verification tests for scripts/generate_portal.py."""

from __future__ import annotations

import gzip
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import generate_portal  # noqa: E402

FORBIDDEN_JS_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("innerHTML", re.compile(r"\.innerHTML\b")),
    ("outerHTML", re.compile(r"\.outerHTML\b")),
    ("document.write", re.compile(r"\bdocument\.write\s*\(")),
    ("eval", re.compile(r"\beval\s*\(")),
    ("new Function", re.compile(r"\bnew\s+Function\s*\(")),
)

NODE_VERIFY_SCRIPT = r"""
const fs = require("fs");
const path = require("path");
const vm = require("vm");

async function main() {
  const portalDir = process.argv[process.argv.length - 1];
  const wasmJsPath = path.join(portalDir, "wasm_translator.js");
  const wasmGzPath = path.join(portalDir, "bridge-kernel.wasm.gz");
  const dataPath = path.join(portalDir, "data.json");

  const wasmGzBytes = fs.readFileSync(wasmGzPath);
  const portalData = JSON.parse(fs.readFileSync(dataPath, "utf8"));

  // Exercise the exact browser fetch() + DecompressionStream('gzip') + WASI shim code path
  // without touching node:wasi.
  const sandbox = {
    globalThis: null,
    console,
    Uint8Array,
    Int32Array,
    DataView,
    ArrayBuffer,
    BigInt,
    TextEncoder,
    TextDecoder,
    WebAssembly,
    DecompressionStream,
    Blob,
    Response,
    URL,
    crypto: globalThis.crypto,
    performance: globalThis.performance,
    Date,
    Math,
    JSON,
    Object,
    Array,
    String,
    Number,
    Boolean,
    Error,
    Map,
    Set,
    RegExp,
    Promise,
    fetch: async (url) => {
      if (String(url).endsWith("bridge-kernel.wasm.gz")) {
        return {
          ok: true,
          status: 200,
          arrayBuffer: async () =>
            wasmGzBytes.buffer.slice(
              wasmGzBytes.byteOffset,
              wasmGzBytes.byteOffset + wasmGzBytes.byteLength
            ),
        };
      }
      return { ok: false, status: 404, arrayBuffer: async () => new ArrayBuffer(0) };
    },
  };
  sandbox.globalThis = sandbox;
  sandbox.window = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(fs.readFileSync(wasmJsPath, "utf8"), sandbox, { filename: wasmJsPath });

  const BWT = sandbox.BridgeWasmTranslator;
  if (!BWT) throw new Error("BridgeWasmTranslator global was not registered");

  const presets = BWT.QUERY_PRESETS;
  if (!Array.isArray(presets) || presets.length < 12) {
    throw new Error("Expected at least 12 QUERY_PRESETS, got " + (presets ? presets.length : 0));
  }

  const presetMap = new Map(presets.map((p) => [p.id, p]));
  // Verify every preset referenced in docs/portal/data.json resolves to a real preset.
  for (const comp of portalData.cloudComponents || []) {
    if (comp.defaultPresetId && !presetMap.has(comp.defaultPresetId)) {
      throw new Error("Missing defaultPresetId: " + comp.defaultPresetId);
    }
  }
  for (const bridge of portalData.bridges || []) {
    for (const op of bridge.operations || []) {
      if (op.wasmPreset && !presetMap.has(op.wasmPreset)) {
        throw new Error(
          "Missing operation wasmPreset: " + op.wasmPreset + " on " + bridge.bridgeId + "." + op.operation
        );
      }
    }
  }

  const client = await BWT.loadBridgeKernel();
  if (!client || client.loadInfo.source !== "./bridge-kernel.wasm.gz") {
    throw new Error("Expected loadBridgeKernel to load ./bridge-kernel.wasm.gz");
  }

  const toRawDocs = (arr) => (arr || []).map((d) => new BWT.RawJsonValue(JSON.stringify(d)));

  const results = {};
  for (const p of presets) {
    if (p.mode === "ddb-expr") {
      const compileRes = client.compileQuery({
        dialect: "ddb-expr",
        tableSchema: p.tableSchema,
        indexName: p.indexName || "",
        keyCondition: p.keyCondition || "",
        query: p.query || "",
        projection: p.projection || "",
        names: p.names || {},
        values: p.values || {},
        limit: p.limit || 0,
        scanForward: p.scanForward !== false,
      });
      const status = BWT.classifyPushdownStatus(compileRes);
      const fsPrev = BWT.buildFirestorePreview(compileRes);
      const spPrev = BWT.buildSpannerPreview(compileRes);
      const btPrev = BWT.buildBigtablePreview(compileRes);
      const exprParts = [p.keyCondition, p.query].filter(Boolean);
      const combinedExpr = exprParts.join(" AND ");
      const effNames = BWT.filterUsedTokens(combinedExpr, p.names || {});
      const effValues = BWT.filterUsedTokens(combinedExpr, p.values || {});
      const evalRes = client.evalResidualBatch({
        dialect: "ddb-expr",
        query: combinedExpr,
        projection: p.projection || "",
        names: effNames,
        values: effValues,
        docs: toRawDocs(p.sampleDocs),
      });
      const count = evalRes.kind === "indices" ? evalRes.indices.length : evalRes.items.length;
      results[p.id] = {
        level: status.level,
        collection: compileRes.pushdownPlan.query.collection,
        canPushLimit: compileRes.pushdownPlan.canPushLimit,
        hasResidual: compileRes.hasResidual,
        fallbackReason: compileRes.pushdownPlan.fallbackReason || "",
        matchedCount: count,
        hasPreviews: Boolean(fsPrev && spPrev && btPrev),
      };
    } else if (p.mode === "ddb-partiql") {
      const compileRes = client.compileQuery({
        dialect: "ddb-partiql",
        tableSchema: p.tableSchema,
        query: p.query,
        params: p.params || [],
      });
      const status = BWT.classifyPushdownStatus(compileRes);
      const evalRes = client.evalResidualBatch({
        dialect: "ddb-partiql",
        query: p.query,
        params: p.params || [],
        docs: toRawDocs(p.sampleDocs),
      });
      const count = evalRes.kind === "indices" ? evalRes.indices.length : evalRes.items.length;
      results[p.id] = {
        level: status.level,
        collection: compileRes.pushdownPlan.query.collection,
        matchedCount: count,
      };
    } else if (p.mode === "cosmos-sql") {
      try {
        const compileRes = client.compileQuery({
          dialect: "cosmos-sql",
          containerId: p.containerId,
          partitionKeyPaths: p.partitionKeyPaths || [],
          partitionKey: p.partitionKey || "",
          hasPartitionKey: Boolean(p.hasPartitionKey),
          query: p.query,
          params: p.params || {},
          maxItemCount: p.maxItemCount || 0,
        });
        const status = BWT.classifyPushdownStatus(compileRes);
        const spPrev = BWT.buildSpannerPreview(compileRes);
        const evalRes = client.evalResidualBatch({
          dialect: "cosmos-sql",
          query: p.query,
          params: p.params || {},
          docs: toRawDocs(p.sampleDocs),
        });
        const count = evalRes.kind === "indices" ? evalRes.indices.length : evalRes.items.length;
        results[p.id] = {
          level: status.level,
          filterCount: (compileRes.pushdownPlan.query.filters || []).length,
          spannerHasJsonValue: spPrev.includes("JSON_VALUE"),
          matchedCount: count,
        };
      } catch (err) {
        if (err && err.name === "BridgeKernelError") {
          results[p.id] = {
            level: "unsupported",
            httpStatus: err.httpStatus,
            code: err.code,
            subStatus: err.subStatus,
            errorOrigin: err.errorOrigin,
          };
        } else {
          throw err;
        }
      }
    } else if (p.mode === "table-odata") {
      const compileRes = client.compileQuery({
        dialect: "table-odata",
        table: p.table,
        query: p.query,
        selectFields: p.selectFields || [],
      });
      const status = BWT.classifyPushdownStatus(compileRes);
      const evalRes = client.evalResidualBatch({
        dialect: "table-odata",
        query: p.query,
        selectFields: p.selectFields || [],
        docs: toRawDocs(p.sampleDocs),
      });
      const count = evalRes.kind === "indices" ? evalRes.indices.length : evalRes.items.length;
      results[p.id] = {
        level: status.level,
        collection: compileRes.pushdownPlan.query.collection,
        matchedCount: count,
      };
    } else if (p.mode === "cosmos-patch") {
      const patched = client.evalCosmosPatch({
        doc: new BWT.RawJsonValue(JSON.stringify(p.doc)),
        operations: p.operations,
        condition: p.condition || "",
      });
      results[p.id] = {
        applied: Boolean(patched && patched.status === "processed"),
        retries: patched && patched.retries,
        seq: patched && String(patched.seq),
      };
    } else if (p.mode === "sns-filter") {
      const policyStr = JSON.stringify(p.policy);
      const compiled = client.evalSnsFilter({
        op: "compile",
        policy: policyStr,
        scope: p.scope || "MessageAttributes",
      });
      const matched = client.evalSnsFilter({
        op: "match",
        policy: policyStr,
        scope: p.scope || "MessageAttributes",
        attributes: p.attributes || {},
      });
      results[p.id] = {
        pushdownOk: Boolean(compiled && compiled.ok),
        filter: compiled && compiled.compiled ? String(compiled.compiled) : "",
        matched: Boolean(matched),
      };
    } else if (p.mode === "sb-sql") {
      const compiled = client.evalSbSqlFilter({
        op: "compile",
        expr: p.expr,
      });
      const matched = client.evalSbSqlFilter({
        op: "match",
        expr: p.expr,
        message: p.message,
      });
      const acted = client.evalSbSqlFilter({
        op: "action",
        action: p.action,
        message: p.message,
      });
      results[p.id] = {
        pushdownOk: Boolean(compiled && compiled.ok),
        filter: compiled && compiled.compiled ? String(compiled.compiled) : "",
        matched: Boolean(matched),
        routedProp: acted && acted.appProperties ? acted.appProperties.routed : null,
        attemptsProp: acted && acted.appProperties ? acted.appProperties.attempts : null,
      };
    } else {
      throw new Error("Unhandled preset mode: " + p.mode);
    }
  }

  const liveAllocs = client.liveAllocCount();
  console.log(JSON.stringify({ liveAllocs, presetCount: presets.length, results }));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"""


class TestGeneratePortal(unittest.TestCase):
    def test_generate_outputs_deterministic_and_check_passes(self) -> None:
        manifests_dir = REPO_ROOT / "manifests"
        wasm_path = REPO_ROOT / "sdks" / "wasm" / "bridge-kernel.wasm"
        text1, bin1 = generate_portal.generate_outputs(manifests_dir, REPO_ROOT, wasm_path=wasm_path)
        text2, bin2 = generate_portal.generate_outputs(manifests_dir, REPO_ROOT, wasm_path=wasm_path)
        all_keys1 = set(text1.keys()) | set(bin1.keys())
        all_keys2 = set(text2.keys()) | set(bin2.keys())
        self.assertEqual(all_keys1, all_keys2)
        self.assertEqual(
            all_keys1,
            {
                "data.json",
                "index.html",
                "styles.css",
                "app.js",
                "wasm_translator.js",
                "bridge-kernel.wasm.gz",
            },
        )
        for name in text1:
            self.assertEqual(text1[name], text2[name], f"Non-deterministic text output for {name}")
        for name in bin1:
            self.assertEqual(bin1[name], bin2[name], f"Non-deterministic binary output for {name}")
        self.assertEqual(generate_portal.main(["--check"]), 0)

    def test_check_detects_drift(self) -> None:
        tmp_dir = Path(tempfile.mkdtemp(prefix="portal_check_"))
        self.addCleanup(shutil.rmtree, tmp_dir, True)
        wasm_path = REPO_ROOT / "sdks" / "wasm" / "bridge-kernel.wasm"
        text_out, bin_out = generate_portal.generate_outputs(
            REPO_ROOT / "manifests", REPO_ROOT, wasm_path=wasm_path
        )
        self.assertEqual(generate_portal.write_or_check(tmp_dir, text_out, bin_out, check_only=False), 0)
        self.assertEqual(generate_portal.write_or_check(tmp_dir, text_out, bin_out, check_only=True), 0)
        (tmp_dir / "wasm_translator.js").write_text("// drifted\n", encoding="utf-8")
        self.assertEqual(generate_portal.write_or_check(tmp_dir, text_out, bin_out, check_only=True), 1)

    def test_portal_data_schema_components_and_wasm_integrity(self) -> None:
        portal_dir = REPO_ROOT / "docs" / "portal"
        data = json.loads((portal_dir / "data.json").read_text(encoding="utf-8"))

        self.assertEqual(data["summary"]["manifestCount"], 11)
        self.assertEqual(data["summary"]["canonicalSlugCount"], 15)
        self.assertEqual(data["summary"]["cloudComponentCount"], 19)
        self.assertEqual(len(data["bridges"]), 11)
        self.assertEqual(len(data["canonicalSlugs"]), 15)
        self.assertEqual(len(data["cloudComponents"]), 19)

        bridge_ids = {b["bridgeId"] for b in data["bridges"]}
        clouds = {c["sourceCloud"] for c in data["cloudComponents"]}
        self.assertEqual(clouds, {"aws", "azure"})
        for comp in data["cloudComponents"]:
            self.assertIn(comp["bridgeId"], bridge_ids)
            self.assertTrue(comp["sourceName"])
            self.assertTrue(comp["gcpComponent"])
            self.assertGreater(comp["operationCount"], 0)

        wasm_src = (REPO_ROOT / "sdks" / "wasm" / "bridge-kernel.wasm").read_bytes()
        wasm_gz = (portal_dir / "bridge-kernel.wasm.gz").read_bytes()
        self.assertEqual(gzip.decompress(wasm_gz), wasm_src)
        self.assertEqual(
            data["wasmKernel"]["rawSha256"],
            hashlib.sha256(wasm_src).hexdigest(),
        )
        self.assertEqual(
            data["wasmKernel"]["gzipSha256"],
            hashlib.sha256(wasm_gz).hexdigest(),
        )

    def test_rendered_assets_security_and_syntax(self) -> None:
        portal_dir = REPO_ROOT / "docs" / "portal"
        for js_name in ("app.js", "wasm_translator.js"):
            js_path = portal_dir / js_name
            js_text = js_path.read_text(encoding="utf-8")
            for label, pattern in FORBIDDEN_JS_PATTERNS:
                self.assertIsNone(
                    pattern.search(js_text),
                    f"Forbidden JS construct {label} found in docs/portal/{js_name}",
                )
            proc = subprocess.run(
                ["node", "--check", str(js_path)],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, f"node --check failed for {js_name}: {proc.stderr}")

        for text_name in ("index.html", "styles.css", "app.js", "wasm_translator.js", "data.json"):
            content = (portal_dir / text_name).read_text(encoding="utf-8")
            self.assertNotRegex(content, r"\b(?:TODO|TBD|FIXME)\b")
            for forbidden_tok in (
                "AWS_ENDPOINT_URL_EVENTS",
                "AWS_ENDPOINT_URL_DYNAMODBSTREAMS",
                "@gcp-bridges/",
            ):
                self.assertNotIn(forbidden_tok, content)

    def test_live_browser_wasm_translator_all_presets(self) -> None:
        portal_dir = REPO_ROOT / "docs" / "portal"
        proc = subprocess.run(
            ["node", "-e", NODE_VERIFY_SCRIPT, str(portal_dir)],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"Live browser Wasm verification failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
        )
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["liveAllocs"], 0, "Detected Wasm linear-memory allocation leak")
        self.assertEqual(payload["presetCount"], 12)
        res = payload["results"]

        self.assertEqual(res["ddb-pk-sk-pushdown"]["level"], "full_pushdown")
        self.assertTrue(res["ddb-pk-sk-pushdown"]["canPushLimit"])
        self.assertTrue(res["ddb-pk-sk-pushdown"]["hasPreviews"])
        self.assertEqual(res["ddb-pk-sk-pushdown"]["matchedCount"], 2)

        self.assertEqual(res["ddb-gsi-shadow"]["level"], "hybrid_pushdown")
        self.assertEqual(res["ddb-gsi-shadow"]["collection"], "__idx__orders__StatusCreatedIndex")
        self.assertTrue(res["ddb-gsi-shadow"]["hasResidual"])
        self.assertEqual(res["ddb-gsi-shadow"]["matchedCount"], 2)

        self.assertEqual(res["ddb-partiql-pk"]["collection"], "orders")
        self.assertEqual(res["ddb-partiql-pk"]["matchedCount"], 1)

        self.assertEqual(res["ddb-unindexed-scan"]["level"], "residual_scan")
        self.assertEqual(res["ddb-unindexed-scan"]["matchedCount"], 1)

        self.assertEqual(res["cosmos-sql-pushdown"]["level"], "full_pushdown")
        self.assertGreaterEqual(res["cosmos-sql-pushdown"]["filterCount"], 2)
        self.assertTrue(res["cosmos-sql-pushdown"]["spannerHasJsonValue"])
        self.assertEqual(res["cosmos-sql-pushdown"]["matchedCount"], 2)

        self.assertEqual(res["cosmos-sql-array-residual"]["level"], "hybrid_pushdown")
        self.assertEqual(res["cosmos-sql-array-residual"]["matchedCount"], 1)

        self.assertEqual(res["cosmos-sql-strict-reject"]["level"], "unsupported")
        self.assertEqual(res["cosmos-sql-strict-reject"]["httpStatus"], 400)
        self.assertEqual(res["cosmos-sql-strict-reject"]["subStatus"], 1001)
        self.assertEqual(res["cosmos-sql-strict-reject"]["errorOrigin"], "bridge-semantic-strict")

        self.assertEqual(res["cosmos-table-odata"]["collection"], "shipments")
        self.assertEqual(res["cosmos-table-odata"]["matchedCount"], 2)

        self.assertTrue(res["cosmos-json-patch"]["applied"])
        self.assertEqual(res["cosmos-json-patch"]["retries"], 2)
        self.assertEqual(res["cosmos-json-patch"]["seq"], "9007199254740992")

        self.assertTrue(res["sns-filter-pubsub"]["pushdownOk"])
        self.assertTrue(res["sns-filter-pubsub"]["matched"])
        self.assertIn("attributes.", res["sns-filter-pubsub"]["filter"])

        self.assertFalse(res["sns-filter-numeric-residual"]["pushdownOk"])
        self.assertTrue(res["sns-filter-numeric-residual"]["matched"])

        self.assertTrue(res["sb-sql-filter-pubsub"]["pushdownOk"])
        self.assertTrue(res["sb-sql-filter-pubsub"]["matched"])
        self.assertIn("attributes._sb_subject", res["sb-sql-filter-pubsub"]["filter"])
        self.assertEqual(res["sb-sql-filter-pubsub"]["routedProp"], "gcp-pubsub")
        self.assertEqual(res["sb-sql-filter-pubsub"]["attemptsProp"], 3)

    def test_paste_first_auto_detect_and_issue_report(self) -> None:
        paste_script = r"""
const fs = require("fs");
const path = require("path");
const vm = require("vm");

async function main() {
  const portalDir = process.argv[process.argv.length - 1];
  const wasmJsPath = path.join(portalDir, "wasm_translator.js");
  const wasmGzPath = path.join(portalDir, "bridge-kernel.wasm.gz");
  const wasmGzBytes = fs.readFileSync(wasmGzPath);

  const sandbox = {
    globalThis: null,
    console,
    Uint8Array,
    Int32Array,
    DataView,
    ArrayBuffer,
    BigInt,
    TextEncoder,
    TextDecoder,
    WebAssembly,
    DecompressionStream,
    Blob,
    Response,
    URL,
    URLSearchParams,
    crypto: globalThis.crypto,
    performance: globalThis.performance,
    Date,
    Math,
    JSON,
    Object,
    Array,
    String,
    Number,
    Boolean,
    Error,
    Map,
    Set,
    RegExp,
    Promise,
    fetch: async (url) => {
      if (String(url).endsWith("bridge-kernel.wasm.gz")) {
        return {
          ok: true,
          status: 200,
          arrayBuffer: async () =>
            wasmGzBytes.buffer.slice(
              wasmGzBytes.byteOffset,
              wasmGzBytes.byteOffset + wasmGzBytes.byteLength
            ),
        };
      }
      return { ok: false, status: 404, arrayBuffer: async () => new ArrayBuffer(0) };
    },
  };
  sandbox.globalThis = sandbox;
  sandbox.window = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(fs.readFileSync(wasmJsPath, "utf8"), sandbox, { filename: wasmJsPath });

  const BWT = sandbox.BridgeWasmTranslator;
  const client = await BWT.loadBridgeKernel();
  const out = {};

  // 1. Raw Cosmos SQL with literals & trailing semicolon
  const p1 = BWT.preparePastedQuery(
    "SELECT * FROM c WHERE c.status = 'paid' AND c.total >= 100 ORDER BY c.total DESC;",
    { dialect: "auto" }
  );
  const c1 = client.compileQuery(p1.compileReq);
  out.cosmosLiterals = {
    mode: p1.mode,
    level: BWT.classifyPushdownStatus(c1).level,
    filters: (c1.pushdownPlan.query.filters || []).length,
  };

  // 2. Raw Cosmos SQL with unbound @params (auto-filled!)
  const p2 = BWT.preparePastedQuery(
    "SELECT * FROM c WHERE c.status = @status AND c.total >= @minTotal",
    { dialect: "auto" }
  );
  const c2 = client.compileQuery(p2.compileReq);
  out.cosmosAutoParams = {
    mode: p2.mode,
    level: BWT.classifyPushdownStatus(c2).level,
    assumptionsCount: p2.assumptions.length,
    inferredMin: p2.compileReq.params["@minTotal"],
  };

  // 3. Raw Azure Cosmos REST JSON payload with [{name, value}] parameters array
  const p3 = BWT.preparePastedQuery(
    JSON.stringify({
      query: "SELECT * FROM c WHERE c.tier = @t",
      parameters: [{ name: "@t", value: "gold" }],
    }),
    { dialect: "auto" }
  );
  const c3 = client.compileQuery(p3.compileReq);
  out.cosmosRestJson = {
    mode: p3.mode,
    level: BWT.classifyPushdownStatus(c3).level,
    paramValue: p3.compileReq.params["@t"],
  };

  // 4. Raw DynamoDB PartiQL without explicit schema
  const p4 = BWT.preparePastedQuery(
    'SELECT id, amount FROM "invoices" WHERE customerId = \'CUST#1\' AND amount > 50',
    { dialect: "auto" }
  );
  const c4 = client.compileQuery(p4.compileReq);
  out.ddbPartiql = {
    mode: p4.mode,
    collection: c4.pushdownPlan.query.collection,
    prefixId: c4.pushdownPlan.query.keyRange.prefixId,
  };

  // 5. Raw AWS CLI / SDK DynamoDB Query JSON with plain JSON values + #alias + GSI
  const p5 = BWT.preparePastedQuery(
    JSON.stringify({
      TableName: "orders",
      IndexName: "StatusIdx",
      KeyConditionExpression: "#status = :st AND createdAt >= :d",
      ExpressionAttributeNames: { "#status": "status" },
      ExpressionAttributeValues: { ":st": "SHIPPED", ":d": "2026-01-01" },
      Limit: 15,
    }),
    { dialect: "auto" }
  );
  const c5 = client.compileQuery(p5.compileReq);
  out.ddbCliJsonGsi = {
    mode: p5.mode,
    level: BWT.classifyPushdownStatus(c5).level,
    collection: c5.pushdownPlan.query.collection,
    canPushLimit: c5.pushdownPlan.canPushLimit,
  };

  // 6. Plain DynamoDB expression with zero JSON supplied
  const p6 = BWT.preparePastedQuery("pk = :pk AND begins_with(sk, :prefix)", { dialect: "auto" });
  const c6 = client.compileQuery(p6.compileReq);
  out.ddbPlainExpr = {
    mode: p6.mode,
    level: BWT.classifyPushdownStatus(c6).level,
    assumptionsCount: p6.assumptions.length,
  };

  // 7. Raw OData $filter with leading $filter=
  const p7 = BWT.preparePastedQuery("$filter=PartitionKey eq 'east' and RowKey ge 'r1'", {
    dialect: "auto",
  });
  const c7 = client.compileQuery(p7.compileReq);
  out.odataStrip = {
    mode: p7.mode,
    prefixId: c7.pushdownPlan.query.keyRange.prefixId,
  };

  // 8. Raw SNS FilterPolicy JSON
  const p8 = BWT.preparePastedQuery('{"tier": ["gold"], "region": [{"prefix": "us-"}]}', {
    dialect: "auto",
  });
  const c8 = client.evalSnsFilter({
    op: "compile",
    policy: p8.snsReq.policyStr,
    scope: p8.snsReq.scope,
  });
  out.snsJson = { mode: p8.mode, ok: Boolean(c8 && c8.ok) };

  // 9. Raw Service Bus SQL filter
  const p9 = BWT.preparePastedQuery("sys.Subject = 'orders.created' AND priority = 'high'", {
    dialect: "auto",
  });
  const c9 = client.evalSbSqlFilter({ op: "compile", expr: p9.sbReq.expr });
  out.sbSql = { mode: p9.mode, ok: Boolean(c9 && c9.ok) };

  // 10. Strict-mode rejection + 1-click GitHub Issue Report URL
  const p10 = BWT.preparePastedQuery("SELECT * FROM c WHERE ST_DISTANCE(c.loc, @p) < 500", {
    dialect: "auto",
  });
  let err10 = null;
  try {
    client.compileQuery(p10.compileReq);
  } catch (e) {
    err10 = e;
  }
  const rep = BWT.buildIssueReport({
    bridgeId: p10.bridgeId,
    mode: p10.mode,
    opName: p10.opName,
    rawQuery: p10.rawQuery,
    assumptions: p10.assumptions,
    error: err10,
    wasmSha256: "testsha",
  });
  out.strictReport = {
    httpStatus: err10 && err10.httpStatus,
    errorOrigin: err10 && err10.errorOrigin,
    githubUrl: rep.githubUrl,
    bridgeSlug: rep.bridgeSlug,
  };

  // 11. Round-trip formatPresetAsPrimaryInput -> preparePastedQuery for all 12 presets
  let roundTripped = 0;
  for (const preset of BWT.QUERY_PRESETS) {
    const text = BWT.formatPresetAsPrimaryInput(preset);
    const prep = BWT.preparePastedQuery(text, {
      dialect: "auto",
      params: preset.params,
      tableSchema: preset.tableSchema,
      containerId: preset.containerId,
      partitionKey: preset.partitionKey,
      partitionKeyPaths: preset.partitionKeyPaths,
      table: preset.table,
      selectFields: preset.selectFields,
      sampleDoc: preset.doc,
      scope: preset.scope,
      sampleAttrs: preset.attributes,
      action: preset.action,
      sampleMessage: preset.message,
    });
    if (prep.mode !== preset.mode) {
      throw new Error("Preset " + preset.id + " auto-detected as " + prep.mode + " instead of " + preset.mode);
    }
    roundTripped++;
  }
  out.roundTripped = roundTripped;
  out.liveAllocs = client.liveAllocCount();
  console.log(JSON.stringify(out));
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
"""
        portal_dir = REPO_ROOT / "docs" / "portal"
        proc = subprocess.run(
            ["node", "-e", paste_script, str(portal_dir)],
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"Paste-first Wasm test failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
        )
        out = json.loads(proc.stdout)
        self.assertEqual(out["liveAllocs"], 0)
        self.assertEqual(out["roundTripped"], 12)

        self.assertEqual(out["cosmosLiterals"]["mode"], "cosmos-sql")
        self.assertEqual(out["cosmosLiterals"]["level"], "full_pushdown")
        self.assertEqual(out["cosmosLiterals"]["filters"], 2)

        self.assertEqual(out["cosmosAutoParams"]["mode"], "cosmos-sql")
        self.assertEqual(out["cosmosAutoParams"]["level"], "full_pushdown")
        self.assertEqual(out["cosmosAutoParams"]["assumptionsCount"], 2)
        self.assertEqual(out["cosmosAutoParams"]["inferredMin"], 100)

        self.assertEqual(out["cosmosRestJson"]["mode"], "cosmos-sql")
        self.assertEqual(out["cosmosRestJson"]["level"], "full_pushdown")
        self.assertEqual(out["cosmosRestJson"]["paramValue"], "gold")

        self.assertEqual(out["ddbPartiql"]["mode"], "ddb-partiql")
        self.assertEqual(out["ddbPartiql"]["collection"], "invoices")
        self.assertTrue(out["ddbPartiql"]["prefixId"])

        self.assertEqual(out["ddbCliJsonGsi"]["mode"], "ddb-expr")
        self.assertEqual(out["ddbCliJsonGsi"]["level"], "full_pushdown")
        self.assertEqual(out["ddbCliJsonGsi"]["collection"], "__idx__orders__StatusIdx")
        self.assertTrue(out["ddbCliJsonGsi"]["canPushLimit"])

        self.assertEqual(out["ddbPlainExpr"]["mode"], "ddb-expr")
        self.assertEqual(out["ddbPlainExpr"]["level"], "full_pushdown")
        self.assertGreaterEqual(out["ddbPlainExpr"]["assumptionsCount"], 2)

        self.assertEqual(out["odataStrip"]["mode"], "table-odata")
        self.assertTrue(out["odataStrip"]["prefixId"])

        self.assertEqual(out["snsJson"]["mode"], "sns-filter")
        self.assertTrue(out["snsJson"]["ok"])

        self.assertEqual(out["sbSql"]["mode"], "sb-sql")
        self.assertTrue(out["sbSql"]["ok"])

        self.assertEqual(out["strictReport"]["httpStatus"], 400)
        self.assertEqual(out["strictReport"]["errorOrigin"], "bridge-semantic-strict")
        self.assertEqual(out["strictReport"]["bridgeSlug"], "azure-cosmos-nosql")
        self.assertIn("template=bug_report.yml", out["strictReport"]["githubUrl"])
        self.assertIn("bridge_slug=azure-cosmos-nosql", out["strictReport"]["githubUrl"])
        self.assertIn("error_origin_header=bridge-semantic-strict", out["strictReport"]["githubUrl"])

    def test_docs_portal_landing_terraform_auth_and_agent_docs(self) -> None:
        text_outputs, _ = generate_portal.generate_outputs(
            REPO_ROOT / "manifests",
            REPO_ROOT,
            wasm_path=REPO_ROOT / "sdks" / "wasm" / "bridge-kernel.wasm",
        )
        data = json.loads(text_outputs["data.json"])
        html = text_outputs["index.html"]

        # All 7 documentation portal sections + sticky topnav + sidebar present in index.html
        for dom_id in (
            "docs-sidebar-nav",
            "view-overview",
            "view-quickstart",
            "view-auth",
            "view-components",
            "view-terraform",
            "view-compatibility",
            "view-operations",
        ):
            self.assertIn(f'id="{dom_id}"', html)
        self.assertIn("docs-topnav", html)

        dp = data["docsPortal"]
        self.assertEqual(dp["releaseVersion"], "v0.5.0")

        # Overview: approachable solo vs enterprise dual-track + plain-English glossary + 3 stages
        ov = dp["overview"]
        self.assertEqual(len(ov["twoTracks"]), 2)
        self.assertGreaterEqual(len(ov["plainEnglishTerms"]), 4)
        self.assertEqual(len(ov["stages"]), 3)
        self.assertEqual(len(ov["capabilityCards"]), 6)
        self.assertEqual(len(ov["categoryDecision"]), 3)

        # Quickstart: 3 progressive paths with numbered steps & copyable snippets
        qs = dp["quickstart"]
        qs_ids = [p["id"] for p in qs["paths"]]
        self.assertEqual(qs_ids, ["live-gcp-hero", "local-60s", "cloud-run-deploy"])
        for path in qs["paths"]:
            self.assertGreaterEqual(len(path["steps"]), 3)
            for step in path["steps"]:
                self.assertTrue(step.get("code") or step.get("tabs"))

        # Auth: all 3 explicit AUTH_MODE paths + enterprise assurance + 4-layer audit
        auth = dp["auth"]
        self.assertEqual(
            [row["mode"] for row in auth["decisionMatrix"]],
            ["FEDERATED_PRINCIPAL", "VERIFIED_HMAC_MAPPING", "WORKLOAD_PASSTHROUGH"],
        )
        self.assertEqual(
            [p["mode"] for p in auth["paths"]],
            ["FEDERATED_PRINCIPAL", "VERIFIED_HMAC_MAPPING", "WORKLOAD_PASSTHROUGH"],
        )
        self.assertTrue(auth["approachabilityNote"])
        self.assertEqual(len(auth["enterpriseAssurance"]), 4)
        self.assertEqual(len(auth["auditLayers"]), 4)
        self.assertGreaterEqual(len(auth["envVars"]), 10)

        # Components: all 15 canonical slugs + every apiComponentId resolves in cloudComponents
        valid_comp_ids = {c["componentId"] for c in data["cloudComponents"]}
        bridges = dp["components"]["bridges"]
        self.assertEqual(
            [b["slug"] for b in bridges], list(generate_portal.CANONICAL_ALL_15_BRIDGES)
        )
        for b in bridges:
            self.assertTrue(b["summary"])
            self.assertGreaterEqual(len(b["capabilities"]), 3)
            for cid in b["apiComponentIds"]:
                self.assertIn(cid, valid_comp_ids, f"Unresolved apiComponentId {cid} in {b['slug']}")
        self.assertEqual(len(dp["components"]["nosqlBackends"]), 4)
        self.assertEqual(dp["components"]["stage2Ecosystem"]["totalPackages"], 40)
        self.assertEqual(len(dp["components"]["compassCommands"]), 6)

        # Terraform: live-parsed _shared + 15 bridge modules + optional entry points
        tf = dp["terraform"]
        self.assertEqual(tf["moduleCount"], 16)
        self.assertEqual(len(tf["modules"]), 15)
        self.assertEqual(
            [m["slug"] for m in tf["modules"]], list(generate_portal.CANONICAL_ALL_15_BRIDGES)
        )
        self.assertEqual(len(tf["canonical18Inputs"]), 18)
        self.assertEqual(len(tf["canonical6Outputs"]), 6)
        self.assertEqual(len(tf["topologies"]), 3)
        self.assertEqual(len(tf["sharedOptionalGroups"]), 5)
        self.assertIn("WORKLOAD_PASSTHROUGH", tf["minimalStarterHcl"])
        for mod in tf["modules"]:
            self.assertGreater(mod["specificInputCount"], 0, f"No specific inputs parsed for {mod['slug']}")
            self.assertTrue(mod["defaultBackendProfile"], f"Missing backend_profile default for {mod['slug']}")

        # Operations + Coding Agent Adoption Kit
        ops = dp["operations"]
        self.assertEqual(len(ops["lifecycleSteps"]), 5)
        self.assertEqual(len(ops["errorOrigins"]), 5)
        self.assertGreaterEqual(len(ops["scalingMitigations"]), 5)
        self.assertIn("llms.txt", ops["agentAdoption"]["prompt"])
        self.assertIn("docs/AGENT_ADOPTION.md", ops["agentAdoption"]["prompt"])

        # Repo-level agent adoption files exist and stay aligned with ground truth
        for rel in ("llms.txt", "docs/AGENT_ADOPTION.md", "docs/README.md"):
            content = (REPO_ROOT / rel).read_text(encoding="utf-8")
            for token in ("bridge-compass", "FEDERATED_PRINCIPAL", "WORKLOAD_PASSTHROUGH", "resources_only"):
                self.assertIn(token, content, f"Missing {token!r} in {rel}")


if __name__ == "__main__":
    unittest.main()

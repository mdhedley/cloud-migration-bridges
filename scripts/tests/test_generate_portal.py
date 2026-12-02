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


if __name__ == "__main__":
    unittest.main()

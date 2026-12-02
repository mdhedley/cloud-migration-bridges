package io.github.mdhedley.cloudmigrationbridges.core.wasm;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * High-level Java host client for {@code bridge-kernel.wasm}, providing typed operations,
 * {@code 128-256}-doc chunked projected residual scans, and {@code BRIDGE_MAX_RESIDUAL_SCAN_DOCS}
 * enforcement.
 */
public final class WasmKernelClient implements AutoCloseable {
    public static final String ENV_KERNEL_WASM_PATH = "BRIDGE_KERNEL_WASM_PATH";
    public static final String ENV_MAX_RESIDUAL_SCAN_DOCS = "BRIDGE_MAX_RESIDUAL_SCAN_DOCS";
    public static final int DEFAULT_MAX_RESIDUAL_SCAN_DOCS = 10_000;
    public static final int DEFAULT_CHUNK_SIZE = 256;
    private static final String CLASSPATH_WASM_RESOURCE =
            "/io/github/mdhedley/cloudmigrationbridges/core/wasm/bridge-kernel.wasm";

    private static volatile WasmKernelClient sharedInstance;

    private final KernelPool pool;

    private WasmKernelClient(KernelPool pool) {
        this.pool = Objects.requireNonNull(pool, "pool");
    }

    public static WasmKernelClient shared() {
        WasmKernelClient inst = sharedInstance;
        if (inst != null) {
            return inst;
        }
        synchronized (WasmKernelClient.class) {
            if (sharedInstance == null) {
                sharedInstance = create(null, null);
            }
            return sharedInstance;
        }
    }

    public static WasmKernelClient create(String engineOverride, Path cacheDir) {
        byte[] wasmBytes = loadKernelWasmBytes();
        KernelPool pool = new KernelPool(wasmBytes, cacheDir, engineOverride);
        return new WasmKernelClient(pool);
    }

    public static byte[] loadKernelWasmBytes() {
        String envPath = System.getenv(ENV_KERNEL_WASM_PATH);
        if (envPath != null && !envPath.isBlank()) {
            Path p = Path.of(envPath.trim());
            try {
                return Files.readAllBytes(p);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to read " + ENV_KERNEL_WASM_PATH + ": " + p, e);
            }
        }
        try (InputStream in = WasmKernelClient.class.getResourceAsStream(CLASSPATH_WASM_RESOURCE)) {
            if (in != null) {
                return in.readAllBytes();
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read classpath Wasm resource: " + CLASSPATH_WASM_RESOURCE, e);
        }
        Path cur = Path.of(".").toAbsolutePath().normalize();
        while (cur != null) {
            Path candidate = cur.resolve("sdks/wasm/bridge-kernel.wasm");
            if (Files.isRegularFile(candidate)) {
                try {
                    return Files.readAllBytes(candidate);
                } catch (IOException e) {
                    throw new UncheckedIOException("Failed to read repo Wasm kernel: " + candidate, e);
                }
            }
            cur = cur.getParent();
        }
        throw new IllegalStateException("Unable to locate bridge-kernel.wasm via env, classpath, or repo");
    }

    public static int resolveMaxResidualScanDocs() {
        String raw = System.getenv(ENV_MAX_RESIDUAL_SCAN_DOCS);
        if (raw == null || raw.isBlank()) {
            raw = System.getProperty("bridge.max.residual.scan.docs");
        }
        if (raw == null || raw.isBlank()) {
            return DEFAULT_MAX_RESIDUAL_SCAN_DOCS;
        }
        try {
            int val = Integer.parseInt(raw.trim());
            return Math.max(0, val);
        } catch (NumberFormatException e) {
            return DEFAULT_MAX_RESIDUAL_SCAN_DOCS;
        }
    }

    public KernelPool pool() {
        return pool;
    }

    public String engineName() {
        return pool.engineName();
    }

    public long liveAllocCount() {
        return pool.liveAllocCount();
    }

    /** Result of {@code eval_residual_batch}: either matched indices ({@code QI}) or decoded items ({@code QB}). */
    public record ResidualBatchResult(boolean hasIndices, int[] matchedIndices, List<Object> items) {}

    /** Result of {@code eval_sns_filter} with {@code op="compile"}. */
    public record CompiledFilter(String compiled, boolean ok) {}

    public BatchCodec.CompileResult compileQuery(Map<String, Object> request) {
        return callCheckedDecode("compile_query", request,
                (buf, off, end) -> BatchCodec.decodeCompileResult(buf, off, end));
    }

    public ResidualBatchResult evalResidualBatch(Map<String, Object> request) {
        return callCheckedDecode("eval_residual_batch", request, (buf, off, end) -> {
            if (end - off >= 4 && buf[off] == 'Q' && buf[off + 1] == 'I') {
                return new ResidualBatchResult(true, BatchCodec.decodeMatchedIndices(buf, off, end), List.of());
            }
            return new ResidualBatchResult(false, new int[0], BatchCodec.decodeBatch(buf, off, end));
        });
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> evalCosmosPatch(
            Object doc, List<Map<String, Object>> operations, String condition) {
        Map<String, Object> req = new LinkedHashMap<>(4);
        req.put("doc", doc);
        req.put("operations", operations);
        if (condition != null && !condition.isBlank()) {
            req.put("condition", condition);
        }
        Object decoded = callCheckedDecode("eval_cosmos_patch", req,
                (buf, off, end) -> BatchCodec.decodeValue(buf, off, end));
        if (decoded instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalStateException("Expected KindObject from eval_cosmos_patch, got " + decoded);
    }

    public boolean evalSnsMatch(Object policy, String scope, String body, Map<String, Object> attributes) {
        Map<String, Object> req = new LinkedHashMap<>(6);
        req.put("op", "match");
        req.put("policy", policy);
        if (scope != null && !scope.isBlank()) {
            req.put("scope", scope);
        }
        if (body != null) {
            req.put("body", body);
        }
        if (attributes != null) {
            req.put("attributes", attributes);
        }
        return Boolean.TRUE.equals(callCheckedDecode("eval_sns_filter", req,
                (buf, off, end) -> BatchCodec.decodeValue(buf, off, end)));
    }

    public int[] evalSnsBatch(Object policy, String scope, List<?> messages) {
        Map<String, Object> req = new LinkedHashMap<>(4);
        req.put("op", "batch");
        req.put("policy", policy);
        if (scope != null && !scope.isBlank()) {
            req.put("scope", scope);
        }
        req.put("docs", BatchCodec.encodeBatch(messages));
        return callCheckedDecode("eval_sns_filter", req,
                (buf, off, end) -> BatchCodec.decodeMatchedIndices(buf, off, end));
    }

    public CompiledFilter evalSnsCompile(Object policy, String scope) {
        Map<String, Object> req = new LinkedHashMap<>(4);
        req.put("op", "compile");
        req.put("policy", policy);
        if (scope != null && !scope.isBlank()) {
            req.put("scope", scope);
        }
        Object val = callCheckedDecode("eval_sns_filter", req,
                (buf, off, end) -> BatchCodec.decodeValue(buf, off, end));
        return decodeCompiledFilter(val);
    }

    public boolean evalSbSqlMatch(Map<String, Object> request) {
        Map<String, Object> req;
        if (request.containsKey("op")) {
            req = request;
        } else {
            req = new LinkedHashMap<>(request);
            req.put("op", "match");
        }
        return Boolean.TRUE.equals(callCheckedDecode("eval_sb_sql_filter", req,
                (buf, off, end) -> BatchCodec.decodeValue(buf, off, end)));
    }

    public int[] evalSbSqlBatch(Map<String, Object> request) {
        Map<String, Object> req = new LinkedHashMap<>(request);
        req.put("op", "batch");
        byte[] resp = callChecked("eval_sb_sql_filter", BatchCodec.encodeValue(req));
        return BatchCodec.decodeMatchedIndices(resp, 1);
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> evalSbSqlAction(Map<String, Object> request) {
        Map<String, Object> req = new LinkedHashMap<>(request);
        req.put("op", "action");
        byte[] resp = callChecked("eval_sb_sql_filter", BatchCodec.encodeValue(req));
        Object decoded = BatchCodec.decodeValue(resp, 1);
        if (decoded instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalStateException("Expected KindObject from eval_sb_sql_filter action");
    }

    public CompiledFilter evalSbSqlCompile(Map<String, Object> request) {
        Map<String, Object> req = new LinkedHashMap<>(request);
        req.put("op", "compile");
        byte[] resp = callChecked("eval_sb_sql_filter", BatchCodec.encodeValue(req));
        return decodeCompiledFilter(BatchCodec.decodeValue(resp, 1));
    }

    /**
     * Executes a chunked ({@code 128-256}-doc) projected residual scan over candidate documents,
     * enforcing {@code BRIDGE_MAX_RESIDUAL_SCAN_DOCS} (throwing strict 400 {@link WasmKernelException}
     * with {@code errorOrigin = "bridge-semantic-strict"} on overflow).
     */
    public <T> List<Object> evalProjectedResidualScan(
            String dialect,
            Map<String, Object> baseEvalRequest,
            BatchCodec.CompileResult plan,
            List<T> candidates,
            java.util.function.Function<T, Map<String, Object>> toDocMap,
            int maxScanDocsOverride) {
        int maxScanDocs = maxScanDocsOverride >= 0 ? maxScanDocsOverride : resolveMaxResidualScanDocs();
        if (maxScanDocs > 0 && candidates.size() > maxScanDocs) {
            throw new WasmKernelException(
                    400,
                    "BadRequest",
                    0,
                    false,
                    WasmKernelException.ORIGIN_BRIDGE_SEMANTIC_STRICT,
                    "invalid_argument",
                    "Query residual scan exceeded BRIDGE_MAX_RESIDUAL_SCAN_DOCS ("
                            + maxScanDocs + "); add a partition key or selective indexed predicate.");
        }

        List<String> refFields = plan != null ? plan.referencedFields() : List.of();
        boolean canChunk = isChunkSafe(dialect, plan);
        int chunkSize = canChunk ? DEFAULT_CHUNK_SIZE : Math.max(1, candidates.size());
        List<Object> results = new ArrayList<>();

        for (int start = 0; start < candidates.size(); start += chunkSize) {
            int end = Math.min(candidates.size(), start + chunkSize);
            int len = end - start;
            List<Map<String, Object>> fullDocs = new ArrayList<>(len);
            List<Map<String, Object>> evalDocs = new ArrayList<>(len);
            for (int i = start; i < end; i++) {
                Map<String, Object> full = toDocMap.apply(candidates.get(i));
                fullDocs.add(full);
                evalDocs.add(projectFields(full, refFields));
            }
            Map<String, Object> evalReq = new LinkedHashMap<>(baseEvalRequest);
            evalReq.put("dialect", dialect);
            evalReq.put("docs", BatchCodec.encodeBatch(evalDocs));
            ResidualBatchResult res = evalResidualBatch(evalReq);
            if (res.hasIndices()) {
                for (int idx : res.matchedIndices()) {
                    results.add(fullDocs.get(idx));
                }
            } else {
                results.addAll(res.items());
            }
        }
        return results;
    }

    private static boolean isChunkSafe(String dialect, BatchCodec.CompileResult plan) {
        if ("table-odata".equals(dialect) || "odata".equals(dialect)
                || "ddb-expr".equals(dialect) || "ddb-partiql".equals(dialect)) {
            return true;
        }
        if (plan == null) {
            return false;
        }
        if (plan.selectKind() != BatchCodec.SelectKind.FULL_DOC) {
            return false;
        }
        BatchCodec.StructuredQuery sq = plan.pushdownPlan().query();
        return sq.orderBy().isEmpty() && sq.limit() <= 0 && !plan.hasResidual()
                ? true
                : sq.orderBy().isEmpty() && sq.limit() <= 0 && !containsGlobalCosmosClauses(plan);
    }

    private static boolean containsGlobalCosmosClauses(BatchCodec.CompileResult plan) {
        String reason = plan.pushdownPlan().fallbackReason();
        if (reason != null) {
            String lower = reason.toLowerCase(java.util.Locale.ROOT);
            if (lower.contains("top") || lower.contains("offset") || lower.contains("limit")
                    || lower.contains("distinct") || lower.contains("group") || lower.contains("order")
                    || lower.contains("join") || lower.contains("aggregate")) {
                return true;
            }
        }
        return false;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> projectFields(Map<String, Object> doc, List<String> referencedFields) {
        if (referencedFields == null || referencedFields.isEmpty()) {
            return doc;
        }
        Set<String> topKeys = new LinkedHashSet<>(referencedFields.size() + 2);
        for (String field : referencedFields) {
            if (field == null || field.isEmpty()) {
                continue;
            }
            int dot = field.indexOf('.');
            int bracket = field.indexOf('[');
            int cut = -1;
            if (dot >= 0 && bracket >= 0) {
                cut = Math.min(dot, bracket);
            } else if (dot >= 0) {
                cut = dot;
            } else if (bracket >= 0) {
                cut = bracket;
            }
            topKeys.add(cut > 0 ? field.substring(0, cut) : field);
        }
        if (topKeys.isEmpty()) {
            return doc;
        }
        Map<String, Object> projected = new LinkedHashMap<>(topKeys.size() + 3);
        for (String k : topKeys) {
            if (doc.containsKey(k)) {
                projected.put(k, doc.get(k));
            }
        }
        for (String metaKey : new String[] {
                "_ddb_meta", "_ddb_raw", "_ddb_schema_v", "_cosmos_raw", "_cosmos_pk", "_cosmos_schema_v"}) {
            if (doc.containsKey(metaKey)) {
                projected.put(metaKey, doc.get(metaKey));
            }
        }
        return projected;
    }

    @FunctionalInterface
    private interface PayloadDecoder<T> {
        T decode(byte[] buf, int payloadOffset, int payloadEnd);
    }

    private <T> T callCheckedDecode(String exportName, Object requestValue, PayloadDecoder<T> decoder) {
        return BatchCodec.encodeValueAndApply(requestValue, (reqBuf, reqLen) ->
                pool.invokeDecode(exportName, reqBuf, 0, reqLen, (resp, off, len) -> {
                    if (resp == null || len == 0) {
                        throw new WasmKernelException(
                                500, "InternalError", 0, false, "", "internal",
                                "Empty response from Wasm kernel export " + exportName);
                    }
                    byte status = resp[off];
                    if (status == BatchCodec.STATUS_ERR) {
                        throw BatchCodec.decodeStatusError(resp, off, len);
                    }
                    if (status != BatchCodec.STATUS_OK) {
                        throw new WasmKernelException(
                                500, "InternalError", 0, false, "", "internal",
                                "Unexpected status byte 0x" + Integer.toHexString(status & 0xFF));
                    }
                    return decoder.decode(resp, off + 1, off + len);
                }));
    }

    private byte[] callChecked(String exportName, byte[] reqBytes) {
        byte[] resp = pool.invoke(exportName, reqBytes);
        if (resp == null || resp.length == 0) {
            throw new WasmKernelException(
                    500, "InternalError", 0, false, "", "internal",
                    "Empty response from Wasm kernel export " + exportName);
        }
        if (resp[0] == BatchCodec.STATUS_ERR) {
            throw BatchCodec.decodeStatusError(resp);
        }
        if (resp[0] != BatchCodec.STATUS_OK) {
            throw new WasmKernelException(
                    500, "InternalError", 0, false, "", "internal",
                    "Unexpected status byte 0x" + Integer.toHexString(resp[0] & 0xFF));
        }
        return resp;
    }

    private static CompiledFilter decodeCompiledFilter(Object val) {
        if (!(val instanceof Map<?, ?> m)) {
            return new CompiledFilter("", false);
        }
        String compiled = m.get("compiled") != null ? String.valueOf(m.get("compiled")) : "";
        boolean ok = Boolean.TRUE.equals(m.get("ok"));
        return new CompiledFilter(compiled, ok);
    }

    @Override
    public void close() {
        pool.close();
    }
}

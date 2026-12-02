package io.github.mdhedley.cloudmigrationbridges.core.wasm;

import static org.junit.jupiter.api.Assertions.*;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WasmKernelHostTest {

    @TempDir
    Path tempDir;

    @Test
    void defaultEngineIsWasmtimeAndDiskCacheIsPopulated() throws Exception {
        byte[] wasmBytes = WasmKernelClient.loadKernelWasmBytes();
        assertTrue(wasmBytes.length > 1_000_000);

        Path cacheDir = tempDir.resolve("cwasm-cache");
        try (WasmKernelClient client = WasmKernelClient.create(null, cacheDir)) {
            assertEquals("wasmtime", client.engineName());

            BatchCodec.CompileResult res = client.compileQuery(Map.of(
                    "dialect", "cosmos-sql",
                    "query", "SELECT * FROM c WHERE c.total >= 10"));
            assertNotNull(res);
            assertEquals(BatchCodec.SelectKind.FULL_DOC, res.selectKind());
            assertTrue(res.referencedFields().contains("total"));
            assertEquals(0L, client.liveAllocCount());

            Path expectedCwasm = WasmtimeKernelEngine.expectedCacheFilePath(wasmBytes, cacheDir);
            assertTrue(Files.isRegularFile(expectedCwasm), "Expected .cwasm cache marker at " + expectedCwasm);
            assertTrue(Files.isDirectory(cacheDir.resolve(expectedCwasm.getFileName() + ".d")));
        }
    }

    @Test
    void systemPropertySelectsChicoryAotFallbackEngine() {
        String prev = System.getProperty("bridge.wasm.engine");
        System.setProperty("bridge.wasm.engine", "chicory");
        try {
            WasmKernelEngine selected = KernelPool.selectEngine(null);
            assertEquals("chicory-aot", selected.name());
        } finally {
            if (prev == null) {
                System.clearProperty("bridge.wasm.engine");
            } else {
                System.setProperty("bridge.wasm.engine", prev);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"wasmtime", "chicory-aot"})
    void scratchFastPathLargePayloadFallbackAndZeroLeakedAllocs(String engine) {
        try (WasmKernelClient client = WasmKernelClient.create(engine, tempDir)) {
            assertEquals(engine, client.engineName());

            // 1. Fast path (<= 64 KiB)
            Map<String, Object> smallDoc = Map.of("id", "d1", "total", 42L, "big", 9007199254740993L);
            Map<String, Object> patchedSmall = client.evalCosmosPatch(
                    smallDoc,
                    List.of(Map.of("op", "incr", "path", "/total", "value", 8L)),
                    "from c where c.total = 42");
            assertEquals(50L, patchedSmall.get("total"));
            assertEquals(9007199254740993L, patchedSmall.get("big"));
            assertEquals(0L, client.liveAllocCount());

            // 2. Large payload (> 64 KiB, ~120 KiB) triggering alloc/free on both input and output
            String bigStr = "x".repeat(120_000);
            Map<String, Object> largeDoc = Map.of("id", "d-big", "blob", bigStr, "cnt", 1L);
            Map<String, Object> patchedLarge = client.evalCosmosPatch(
                    largeDoc,
                    List.of(Map.of("op", "set", "path", "/cnt", "value", 2L)),
                    null);
            assertEquals(2L, patchedLarge.get("cnt"));
            assertEquals(bigStr, patchedLarge.get("blob"));
            assertEquals(0L, client.liveAllocCount());

            // 3. Sustained 1,200 calls -> liveAllocCount() == 0
            Map<String, Object> policy = Map.of("env", List.of("prod"));
            Map<String, Object> attrs = Map.of("env", Map.of("DataType", "String", "StringValue", "prod"));
            for (int i = 0; i < 1200; i++) {
                boolean matched = client.evalSnsMatch(policy, "MessageAttributes", "", attrs);
                assertTrue(matched);
            }
            assertEquals(0L, client.liveAllocCount());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"wasmtime", "chicory-aot"})
    void preservesIntegersAbove2ToThe53Losslessly(String engine) {
        long unsafeInt64 = 9007199254740993L; // 2^53 + 1
        BigInteger unsignedHuge = new BigInteger("18446744073709551610"); // > Long.MAX_VALUE
        try (WasmKernelClient client = WasmKernelClient.create(engine, tempDir)) {
            BatchCodec.RawJson rawDoc = BatchCodec.RawJson.of(
                    "{\"id\":\"i1\",\"safePlusOne\":9007199254740993,\"maxI64\":9223372036854775807,\"u64\":18446744073709551610}");

            Map<String, Object> patched = client.evalCosmosPatch(
                    rawDoc,
                    List.of(Map.of("op", "set", "path", "/tag", "value", "ok")),
                    null);
            assertEquals(unsafeInt64, patched.get("safePlusOne"));
            assertEquals(Long.MAX_VALUE, patched.get("maxI64"));
            assertEquals(unsignedHuge, patched.get("u64"));
            assertEquals("ok", patched.get("tag"));

            WasmKernelClient.ResidualBatchResult res = client.evalResidualBatch(Map.of(
                    "dialect", "cosmos-sql",
                    "query", "SELECT c.id, c.safePlusOne, c.u64 FROM c WHERE c.safePlusOne = 9007199254740993",
                    "docs", List.of(rawDoc)));
            assertFalse(res.hasIndices());
            assertEquals(1, res.items().size());
            @SuppressWarnings("unchecked")
            Map<String, Object> row = (Map<String, Object>) res.items().get(0);
            assertEquals(unsafeInt64, row.get("safePlusOne"));
            assertEquals(unsignedHuge, row.get("u64"));
            assertEquals(0L, client.liveAllocCount());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"wasmtime", "chicory-aot"})
    void chunkedProjectedResidualScanAndMaxScanDocsCeiling(String engine) {
        try (WasmKernelClient client = WasmKernelClient.create(engine, tempDir)) {
            List<Map<String, Object>> docs = new ArrayList<>(600);
            for (int i = 0; i < 600; i++) {
                Map<String, Object> d = new LinkedHashMap<>();
                d.put("id", "doc-" + i);
                d.put("pk", "P" + (i % 5));
                d.put("score", (long) i);
                for (int f = 0; f < 20; f++) {
                    d.put("extra_" + f, "payload-" + f + "-" + i);
                }
                docs.add(d);
            }

            String sql = "SELECT * FROM c WHERE c.pk = 'P2' AND c.score >= 590";
            BatchCodec.CompileResult plan = client.compileQuery(Map.of(
                    "dialect", "cosmos-sql",
                    "query", sql));
            assertEquals(BatchCodec.SelectKind.FULL_DOC, plan.selectKind());
            assertEquals(List.of("pk", "score"), plan.referencedFields());

            // 1. Under cap -> succeeds via 256-doc chunks and returns full original docs
            List<Object> matched = client.evalProjectedResidualScan(
                    "cosmos-sql",
                    Map.of("query", sql),
                    plan,
                    docs,
                    d -> d,
                    1000);
            assertEquals(2, matched.size());
            @SuppressWarnings("unchecked")
            Map<String, Object> first = (Map<String, Object>) matched.get(0);
            assertTrue(first.containsKey("extra_19"), "Full original doc must be returned from QI index");

            // 2. Above cap -> strict 400 with errorOrigin = bridge-semantic-strict
            WasmKernelException overflow = assertThrows(
                    WasmKernelException.class,
                    () -> client.evalProjectedResidualScan(
                            "cosmos-sql",
                            Map.of("query", sql),
                            plan,
                            docs,
                            d -> d,
                            500));
            assertEquals(400, overflow.httpStatus());
            assertEquals(WasmKernelException.ORIGIN_BRIDGE_SEMANTIC_STRICT, overflow.errorOrigin());

            // 3. 0 means unlimited
            List<Object> unlimited = client.evalProjectedResidualScan(
                    "cosmos-sql",
                    Map.of("query", sql),
                    plan,
                    docs,
                    d -> d,
                    0);
            assertEquals(2, unlimited.size());
            assertEquals(0L, client.liveAllocCount());
        }
    }

    @Test
    void kernelPoolHandlesConcurrentWorkersAndAllFiveExports() throws Exception {
        try (WasmKernelClient client = WasmKernelClient.create("wasmtime", tempDir)) {
            assertEquals(Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), 8)),
                    client.pool().maxInstances());

            ExecutorService pool = Executors.newFixedThreadPool(4);
            try {
                List<Callable<Boolean>> tasks = new ArrayList<>();
                for (int t = 0; t < 16; t++) {
                    final int idx = t;
                    tasks.add(() -> {
                        boolean sb = client.evalSbSqlMatch(Map.of(
                                "expr", "user.tier = 'gold' AND amount > 10",
                                "message", Map.of("appProperties", Map.of("tier", "gold", "amount", 25L + idx))));
                        boolean sns = client.evalSnsMatch(
                                Map.of("tier", List.of("gold")),
                                "MessageAttributes",
                                "",
                                Map.of("tier", Map.of("DataType", "String", "StringValue", "gold")));
                        return sb && sns;
                    });
                }
                for (Future<Boolean> f : pool.invokeAll(tasks)) {
                    assertTrue(f.get());
                }
            } finally {
                pool.shutdownNow();
            }
            assertTrue(client.pool().activeInstanceCount() <= client.pool().maxInstances());
            assertEquals(0L, client.liveAllocCount());
        }
    }
}

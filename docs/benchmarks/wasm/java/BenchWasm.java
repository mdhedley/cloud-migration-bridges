import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.KernelPool;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelClient;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.WasmKernelEngine;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

public final class BenchWasm {
    private BenchWasm() {}

    private static double readVmRssMib() {
        try {
            List<String> lines = Files.readAllLines(Path.of("/proc/self/status"));
            for (String line : lines) {
                if (line.startsWith("VmRSS:")) {
                    String[] parts = line.trim().split("\\s+");
                    if (parts.length >= 2) {
                        return Long.parseLong(parts[1]) / 1024.0;
                    }
                }
            }
        } catch (IOException ignored) {
        }
        Runtime rt = Runtime.getRuntime();
        return (rt.totalMemory() - rt.freeMemory()) / (1024.0 * 1024.0);
    }

    private static double percentile(double[] sorted, double pct) {
        if (sorted.length == 0) {
            return 0.0;
        }
        int idx = Math.min(sorted.length - 1, Math.max(0, (int) ((sorted.length - 1) * pct)));
        return sorted[idx];
    }

    private static List<Map<String, Object>> makeMassiveDocs(int n) {
        String[] statuses = {"open", "closed", "pending", "open"};
        String[] regions = {"us-central1", "us-east1", "europe-west1", "us-central1"};
        List<Map<String, Object>> docs = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            Map<String, Object> d = new LinkedHashMap<>(24);
            d.put("id", String.format(Locale.ROOT, "doc-%04d", i));
            d.put("pk", "tenant-" + (i % 10));
            d.put("status", statuses[i % 4]);
            d.put("region", regions[i % 4]);
            d.put("priority", (i % 5) + 1);
            for (int f = 0; f < 17; f++) {
                d.put(String.format(Locale.ROOT, "extra_field_%02d", f),
                        "payload-value-" + i + "-" + f + "-abcdefghij");
            }
            docs.add(d);
        }
        return docs;
    }

    private static String runLatencyAndLeaks(Path cacheDir) {
        try (WasmKernelClient client = WasmKernelClient.create("wasmtime", cacheDir)) {
            if (!"wasmtime".equals(client.engineName())) {
                throw new IllegalStateException("Expected wasmtime engine, got " + client.engineName());
            }

            Map<String, Object> compileReq = Map.of(
                    "dialect", "cosmos-sql",
                    "query", "SELECT * FROM c WHERE c.status = @status AND c.region = @region AND c.priority >= @minP",
                    "params", Map.of("@status", "open", "@region", "us-central1", "@minP", 3));

            Map<String, Object> snsPolicy = Map.of(
                    "eventType", List.of("order_created", "order_updated"),
                    "priority", List.of(Map.of("numeric", List.of(">=", 3))));
            Map<String, Object> snsAttrs = Map.of(
                    "eventType", Map.of("DataType", "String", "StringValue", "order_created"),
                    "priority", Map.of("DataType", "Number", "StringValue", "5"));

            Map<String, Object> sbReq = Map.of(
                    "op", "match",
                    "expr", "region = 'us-central1' AND priority >= 3",
                    "message", Map.of(
                            "messageId", "m-1",
                            "appProperties", Map.of("region", "us-central1", "priority", 5)));

            Map<String, Object> ddbReq = Map.of(
                    "dialect", "ddb-expr",
                    "query", "#s = :open AND #p >= :minP",
                    "names", Map.of("#s", "status", "#p", "priority"),
                    "values", Map.of(":open", Map.of("S", "open"), ":minP", Map.of("N", "3")),
                    "wireItems", false,
                    "docs", List.of(Map.of("pk", "id-1", "status", "open", "priority", 5)));

            for (int i = 0; i < 3000; i++) {
                client.compileQuery(compileReq);
                client.evalSnsMatch(snsPolicy, null, null, snsAttrs);
                client.evalSbSqlMatch(sbReq);
                client.evalResidualBatch(ddbReq);
            }

            String[] opNames = {"compile_query", "eval_sns_filter", "eval_sb_sql_filter", "ddb_single_expr"};
            double[][] perOpUs = new double[4][2000];
            double[] allUs = new double[4 * 2000];

            for (int op = 0; op < 4; op++) {
                for (int i = 0; i < 2000; i++) {
                    long t0 = System.nanoTime();
                    switch (op) {
                        case 0 -> client.compileQuery(compileReq);
                        case 1 -> client.evalSnsMatch(snsPolicy, null, null, snsAttrs);
                        case 2 -> client.evalSbSqlMatch(sbReq);
                        case 3 -> client.evalResidualBatch(ddbReq);
                        default -> throw new IllegalStateException();
                    }
                    double us = (System.nanoTime() - t0) / 1000.0;
                    perOpUs[op][i] = us;
                    allUs[op * 2000 + i] = us;
                }
                Arrays.sort(perOpUs[op]);
            }
            Arrays.sort(allUs);

            // Massive 1,000-doc x 22-field chunked + projected + index-returning residual benchmark
            List<Map<String, Object>> docs = makeMassiveDocs(1000);
            String massiveQuery = "SELECT * FROM c WHERE c.status = 'open' AND c.region = 'us-central1' AND c.priority >= 3";
            BatchCodec.CompileResult plan = client.compileQuery(Map.of(
                    "dialect", "cosmos-sql",
                    "query", massiveQuery));
            if (plan.selectKind() != BatchCodec.SelectKind.FULL_DOC) {
                throw new IllegalStateException("Expected FULL_DOC, got " + plan.selectKind());
            }
            if (plan.referencedFields().size() != 3) {
                throw new IllegalStateException("Expected 3 referencedFields, got " + plan.referencedFields());
            }
            Map<String, Object> baseEvalReq = Map.of("query", massiveQuery);

            for (int i = 0; i < 10; i++) {
                List<Object> res = client.evalProjectedResidualScan(
                        "cosmos-sql", baseEvalReq, plan, docs, m -> m, 10_000);
                if (res.size() != 300) {
                    throw new IllegalStateException("Expected 300 matched docs, got " + res.size());
                }
            }

            double[] massiveMs = new double[30];
            for (int i = 0; i < 30; i++) {
                long t0 = System.nanoTime();
                List<Object> res = client.evalProjectedResidualScan(
                        "cosmos-sql", baseEvalReq, plan, docs, m -> m, 10_000);
                massiveMs[i] = (System.nanoTime() - t0) / 1_000_000.0;
                if (res.size() != 300) {
                    throw new IllegalStateException("Expected 300 matched docs, got " + res.size());
                }
            }
            Arrays.sort(massiveMs);

            // 10,000 sustained calls (9,500 <=64KiB + 500 >64KiB alloc/free fallback)
            Map<String, Object> largeDoc = Map.of("id", "big-1", "blob", "x".repeat(72_000));
            List<Map<String, Object>> patchOps = List.of(Map.of("op", "set", "path", "/status", "value", "patched"));
            for (int i = 0; i < 9500; i++) {
                switch (i & 3) {
                    case 0 -> client.compileQuery(compileReq);
                    case 1 -> client.evalSnsMatch(snsPolicy, null, null, snsAttrs);
                    case 2 -> client.evalSbSqlMatch(sbReq);
                    default -> client.evalResidualBatch(ddbReq);
                }
            }
            for (int i = 0; i < 500; i++) {
                Map<String, Object> out = client.evalCosmosPatch(largeDoc, patchOps, null);
                if (!"patched".equals(out.get("status"))) {
                    throw new IllegalStateException("Patch failed");
                }
            }
            long leaked = client.liveAllocCount();

            double maxP99 = 0.0;
            StringBuilder opsJson = new StringBuilder("{");
            for (int op = 0; op < 4; op++) {
                double p50 = percentile(perOpUs[op], 0.50);
                double p99 = percentile(perOpUs[op], 0.99);
                if (p99 > maxP99) {
                    maxP99 = p99;
                }
                if (op > 0) {
                    opsJson.append(",");
                }
                opsJson.append(String.format(Locale.ROOT,
                        "\"%s\":{\"p50_us\":%.2f,\"p99_us\":%.2f}", opNames[op], p50, p99));
            }
            opsJson.append("}");

            return String.format(Locale.ROOT,
                    "{\"engine\":\"%s\",\"light_ops\":%s,\"light_p50_us\":%.2f,\"light_p99_us\":%.2f,"
                            + "\"massive_1k_p50_ms\":%.3f,\"massive_1k_p99_ms\":%.3f,"
                            + "\"sustained_calls\":10000,\"leaked_allocs\":%d}",
                    client.engineName(),
                    opsJson,
                    percentile(allUs, 0.50),
                    maxP99,
                    percentile(massiveMs, 0.50),
                    percentile(massiveMs, 0.99),
                    leaked);
        }
    }

    private static String runRssProbe(Path cacheDir) throws Exception {
        byte[] wasmBytes = WasmKernelClient.loadKernelWasmBytes();
        Map<String, Object> snsReq = Map.of(
                "op", "match",
                "policy", Map.of("eventType", List.of("order_created")),
                "attributes", Map.of("eventType", Map.of("DataType", "String", "StringValue", "order_created")));
        byte[] payload = BatchCodec.encodeValue(snsReq);

        // 1-instance baseline using WasmKernelEngine directly (since KernelPool caps at min(cpus, 8))
        double rss1;
        try (KernelPool pool1 = new KernelPool(wasmBytes, cacheDir, "wasmtime")) {
            for (int i = 0; i < 200; i++) {
                pool1.invoke("eval_sns_filter", payload);
            }
            rss1 = readVmRssMib();
        }

        // Now force 8 distinct concurrent Wasmtime instances simultaneously
        int workers = 8;
        WasmKernelEngine engine = KernelPool.selectEngine("wasmtime");
        List<WasmKernelEngine.WasmKernelInstance> instances = new ArrayList<>(workers);
        for (int i = 0; i < workers; i++) {
            instances.add(engine.newInstance(wasmBytes, cacheDir));
        }

        CyclicBarrier barrier = new CyclicBarrier(workers);
        ExecutorService exec = Executors.newFixedThreadPool(workers);
        try {
            List<Future<Void>> futs = new ArrayList<>(workers);
            for (int w = 0; w < workers; w++) {
                final WasmKernelEngine.WasmKernelInstance inst = instances.get(w);
                futs.add(exec.submit((Callable<Void>) () -> {
                    barrier.await();
                    for (int i = 0; i < 200; i++) {
                        inst.invoke("eval_sns_filter", payload);
                    }
                    return null;
                }));
            }
            for (Future<Void> f : futs) {
                f.get();
            }

            double rss8 = readVmRssMib();
            long leaked8 = 0;
            for (WasmKernelEngine.WasmKernelInstance inst : instances) {
                leaked8 += inst.liveAllocCount();
            }
            return String.format(Locale.ROOT,
                    "{\"rss_1_mib\":%.2f,\"rss_8_mib\":%.2f,\"rss_delta_mib\":%.2f,"
                            + "\"pool8_instances\":%d,\"pool8_leaked_allocs\":%d}",
                    rss1, rss8, rss8 - rss1, instances.size(), leaked8);
        } finally {
            exec.shutdownNow();
            for (WasmKernelEngine.WasmKernelInstance inst : instances) {
                inst.close();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        boolean rssMode = false;
        Path cacheDir = Path.of(System.getProperty("java.io.tmpdir", "/tmp"), "cloud-bridges-bench-cache");
        for (int i = 0; i < args.length; i++) {
            if ("--rss".equals(args[i])) {
                rssMode = true;
            } else if ("--cache-dir".equals(args[i]) && i + 1 < args.length) {
                cacheDir = Path.of(args[++i]);
            }
        }
        System.out.println(rssMode ? runRssProbe(cacheDir) : runLatencyAndLeaks(cacheDir));
    }
}

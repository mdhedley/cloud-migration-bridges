package io.github.mdhedley.cloudmigrationbridges.core.wasm;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * Thread-safe bounded pool of single-threaded WASI reactor kernel instances
 * ({@code min(availableProcessors(), 8)} max instances).
 */
public final class KernelPool implements AutoCloseable {
    public static final String ENV_WASM_ENGINE = "BRIDGE_WASM_ENGINE";

    private volatile WasmKernelEngine engine;
    private final byte[] wasmBytes;
    private final Path cacheDir;
    private final int maxInstances;
    private final BlockingQueue<WasmKernelEngine.WasmKernelInstance> idle;
    private final List<WasmKernelEngine.WasmKernelInstance> allInstances = new ArrayList<>();
    private final AtomicInteger createdCount = new AtomicInteger();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public KernelPool(byte[] wasmBytes, Path cacheDir, String engineOverride) {
        this.wasmBytes = Objects.requireNonNull(wasmBytes, "wasmBytes must not be null");
        this.cacheDir = cacheDir;
        this.maxInstances = computeMaxInstances();
        this.idle = new LinkedBlockingQueue<>(maxInstances);
        WasmKernelEngine selected = selectEngine(engineOverride);
        boolean explicitOverride = hasExplicitEngineOverride(engineOverride);
        WasmKernelEngine.WasmKernelInstance warm;
        try {
            warm = selected.newInstance(this.wasmBytes, this.cacheDir);
        } catch (Throwable primaryErr) {
            if (explicitOverride || selected instanceof ChicoryAotKernelEngine) {
                throw primaryErr instanceof RuntimeException re ? re : new IllegalStateException(primaryErr);
            }
            ChicoryAotKernelEngine fallback = new ChicoryAotKernelEngine();
            selected = fallback;
            warm = fallback.newInstance(this.wasmBytes, this.cacheDir);
        }
        this.engine = selected;
        this.createdCount.set(1);
        this.allInstances.add(warm);
        this.idle.offer(warm);
    }

    private static boolean hasExplicitEngineOverride(String override) {
        if (override != null && !override.isBlank()) {
            return true;
        }
        String env = System.getenv(ENV_WASM_ENGINE);
        if (env != null && !env.isBlank()) {
            return true;
        }
        String prop = System.getProperty("bridge.wasm.engine");
        return prop != null && !prop.isBlank();
    }

    public static int computeMaxInstances() {
        return Math.max(1, Math.min(Runtime.getRuntime().availableProcessors(), 8));
    }

    public static WasmKernelEngine selectEngine(String override) {
        String requested = override;
        if (requested == null || requested.isBlank()) {
            requested = System.getenv(ENV_WASM_ENGINE);
        }
        if (requested == null || requested.isBlank()) {
            requested = System.getProperty("bridge.wasm.engine");
        }

        List<WasmKernelEngine> candidates = loadEngines();
        if (requested != null && !requested.isBlank()) {
            String norm = requested.trim().toLowerCase(Locale.ROOT);
            for (WasmKernelEngine eng : candidates) {
                String n = eng.name().toLowerCase(Locale.ROOT);
                boolean matches = n.equals(norm)
                        || ("chicory".equals(norm) && n.startsWith("chicory"))
                        || ("wasmtime-java".equals(norm) && n.equals("wasmtime"));
                if (matches && eng.isAvailable()) {
                    return eng;
                }
            }
            throw new IllegalStateException("Requested BRIDGE_WASM_ENGINE=" + requested + " is not available");
        }

        for (WasmKernelEngine eng : candidates) {
            if (eng.isAvailable()) {
                return eng;
            }
        }
        throw new IllegalStateException("No WasmKernelEngine implementation is available");
    }

    private static List<WasmKernelEngine> loadEngines() {
        List<WasmKernelEngine> found = new ArrayList<>();
        ServiceLoader<WasmKernelEngine> loader = ServiceLoader.load(
                WasmKernelEngine.class, KernelPool.class.getClassLoader());
        for (WasmKernelEngine eng : loader) {
            found.add(eng);
        }
        if (found.stream().noneMatch(e -> e instanceof WasmtimeKernelEngine)) {
            found.add(new WasmtimeKernelEngine());
        }
        if (found.stream().noneMatch(e -> e instanceof ChicoryAotKernelEngine)) {
            found.add(new ChicoryAotKernelEngine());
        }
        found.sort(Comparator.comparingInt(WasmKernelEngine::priority).reversed());
        return found;
    }

    public String engineName() {
        return engine.name();
    }

    public int maxInstances() {
        return maxInstances;
    }

    public int activeInstanceCount() {
        return createdCount.get();
    }

    public byte[] invoke(String exportName, byte[] requestBytes) {
        return withInstance(inst -> inst.invoke(exportName, requestBytes));
    }

    public <T> T invokeDecode(
            String exportName,
            byte[] requestBytes,
            int offset,
            int length,
            WasmKernelEngine.ResponseDecoder<T> decoder) {
        if (closed.get()) {
            throw new IllegalStateException("KernelPool is closed");
        }
        WasmKernelEngine.WasmKernelInstance inst = borrowInstance();
        try {
            return inst.invokeDecode(exportName, requestBytes, offset, length, decoder);
        } finally {
            returnInstance(inst);
        }
    }

    public <T> T withInstance(Function<WasmKernelEngine.WasmKernelInstance, T> action) {
        if (closed.get()) {
            throw new IllegalStateException("KernelPool is closed");
        }
        WasmKernelEngine.WasmKernelInstance inst = borrowInstance();
        try {
            return action.apply(inst);
        } finally {
            returnInstance(inst);
        }
    }

    public long liveAllocCount() {
        if (closed.get()) {
            return 0L;
        }
        synchronized (allInstances) {
            long total = 0;
            for (WasmKernelEngine.WasmKernelInstance inst : allInstances) {
                total += inst.liveAllocCount();
            }
            return total;
        }
    }

    private WasmKernelEngine.WasmKernelInstance borrowInstance() {
        WasmKernelEngine.WasmKernelInstance inst = idle.poll();
        if (inst != null) {
            return inst;
        }
        while (true) {
            int cur = createdCount.get();
            if (cur >= maxInstances) {
                break;
            }
            if (createdCount.compareAndSet(cur, cur + 1)) {
                try {
                    WasmKernelEngine.WasmKernelInstance created = engine.newInstance(wasmBytes, cacheDir);
                    synchronized (allInstances) {
                        if (closed.get()) {
                            created.close();
                            throw new IllegalStateException("KernelPool is closed");
                        }
                        allInstances.add(created);
                    }
                    return created;
                } catch (RuntimeException | Error e) {
                    createdCount.decrementAndGet();
                    throw e;
                }
            }
        }
        try {
            return idle.take();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted waiting for Wasm kernel instance", e);
        }
    }

    private void returnInstance(WasmKernelEngine.WasmKernelInstance inst) {
        if (closed.get()) {
            inst.close();
            return;
        }
        if (!idle.offer(inst)) {
            inst.close();
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        idle.clear();
        synchronized (allInstances) {
            for (WasmKernelEngine.WasmKernelInstance inst : allInstances) {
                try {
                    inst.close();
                } catch (RuntimeException ignored) {
                }
            }
            allInstances.clear();
        }
        engine.close();
    }
}

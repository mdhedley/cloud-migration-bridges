package io.github.mdhedley.cloudmigrationbridges.core.wasm;

import io.github.kawamuray.wasmtime.Config;
import io.github.kawamuray.wasmtime.Engine;
import io.github.kawamuray.wasmtime.Extern;
import io.github.kawamuray.wasmtime.Func;
import io.github.kawamuray.wasmtime.Linker;
import io.github.kawamuray.wasmtime.Memory;
import io.github.kawamuray.wasmtime.Module;
import io.github.kawamuray.wasmtime.OptLevel;
import io.github.kawamuray.wasmtime.Store;
import io.github.kawamuray.wasmtime.Val;
import io.github.kawamuray.wasmtime.wasi.WasiCtx;
import io.github.kawamuray.wasmtime.wasi.WasiCtxBuilder;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Primary Wasm kernel runtime powered by {@code wasmtime-java} with disk-cached Cranelift compilation,
 * WASI reactor {@code _initialize()}, and {@code GOGC=200}/{@code GOMEMLIMIT=64MiB}.
 */
public final class WasmtimeKernelEngine implements WasmKernelEngine {
    public static final String ENGINE_NAME = "wasmtime";
    public static final int MAX_LIVE_ALLOC_BYTES = 64 * 1024 * 1024; // Mirrors abi.MaxLiveAllocBytes (64 MiB)
    private static final HexFormat HEX = HexFormat.of();
    private static final Map<String, CompiledModuleHolder> MODULE_CACHE = new ConcurrentHashMap<>();
    private static volatile Boolean cachedAvailable;

    private static final class CompiledModuleHolder {
        final Engine engine;
        final Module module;
        final Path cwasmMarkerPath;

        CompiledModuleHolder(Engine engine, Module module, Path cwasmMarkerPath) {
            this.engine = engine;
            this.module = module;
            this.cwasmMarkerPath = cwasmMarkerPath;
        }
    }

    @Override
    public String name() {
        return ENGINE_NAME;
    }

    @Override
    public int priority() {
        return 100;
    }

    @Override
    public boolean isAvailable() {
        Boolean cached = cachedAvailable;
        if (cached != null) {
            return cached;
        }
        boolean avail = probeAvailability();
        cachedAvailable = avail;
        return avail;
    }

    private static boolean probeAvailability() {
        if (!isSupportedPlatform() || isMuslLinux()) {
            return false;
        }
        try (Config cfg = new Config()) {
            cfg.wasmBulkMemory(true);
            return true;
        } catch (Throwable ignored) {
            return false;
        }
    }

    static boolean isSupportedPlatform() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        String arch = normalizeArch(System.getProperty("os.arch", ""));
        if (os.contains("linux") || os.contains("mac") || os.contains("darwin")) {
            return "x86_64".equals(arch) || "aarch64".equals(arch);
        }
        if (os.contains("windows")) {
            return "x86_64".equals(arch);
        }
        return false;
    }

    static boolean isMuslLinux() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (!os.contains("linux")) {
            return false;
        }
        String overrideLibc = System.getProperty("bridge.wasm.libc", "");
        if ("musl".equalsIgnoreCase(overrideLibc)) {
            return true;
        }
        if ("glibc".equalsIgnoreCase(overrideLibc)) {
            return false;
        }
        boolean hasMusl = Files.exists(Path.of("/lib/ld-musl-x86_64.so.1"))
                || Files.exists(Path.of("/lib/ld-musl-aarch64.so.1"));
        if (!hasMusl) {
            return false;
        }
        boolean hasGlibc = Files.exists(Path.of("/lib/x86_64-linux-gnu/libc.so.6"))
                || Files.exists(Path.of("/lib/aarch64-linux-gnu/libc.so.6"))
                || Files.exists(Path.of("/lib64/ld-linux-x86-64.so.2"))
                || Files.exists(Path.of("/lib/ld-linux-aarch64.so.1"));
        return !hasGlibc;
    }

    static String normalizeArch(String raw) {
        String lower = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
        if ("amd64".equals(lower) || "x86_64".equals(lower) || "x64".equals(lower)) {
            return "x86_64";
        }
        if ("aarch64".equals(lower) || "arm64".equals(lower)) {
            return "aarch64";
        }
        return lower;
    }

    public static Path resolveCacheDir(Path explicitCacheDir) {
        if (explicitCacheDir != null) {
            return explicitCacheDir;
        }
        String envDir = System.getenv("BRIDGE_WASM_CACHE_DIR");
        if (envDir != null && !envDir.isBlank()) {
            return Path.of(envDir.trim());
        }
        String tmpDir = System.getenv("TMPDIR");
        if (tmpDir != null && !tmpDir.isBlank()) {
            return Path.of(tmpDir.trim());
        }
        return Path.of(System.getProperty("java.io.tmpdir", "/tmp"));
    }

    public static Path expectedCacheFilePath(byte[] wasmBytes, Path cacheDir) {
        String sha = sha256Hex(wasmBytes);
        String arch = normalizeArch(System.getProperty("os.arch", "unknown"));
        return resolveCacheDir(cacheDir).resolve("cloud-bridges-kernel-" + sha + "-" + arch + ".cwasm");
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HEX.formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static CompiledModuleHolder getOrCompileModule(byte[] wasmBytes, Path cacheDir) {
        Objects.requireNonNull(wasmBytes, "wasmBytes must not be null");
        Path effectiveDir = resolveCacheDir(cacheDir);
        String sha = sha256Hex(wasmBytes);
        String arch = normalizeArch(System.getProperty("os.arch", "unknown"));
        String cacheKey = sha + "@" + effectiveDir.toAbsolutePath().normalize();
        return MODULE_CACHE.computeIfAbsent(cacheKey, k -> compileAndCache(wasmBytes, effectiveDir, sha, arch));
    }

    private static CompiledModuleHolder compileAndCache(
            byte[] wasmBytes, Path cacheDir, String sha, String arch) {
        Path cwasmMarker = cacheDir.resolve("cloud-bridges-kernel-" + sha + "-" + arch + ".cwasm");
        Path wasmtimeCacheDir = cacheDir.resolve("cloud-bridges-kernel-" + sha + "-" + arch + ".cwasm.d");
        Path tomlPath = cacheDir.resolve("cloud-bridges-kernel-" + sha + "-" + arch + ".cwasm.toml");

        Config cfg = new Config();
        boolean cacheConfigured = false;
        try {
            cfg.wasmBulkMemory(true);
            cfg.wasmMultiValue(true);
            cfg.craneliftOptLevel(OptLevel.SPEED);
            try {
                Files.createDirectories(wasmtimeCacheDir);
                String escapedDir = wasmtimeCacheDir.toAbsolutePath().normalize().toString()
                        .replace("\\", "/")
                        .replace("\"", "\\\"");
                String toml = "[cache]\nenabled = true\ndirectory = \"" + escapedDir + "\"\n";
                Path tmpToml = Files.createTempFile(cacheDir, "wasmtime-cache-", ".toml");
                Files.writeString(tmpToml, toml, StandardCharsets.UTF_8);
                Files.move(tmpToml, tomlPath, StandardCopyOption.REPLACE_EXISTING);
                cfg.cacheConfigLoad(tomlPath);
                cacheConfigured = true;
            } catch (IOException | RuntimeException ignored) {
                // Proceed without disk cache if directory is read-only.
            }

            Engine engine = new Engine(cfg);
            Module module = new Module(engine, wasmBytes);
            if (cacheConfigured) {
                try {
                    String meta = "sha256=" + sha + "\narch=" + arch + "\ncache_dir=" + wasmtimeCacheDir + "\n";
                    Path tmpMarker = Files.createTempFile(cacheDir, "cwasm-meta-", ".tmp");
                    Files.writeString(tmpMarker, meta, StandardCharsets.UTF_8);
                    Files.move(tmpMarker, cwasmMarker, StandardCopyOption.REPLACE_EXISTING);
                } catch (IOException ignored) {
                    // Best-effort marker write.
                }
            }
            return new CompiledModuleHolder(engine, module, cwasmMarker);
        } finally {
            cfg.dispose();
        }
    }

    @Override
    public WasmKernelInstance newInstance(byte[] wasmBytes, Path cacheDir) {
        CompiledModuleHolder holder = getOrCompileModule(wasmBytes, cacheDir);
        return new WasmtimeInstance(holder);
    }

    private static final class WasmtimeInstance implements WasmKernelInstance {
        private static final int I32_VAL_CACHE_SIZE = 1024;
        private static final Val[] I32_VAL_CACHE = buildI32ValCache();

        private static Val[] buildI32ValCache() {
            Val[] cache = new Val[I32_VAL_CACHE_SIZE];
            for (int i = 0; i < I32_VAL_CACHE_SIZE; i++) {
                cache[i] = Val.fromI32(i);
            }
            return cache;
        }

        private static Val valI32(int v) {
            return (v >= 0 && v < I32_VAL_CACHE_SIZE) ? I32_VAL_CACHE[v] : Val.fromI32(v);
        }

        private final Store<Void> store;
        private final Linker linker;
        private final Memory memory;
        private final Func allocFn;
        private final Func freeFn;
        private final Func liveAllocCountFn;
        private final Map<String, Func> exports;
        private final int scratchPtr;
        private final Val scratchPtrVal;
        private final Val[] callArgs = new Val[2];
        private final Val[] freeArgs = new Val[1];
        private final byte[] scratchRespBuf = new byte[4096];
        private ByteBuffer cachedMemBuf;
        private volatile boolean closed;

        WasmtimeInstance(CompiledModuleHolder holder) {
            WasiCtx wasi = new WasiCtxBuilder()
                    .inheritStdout()
                    .inheritStderr()
                    .arg("bridge-kernel")
                    .env("GOGC", "800")
                    .env("GOMEMLIMIT", "64MiB")
                    .build();
            this.store = new Store<>(null, holder.engine, wasi);
            this.linker = new Linker(holder.engine);
            try {
                WasiCtx.addToLinker(linker);
                // Linker.module(...) instantiates the WASI reactor and invokes _initialize() once automatically.
                linker.module(store, "", holder.module);

                this.memory = requireMemory(linker, store, "memory");
                this.cachedMemBuf = this.memory.buffer(store);
                Func getScratchFn = requireFunc(linker, store, "get_scratch_buf");
                this.scratchPtr = getScratchFn.call(store)[0].i32();
                this.scratchPtrVal = Val.fromI32(this.scratchPtr);
                getScratchFn.dispose();

                this.allocFn = requireFunc(linker, store, "alloc");
                this.freeFn = requireFunc(linker, store, "free");
                this.liveAllocCountFn = requireFunc(linker, store, "live_alloc_count");

                this.exports = Map.of(
                        "compile_query", requireFunc(linker, store, "compile_query"),
                        "eval_residual_batch", requireFunc(linker, store, "eval_residual_batch"),
                        "eval_cosmos_patch", requireFunc(linker, store, "eval_cosmos_patch"),
                        "eval_sns_filter", requireFunc(linker, store, "eval_sns_filter"),
                        "eval_sb_sql_filter", requireFunc(linker, store, "eval_sb_sql_filter"));
            } catch (RuntimeException e) {
                close();
                throw e;
            }
        }

        private static Func requireFunc(Linker linker, Store<Void> store, String name) {
            Extern ext = linker.get(store, "", name)
                    .orElseThrow(() -> new IllegalStateException("Missing Wasm export function: " + name));
            return ext.func();
        }

        private static Memory requireMemory(Linker linker, Store<Void> store, String name) {
            Extern ext = linker.get(store, "", name)
                    .orElseThrow(() -> new IllegalStateException("Missing Wasm export memory: " + name));
            return ext.memory();
        }

        @Override
        public byte[] invoke(String exportName, byte[] requestBytes) {
            byte[] req = requestBytes == null ? new byte[0] : requestBytes;
            return invoke(exportName, req, 0, req.length);
        }

        @Override
        public byte[] invoke(String exportName, byte[] requestBytes, int offset, int length) {
            return invokeDecode(exportName, requestBytes, offset, length, (buf, off, len) -> {
                if (len == 0) {
                    return new byte[0];
                }
                byte[] out = new byte[len];
                System.arraycopy(buf, off, out, 0, len);
                return out;
            });
        }

        @Override
        public <T> T invokeDecode(
                String exportName,
                byte[] requestBytes,
                int offset,
                int length,
                ResponseDecoder<T> decoder) {
            if (closed) {
                throw new IllegalStateException("WasmtimeInstance is closed");
            }
            Func fn = exports.get(exportName);
            if (fn == null) {
                throw new IllegalArgumentException("Unknown Wasm kernel export: " + exportName);
            }
            int inPtr;
            Val inPtrVal;
            boolean needFreeIn = false;
            if (length <= SCRATCH_BUFFER_BYTES) {
                inPtr = scratchPtr;
                inPtrVal = scratchPtrVal;
            } else {
                if (length > MAX_LIVE_ALLOC_BYTES) {
                    throw new IllegalStateException(
                            "Wasm kernel request size " + length + " exceeds ABI memory budget " + MAX_LIVE_ALLOC_BYTES);
                }
                freeArgs[0] = valI32(length);
                inPtr = allocFn.call(store, freeArgs)[0].i32();
                if (inPtr == 0) {
                    throw new IllegalStateException(
                            "Wasm kernel alloc(" + length + ") returned 0 (ABI memory budget exceeded)");
                }
                inPtrVal = Val.fromI32(inPtr);
                needFreeIn = true;
            }

            long packed;
            try {
                if (length > 0 && requestBytes != null) {
                    ByteBuffer writeBuf = ensureMemBuf(inPtr + length);
                    writeBuf.position(inPtr);
                    writeBuf.put(requestBytes, offset, length);
                }
                callArgs[0] = inPtrVal;
                callArgs[1] = valI32(length);
                packed = fn.call(store, callArgs)[0].i64();
            } finally {
                if (needFreeIn) {
                    freeArgs[0] = inPtrVal;
                    freeFn.call(store, freeArgs);
                }
            }

            int outPtr = (int) (packed >>> 32);
            int outLen = (int) (packed & 0xFFFFFFFFL);
            try {
                if (outLen == 0) {
                    return decoder.decode(scratchRespBuf, 0, 0);
                }
                ByteBuffer readBuf = ensureMemBuf(outPtr + outLen);
                readBuf.position(outPtr);
                if (outLen <= scratchRespBuf.length) {
                    readBuf.get(scratchRespBuf, 0, outLen);
                    return decoder.decode(scratchRespBuf, 0, outLen);
                }
                byte[] out = new byte[outLen];
                readBuf.get(out);
                return decoder.decode(out, 0, outLen);
            } finally {
                if (outPtr != scratchPtr && outPtr != 0) {
                    freeArgs[0] = Val.fromI32(outPtr);
                    freeFn.call(store, freeArgs);
                }
            }
        }

        private ByteBuffer ensureMemBuf(int requiredEnd) {
            ByteBuffer buf = cachedMemBuf;
            if (buf == null || requiredEnd > buf.capacity()) {
                buf = memory.buffer(store);
                cachedMemBuf = buf;
            }
            return buf;
        }

        @Override
        public long liveAllocCount() {
            if (closed) {
                return 0L;
            }
            return liveAllocCountFn.call(store)[0].i32() & 0xFFFFFFFFL;
        }

        @Override
        public int scratchPtr() {
            return scratchPtr;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            if (exports != null) {
                for (Func f : exports.values()) {
                    try {
                        f.dispose();
                    } catch (RuntimeException ignored) {
                    }
                }
            }
            if (allocFn != null) {
                try { allocFn.dispose(); } catch (RuntimeException ignored) {}
            }
            if (freeFn != null) {
                try { freeFn.dispose(); } catch (RuntimeException ignored) {}
            }
            if (liveAllocCountFn != null) {
                try { liveAllocCountFn.dispose(); } catch (RuntimeException ignored) {}
            }
            if (memory != null) {
                try { memory.dispose(); } catch (RuntimeException ignored) {}
            }
            if (linker != null) {
                try { linker.dispose(); } catch (RuntimeException ignored) {}
            }
            if (store != null) {
                try { store.dispose(); } catch (RuntimeException ignored) {}
            }
        }
    }
}

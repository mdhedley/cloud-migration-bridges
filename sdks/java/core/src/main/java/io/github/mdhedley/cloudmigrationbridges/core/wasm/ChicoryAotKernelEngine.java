package io.github.mdhedley.cloudmigrationbridges.core.wasm;

import com.dylibso.chicory.runtime.ExportFunction;
import com.dylibso.chicory.runtime.ImportValues;
import com.dylibso.chicory.runtime.Instance;
import com.dylibso.chicory.runtime.Memory;
import com.dylibso.chicory.wasi.WasiOptions;
import com.dylibso.chicory.wasi.WasiPreview1;
import java.nio.file.Path;
import java.util.Map;

/**
 * Pure-JVM fallback Wasm kernel runtime backed by Chicory Maven build-time bytecode AOT
 * ({@link BridgeKernelAot}), requiring zero JNI or native libraries (supports Alpine {@code musl}
 * and arbitrary JVM platforms).
 */
public final class ChicoryAotKernelEngine implements WasmKernelEngine {
    public static final String ENGINE_NAME = "chicory-aot";

    @Override
    public String name() {
        return ENGINE_NAME;
    }

    @Override
    public int priority() {
        return 10;
    }

    @Override
    public boolean isAvailable() {
        return true;
    }

    @Override
    public WasmKernelInstance newInstance(byte[] wasmBytes, Path cacheDir) {
        return new ChicoryInstance();
    }

    private static final class ChicoryInstance implements WasmKernelInstance {
        private final WasiPreview1 wasi;
        private final Instance instance;
        private final Memory memory;
        private final ExportFunction allocFn;
        private final ExportFunction freeFn;
        private final ExportFunction liveAllocCountFn;
        private final Map<String, ExportFunction> exports;
        private final int scratchPtr;
        private volatile boolean closed;

        ChicoryInstance() {
            WasiOptions opts = WasiOptions.builder()
                    .withStdout(java.io.OutputStream.nullOutputStream())
                    .withStderr(java.io.OutputStream.nullOutputStream())
                    .withArguments(java.util.List.of("bridge-kernel"))
                    .withEnvironment("GOGC", "200")
                    .withEnvironment("GOMEMLIMIT", "64MiB")
                    .build();
            this.wasi = WasiPreview1.builder().withOptions(opts).build();
            this.instance = Instance.builder(BridgeKernelAot.load())
                    .withInitialize(true)
                    .withStart(false)
                    .withImportValues(ImportValues.builder()
                            .addFunction(wasi.toHostFunctions())
                            .build())
                    .withMachineFactory(BridgeKernelAot::create)
                    .build();

            instance.export("_initialize").apply();
            this.memory = instance.memory();
            this.scratchPtr = (int) instance.export("get_scratch_buf").apply()[0];
            this.allocFn = instance.export("alloc");
            this.freeFn = instance.export("free");
            this.liveAllocCountFn = instance.export("live_alloc_count");
            this.exports = Map.of(
                    "compile_query", instance.export("compile_query"),
                    "eval_residual_batch", instance.export("eval_residual_batch"),
                    "eval_cosmos_patch", instance.export("eval_cosmos_patch"),
                    "eval_sns_filter", instance.export("eval_sns_filter"),
                    "eval_sb_sql_filter", instance.export("eval_sb_sql_filter"));
        }

        @Override
        public byte[] invoke(String exportName, byte[] requestBytes) {
            if (closed) {
                throw new IllegalStateException("ChicoryInstance is closed");
            }
            ExportFunction fn = exports.get(exportName);
            if (fn == null) {
                throw new IllegalArgumentException("Unknown Wasm kernel export: " + exportName);
            }
            byte[] req = requestBytes == null ? new byte[0] : requestBytes;
            int inPtr;
            boolean needFreeIn = false;
            if (req.length <= SCRATCH_BUFFER_BYTES) {
                inPtr = scratchPtr;
            } else {
                if (req.length > WasmtimeKernelEngine.MAX_LIVE_ALLOC_BYTES) {
                    throw new IllegalStateException(
                            "Wasm kernel request size "
                                    + req.length
                                    + " exceeds ABI memory budget "
                                    + WasmtimeKernelEngine.MAX_LIVE_ALLOC_BYTES);
                }
                inPtr = (int) allocFn.apply(Integer.toUnsignedLong(req.length))[0];
                if (inPtr == 0) {
                    throw new IllegalStateException(
                            "Wasm kernel alloc(" + req.length + ") returned 0 (ABI memory budget exceeded)");
                }
                needFreeIn = true;
            }

            long packed;
            try {
                if (req.length > 0) {
                    memory.write(inPtr, req);
                }
                packed = fn.apply(Integer.toUnsignedLong(inPtr), Integer.toUnsignedLong(req.length))[0];
            } finally {
                if (needFreeIn) {
                    freeFn.apply(Integer.toUnsignedLong(inPtr));
                }
            }

            int outPtr = (int) (packed >>> 32);
            int outLen = (int) (packed & 0xFFFFFFFFL);
            try {
                if (outLen == 0) {
                    return new byte[0];
                }
                return memory.readBytes(outPtr, outLen);
            } finally {
                if (outPtr != scratchPtr && outPtr != 0) {
                    freeFn.apply(Integer.toUnsignedLong(outPtr));
                }
            }
        }

        @Override
        public long liveAllocCount() {
            if (closed) {
                return 0L;
            }
            return liveAllocCountFn.apply()[0] & 0xFFFFFFFFL;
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
            wasi.close();
        }
    }
}

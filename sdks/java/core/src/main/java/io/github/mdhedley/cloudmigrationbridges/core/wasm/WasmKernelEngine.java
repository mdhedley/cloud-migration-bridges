package io.github.mdhedley.cloudmigrationbridges.core.wasm;

import java.nio.file.Path;
import java.util.Arrays;

/**
 * Service Provider Interface (SPI) for Wasm kernel host runtimes.
 *
 * <p>Implementations:
 * <ul>
 *   <li>{@code wasmtime} (primary default using {@code wasmtime-java})</li>
 *   <li>{@code chicory-aot} (zero-JNI Maven build-time bytecode AOT fallback using {@code chicory})</li>
 * </ul>
 */
public interface WasmKernelEngine extends AutoCloseable {
    int SCRATCH_BUFFER_BYTES = 65_536;

    /** Canonical engine identifier (e.g. {@code "wasmtime"} or {@code "chicory-aot"}). */
    String name();

    /** Priority order for auto-selection (higher wins). */
    int priority();

    /** Whether this engine can load and execute on the current OS/architecture/libc. */
    boolean isAvailable();

    /** Creates an initialized WASI reactor instance backed by this engine. */
    WasmKernelInstance newInstance(byte[] wasmBytes, Path cacheDir);

    @Override
    default void close() {}

    @FunctionalInterface
    interface ResponseDecoder<T> {
        T decode(byte[] buf, int offset, int length);
    }

    /** Single-threaded WASI reactor instance exposing the 9 {@code //go:wasmexport} ABI calls. */
    interface WasmKernelInstance extends AutoCloseable {
        /** Invokes an exported ABI function using the 1-crossing 64 KiB scratch buffer or alloc/free fallback. */
        byte[] invoke(String exportName, byte[] requestBytes);

        /** Invokes an exported ABI function from a slice of {@code requestBytes}. */
        default byte[] invoke(String exportName, byte[] requestBytes, int offset, int length) {
            if (offset == 0 && requestBytes != null && length == requestBytes.length) {
                return invoke(exportName, requestBytes);
            }
            byte[] slice = requestBytes == null ? new byte[0] : Arrays.copyOfRange(requestBytes, offset, offset + length);
            return invoke(exportName, slice);
        }

        /** Invokes an exported ABI function and decodes the response buffer directly. */
        default <T> T invokeDecode(
                String exportName,
                byte[] requestBytes,
                int offset,
                int length,
                ResponseDecoder<T> decoder) {
            byte[] resp = invoke(exportName, requestBytes, offset, length);
            return decoder.decode(resp, 0, resp.length);
        }

        /** Returns the kernel's {@code live_alloc_count()} diagnostic counter (must be 0 at steady state). */
        long liveAllocCount();

        /** Returns the linear-memory pointer of the static 64 KiB scratch buffer. */
        int scratchPtr();

        @Override
        void close();
    }
}

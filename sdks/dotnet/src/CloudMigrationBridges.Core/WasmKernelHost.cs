using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using Wasmtime;

namespace CloudMigrationBridges.Core;

public enum KernelOp
{
    CompileQuery,
    EvalResidualBatch,
    EvalCosmosPatch,
    EvalSnsFilter,
    EvalSbSqlFilter,
}

/// <summary>
/// Runtime diagnostics and Alpine <c>linux-musl</c> compatibility guard for the
/// <c>Wasmtime</c> 50.0.1 native host.
/// </summary>
/// <remarks>
/// <para>
/// <c>Wasmtime</c> 50.0.1 ships prebuilt native libraries for <c>linux-x64</c>, <c>linux-arm64</c>,
/// <c>osx-x64</c>, <c>osx-arm64</c>, <c>win-x64</c>, and <c>win-arm64</c> (all glibc on Linux).
/// It does <strong>not</strong> ship <c>linux-musl-x64</c> or <c>linux-musl-arm64</c> native RIDs.
/// </para>
/// <para>
/// When running on Alpine Linux (<c>linux-musl</c>), this host detects musl and raises an actionable
/// <see cref="PlatformNotSupportedException"/> instead of an opaque <see cref="DllNotFoundException"/>.
/// </para>
/// </remarks>
public static class WasmKernelDiagnostics
{
    public const string MuslUnsupportedMessage =
        "Wasmtime 50.0.1 native binaries only ship glibc Linux RIDs (linux-x64, linux-arm64) and do not support Alpine linux-musl. " +
        "Run on a glibc-based Linux container image (such as Debian, Ubuntu, or mcr.microsoft.com/dotnet/aspnet:8.0) " +
        "instead of Alpine/musl.";

    public static bool IsLinuxMusl() =>
        DetectLinuxMusl(
            RuntimeInformation.IsOSPlatform(OSPlatform.Linux),
            RuntimeInformation.RuntimeIdentifier,
            TryReadOsRelease(),
            HasMuslLoaderOnDisk);

    public static bool DetectLinuxMusl(
        bool isLinux,
        string? runtimeIdentifier,
        string? osReleaseContent,
        Func<bool> hasMuslLoader)
    {
        if (!isLinux)
        {
            return false;
        }
        if (!string.IsNullOrEmpty(runtimeIdentifier) &&
            runtimeIdentifier.Contains("musl", StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }
        if (!string.IsNullOrEmpty(osReleaseContent) &&
            (osReleaseContent.Contains("ID=alpine", StringComparison.OrdinalIgnoreCase) ||
             osReleaseContent.Contains("ID=\"alpine\"", StringComparison.OrdinalIgnoreCase)))
        {
            return true;
        }
        return hasMuslLoader();
    }

    public static PlatformNotSupportedException CreateMuslUnsupportedException(Exception? inner = null) =>
        new(MuslUnsupportedMessage, inner);

    private static string? TryReadOsRelease()
    {
        try
        {
            return File.Exists("/etc/os-release") ? File.ReadAllText("/etc/os-release") : null;
        }
        catch
        {
            return null;
        }
    }

    private static bool HasMuslLoaderOnDisk()
    {
        try
        {
            if (!Directory.Exists("/lib"))
            {
                return false;
            }
            bool hasMusl = Directory.EnumerateFiles("/lib", "ld-musl-*.so*").Any();
            if (!hasMusl)
            {
                return false;
            }
            bool hasGlibc = File.Exists("/lib/x86_64-linux-gnu/libc.so.6")
                || File.Exists("/lib/aarch64-linux-gnu/libc.so.6")
                || File.Exists("/lib64/libc.so.6");
            return !hasGlibc;
        }
        catch
        {
            return false;
        }
    }

    internal static Exception WrapNativeLoadException(Exception ex)
    {
        if (IsLinuxMusl() || ContainsDllNotFound(ex))
        {
            return CreateMuslUnsupportedException(ex);
        }
        return ex;
    }

    private static bool ContainsDllNotFound(Exception ex)
    {
        for (Exception? cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur is DllNotFoundException or BadImageFormatException or EntryPointNotFoundException)
            {
                return true;
            }
        }
        return false;
    }
}

/// <summary>
/// Single-threaded WASI reactor instance of <c>bridge-kernel.wasm</c> implementing
/// the 1-crossing 64 KiB scratch buffer ABI with <c>alloc</c>/<c>free</c> fallback.
/// </summary>
public sealed class KernelInstance : IDisposable
{
    public const int ScratchBufferSize = 65536;

    private readonly Store _store;
    private readonly Linker _linker;
    private readonly Instance _instance;
    private readonly Memory _memory;
    private readonly uint _scratchPtr;

    private readonly Func<int, int> _alloc;
    private readonly Action<int> _free;
    private readonly Func<int> _liveAllocCount;
    private readonly Func<int, int, long> _compileQuery;
    private readonly Func<int, int, long> _evalResidualBatch;
    private readonly Func<int, int, long> _evalCosmosPatch;
    private readonly Func<int, int, long> _evalSnsFilter;
    private readonly Func<int, int, long> _evalSbSqlFilter;

    private bool _disposed;

    internal object SyncRoot { get; } = new();
    public uint ScratchPointer => _scratchPtr;

    internal KernelInstance(Engine engine, Wasmtime.Module module)
    {
        _store = new Store(engine);
        _store.SetWasiConfiguration(
            new WasiConfiguration()
                .WithEnvironmentVariable("GOGC", "500")
                .WithEnvironmentVariable("GOMEMLIMIT", "64MiB"));

        _linker = new Linker(engine);
        _linker.DefineWasi();
        _instance = _linker.Instantiate(_store, module);

        var init = _instance.GetAction("_initialize")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing WASI reactor _initialize export");
        init();

        _memory = _instance.GetMemory("memory")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing linear memory export");

        var getScratch = _instance.GetFunction<int>("get_scratch_buf")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing get_scratch_buf export");
        _scratchPtr = unchecked((uint)getScratch());
        if (_scratchPtr == 0)
        {
            throw new InvalidOperationException("bridge-kernel.wasm get_scratch_buf returned 0");
        }

        _alloc = _instance.GetFunction<int, int>("alloc")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing alloc export");
        _free = _instance.GetAction<int>("free")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing free export");
        _liveAllocCount = _instance.GetFunction<int>("live_alloc_count")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing live_alloc_count export");
        _compileQuery = _instance.GetFunction<int, int, long>("compile_query")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing compile_query export");
        _evalResidualBatch = _instance.GetFunction<int, int, long>("eval_residual_batch")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing eval_residual_batch export");
        _evalCosmosPatch = _instance.GetFunction<int, int, long>("eval_cosmos_patch")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing eval_cosmos_patch export");
        _evalSnsFilter = _instance.GetFunction<int, int, long>("eval_sns_filter")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing eval_sns_filter export");
        _evalSbSqlFilter = _instance.GetFunction<int, int, long>("eval_sb_sql_filter")
            ?? throw new InvalidOperationException("bridge-kernel.wasm missing eval_sb_sql_filter export");
    }

    public int LiveAllocCount()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        lock (SyncRoot)
        {
            return _liveAllocCount();
        }
    }

    public byte[] Invoke(KernelOp op, ReadOnlySpan<byte> request)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        lock (SyncRoot)
        {
            var fn = op switch
            {
                KernelOp.CompileQuery => _compileQuery,
                KernelOp.EvalResidualBatch => _evalResidualBatch,
                KernelOp.EvalCosmosPatch => _evalCosmosPatch,
                KernelOp.EvalSnsFilter => _evalSnsFilter,
                KernelOp.EvalSbSqlFilter => _evalSbSqlFilter,
                _ => throw new ArgumentOutOfRangeException(nameof(op), op, "Unknown KernelOp"),
            };

            long packed;
            if (request.Length <= ScratchBufferSize)
            {
                if (!request.IsEmpty)
                {
                    request.CopyTo(_memory.GetSpan<byte>(_scratchPtr, request.Length));
                }
                packed = fn(unchecked((int)_scratchPtr), request.Length);
            }
            else
            {
                const int maxLiveAllocBytes = 64 * 1024 * 1024; // Mirrors abi.MaxLiveAllocBytes (64 MiB)
                if (request.Length > maxLiveAllocBytes)
                {
                    throw new OutOfMemoryException(
                        $"Wasm kernel request size {request.Length} exceeds ABI memory budget {maxLiveAllocBytes}");
                }
                int inPtrRaw = _alloc(request.Length);
                uint inPtr = unchecked((uint)inPtrRaw);
                if (inPtr == 0)
                {
                    throw new OutOfMemoryException(
                        $"Wasm kernel alloc({request.Length}) returned 0 (ABI memory budget exceeded)");
                }
                try
                {
                    request.CopyTo(_memory.GetSpan<byte>(inPtr, request.Length));
                    packed = fn(inPtrRaw, request.Length);
                }
                finally
                {
                    _free(inPtrRaw);
                }
            }

            ulong uPacked = unchecked((ulong)packed);
            uint outPtr = unchecked((uint)(uPacked >> 32));
            int outLen = unchecked((int)(uPacked & 0xFFFFFFFFUL));

            byte[] rawResp;
            try
            {
                if (outLen <= 0)
                {
                    rawResp = Array.Empty<byte>();
                }
                else
                {
                    rawResp = _memory.GetSpan<byte>(outPtr, outLen).ToArray();
                }
            }
            finally
            {
                if (outPtr != _scratchPtr && outPtr != 0)
                {
                    _free(unchecked((int)outPtr));
                }
            }

            if (rawResp.Length == 0)
            {
                throw new BridgeQueryException(500, "InternalError", 0, false, string.Empty, "internal", "Wasm kernel returned empty response");
            }
            byte status = rawResp[0];
            ReadOnlySpan<byte> body = rawResp.AsSpan(1);
            if (status == BatchCodec.StatusOk)
            {
                return body.ToArray();
            }
            if (status == BatchCodec.StatusErr)
            {
                throw BatchCodec.DecodeErrorEnvelope(body);
            }
            throw new BridgeQueryException(500, "InternalError", 0, false, string.Empty, "internal", $"Unknown Wasm kernel status byte 0x{status:x2}");
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _linker.Dispose();
        _store.Dispose();
    }
}

/// <summary>
/// Thread-safe bounded pool of WASI reactor <see cref="KernelInstance"/> workers
/// with Cranelift <c>.cwasm</c> disk caching.
/// </summary>
public sealed class KernelPool : IDisposable
{
    private const string EmbeddedWasmResourceName = "CloudMigrationBridges.Core.bridge-kernel.wasm";
    private static readonly Lazy<KernelPool> SharedPool = new(() => new KernelPool(), LazyThreadSafetyMode.ExecutionAndPublication);

    private readonly Engine _engine;
    private readonly Wasmtime.Module _module;
    private readonly SemaphoreSlim _semaphore;
    private readonly ConcurrentBag<KernelInstance> _idle = new();
    private readonly List<KernelInstance> _all = new();
    private readonly object _createLock = new();
    private bool _disposed;

    public static KernelPool Shared => SharedPool.Value;

    public int MaxInstances { get; }
    public string WasmSha256 { get; }
    public string? CacheFilePath { get; }
    public bool LoadedFromCache { get; }

    public KernelPool(int? maxInstances = null, string? wasmPath = null, string? cacheDirectory = null)
    {
        int defaultMax = Math.Max(1, Math.Min(Environment.ProcessorCount, 8));
        MaxInstances = maxInstances.HasValue ? Math.Max(1, maxInstances.Value) : defaultMax;
        _semaphore = new SemaphoreSlim(MaxInstances, MaxInstances);

        byte[] wasmBytes = LoadWasmBytes(wasmPath);
        WasmSha256 = Convert.ToHexString(SHA256.HashData(wasmBytes)).ToLowerInvariant();

        try
        {
            if (WasmKernelDiagnostics.IsLinuxMusl())
            {
                throw WasmKernelDiagnostics.CreateMuslUnsupportedException();
            }

            _engine = new Engine();
            string? cachePath = ResolveCachePath(WasmSha256, cacheDirectory);
            CacheFilePath = cachePath;

            Wasmtime.Module? loaded = null;
            bool fromCache = false;
            if (!string.IsNullOrEmpty(cachePath) && File.Exists(cachePath))
            {
                try
                {
                    loaded = Wasmtime.Module.DeserializeFile(_engine, "bridge-kernel", cachePath);
                    fromCache = true;
                }
                catch
                {
                    loaded = null;
                }
            }

            if (loaded is null)
            {
                loaded = Wasmtime.Module.FromBytes(_engine, "bridge-kernel", wasmBytes);
                if (!string.IsNullOrEmpty(cachePath))
                {
                    TryWriteCacheFile(loaded, cachePath);
                }
            }

            _module = loaded;
            LoadedFromCache = fromCache;
        }
        catch (PlatformNotSupportedException)
        {
            throw;
        }
        catch (Exception ex) when (ex is DllNotFoundException or TypeInitializationException or BadImageFormatException or EntryPointNotFoundException)
        {
            throw WasmKernelDiagnostics.WrapNativeLoadException(ex);
        }
    }

    public int CreatedInstanceCount
    {
        get
        {
            lock (_createLock)
            {
                return _all.Count;
            }
        }
    }

    public byte[] Invoke(KernelOp op, ReadOnlySpan<byte> request)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        _semaphore.Wait();
        KernelInstance? inst = null;
        try
        {
            inst = AcquireOrCreateInstance();
            return inst.Invoke(op, request);
        }
        finally
        {
            if (inst is not null)
            {
                _idle.Add(inst);
            }
            _semaphore.Release();
        }
    }

    public T Invoke<T>(Func<KernelInstance, T> action)
    {
        ArgumentNullException.ThrowIfNull(action);
        ObjectDisposedException.ThrowIf(_disposed, this);
        _semaphore.Wait();
        KernelInstance? inst = null;
        try
        {
            inst = AcquireOrCreateInstance();
            return action(inst);
        }
        finally
        {
            if (inst is not null)
            {
                _idle.Add(inst);
            }
            _semaphore.Release();
        }
    }

    public int LiveAllocCount()
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        KernelInstance[] snapshot;
        lock (_createLock)
        {
            snapshot = _all.ToArray();
        }
        int total = 0;
        foreach (var inst in snapshot)
        {
            total += inst.LiveAllocCount();
        }
        return total;
    }

    private KernelInstance AcquireOrCreateInstance()
    {
        if (_idle.TryTake(out var inst))
        {
            return inst;
        }
        lock (_createLock)
        {
            if (_idle.TryTake(out inst))
            {
                return inst;
            }
            var created = new KernelInstance(_engine, _module);
            _all.Add(created);
            return created;
        }
    }

    public static string ResolveCachePath(string sha256Hex, string? cacheDirectoryOverride = null)
    {
        string? dir = !string.IsNullOrWhiteSpace(cacheDirectoryOverride)
            ? cacheDirectoryOverride
            : Environment.GetEnvironmentVariable("BRIDGE_WASM_CACHE_DIR");
        if (string.IsNullOrWhiteSpace(dir))
        {
            dir = Path.GetTempPath();
        }
        string arch = RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant();
        return Path.Combine(dir, $"cloud-bridges-kernel-{sha256Hex}-{arch}.cwasm");
    }

    public static byte[] LoadWasmBytes(string? explicitWasmPath = null)
    {
        if (!string.IsNullOrWhiteSpace(explicitWasmPath))
        {
            if (!File.Exists(explicitWasmPath))
            {
                throw new FileNotFoundException($"Wasm kernel not found at explicit path: {explicitWasmPath}", explicitWasmPath);
            }
            return File.ReadAllBytes(explicitWasmPath);
        }

        string? envPath = Environment.GetEnvironmentVariable("BRIDGE_KERNEL_WASM_PATH");
        if (!string.IsNullOrWhiteSpace(envPath))
        {
            if (!File.Exists(envPath))
            {
                throw new FileNotFoundException($"Wasm kernel not found at BRIDGE_KERNEL_WASM_PATH={envPath}", envPath);
            }
            return File.ReadAllBytes(envPath);
        }

        Assembly asm = typeof(KernelPool).Assembly;
        using (Stream? resStream = asm.GetManifestResourceStream(EmbeddedWasmResourceName))
        {
            if (resStream is not null)
            {
                using var ms = new MemoryStream();
                resStream.CopyTo(ms);
                return ms.ToArray();
            }
        }

        foreach (string start in new[] { AppContext.BaseDirectory, Directory.GetCurrentDirectory() })
        {
            if (string.IsNullOrWhiteSpace(start)) continue;
            var cur = new DirectoryInfo(start);
            while (cur is not null)
            {
                string candidate = Path.Combine(cur.FullName, "sdks", "wasm", "bridge-kernel.wasm");
                if (File.Exists(candidate))
                {
                    return File.ReadAllBytes(candidate);
                }
                cur = cur.Parent;
            }
        }

        throw new FileNotFoundException(
            $"Unable to locate bridge-kernel.wasm via BRIDGE_KERNEL_WASM_PATH, embedded resource '{EmbeddedWasmResourceName}', or sdks/wasm/bridge-kernel.wasm");
    }

    private static void TryWriteCacheFile(Wasmtime.Module module, string cachePath)
    {
        try
        {
            string? dir = Path.GetDirectoryName(cachePath);
            if (!string.IsNullOrEmpty(dir))
            {
                Directory.CreateDirectory(dir);
            }
            byte[] serialized = module.Serialize();
            string tmpPath = $"{cachePath}.{Environment.ProcessId}.{Guid.NewGuid():N}.tmp";
            File.WriteAllBytes(tmpPath, serialized);
            File.Move(tmpPath, cachePath, overwrite: true);
        }
        catch
        {
            // Graceful fallback when cache directory is read-only or write fails.
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        lock (_createLock)
        {
            foreach (var inst in _all)
            {
                inst.Dispose();
            }
            _all.Clear();
        }
        _module.Dispose();
        _engine.Dispose();
        _semaphore.Dispose();
    }
}

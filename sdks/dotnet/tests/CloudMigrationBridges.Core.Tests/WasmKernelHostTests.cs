using System.Text;
using CloudMigrationBridges.Core;
using Xunit;

namespace CloudMigrationBridges.Core.Tests;

public class WasmKernelHostTests
{
    private static string CreateTempScratchDir()
    {
        string dir = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "cloud-migration-bridges-test-tmp",
            Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        return dir;
    }

    [Fact]
    public void ScratchBufferAndLargeAllocFallbackMaintainZeroLiveAllocsOver1000Calls()
    {
        var pool = KernelPool.Shared;
        Assert.Equal(0, pool.LiveAllocCount());

        var kernel = BridgeQueryKernel.Shared;

        // 1. Fast path <= 64 KiB (1-crossing scratch buffer) over 1,100 calls
        for (int i = 0; i < 1100; i++)
        {
            var req = BatchValue.FromObject([
                new("dialect", BatchValue.FromString("cosmos-sql")),
                new("query", BatchValue.FromString($"SELECT * FROM c WHERE c.seq >= {i}")),
            ]);
            var compiled = kernel.CompileQuery(req);
            Assert.Equal(QuerySelectKind.FullDoc, compiled.SelectKind);
            Assert.Contains("seq", compiled.ReferencedFields);
        }
        Assert.Equal(0, pool.LiveAllocCount());

        // 2. Large payload > 64 KiB (>65536 bytes) triggering alloc + free on both request & response
        string bigTag = new('x', 80_000);
        var largeDoc = BatchValue.FromObject([
            new("id", BatchValue.FromString("big-1")),
            new("blob", BatchValue.FromString(bigTag)),
            new("score", BatchValue.FromInt64(9_007_199_254_740_995L)),
        ]);
        var patchReq = BatchValue.FromObject([
            new("doc", largeDoc),
            new("operations", BatchValue.FromArray([
                BatchValue.FromObject([
                    new("op", BatchValue.FromString("incr")),
                    new("path", BatchValue.FromString("/score")),
                    new("value", BatchValue.FromInt64(1)),
                ]),
            ])),
        ]);
        byte[] encodedPatchReq = BatchCodec.EncodeValue(patchReq);
        Assert.True(encodedPatchReq.Length > KernelInstance.ScratchBufferSize);

        var patched = kernel.EvalCosmosPatch(patchReq);
        Assert.True(patched.TryGet("score", out var scoreVal));
        Assert.Equal(BatchValueKind.Int64, scoreVal.Kind);
        Assert.Equal(9_007_199_254_740_996L, scoreVal.Int64Val);
        Assert.True(patched.TryGet("blob", out var blobVal));
        Assert.Equal(bigTag, blobVal.StringVal);
        Assert.Equal(0, pool.LiveAllocCount());
    }

    [Fact]
    public void CwasmDiskCachePersistsAndReloadsWithGracefulReadOnlyFallback()
    {
        string tempDir = CreateTempScratchDir();
        try
        {
            using (var pool1 = new KernelPool(maxInstances: 1, cacheDirectory: tempDir))
            {
                Assert.False(pool1.LoadedFromCache);
                Assert.NotNull(pool1.CacheFilePath);
                Assert.True(File.Exists(pool1.CacheFilePath!));
                Assert.Contains("cloud-bridges-kernel-", Path.GetFileName(pool1.CacheFilePath!));
                Assert.EndsWith(".cwasm", pool1.CacheFilePath!);

                var kernel1 = new BridgeQueryKernel(pool1);
                var res = kernel1.CompileQuery(BatchValue.FromObject([
                    new("dialect", BatchValue.FromString("table-odata")),
                    new("query", BatchValue.FromString("PartitionKey eq 'p1'")),
                ]));
                Assert.Equal(QuerySelectKind.FullDoc, res.SelectKind);
            }

            // Second pool must load directly from the .cwasm file
            using (var pool2 = new KernelPool(maxInstances: 1, cacheDirectory: tempDir))
            {
                Assert.True(pool2.LoadedFromCache);
                Assert.Equal(0, pool2.LiveAllocCount());
            }

            // Corrupt .cwasm triggers graceful recompile and overwrite
            string[] cwasmFiles = Directory.GetFiles(tempDir, "*.cwasm");
            Assert.Single(cwasmFiles);
            File.WriteAllBytes(cwasmFiles[0], [0x00, 0x01, 0x02, 0x03]);

            using (var pool3 = new KernelPool(maxInstances: 1, cacheDirectory: tempDir))
            {
                Assert.False(pool3.LoadedFromCache);
                var kernel3 = new BridgeQueryKernel(pool3);
                Assert.True(kernel3.EvalSnsFilterMatch(BatchValue.FromObject([
                    new("op", BatchValue.FromString("match")),
                    new("policy", BatchValue.FromString("{\"env\":[\"prod\"]}")),
                    new("attributes", BatchValue.FromObject([
                        new("env", BatchValue.FromString("prod")),
                    ])),
                ])));
            }

            // Unwritable cache path (pointing cacheDirectory at an existing regular file) must still succeed
            string blockingFile = Path.Combine(tempDir, "not-a-directory");
            File.WriteAllText(blockingFile, "lock");
            using var pool4 = new KernelPool(maxInstances: 1, cacheDirectory: blockingFile);
            Assert.False(pool4.LoadedFromCache);
            Assert.Equal(0, pool4.LiveAllocCount());
        }
        finally
        {
            try { Directory.Delete(tempDir, recursive: true); } catch { }
        }
    }

    [Fact]
    public async Task KernelPoolSupportsConcurrentExecutionWithinMaxInstances()
    {
        using var pool = new KernelPool(maxInstances: 3);
        Assert.Equal(3, pool.MaxInstances);
        var kernel = new BridgeQueryKernel(pool);

        var tasks = Enumerable.Range(0, 24).Select(i => Task.Run(() =>
        {
            for (int j = 0; j < 20; j++)
            {
                bool matched = kernel.EvalSbSqlFilterMatch(BatchValue.FromObject([
                    new("op", BatchValue.FromString("match")),
                    new("expr", BatchValue.FromString("priority >= 5 AND sys.Subject = 'orders'")),
                    new("message", BatchValue.FromObject([
                        new("subject", BatchValue.FromString("orders")),
                        new("appProperties", BatchValue.FromObject([
                            new("priority", BatchValue.FromInt64(i + j)),
                        ])),
                    ])),
                ]));
                Assert.Equal(i + j >= 5, matched);
            }
        }));

        await Task.WhenAll(tasks);
        Assert.InRange(pool.CreatedInstanceCount, 1, 3);
        Assert.Equal(0, pool.LiveAllocCount());
    }

    [Fact]
    public void MaxResidualScanDocsCeilingEnforcedAndZeroAllowsUnlimited()
    {
        var kernel = BridgeQueryKernel.Shared;
        var compiled = kernel.CompileQuery(BatchValue.FromObject([
            new("dialect", BatchValue.FromString("cosmos-sql")),
            new("query", BatchValue.FromString("SELECT * FROM c WHERE c.status = 'open'")),
        ]));

        var docs = Enumerable.Range(0, 300).Select(i =>
            (IReadOnlyDictionary<string, object?>)new Dictionary<string, object?>
            {
                ["id"] = $"id-{i}",
                ["status"] = i % 2 == 0 ? "open" : "closed",
                ["unused_1"] = new string('u', 64),
                ["unused_2"] = i * 10L,
            }).ToList();

        // Ceiling = 100 -> strict 400 error with errorOrigin: "bridge-semantic-strict"
        var ex = Assert.Throws<BridgeQueryException>(() =>
            kernel.EvalProjectedResidualScan(
                "cosmos-sql",
                "SELECT * FROM c WHERE c.status = 'open'",
                compiled,
                docs,
                Array.Empty<BatchField>(),
                maxScanDocsOverride: 100));
        Assert.Equal(400, ex.HttpStatus);
        Assert.Equal("bridge-semantic-strict", ex.ErrorOrigin);
        Assert.True(ex.IsStrictOrigin);

        // Ceiling = 0 (unlimited) -> evaluates in chunks of 128-256 and returns 150 matched docs
        var matched = kernel.EvalProjectedResidualScan(
            "cosmos-sql",
            "SELECT * FROM c WHERE c.status = 'open'",
            compiled,
            docs,
            Array.Empty<BatchField>(),
            chunkSize: 128,
            maxScanDocsOverride: 0);
        Assert.Equal(150, matched.Count);
        Assert.Equal(0, kernel.Pool.LiveAllocCount());
    }

    [Fact]
    public void PreservesIntegersAbove2Pow53AcrossRawJsonAndBatchCodec()
    {
        var kernel = BridgeQueryKernel.Shared;
        const long above53A = 9_007_199_254_740_993L; // 2^53 + 1
        const long above53B = 9_007_199_254_740_995L; // 2^53 + 3

        var docs = new[]
        {
            BatchValue.FromRawJson("{\"id\":\"a\",\"big\":9007199254740992}"),
            BatchValue.FromRawJson("{\"id\":\"b\",\"big\":9007199254740993}"),
            BatchValue.FromRawJson("{\"id\":\"c\",\"big\":9007199254740995}"),
        };

        var idxRes = kernel.EvalResidualBatch(BatchValue.FromObject([
            new("dialect", BatchValue.FromString("cosmos-sql")),
            new("query", BatchValue.FromString($"SELECT * FROM c WHERE c.big > 9007199254740992")),
            new("docs", BatchValue.FromBytes(BatchCodec.EncodeBatch(docs))),
        ]));
        Assert.True(idxRes.HasIndices);
        Assert.Equal([1, 2], idxRes.MatchedIndices);

        var projRes = kernel.EvalResidualBatch(BatchValue.FromObject([
            new("dialect", BatchValue.FromString("cosmos-sql")),
            new("query", BatchValue.FromString($"SELECT c.id, c.big FROM c WHERE c.big >= {above53A}")),
            new("docs", BatchValue.FromBytes(BatchCodec.EncodeBatch(docs))),
        ]));
        Assert.False(projRes.HasIndices);
        Assert.Equal(2, projRes.Items.Count);
        var map0 = Assert.IsType<Dictionary<string, object?>>(projRes.Items[0].ToClrObject());
        var map1 = Assert.IsType<Dictionary<string, object?>>(projRes.Items[1].ToClrObject());
        Assert.Equal(above53A, Assert.IsType<long>(map0["big"]));
        Assert.Equal(above53B, Assert.IsType<long>(map1["big"]));
    }

    [Fact]
    public void LinuxMuslDiagnosticsDetectAlpineAndProduceActionableError()
    {
        Assert.True(WasmKernelDiagnostics.DetectLinuxMusl(true, "linux-musl-x64", null, () => false));
        Assert.True(WasmKernelDiagnostics.DetectLinuxMusl(true, "linux-arm64", "NAME=\"Alpine Linux\"\nID=alpine\n", () => false));
        Assert.True(WasmKernelDiagnostics.DetectLinuxMusl(true, "linux-x64", null, () => true));
        Assert.False(WasmKernelDiagnostics.DetectLinuxMusl(true, "linux-arm64", "ID=ubuntu", () => false));
        Assert.False(WasmKernelDiagnostics.DetectLinuxMusl(false, "win-x64", "ID=alpine", () => true));

        var ex = WasmKernelDiagnostics.CreateMuslUnsupportedException(new DllNotFoundException("libwasmtime"));
        Assert.IsType<PlatformNotSupportedException>(ex);
        Assert.Contains("linux-musl", ex.Message, StringComparison.Ordinal);
        Assert.Contains("glibc", ex.Message, StringComparison.Ordinal);
    }
}

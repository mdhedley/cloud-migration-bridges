using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using CloudMigrationBridges.Core;

namespace WasmBench;

internal static class Program
{
    private static double ReadVmRssMib()
    {
        try
        {
            foreach (string line in File.ReadLines("/proc/self/status"))
            {
                if (line.StartsWith("VmRSS:", StringComparison.Ordinal))
                {
                    string[] parts = line.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries);
                    if (parts.Length >= 2 && long.TryParse(parts[1], NumberStyles.Integer, CultureInfo.InvariantCulture, out long kib))
                    {
                        return kib / 1024.0;
                    }
                }
            }
        }
        catch
        {
            // fallback
        }
        using var proc = Process.GetCurrentProcess();
        return proc.WorkingSet64 / (1024.0 * 1024.0);
    }

    private static double Percentile(double[] sorted, double pct)
    {
        if (sorted.Length == 0) return 0.0;
        int idx = Math.Min(sorted.Length - 1, Math.Max(0, (int)((sorted.Length - 1) * pct)));
        return sorted[idx];
    }

    private static List<IReadOnlyDictionary<string, object?>> MakeMassiveDocs(int n)
    {
        string[] statuses = ["open", "closed", "pending", "open"];
        string[] regions = ["us-central1", "us-east1", "europe-west1", "us-central1"];
        var docs = new List<IReadOnlyDictionary<string, object?>>(n);
        for (int i = 0; i < n; i++)
        {
            var d = new Dictionary<string, object?>(24, StringComparer.Ordinal)
            {
                ["id"] = $"doc-{i:D4}",
                ["pk"] = $"tenant-{i % 10}",
                ["status"] = statuses[i % 4],
                ["region"] = regions[i % 4],
                ["priority"] = (i % 5) + 1,
            };
            for (int f = 0; f < 17; f++)
            {
                d[$"extra_field_{f:D2}"] = $"payload-value-{i}-{f}-abcdefghij";
            }
            docs.Add(d);
        }
        return docs;
    }

    private static object RunLatencyAndLeaks(string cacheDir)
    {
        using var pool = new KernelPool(maxInstances: 1, cacheDirectory: cacheDir);
        var kernel = new BridgeQueryKernel(pool);

        var compileReq = BatchValue.FromObject(new BatchField[]
        {
            new("dialect", BatchValue.FromString("cosmos-sql")),
            new("query", BatchValue.FromString("SELECT * FROM c WHERE c.status = @status AND c.region = @region AND c.priority >= @minP")),
            new("params", BatchValue.FromObject(new BatchField[]
            {
                new("@status", BatchValue.FromString("open")),
                new("@region", BatchValue.FromString("us-central1")),
                new("@minP", BatchValue.FromInt64(3)),
            })),
        });

        var snsReq = BatchValue.FromObject(new BatchField[]
        {
            new("op", BatchValue.FromString("match")),
            new("policy", BatchValue.FromObject(new BatchField[]
            {
                new("eventType", BatchValue.FromArray(new[] { BatchValue.FromString("order_created"), BatchValue.FromString("order_updated") })),
                new("priority", BatchValue.FromArray(new[]
                {
                    BatchValue.FromObject(new BatchField[]
                    {
                        new("numeric", BatchValue.FromArray(new[] { BatchValue.FromString(">="), BatchValue.FromInt64(3) })),
                    }),
                })),
            })),
            new("attributes", BatchValue.FromObject(new BatchField[]
            {
                new("eventType", BatchValue.FromObject(new BatchField[]
                {
                    new("DataType", BatchValue.FromString("String")),
                    new("StringValue", BatchValue.FromString("order_created")),
                })),
                new("priority", BatchValue.FromObject(new BatchField[]
                {
                    new("DataType", BatchValue.FromString("Number")),
                    new("StringValue", BatchValue.FromString("5")),
                })),
            })),
        });

        var sbReq = BatchValue.FromObject(new BatchField[]
        {
            new("op", BatchValue.FromString("match")),
            new("expr", BatchValue.FromString("region = 'us-central1' AND priority >= 3")),
            new("message", BatchValue.FromObject(new BatchField[]
            {
                new("messageId", BatchValue.FromString("m-1")),
                new("appProperties", BatchValue.FromObject(new BatchField[]
                {
                    new("region", BatchValue.FromString("us-central1")),
                    new("priority", BatchValue.FromInt64(5)),
                })),
            })),
        });

        var ddbReq = BatchValue.FromObject(new BatchField[]
        {
            new("dialect", BatchValue.FromString("ddb-expr")),
            new("query", BatchValue.FromString("#s = :open AND #p >= :minP")),
            new("names", BatchValue.FromObject(new BatchField[]
            {
                new("#s", BatchValue.FromString("status")),
                new("#p", BatchValue.FromString("priority")),
            })),
            new("values", BatchValue.FromObject(new BatchField[]
            {
                new(":open", BatchValue.FromObject(new BatchField[] { new("S", BatchValue.FromString("open")) })),
                new(":minP", BatchValue.FromObject(new BatchField[] { new("N", BatchValue.FromString("3")) })),
            })),
            new("wireItems", BatchValue.FromBool(false)),
            new("docs", BatchValue.FromArray(new[]
            {
                BatchValue.FromObject(new BatchField[]
                {
                    new("pk", BatchValue.FromString("id-1")),
                    new("status", BatchValue.FromString("open")),
                    new("priority", BatchValue.FromInt64(5)),
                }),
            })),
        });

        for (int i = 0; i < 1000; i++)
        {
            kernel.CompileQuery(compileReq);
            kernel.EvalSnsFilterMatch(snsReq);
            kernel.EvalSbSqlFilterMatch(sbReq);
            kernel.EvalResidualBatch(ddbReq);
        }

        string[] opNames = ["compile_query", "eval_sns_filter", "eval_sb_sql_filter", "ddb_single_expr"];
        var perOpUs = new double[4][];
        var allUs = new double[4 * 2000];
        double freqUs = 1_000_000.0 / Stopwatch.Frequency;

        for (int op = 0; op < 4; op++)
        {
            perOpUs[op] = new double[2000];
            for (int i = 0; i < 2000; i++)
            {
                long t0 = Stopwatch.GetTimestamp();
                switch (op)
                {
                    case 0: kernel.CompileQuery(compileReq); break;
                    case 1: kernel.EvalSnsFilterMatch(snsReq); break;
                    case 2: kernel.EvalSbSqlFilterMatch(sbReq); break;
                    case 3: kernel.EvalResidualBatch(ddbReq); break;
                }
                double us = (Stopwatch.GetTimestamp() - t0) * freqUs;
                perOpUs[op][i] = us;
                allUs[op * 2000 + i] = us;
            }
            Array.Sort(perOpUs[op]);
        }
        Array.Sort(allUs);

        // Massive 1,000-doc x 22-field chunked + projected + index-returning residual benchmark
        var docs = MakeMassiveDocs(1000);
        const string massiveQuery = "SELECT * FROM c WHERE c.status = 'open' AND c.region = 'us-central1' AND c.priority >= 3";
        var plan = kernel.CompileQuery(BatchValue.FromObject(new BatchField[]
        {
            new("dialect", BatchValue.FromString("cosmos-sql")),
            new("query", BatchValue.FromString(massiveQuery)),
        }));
        if (plan.SelectKind != QuerySelectKind.FullDoc)
            throw new InvalidOperationException($"Expected FullDoc, got {plan.SelectKind}");
        if (plan.ReferencedFields.Count != 3)
            throw new InvalidOperationException($"Expected 3 referenced fields, got {plan.ReferencedFields.Count}");

        var extraFields = Array.Empty<BatchField>();
        for (int i = 0; i < 10; i++)
        {
            int[] idx = kernel.EvalProjectedResidualIndices(
                "cosmos-sql", massiveQuery, plan, docs, extraFields, chunkSize: 256, maxScanDocsOverride: 10_000);
            if (idx.Length != 300)
                throw new InvalidOperationException($"Expected 300 matched docs, got {idx.Length}");
        }

        double freqMs = 1_000.0 / Stopwatch.Frequency;
        var massiveMs = new double[30];
        for (int i = 0; i < 30; i++)
        {
            long t0 = Stopwatch.GetTimestamp();
            int[] idx = kernel.EvalProjectedResidualIndices(
                "cosmos-sql", massiveQuery, plan, docs, extraFields, chunkSize: 256, maxScanDocsOverride: 10_000);
            massiveMs[i] = (Stopwatch.GetTimestamp() - t0) * freqMs;
            if (idx.Length != 300)
                throw new InvalidOperationException($"Expected 300 matched docs, got {idx.Length}");
        }
        Array.Sort(massiveMs);

        // 10,000 sustained calls (9,500 <=64KiB + 500 >64KiB fallback)
        var largePatchReq = BatchValue.FromObject(new BatchField[]
        {
            new("doc", BatchValue.FromObject(new BatchField[]
            {
                new("id", BatchValue.FromString("big-1")),
                new("blob", BatchValue.FromString(new string('x', 72_000))),
            })),
            new("operations", BatchValue.FromArray(new[]
            {
                BatchValue.FromObject(new BatchField[]
                {
                    new("op", BatchValue.FromString("set")),
                    new("path", BatchValue.FromString("/status")),
                    new("value", BatchValue.FromString("patched")),
                }),
            })),
        });

        for (int i = 0; i < 9500; i++)
        {
            switch (i & 3)
            {
                case 0: kernel.CompileQuery(compileReq); break;
                case 1: kernel.EvalSnsFilterMatch(snsReq); break;
                case 2: kernel.EvalSbSqlFilterMatch(sbReq); break;
                default: kernel.EvalResidualBatch(ddbReq); break;
            }
        }
        for (int i = 0; i < 500; i++)
        {
            var patched = kernel.EvalCosmosPatch(largePatchReq);
            if (!patched.TryGet("status", out var st) || st.StringVal != "patched")
                throw new InvalidOperationException("Patch failed");
        }
        int leaked = pool.LiveAllocCount();

        var lightOpsDict = new Dictionary<string, object>();
        double maxP99 = 0.0;
        for (int op = 0; op < 4; op++)
        {
            double p50 = Math.Round(Percentile(perOpUs[op], 0.50), 2);
            double p99 = Math.Round(Percentile(perOpUs[op], 0.99), 2);
            if (p99 > maxP99) maxP99 = p99;
            lightOpsDict[opNames[op]] = new { p50_us = p50, p99_us = p99 };
        }

        return new
        {
            light_ops = lightOpsDict,
            light_p50_us = Math.Round(Percentile(allUs, 0.50), 2),
            light_p99_us = Math.Round(maxP99, 2),
            massive_1k_p50_ms = Math.Round(Percentile(massiveMs, 0.50), 3),
            massive_1k_p99_ms = Math.Round(Percentile(massiveMs, 0.99), 3),
            sustained_calls = 10000,
            leaked_allocs = leaked,
            loaded_from_cache = pool.LoadedFromCache,
        };
    }

    private static object RunRssProbe(string cacheDir)
    {
        var snsReq = BatchValue.FromObject(new BatchField[]
        {
            new("op", BatchValue.FromString("match")),
            new("policy", BatchValue.FromObject(new BatchField[]
            {
                new("eventType", BatchValue.FromArray(new[] { BatchValue.FromString("order_created") })),
            })),
            new("attributes", BatchValue.FromObject(new BatchField[]
            {
                new("eventType", BatchValue.FromObject(new BatchField[]
                {
                    new("DataType", BatchValue.FromString("String")),
                    new("StringValue", BatchValue.FromString("order_created")),
                })),
            })),
        });
        byte[] payload = BatchCodec.EncodeValue(snsReq);

        double rss1;
        using (var pool1 = new KernelPool(maxInstances: 1, cacheDirectory: cacheDir))
        {
            for (int i = 0; i < 200; i++)
            {
                pool1.Invoke(KernelOp.EvalSnsFilter, payload);
            }
            rss1 = ReadVmRssMib();
        }

        using var pool8 = new KernelPool(maxInstances: 8, cacheDirectory: cacheDir);
        using var barrier = new Barrier(8);
        var tasks = new Task[8];
        for (int w = 0; w < 8; w++)
        {
            tasks[w] = Task.Factory.StartNew(() =>
            {
                pool8.Invoke(inst =>
                {
                    if (!barrier.SignalAndWait(TimeSpan.FromSeconds(30)))
                    {
                        throw new TimeoutException("Timed out waiting for 8 concurrent KernelPool instances.");
                    }
                    for (int i = 0; i < 200; i++)
                    {
                        inst.Invoke(KernelOp.EvalSnsFilter, payload);
                    }
                    return 0;
                });
            }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }
        Task.WaitAll(tasks);

        int created = pool8.CreatedInstanceCount;
        if (created < 8)
        {
            throw new InvalidOperationException($"Expected 8 concurrent KernelPool instances, got {created}.");
        }
        double rss8 = ReadVmRssMib();
        int leaked8 = pool8.LiveAllocCount();

        return new
        {
            rss_1_mib = Math.Round(rss1, 2),
            rss_8_mib = Math.Round(rss8, 2),
            rss_delta_mib = Math.Round(rss8 - rss1, 2),
            pool8_instances = created,
            pool8_leaked_allocs = leaked8,
        };
    }

    public static int Main(string[] args)
    {
        bool rssMode = false;
        string cacheDir = Path.Combine(Path.GetTempPath(), "cloud-bridges-bench-cache");
        for (int i = 0; i < args.Length; i++)
        {
            if (args[i] == "--rss")
            {
                rssMode = true;
            }
            else if (args[i] == "--cache-dir" && i + 1 < args.Length)
            {
                cacheDir = args[++i];
            }
        }
        object result = rssMode ? RunRssProbe(cacheDir) : RunLatencyAndLeaks(cacheDir);
        Console.WriteLine(JsonSerializer.Serialize(result));
        return 0;
    }
}

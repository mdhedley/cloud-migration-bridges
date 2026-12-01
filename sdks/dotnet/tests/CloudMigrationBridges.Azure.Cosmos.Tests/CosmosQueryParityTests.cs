using System.Text.Json;
using Microsoft.Azure.Cosmos;
using Xunit;
using CosmosClient = Microsoft.Azure.Cosmos.CosmosClient;
using CosmosException = Microsoft.Azure.Cosmos.CosmosException;

namespace CloudMigrationBridges.Azure.Cosmos.Tests;

public class CosmosQueryParityTests
{
    private static readonly string[] ExcludedTokens =
    [
        "DISTINCT",
        "GROUP BY",
        "COUNT(",
        "MAX(",
        "MIN(",
        "SUM(",
        "FAMILIES.",
        "REGEXMATCH",
        "IIF(",
        "DATETIME",
        "ST_DISTANCE",
        "UDF.",
        "OVER ",
        "EXISTS(",
        "ARRAY(SELECT",
        "FROM R",
        "{",
    ];

    private sealed class InMemoryBackend : ICosmosDocumentStoreBackend
    {
        public Dictionary<string, Dictionary<string, CosmosStoredDoc>> Cols { get; } = new();
        private long _clockNs = 1_700_000_000_000_000_000L;

        public Task<CosmosStoredDoc?> GetAsync(string collection, string id, CancellationToken ct = default)
        {
            if (Cols.TryGetValue(collection, out var col) && col.TryGetValue(id, out var doc))
                return Task.FromResult<CosmosStoredDoc?>(new CosmosStoredDoc(
                    (Dictionary<string, object?>)CosmosCodec.DeepClone(doc.Fields)!, doc.UpdateTimeNs, id));
            return Task.FromResult<CosmosStoredDoc?>(null);
        }

        public Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default)
        {
            if (!Cols.TryGetValue(collection, out var col)) Cols[collection] = col = new();
            _clockNs += 1_000_000L;
            col[id] = new CosmosStoredDoc((Dictionary<string, object?>)CosmosCodec.DeepClone(fields)!, _clockNs, id);
            return Task.CompletedTask;
        }

        public Task DeleteAsync(string collection, string id, CancellationToken ct = default)
        {
            if (Cols.TryGetValue(collection, out var col)) col.Remove(id);
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<CosmosStoredDoc>> ListAsync(string collection, CancellationToken ct = default)
        {
            if (!Cols.TryGetValue(collection, out var col))
                return Task.FromResult<IReadOnlyList<CosmosStoredDoc>>([]);
            IReadOnlyList<CosmosStoredDoc> res = col
                .Select(kv => new CosmosStoredDoc(
                    (Dictionary<string, object?>)CosmosCodec.DeepClone(kv.Value.Fields)!,
                    kv.Value.UpdateTimeNs,
                    kv.Key))
                .ToList();
            return Task.FromResult(res);
        }

        public Task<T> RunTransactionAsync<T>(Func<ICosmosTxContext, Task<T>> fn, CancellationToken ct = default) =>
            throw new NotSupportedException();
    }

    private static bool IsTierASql(string query)
    {
        var upper = query.ToUpperInvariant();
        return !ExcludedTokens.Any(upper.Contains);
    }

    private static object? FromJsonElement(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.String => el.GetString(),
        JsonValueKind.Number => el.TryGetInt64(out var l) ? (object)l : el.GetDouble(),
        JsonValueKind.Array => el.EnumerateArray().Select(FromJsonElement).ToList(),
        JsonValueKind.Object => el.EnumerateObject().ToDictionary(p => p.Name, p => FromJsonElement(p.Value)),
        _ => null,
    };

    private static string CanonicalJson(object? val, bool stripUnderscoreTopLevel = false)
    {
        if (val is null) return "null";
        if (val is JsonElement je) val = FromJsonElement(je);
        if (val is double d && double.IsFinite(d) && Math.Truncate(d) == d && Math.Abs(d) <= 9007199254740991.0)
        {
            return JsonSerializer.Serialize((long)d);
        }
        if (val is IDictionary<string, object?> dict)
        {
            var sorted = dict
                .Where(k => !stripUnderscoreTopLevel || !k.Key.StartsWith("_", StringComparison.Ordinal))
                .OrderBy(k => k.Key, StringComparer.Ordinal)
                .Select(k => $"{JsonSerializer.Serialize(k.Key)}:{CanonicalJson(k.Value)}");
            return "{" + string.Join(",", sorted) + "}";
        }
        if (val is System.Collections.IEnumerable seq && val is not string)
        {
            var items = new List<string>();
            foreach (var item in seq) items.Add(CanonicalJson(item));
            return "[" + string.Join(",", items) + "]";
        }
        return JsonSerializer.Serialize(val);
    }

    private static async Task<bool> HasDistinguishingOrderByAsync(Container container, string query)
    {
        var idx = query.IndexOf("ORDER BY", StringComparison.OrdinalIgnoreCase);
        if (idx < 0) return false;
        var rest = query[(idx + "ORDER BY".Length)..].Trim();
        var offIdx = rest.IndexOf("OFFSET", StringComparison.OrdinalIgnoreCase);
        if (offIdx >= 0) rest = rest[..offIdx].Trim();
        foreach (var term in rest.Split(','))
        {
            var expr = term.Trim();
            if (expr.EndsWith(" DESC", StringComparison.OrdinalIgnoreCase)) expr = expr[..^5].Trim();
            else if (expr.EndsWith(" ASC", StringComparison.OrdinalIgnoreCase)) expr = expr[..^4].Trim();
            if (string.IsNullOrEmpty(expr)) continue;
            try
            {
                var seen = new HashSet<string>(StringComparer.Ordinal);
                using var it = container.GetItemQueryIterator<object>(new QueryDefinition($"SELECT ({expr}) AS v FROM c"));
                while (it.HasMoreResults)
                {
                    foreach (var row in await it.ReadNextAsync())
                    {
                        seen.Add(CanonicalJson(row));
                        if (seen.Count > 1) return true;
                    }
                }
            }
            catch
            {
                return true;
            }
        }
        return false;
    }

    private static string FindRepoRoot()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        while (cur is not null)
        {
            if (Directory.Exists(Path.Combine(cur.FullName, "conformance")) &&
                Directory.Exists(Path.Combine(cur.FullName, "sdks")))
            {
                return cur.FullName;
            }
            cur = cur.Parent;
        }
        throw new InvalidOperationException("Could not locate repository root from " + AppContext.BaseDirectory);
    }

    [Fact]
    public async Task CosmosSqlOracleParityAsync()
    {
        var repoRoot = FindRepoRoot();
        var goldenPath = Path.Combine(repoRoot, "conformance", "vectors", "queries", "cosmos-sql.golden.json");
        if (!File.Exists(goldenPath))
        {
            return;
        }
        var seedPath = Path.Combine(repoRoot, "conformance", "queries", "datasets", "torture-seed.v1.json");
        using var goldenDoc = JsonDocument.Parse(await File.ReadAllTextAsync(goldenPath));
        using var seedDoc = JsonDocument.Parse(await File.ReadAllTextAsync(seedPath));

        var backend = new InMemoryBackend();
        using var gcpClient = new GcpCosmosClient(new CosmosBridgeOptions
        {
            ProjectId = "parity-test",
            Backend = backend,
        });
        CosmosClient sdkClient = gcpClient;
        var container = sdkClient.GetContainer("conformance", "torture");

        foreach (var rec in seedDoc.RootElement.GetProperty("records").EnumerateArray())
        {
            var dict = (Dictionary<string, object?>)FromJsonElement(rec)!;
            dict.Remove("numDec");
            await container.CreateItemAsync(dict, new PartitionKey(dict["pk"]!.ToString()));
        }

        int tested = 0;
        foreach (var vec in goldenDoc.RootElement.GetProperty("vectors").EnumerateArray())
        {
            var vid = vec.GetProperty("id").GetString()!;
            var inp = vec.GetProperty("input");
            var query = inp.GetProperty("query").GetString()!;
            if (!IsTierASql(query)) continue;

            tested++;
            var qDef = new QueryDefinition(query);
            if (inp.TryGetProperty("parameters", out var pArr) && pArr.ValueKind == JsonValueKind.Array)
            {
                foreach (var p in pArr.EnumerateArray())
                {
                    qDef = qDef.WithParameter(p.GetProperty("name").GetString()!, FromJsonElement(p.GetProperty("value")));
                }
            }
            PartitionKey? pk = null;
            if (inp.TryGetProperty("partitionKey", out var pkEl) && pkEl.ValueKind != JsonValueKind.Null)
            {
                pk = new PartitionKey(pkEl.GetString());
            }
            var reqOpts = pk.HasValue ? new QueryRequestOptions { PartitionKey = pk.Value } : null;

            var exp = vec.GetProperty("expected");
            int status = exp.GetProperty("status").GetInt32();
            if (status >= 400)
            {
                await Assert.ThrowsAnyAsync<CosmosException>(async () =>
                {
                    using var badIt = container.GetItemQueryIterator<object>(qDef, requestOptions: reqOpts);
                    await badIt.ReadNextAsync();
                });
                continue;
            }

            var got = new List<object?>();
            using (var it = container.GetItemQueryIterator<object>(qDef, requestOptions: reqOpts))
            {
                while (it.HasMoreResults)
                {
                    got.AddRange(await it.ReadNextAsync());
                }
            }
            var want = exp.GetProperty("items").EnumerateArray().Select(FromJsonElement).ToList();
            var gotList = got.Select(x => CanonicalJson(x, stripUnderscoreTopLevel: true)).ToList();
            var wantList = want.Select(x => CanonicalJson(x, stripUnderscoreTopLevel: true)).ToList();
            if (!await HasDistinguishingOrderByAsync(container, query))
            {
                gotList.Sort(StringComparer.Ordinal);
                wantList.Sort(StringComparer.Ordinal);
            }
            Assert.Equal(wantList, gotList);
        }

        Assert.True(tested >= 100, $"Expected >= 100 Tier-A parity vectors, tested {tested}");
    }
}

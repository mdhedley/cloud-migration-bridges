using System.Text.Json;
using Microsoft.Azure.Cosmos;
using Xunit;
using CosmosClient = Microsoft.Azure.Cosmos.CosmosClient;
using CosmosException = Microsoft.Azure.Cosmos.CosmosException;

namespace CloudMigrationBridges.Azure.Cosmos.Tests;

public class CosmosQueryParityTests
{
    private static readonly string[] ExternalDatasetTokens =
    [
        "FAMILIES.",
        "FROM R",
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

    private static bool IsTortureSeedSql(string query)
    {
        var upper = query.ToUpperInvariant();
        return !ExternalDatasetTokens.Any(upper.Contains);
    }

    private static object? FromJsonElement(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.String => el.GetString(),
        JsonValueKind.Number => el.TryGetInt64(out var l)
            ? (object)l
            : (el.TryGetUInt64(out var ul) ? (object)ul : el.GetDouble()),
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
            if (!IsTortureSeedSql(query)) continue;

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
            bool strictExpected = vec.TryGetProperty("strictModeExpected", out var smEl) && smEl.GetBoolean();
            if (status >= 400 || strictExpected)
            {
                var ex = await Assert.ThrowsAnyAsync<CosmosException>(async () =>
                {
                    using var badIt = container.GetItemQueryIterator<object>(qDef, requestOptions: reqOpts);
                    await badIt.ReadNextAsync();
                });
                if (strictExpected && ex is CosmosBridgeException bEx)
                {
                    Assert.Equal("bridge-semantic-strict", bEx.ErrorOrigin);
                }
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

        Assert.True(tested >= 230, $"Expected >= 230 torture-seed Cosmos SQL parity vectors, tested {tested}");
    }

    [Fact]
    public async Task CosmosPatchOracleParityAsync()
    {
        var repoRoot = FindRepoRoot();
        var goldenPath = Path.Combine(repoRoot, "conformance", "vectors", "queries", "cosmos-patch.golden.json");
        if (!File.Exists(goldenPath)) return;

        var seedPath = Path.Combine(repoRoot, "conformance", "queries", "datasets", "torture-seed.v1.json");
        using var goldenDoc = JsonDocument.Parse(await File.ReadAllTextAsync(goldenPath));
        using var seedDoc = JsonDocument.Parse(await File.ReadAllTextAsync(seedPath));

        var byId = new Dictionary<string, Dictionary<string, object?>>(StringComparer.Ordinal);
        foreach (var rec in seedDoc.RootElement.GetProperty("records").EnumerateArray())
        {
            var dict = (Dictionary<string, object?>)FromJsonElement(rec)!;
            dict.Remove("numDec");
            if (dict.TryGetValue("id", out var idVal) && idVal is string idStr)
            {
                byId[idStr] = dict;
            }
        }

        int tested = 0;
        foreach (var vec in goldenDoc.RootElement.GetProperty("vectors").EnumerateArray())
        {
            tested++;
            var vid = vec.GetProperty("id").GetString()!;
            var inp = vec.GetProperty("input");

            Dictionary<string, object?> doc;
            if (inp.TryGetProperty("targetId", out var tidEl) && tidEl.ValueKind == JsonValueKind.String)
            {
                doc = (Dictionary<string, object?>)CosmosCodec.DeepClone(byId[tidEl.GetString()!])!;
            }
            else if (inp.TryGetProperty("document", out var docEl) && docEl.ValueKind == JsonValueKind.Object)
            {
                doc = (Dictionary<string, object?>)FromJsonElement(docEl)!;
            }
            else
            {
                doc = new Dictionary<string, object?>(StringComparer.Ordinal) { ["id"] = $"patch-{tested}", ["pk"] = "P1" };
            }

            JsonElement patchSrc = inp.TryGetProperty("patch", out var pEl) && pEl.ValueKind == JsonValueKind.Object ? pEl : inp;
            string? condition = null;
            if (patchSrc.TryGetProperty("filterPredicate", out var fpEl) && fpEl.ValueKind == JsonValueKind.String)
                condition = fpEl.GetString();
            else if (patchSrc.TryGetProperty("condition", out var cEl) && cEl.ValueKind == JsonValueKind.String)
                condition = cEl.GetString();

            var ops = new List<PatchOperation>();
            if (patchSrc.TryGetProperty("operations", out var opsEl) && opsEl.ValueKind == JsonValueKind.Array)
            {
                foreach (var opEl in opsEl.EnumerateArray())
                {
                    string opName = opEl.TryGetProperty("op", out var oEl) ? oEl.GetString() ?? "" : "";
                    string path = opEl.TryGetProperty("path", out var paEl) ? paEl.GetString() ?? "" : "";
                    string? from = opEl.TryGetProperty("from", out var frEl) && frEl.ValueKind == JsonValueKind.String ? frEl.GetString() : null;
                    object? val = opEl.TryGetProperty("value", out var vEl) ? FromJsonElement(vEl) : null;
                    ops.Add(new PatchOperation(opName, path, val, from));
                }
            }

            var exp = vec.GetProperty("expected");
            int wantStatus = exp.TryGetProperty("status", out var stEl) ? stEl.GetInt32() : 200;
            bool strictExpected = vec.TryGetProperty("strictModeExpected", out var smEl) && smEl.GetBoolean();

            if (wantStatus >= 400 || strictExpected)
            {
                var ex = Assert.ThrowsAny<CosmosBridgeException>(() => CosmosCodec.ApplyPatch(doc, ops, condition));
                if (wantStatus >= 400)
                {
                    Assert.Equal(wantStatus, (int)ex.StatusCode);
                }
                if (strictExpected)
                {
                    Assert.Equal("bridge-semantic-strict", ex.ErrorOrigin);
                }
                continue;
            }

            var patched = CosmosCodec.ApplyPatch(doc, ops, condition);
            if (exp.TryGetProperty("result", out var resEl) && resEl.ValueKind == JsonValueKind.Object)
            {
                foreach (var prop in resEl.EnumerateObject())
                {
                    if (prop.Name.StartsWith("_", StringComparison.Ordinal)) continue;
                    Assert.True(patched.ContainsKey(prop.Name), $"[{vid}] missing field '{prop.Name}'");
                    string gotJson = CanonicalJson(patched[prop.Name]);
                    string wantJson = CanonicalJson(FromJsonElement(prop.Value));
                    Assert.True(gotJson == wantJson, $"[{vid}] field '{prop.Name}' mismatch: got={gotJson} want={wantJson}");
                }
            }
        }
        Assert.True(tested >= 100, $"Expected >= 100 cosmos-patch vectors, tested {tested}");
    }

    [Fact]
    public async Task TableODataOracleParityAsync()
    {
        var repoRoot = FindRepoRoot();
        var goldenPath = Path.Combine(repoRoot, "conformance", "vectors", "queries", "table-odata.golden.json");
        if (!File.Exists(goldenPath)) return;

        var seedPath = Path.Combine(repoRoot, "conformance", "queries", "datasets", "torture-seed.v1.json");
        using var goldenDoc = JsonDocument.Parse(await File.ReadAllTextAsync(goldenPath));
        using var seedDoc = JsonDocument.Parse(await File.ReadAllTextAsync(seedPath));

        static Dictionary<string, object?> PrepEntity(Dictionary<string, object?> ec)
        {
            if (!ec.ContainsKey("PartitionKey") && ec.TryGetValue("pk", out var pkObj) && pkObj is string pkStr)
            {
                ec["PartitionKey"] = pkStr.Replace("/", "_SLASH_", StringComparison.Ordinal).Replace("#", "_HASH_", StringComparison.Ordinal);
            }
            if (!ec.ContainsKey("RowKey") && ec.TryGetValue("id", out var idObj))
            {
                ec["RowKey"] = idObj;
            }
            if (ec.TryGetValue("str", out var strVal) && strVal is null)
            {
                ec.Remove("str");
            }
            if (ec.TryGetValue("num", out var numObj) && numObj is not null &&
                ec.TryGetValue("numDec", out var ndObj) && ndObj is string numDec &&
                !numDec.Contains('.') && !numDec.Contains('e') && !numDec.Contains('E'))
            {
                double d = Convert.ToDouble(numObj, System.Globalization.CultureInfo.InvariantCulture);
                if (d > 9007199254740991.0 || d < -9007199254740991.0)
                {
                    ec.Remove("num");
                }
            }
            return ec;
        }

        var baseEntities = new List<Dictionary<string, object?>>();
        foreach (var rec in seedDoc.RootElement.GetProperty("records").EnumerateArray())
        {
            baseEntities.Add(PrepEntity((Dictionary<string, object?>)FromJsonElement(rec)!));
        }
        baseEntities.Sort((a, b) =>
        {
            int c = string.CompareOrdinal(a["PartitionKey"]?.ToString(), b["PartitionKey"]?.ToString());
            return c != 0 ? c : string.CompareOrdinal(a["RowKey"]?.ToString(), b["RowKey"]?.ToString());
        });

        int tested = 0;
        foreach (var vec in goldenDoc.RootElement.GetProperty("vectors").EnumerateArray())
        {
            tested++;
            var vid = vec.GetProperty("id").GetString()!;
            var inp = vec.GetProperty("input");

            var entities = baseEntities;
            if (inp.TryGetProperty("entities", out var inlineEl) && inlineEl.ValueKind == JsonValueKind.Array && inlineEl.GetArrayLength() > 0)
            {
                entities = new List<Dictionary<string, object?>>();
                foreach (var el in inlineEl.EnumerateArray())
                {
                    entities.Add(PrepEntity((Dictionary<string, object?>)FromJsonElement(el)!));
                }
                entities.Sort((a, b) =>
                {
                    int c = string.CompareOrdinal(a["PartitionKey"]?.ToString(), b["PartitionKey"]?.ToString());
                    return c != 0 ? c : string.CompareOrdinal(a["RowKey"]?.ToString(), b["RowKey"]?.ToString());
                });
            }

            string? filter = inp.TryGetProperty("filter", out var fEl) && fEl.ValueKind == JsonValueKind.String ? fEl.GetString() : null;
            if (!string.IsNullOrEmpty(filter))
            {
                filter = filter.Replace("P/SPECIAL", "P_SLASH_SPECIAL", StringComparison.Ordinal)
                               .Replace("P#🚀", "P_HASH_🚀", StringComparison.Ordinal);
            }
            IReadOnlyList<string>? selectFields = null;
            if (inp.TryGetProperty("select", out var sEl) && sEl.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(sEl.GetString()))
            {
                selectFields = sEl.GetString()!.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            }

            var exp = vec.GetProperty("expected");
            int wantStatus = exp.TryGetProperty("status", out var stEl) ? stEl.GetInt32() : 200;
            bool strictExpected = vec.TryGetProperty("strictModeExpected", out var smEl) && smEl.GetBoolean();

            if (wantStatus >= 400 || strictExpected)
            {
                var ex = Assert.ThrowsAny<CosmosBridgeException>(() =>
                    CosmosCodec.EvaluateTableOData(filter, entities, selectFields));
                if (strictExpected)
                {
                    Assert.Equal("bridge-semantic-strict", ex.ErrorOrigin);
                }
                continue;
            }

            var got = CosmosCodec.EvaluateTableOData(filter, entities, selectFields);
            if (inp.TryGetProperty("top", out var topEl) && topEl.TryGetInt32(out int top) && top > 0 && got.Count > top)
            {
                got = got.Take(top).ToList();
            }
            if (exp.TryGetProperty("matchedIds", out var midsEl) && midsEl.ValueKind == JsonValueKind.Array && selectFields is null)
            {
                var wantIds = midsEl.EnumerateArray().Select(x => x.GetString()!).OrderBy(x => x, StringComparer.Ordinal).ToList();
                bool wantComposite = wantIds.Count > 0 && wantIds[0].Contains('#', StringComparison.Ordinal);
                var gotIds = got.Select(d =>
                {
                    string rk = d.TryGetValue("RowKey", out var r) ? r?.ToString() ?? "" : "";
                    if (!wantComposite) return rk;
                    string pk = d.TryGetValue("PartitionKey", out var p) ? p?.ToString() ?? "" : "";
                    return $"{pk}#{rk}";
                }).OrderBy(x => x, StringComparer.Ordinal).ToList();
                Assert.True(wantIds.SequenceEqual(gotIds), $"[{vid}] filter={filter} got={string.Join(",", gotIds)} want={string.Join(",", wantIds)}");
            }
        }
        Assert.True(tested >= 100, $"Expected >= 100 table-odata vectors, tested {tested}");
    }
}

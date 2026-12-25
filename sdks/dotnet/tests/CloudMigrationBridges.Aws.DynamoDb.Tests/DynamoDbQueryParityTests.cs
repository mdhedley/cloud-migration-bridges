using System.Globalization;
using System.Text.Json;
using CloudMigrationBridges.Core;
using Xunit;

namespace CloudMigrationBridges.Aws.DynamoDb.Tests;

public class DynamoDbQueryParityTests
{
    private sealed class InMemoryBackend : IDocumentStoreBackend
    {
        public Dictionary<string, Dictionary<string, Dictionary<string, object?>>> Cols { get; } = new(StringComparer.Ordinal);

        public Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default)
        {
            if (Cols.TryGetValue(collection, out var col) && col.TryGetValue(id, out var doc))
                return Task.FromResult<Dictionary<string, object?>?>(new Dictionary<string, object?>(doc, StringComparer.Ordinal));
            return Task.FromResult<Dictionary<string, object?>?>(null);
        }

        public Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default)
        {
            if (!Cols.TryGetValue(collection, out var col)) Cols[collection] = col = new(StringComparer.Ordinal);
            col[id] = new Dictionary<string, object?>(fields, StringComparer.Ordinal);
            return Task.CompletedTask;
        }

        public Task DeleteAsync(string collection, string id, CancellationToken ct = default)
        {
            if (Cols.TryGetValue(collection, out var col)) col.Remove(id);
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<Dictionary<string, object?>>> ListAsync(string collection, CancellationToken ct = default)
        {
            if (!Cols.TryGetValue(collection, out var col))
                return Task.FromResult<IReadOnlyList<Dictionary<string, object?>>>([]);
            IReadOnlyList<Dictionary<string, object?>> list = col.Values
                .Select(d => new Dictionary<string, object?>(d, StringComparer.Ordinal))
                .ToList();
            return Task.FromResult(list);
        }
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

    private static DynamoAttributeValue JsonElementToAv(JsonElement el)
    {
        if (el.ValueKind == JsonValueKind.Object)
        {
            if (el.TryGetProperty("S", out var s)) return DynamoAttributeValue.FromS(s.GetString() ?? "");
            if (el.TryGetProperty("N", out var n)) return DynamoAttributeValue.FromN(n.GetString() ?? "0");
            if (el.TryGetProperty("B", out var b)) return DynamoAttributeValue.FromB(Convert.FromBase64String(b.GetString() ?? ""));
            if (el.TryGetProperty("BOOL", out var bo)) return DynamoAttributeValue.FromBool(bo.GetBoolean());
            if (el.TryGetProperty("NULL", out var nu)) return DynamoAttributeValue.FromNull(nu.GetBoolean());
            if (el.TryGetProperty("L", out var l)) return DynamoAttributeValue.FromL(l.EnumerateArray().Select(JsonElementToAv));
            if (el.TryGetProperty("M", out var m))
            {
                var dict = m.EnumerateObject().ToDictionary(p => p.Name, p => JsonElementToAv(p.Value));
                return DynamoAttributeValue.FromM(dict);
            }
            if (el.TryGetProperty("SS", out var ss)) return DynamoAttributeValue.FromSs(ss.EnumerateArray().Select(x => x.GetString() ?? ""));
            if (el.TryGetProperty("NS", out var ns)) return DynamoAttributeValue.FromNs(ns.EnumerateArray().Select(x => x.GetString() ?? ""));
            if (el.TryGetProperty("BS", out var bs)) return DynamoAttributeValue.FromBs(bs.EnumerateArray().Select(x => Convert.FromBase64String(x.GetString() ?? "")));
        }
        return GenericToAv(el);
    }

    private static DynamoAttributeValue GenericToAv(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => DynamoAttributeValue.FromNull(true),
        JsonValueKind.True => DynamoAttributeValue.FromBool(true),
        JsonValueKind.False => DynamoAttributeValue.FromBool(false),
        JsonValueKind.String => DynamoAttributeValue.FromS(el.GetString() ?? ""),
        JsonValueKind.Number => DynamoAttributeValue.FromN(el.GetRawText()),
        JsonValueKind.Array => DynamoAttributeValue.FromL(el.EnumerateArray().Select(GenericToAv)),
        JsonValueKind.Object => DynamoAttributeValue.FromM(el.EnumerateObject().ToDictionary(p => p.Name, p => GenericToAv(p.Value))),
        _ => DynamoAttributeValue.FromS(el.GetRawText()),
    };

    private static Dictionary<string, DynamoAttributeValue> SeedRecordToItem(JsonElement rec)
    {
        var item = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
        string? numDec = rec.TryGetProperty("numDec", out var nd) && nd.ValueKind == JsonValueKind.String ? nd.GetString() : null;
        foreach (var prop in rec.EnumerateObject())
        {
            if (prop.Name == "numDec") continue;
            if (prop.Name == "num" && !string.IsNullOrEmpty(numDec))
            {
                item["num"] = DynamoAttributeValue.FromN(numDec);
                continue;
            }
            if (prop.Name == "bin" && prop.Value.ValueKind == JsonValueKind.String)
            {
                item["bin"] = DynamoAttributeValue.FromB(Convert.FromBase64String(prop.Value.GetString() ?? ""));
                continue;
            }
            if (prop.Name == "sets" && prop.Value.ValueKind == JsonValueKind.Object)
            {
                var setsMap = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
                if (prop.Value.TryGetProperty("ss", out var ss) && ss.ValueKind == JsonValueKind.Array && ss.GetArrayLength() > 0)
                    setsMap["ss"] = DynamoAttributeValue.FromSs(ss.EnumerateArray().Select(x => x.GetString() ?? ""));
                if (prop.Value.TryGetProperty("ns", out var ns) && ns.ValueKind == JsonValueKind.Array && ns.GetArrayLength() > 0)
                    setsMap["ns"] = DynamoAttributeValue.FromNs(ns.EnumerateArray().Select(x => x.GetString() ?? ""));
                if (prop.Value.TryGetProperty("bs", out var bs) && bs.ValueKind == JsonValueKind.Array && bs.GetArrayLength() > 0)
                    setsMap["bs"] = DynamoAttributeValue.FromBs(bs.EnumerateArray().Select(x => Convert.FromBase64String(x.GetString() ?? "")));
                item["sets"] = DynamoAttributeValue.FromM(setsMap);
                continue;
            }
            item[prop.Name] = GenericToAv(prop.Value);
        }
        return item;
    }

    private static Dictionary<string, string>? ParseNames(JsonElement inp)
    {
        foreach (var key in new[] { "expressionAttributeNames", "ExpressionAttributeNames" })
        {
            if (inp.TryGetProperty(key, out var el) && el.ValueKind == JsonValueKind.Object)
            {
                return el.EnumerateObject().ToDictionary(p => p.Name, p => p.Value.GetString() ?? "", StringComparer.Ordinal);
            }
        }
        return null;
    }

    private static Dictionary<string, DynamoAttributeValue>? ParseValues(JsonElement inp)
    {
        foreach (var key in new[] { "expressionAttributeValues", "ExpressionAttributeValues" })
        {
            if (inp.TryGetProperty(key, out var el) && el.ValueKind == JsonValueKind.Object)
            {
                return el.EnumerateObject().ToDictionary(p => p.Name, p => JsonElementToAv(p.Value), StringComparer.Ordinal);
            }
        }
        return null;
    }

    [Fact]
    public async Task RichConditionExpressionsScanAndPartiQLWorkAcrossSchemaModes()
    {
        foreach (var mode in new[] { SchemaMode.BilingualNative, SchemaMode.StrictEnvelope })
        {
            var backend = new InMemoryBackend();
            var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
            {
                ProjectId = "p",
                SchemaMode = mode,
                Backend = backend,
            });

            var order1 = new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("CUST#1"),
                ["SK"] = DynamoAttributeValue.FromS("ORD#001"),
                ["status"] = DynamoAttributeValue.FromS("open"),
                ["amount"] = DynamoAttributeValue.FromN("250"),
            };
            var order2 = new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("CUST#2"),
                ["SK"] = DynamoAttributeValue.FromS("ORD#002"),
                ["status"] = DynamoAttributeValue.FromS("closed"),
                ["amount"] = DynamoAttributeValue.FromN("50"),
            };

            await client.PutItemAsync("Orders", order1, "attribute_not_exists(PK)");
            await client.PutItemAsync("Orders", order2, "attribute_not_exists(PK)");

            // Rich expression with ExpressionAttributeNames & ExpressionAttributeValues
            await Assert.ThrowsAsync<ConditionalCheckFailedException>(() => client.PutItemAsync(
                "Orders",
                order1,
                "#st = :closed AND begins_with(SK, :pfx)",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":closed"] = DynamoAttributeValue.FromS("closed"),
                    [":pfx"] = DynamoAttributeValue.FromS("ORD#"),
                }));

            // Invalid expression syntax fails with ValidationException
            await Assert.ThrowsAsync<ValidationException>(() => client.PutItemAsync(
                "Orders",
                order1,
                "status = :missing"));

            // Succeeds when condition matches
            var updatedOrder1 = new Dictionary<string, DynamoAttributeValue>(order1)
            {
                ["status"] = DynamoAttributeValue.FromS("paid"),
            };
            await client.PutItemAsync(
                "Orders",
                updatedOrder1,
                "#st = :open AND amount BETWEEN :lo AND :hi",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":open"] = DynamoAttributeValue.FromS("open"),
                    [":lo"] = DynamoAttributeValue.FromN("100"),
                    [":hi"] = DynamoAttributeValue.FromN("500"),
                });

            // ScanAsync with FilterExpression
            var scanned = await client.ScanAsync(
                "Orders",
                "#st = :paid",
                new Dictionary<string, string> { ["#st"] = "status" },
                new Dictionary<string, DynamoAttributeValue> { [":paid"] = DynamoAttributeValue.FromS("paid") });
            Assert.Single(scanned);
            Assert.Equal("CUST#1", scanned[0]["PK"].S);

            // ExecutePartiQLAsync
            var pql = await client.ExecutePartiQLAsync(
                "SELECT * FROM \"Orders\" WHERE \"amount\" >= ?",
                [DynamoAttributeValue.FromN("200")]);
            Assert.Single(pql);
            Assert.Equal("ORD#001", pql[0]["SK"].S);

            // Conditional DeleteItemAsync
            await Assert.ThrowsAsync<ConditionalCheckFailedException>(() => client.DeleteItemAsync(
                "Orders",
                new Dictionary<string, DynamoAttributeValue>
                {
                    ["PK"] = DynamoAttributeValue.FromS("CUST#2"),
                    ["SK"] = DynamoAttributeValue.FromS("ORD#002"),
                },
                conditionExpression: "attribute_not_exists(PK)"));

            await client.DeleteItemAsync(
                "Orders",
                new Dictionary<string, DynamoAttributeValue>
                {
                    ["PK"] = DynamoAttributeValue.FromS("CUST#2"),
                    ["SK"] = DynamoAttributeValue.FromS("ORD#002"),
                },
                conditionExpression: "#st = :c",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":c"] = DynamoAttributeValue.FromS("closed"),
                });
            Assert.Null(await client.GetItemAsync("Orders", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("CUST#2"),
                ["SK"] = DynamoAttributeValue.FromS("ORD#002"),
            }));
        }
    }

    [Fact]
    public async Task DdbExprGoldenParityAsync()
    {
        var repoRoot = FindRepoRoot();
        var goldenPath = Path.Combine(repoRoot, "conformance", "vectors", "queries", "ddb-expr.golden.json");
        if (!File.Exists(goldenPath)) return;

        var seedPath = Path.Combine(repoRoot, "conformance", "queries", "datasets", "torture-seed.v1.json");
        using var goldenDoc = JsonDocument.Parse(await File.ReadAllTextAsync(goldenPath));
        using var seedDoc = JsonDocument.Parse(await File.ReadAllTextAsync(seedPath));

        var backend = new InMemoryBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "parity", Backend = backend });

        var byId = new Dictionary<string, Dictionary<string, DynamoAttributeValue>>(StringComparer.Ordinal);
        foreach (var rec in seedDoc.RootElement.GetProperty("records").EnumerateArray())
        {
            var item = SeedRecordToItem(rec);
            string id = item["id"].S!;
            byId[id] = item;
            await backend.SetAsync("torture", id, DynamoDbCodec.ItemToDocumentFields(item));
        }

        int testedScan = 0;
        int testedCondition = 0;
        foreach (var vec in goldenDoc.RootElement.GetProperty("vectors").EnumerateArray())
        {
            var vid = vec.GetProperty("id").GetString()!;
            var subMode = vec.TryGetProperty("subMode", out var sm) ? sm.GetString() ?? "" : "";
            var inp = vec.GetProperty("input");
            var exp = vec.GetProperty("expected");
            int wantStatus = exp.TryGetProperty("status", out var st) ? st.GetInt32() : 200;

            var names = ParseNames(inp);
            var values = ParseValues(inp);

            if (subMode == "condition")
            {
                testedCondition++;
                string targetId = inp.TryGetProperty("targetId", out var tid) && tid.ValueKind == JsonValueKind.String
                    ? tid.GetString()!
                    : "rec-00";
                byId.TryGetValue(targetId, out var existingItem);
                string condExpr = inp.TryGetProperty("conditionExpression", out var ce) && ce.ValueKind == JsonValueKind.String
                    ? ce.GetString()!
                    : (inp.TryGetProperty("expression", out var ex) && ex.ValueKind == JsonValueKind.String ? ex.GetString()! : "");

                if (wantStatus >= 400)
                {
                    try
                    {
                        bool ok = DynamoDbBridgeClient.EvaluateConditionExpression(condExpr, existingItem, names, values);
                        Assert.False(ok, $"[{vid}] expected condition failure/error, got true");
                    }
                    catch (DynamoDbBridgeException)
                    {
                    }
                }
                else
                {
                    bool ok = DynamoDbBridgeClient.EvaluateConditionExpression(condExpr, existingItem, names, values);
                    Assert.True(ok, $"[{vid}] expected condition true, got false");
                }
            }
            else if (subMode == "scan")
            {
                testedScan++;
                string filterExpr = inp.TryGetProperty("filterExpression", out var fe) && fe.ValueKind == JsonValueKind.String
                    ? fe.GetString()!
                    : (inp.TryGetProperty("expression", out var ex) && ex.ValueKind == JsonValueKind.String ? ex.GetString()! : "");
                if (wantStatus >= 400)
                {
                    await Assert.ThrowsAnyAsync<DynamoDbBridgeException>(() =>
                        client.ScanAsync("torture", filterExpr, names, values));
                    continue;
                }
                var got = await client.ScanAsync("torture", filterExpr, names, values);
                if (exp.TryGetProperty("matchedIds", out var midsEl) && midsEl.ValueKind == JsonValueKind.Array)
                {
                    var wantIds = midsEl.EnumerateArray().Select(x => x.GetString()!).OrderBy(x => x, StringComparer.Ordinal).ToList();
                    var gotIds = got.Select(x => x["id"].S!).OrderBy(x => x, StringComparer.Ordinal).ToList();
                    Assert.True(wantIds.SequenceEqual(gotIds), $"[{vid}] filter={filterExpr} got={string.Join(",", gotIds)} want={string.Join(",", wantIds)}");
                }
            }
        }

        Assert.True(testedScan >= 50, $"Expected >= 50 scan vectors, tested {testedScan}");
        Assert.True(testedCondition >= 20, $"Expected >= 20 condition vectors, tested {testedCondition}");
    }

    [Fact]
    public async Task DdbPartiQLGoldenParityAsync()
    {
        var repoRoot = FindRepoRoot();
        var goldenPath = Path.Combine(repoRoot, "conformance", "vectors", "queries", "ddb-partiql.golden.json");
        if (!File.Exists(goldenPath)) return;

        var seedPath = Path.Combine(repoRoot, "conformance", "queries", "datasets", "torture-seed.v1.json");
        using var goldenDoc = JsonDocument.Parse(await File.ReadAllTextAsync(goldenPath));
        using var seedDoc = JsonDocument.Parse(await File.ReadAllTextAsync(seedPath));

        var backend = new InMemoryBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "parity", Backend = backend });

        foreach (var rec in seedDoc.RootElement.GetProperty("records").EnumerateArray())
        {
            var item = SeedRecordToItem(rec);
            string id = item["id"].S!;
            await backend.SetAsync("torture", id, DynamoDbCodec.ItemToDocumentFields(item));
        }

        int tested = 0;
        foreach (var vec in goldenDoc.RootElement.GetProperty("vectors").EnumerateArray())
        {
            var vid = vec.GetProperty("id").GetString()!;
            var subMode = vec.TryGetProperty("subMode", out var sm) ? sm.GetString() ?? "" : "";
            if (subMode is not ("partiql-select" or "partiql")) continue;

            var inp = vec.GetProperty("input");
            string stmt = inp.TryGetProperty("statement", out var stEl) && stEl.ValueKind == JsonValueKind.String
                ? stEl.GetString()!
                : (inp.TryGetProperty("Statement", out var stEl2) ? stEl2.GetString() ?? "" : "");

            // Skip vectors targeting secondary indexes or non-torture tables not in our single-table memory scan
            if (stmt.Contains(".test_", StringComparison.OrdinalIgnoreCase) ||
                stmt.Contains("unknown-table", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            List<DynamoAttributeValue>? parms = null;
            foreach (var pk in new[] { "parameters", "Parameters" })
            {
                if (inp.TryGetProperty(pk, out var pArr) && pArr.ValueKind == JsonValueKind.Array)
                {
                    parms = pArr.EnumerateArray().Select(JsonElementToAv).ToList();
                }
            }

            tested++;
            var exp = vec.GetProperty("expected");
            int wantStatus = exp.TryGetProperty("status", out var sEl) ? sEl.GetInt32() : 200;

            if (wantStatus >= 400)
            {
                await Assert.ThrowsAnyAsync<DynamoDbBridgeException>(() => client.ExecutePartiQLAsync(stmt, parms));
                continue;
            }

            var got = await client.ExecutePartiQLAsync(stmt, parms);
            if (exp.TryGetProperty("matchedIds", out var midsEl) && midsEl.ValueKind == JsonValueKind.Array &&
                !stmt.Contains("ORDER BY", StringComparison.OrdinalIgnoreCase) &&
                !inp.TryGetProperty("limit", out _))
            {
                var wantIds = midsEl.EnumerateArray().Select(x => x.GetString()!).OrderBy(x => x, StringComparer.Ordinal).ToList();
                if (wantIds.Count > 0)
                {
                    var gotIds = got.Select(x => x["id"].S!).OrderBy(x => x, StringComparer.Ordinal).ToList();
                    Assert.True(wantIds.SequenceEqual(gotIds), $"[{vid}] stmt={stmt} got={string.Join(",", gotIds)} want={string.Join(",", wantIds)}");
                }
            }
        }

        Assert.True(tested >= 50, $"Expected >= 50 PartiQL select vectors, tested {tested}");
    }

    [Fact]
    public async Task ResidualScanCeilingPropagatesStrictErrorOriginAsync()
    {
        var backend = new InMemoryBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "ddb-ceiling",
            SchemaMode = SchemaMode.BilingualNative,
            Backend = backend,
        });

        for (int i = 0; i < 6; i++)
        {
            await client.PutItemAsync("Orders", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("P1"),
                ["SK"] = DynamoAttributeValue.FromS($"SK#{i}"),
                ["status"] = DynamoAttributeValue.FromS("open"),
            });
        }

        string? prev = Environment.GetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs);
        Environment.SetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs, "5");
        try
        {
            var scanEx = await Assert.ThrowsAsync<ValidationException>(() =>
                client.ScanAsync(
                    "Orders",
                    "#st = :s",
                    new Dictionary<string, string> { ["#st"] = "status" },
                    new Dictionary<string, DynamoAttributeValue> { [":s"] = DynamoAttributeValue.FromS("open") }));
            Assert.Equal(400, scanEx.HttpStatus);
            Assert.Equal("bridge-semantic-strict", scanEx.ErrorOrigin);

            var unfilteredScanEx = await Assert.ThrowsAsync<ValidationException>(() =>
                client.ScanAsync("Orders"));
            Assert.Equal(400, unfilteredScanEx.HttpStatus);
            Assert.Equal("bridge-semantic-strict", unfilteredScanEx.ErrorOrigin);

            var pqlEx = await Assert.ThrowsAsync<ValidationException>(() =>
                client.ExecutePartiQLAsync("SELECT * FROM \"Orders\" WHERE \"status\" = ?", [DynamoAttributeValue.FromS("open")]));
            Assert.Equal(400, pqlEx.HttpStatus);
            Assert.Equal("bridge-semantic-strict", pqlEx.ErrorOrigin);
        }
        finally
        {
            Environment.SetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs, prev);
        }
    }

    private sealed class PushdownBackend : IDocumentStoreBackend
    {
        public Dictionary<string, Dictionary<string, Dictionary<string, object?>>> Cols { get; } = new(StringComparer.Ordinal);
        public int DocsRead { get; set; }

        public Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default)
        {
            if (Cols.TryGetValue(collection, out var col) && col.TryGetValue(id, out var doc))
                return Task.FromResult<Dictionary<string, object?>?>(new Dictionary<string, object?>(doc, StringComparer.Ordinal));
            return Task.FromResult<Dictionary<string, object?>?>(null);
        }

        public Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default)
        {
            if (!Cols.TryGetValue(collection, out var col)) Cols[collection] = col = new(StringComparer.Ordinal);
            col[id] = new Dictionary<string, object?>(fields, StringComparer.Ordinal);
            return Task.CompletedTask;
        }

        public Task DeleteAsync(string collection, string id, CancellationToken ct = default)
        {
            if (Cols.TryGetValue(collection, out var col)) col.Remove(id);
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<Dictionary<string, object?>>> ListAsync(string collection, CancellationToken ct = default) =>
            throw new InvalidOperationException("Unbounded ListAsync must not be called when ScanRangeAsync is implemented");

        public Task<ScanRangeResult> ScanRangeAsync(
            string collection,
            QueryKeyRange keyRange,
            int? maxReadDocs = null,
            CancellationToken ct = default)
        {
            if (!Cols.TryGetValue(collection, out var col))
                return Task.FromResult(new ScanRangeResult([], false));

            var entries = new List<DocumentEntry>();
            foreach (var (id, doc) in col)
            {
                if (!string.IsNullOrEmpty(keyRange.PrefixId) && !id.StartsWith(keyRange.PrefixId, StringComparison.Ordinal)) continue;
                if (!string.IsNullOrEmpty(keyRange.StartAt) && string.CompareOrdinal(id, keyRange.StartAt) < 0) continue;
                if (!string.IsNullOrEmpty(keyRange.AfterId) && string.CompareOrdinal(id, keyRange.AfterId) <= 0) continue;
                if (!string.IsNullOrEmpty(keyRange.EndAt) && string.CompareOrdinal(id, keyRange.EndAt) > 0) continue;
                if (!string.IsNullOrEmpty(keyRange.EndBefore) && string.CompareOrdinal(id, keyRange.EndBefore) >= 0) continue;
                if (!string.IsNullOrEmpty(keyRange.StartAfter))
                {
                    if (keyRange.Descending && string.CompareOrdinal(id, keyRange.StartAfter) >= 0) continue;
                    if (!keyRange.Descending && string.CompareOrdinal(id, keyRange.StartAfter) <= 0) continue;
                }
                entries.Add(new DocumentEntry(id, new Dictionary<string, object?>(doc, StringComparer.Ordinal)));
            }
            entries.Sort((a, b) =>
            {
                int cmp = string.CompareOrdinal(a.Id, b.Id);
                return keyRange.Descending ? -cmp : cmp;
            });
            bool more = false;
            if (maxReadDocs is > 0 && entries.Count > maxReadDocs.Value)
            {
                more = true;
                entries = entries.Take(maxReadDocs.Value).ToList();
            }
            DocsRead += entries.Count;
            return Task.FromResult(new ScanRangeResult(entries, more));
        }
    }

    [Fact]
    public async Task QueryAndScanPaginationPreFilterLimitAndBoundedPushdown()
    {
        var backend = new PushdownBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "p",
            SchemaMode = SchemaMode.BilingualNative,
            Backend = backend,
        });

        for (int i = 0; i < 50; i++)
        {
            string sk = i.ToString("D3", CultureInfo.InvariantCulture);
            string status = i is 2 or 3 or 5 or 49 ? "keep" : "skip";
            await client.PutItemAsync("Events", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("U1"),
                ["SK"] = DynamoAttributeValue.FromS(sk),
                ["status"] = DynamoAttributeValue.FromS(status),
            });
        }
        for (int i = 0; i < 2; i++)
        {
            await client.PutItemAsync("Events", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("U2"),
                ["SK"] = DynamoAttributeValue.FromS(i.ToString("D3", CultureInfo.InvariantCulture)),
                ["status"] = DynamoAttributeValue.FromS("keep"),
            });
        }

        backend.DocsRead = 0;
        var p1 = await client.QueryAsync(
            "Events",
            keyConditionExpression: "PK = :pk",
            filterExpression: "#s = :keep",
            expressionAttributeNames: new Dictionary<string, string> { ["#s"] = "status" },
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
            {
                [":pk"] = DynamoAttributeValue.FromS("U1"),
                [":keep"] = DynamoAttributeValue.FromS("keep"),
            },
            limit: 2);
        Assert.Equal(0, p1.Count);
        Assert.Empty(p1.Items);
        Assert.Equal(2, p1.ScannedCount);
        Assert.NotNull(p1.LastEvaluatedKey);
        Assert.Equal("U1", p1.LastEvaluatedKey["PK"].S);
        Assert.Equal("001", p1.LastEvaluatedKey["SK"].S);
        Assert.Equal(3, backend.DocsRead);

        var seenSks = new List<string>();
        Dictionary<string, DynamoAttributeValue>? esk = p1.LastEvaluatedKey;
        while (esk is not null)
        {
            var r = await client.QueryAsync(
                "Events",
                keyConditionExpression: "PK = :pk",
                filterExpression: "#s = :keep",
                expressionAttributeNames: new Dictionary<string, string> { ["#s"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":pk"] = DynamoAttributeValue.FromS("U1"),
                    [":keep"] = DynamoAttributeValue.FromS("keep"),
                },
                exclusiveStartKey: esk,
                limit: 2);
            seenSks.AddRange(r.Items.Select(it => it["SK"].S ?? ""));
            esk = r.LastEvaluatedKey;
        }
        Assert.Equal(["002", "003", "005", "049"], seenSks);

        var revSks = new List<string>();
        esk = null;
        while (true)
        {
            var r = await client.QueryAsync(
                "Events",
                keyConditionExpression: "PK = :pk",
                filterExpression: "#s = :keep",
                expressionAttributeNames: new Dictionary<string, string> { ["#s"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":pk"] = DynamoAttributeValue.FromS("U1"),
                    [":keep"] = DynamoAttributeValue.FromS("keep"),
                },
                exclusiveStartKey: esk,
                limit: 5,
                scanIndexForward: false);
            revSks.AddRange(r.Items.Select(it => it["SK"].S ?? ""));
            esk = r.LastEvaluatedKey;
            if (esk is null) break;
        }
        Assert.Equal(["049", "005", "003", "002"], revSks);

        // ScanPageAsync & ScanAsync pre-filter Limit
        backend.DocsRead = 0;
        var sp1 = await client.ScanPageAsync(
            "Events",
            filterExpression: "#s = :keep",
            expressionAttributeNames: new Dictionary<string, string> { ["#s"] = "status" },
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
            {
                [":keep"] = DynamoAttributeValue.FromS("keep"),
            },
            limit: 2);
        Assert.Equal(0, sp1.Count);
        Assert.Equal(2, sp1.ScannedCount);
        Assert.NotNull(sp1.LastEvaluatedKey);
        Assert.Equal("001", sp1.LastEvaluatedKey["SK"].S);
        Assert.Equal(3, backend.DocsRead);

        var legacyScan = await client.ScanAsync(
            "Events",
            filterExpression: "#s = :keep",
            expressionAttributeNames: new Dictionary<string, string> { ["#s"] = "status" },
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
            {
                [":keep"] = DynamoAttributeValue.FromS("keep"),
            },
            limit: 2);
        Assert.Empty(legacyScan);

        string? prev = Environment.GetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs);
        Environment.SetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs, "5");
        try
        {
            backend.DocsRead = 0;
            await Assert.ThrowsAsync<ValidationException>(() => client.ScanPageAsync("Events"));
            Assert.Equal(6, backend.DocsRead);
        }
        finally
        {
            Environment.SetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs, prev);
        }
    }
}

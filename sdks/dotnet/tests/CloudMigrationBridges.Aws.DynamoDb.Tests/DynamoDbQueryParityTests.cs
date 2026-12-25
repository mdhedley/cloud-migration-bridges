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
        var tortureQuerySchema = new Dictionary<string, object?>
        {
            ["name"] = "torture_query",
            ["pk"] = new Dictionary<string, object?> { ["name"] = "pk", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?> { ["name"] = "sk", ["type"] = "S" },
        };
        client.SetTableSchema("torture_query", tortureQuerySchema);

        var byId = new Dictionary<string, Dictionary<string, DynamoAttributeValue>>(StringComparer.Ordinal);
        foreach (var rec in seedDoc.RootElement.GetProperty("records").EnumerateArray())
        {
            var item = SeedRecordToItem(rec);
            string id = item["id"].S!;
            byId[id] = item;
            await backend.SetAsync("torture", id, DynamoDbCodec.ItemToDocumentFields(item));
            await client.PutItemAsync("torture_query", item);
        }

        int testedScan = 0;
        int testedCondition = 0;
        int testedQuery = 0;
        int testedUpdate = 0;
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
                    string expectedErr = exp.TryGetProperty("errorCode", out var ecEl) && ecEl.ValueKind == JsonValueKind.String
                        ? ecEl.GetString() ?? ""
                        : "";
                    if (string.Equals(expectedErr, "ConditionalCheckFailedException", StringComparison.Ordinal))
                    {
                        bool ok = DynamoDbBridgeClient.EvaluateConditionExpression(condExpr, existingItem, names, values);
                        Assert.False(ok, $"[{vid}] expected condition failure, got true");
                    }
                    else
                    {
                        bool failed = false;
                        try
                        {
                            bool ok = DynamoDbBridgeClient.EvaluateConditionExpression(condExpr, existingItem, names, values);
                            Assert.False(ok, $"[{vid}] expected condition failure/error, got true");
                            failed = true;
                        }
                        catch (DynamoDbBridgeException bridgeEx)
                        {
                            Assert.Equal(400, bridgeEx.HttpStatus);
                            Assert.False(string.IsNullOrEmpty(bridgeEx.ErrorCode));
                            failed = true;
                        }
                        Assert.True(failed, $"[{vid}] expected condition failure or DynamoDbBridgeException");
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
            else if (subMode == "query")
            {
                testedQuery++;
                string kcExpr = inp.TryGetProperty("keyConditionExpression", out var kcEl) && kcEl.ValueKind == JsonValueKind.String
                    ? kcEl.GetString()!
                    : (inp.TryGetProperty("expression", out var exEl) && exEl.ValueKind == JsonValueKind.String ? exEl.GetString()! : "");
                string? fltExpr = inp.TryGetProperty("filterExpression", out var feEl) && feEl.ValueKind == JsonValueKind.String
                    ? feEl.GetString()
                    : null;
                bool scanForward = !inp.TryGetProperty("scanIndexForward", out var sifEl) || sifEl.GetBoolean();
                int? limitVal = inp.TryGetProperty("limit", out var limEl) && limEl.ValueKind == JsonValueKind.Number
                    ? limEl.GetInt32()
                    : null;

                if (wantStatus >= 400)
                {
                    await Assert.ThrowsAnyAsync<DynamoDbBridgeException>(() =>
                        client.QueryAsync(
                            "torture_query",
                            keyConditionExpression: kcExpr,
                            filterExpression: fltExpr,
                            expressionAttributeNames: names,
                            expressionAttributeValues: values,
                            limit: limitVal,
                            scanIndexForward: scanForward));
                    continue;
                }

                var page = await client.QueryAsync(
                    "torture_query",
                    keyConditionExpression: kcExpr,
                    filterExpression: fltExpr,
                    expressionAttributeNames: names,
                    expressionAttributeValues: values,
                    limit: limitVal,
                    scanIndexForward: scanForward);
                if (exp.TryGetProperty("matchedIds", out var qMidsEl) && qMidsEl.ValueKind == JsonValueKind.Array)
                {
                    var wantIds = qMidsEl.EnumerateArray().Select(x => x.GetString()!).ToList();
                    var gotIds = page.Items.Select(x => x["id"].S!).ToList();
                    Assert.True(wantIds.SequenceEqual(gotIds), $"[{vid}] query={kcExpr} got={string.Join(",", gotIds)} want={string.Join(",", wantIds)}");
                }
            }
            else if (subMode == "update")
            {
                testedUpdate++;
                string targetId = inp.TryGetProperty("targetId", out var tid) && tid.ValueKind == JsonValueKind.String
                    ? tid.GetString()!
                    : "rec-00";
                var origItem = byId[targetId];
                string updateExpr = inp.TryGetProperty("updateExpression", out var ue) && ue.ValueKind == JsonValueKind.String
                    ? ue.GetString()!
                    : (inp.TryGetProperty("expression", out var ex) && ex.ValueKind == JsonValueKind.String ? ex.GetString()! : "");
                string? condExpr = inp.TryGetProperty("conditionExpression", out var ceEl) && ceEl.ValueKind == JsonValueKind.String
                    ? ceEl.GetString()
                    : null;

                var updBackend = new InMemoryBackend();
                var updClient = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "parity-upd", Backend = updBackend });
                updClient.SetTableSchema("torture_upd", new Dictionary<string, object?>
                {
                    ["name"] = "torture_upd",
                    ["pk"] = new Dictionary<string, object?> { ["name"] = "pk", ["type"] = "S" },
                    ["sk"] = new Dictionary<string, object?> { ["name"] = "sk", ["type"] = "S" },
                });
                await updClient.PutItemAsync("torture_upd", origItem);
                var key = new Dictionary<string, DynamoAttributeValue>
                {
                    ["pk"] = origItem["pk"],
                    ["sk"] = origItem["sk"],
                };

                if (wantStatus >= 400)
                {
                    await Assert.ThrowsAsync<ValidationException>(() =>
                        updClient.UpdateItemAsync(
                            "torture_upd",
                            key,
                            updateExpr,
                            conditionExpression: condExpr,
                            expressionAttributeNames: names,
                            expressionAttributeValues: values));
                    var unchanged = await updClient.GetItemAsync("torture_upd", key);
                    Assert.NotNull(unchanged);
                    AssertItemsEqual(origItem, unchanged!, vid);
                    continue;
                }

                var updated = await updClient.UpdateItemAsync(
                    "torture_upd",
                    key,
                    updateExpr,
                    conditionExpression: condExpr,
                    expressionAttributeNames: names,
                    expressionAttributeValues: values,
                    returnValues: "ALL_NEW");
                Assert.NotNull(updated);

                if (exp.TryGetProperty("result", out var resEl) && resEl.ValueKind == JsonValueKind.Object)
                {
                    var want = SeedRecordToItem(resEl);
                    if (origItem.TryGetValue("count64", out var c64) && !want.ContainsKey("count64"))
                    {
                        Assert.True(updated!.TryGetValue("count64", out var gotC64) && AttributeValuesEqual(c64, gotC64),
                            $"[{vid}] expected count64 to remain unchanged");
                        want["count64"] = c64;
                    }
                    AssertItemsEqual(want, updated!, vid);
                    var persisted = await updClient.GetItemAsync("torture_upd", key);
                    Assert.NotNull(persisted);
                    AssertItemsEqual(want, persisted!, vid);
                }
            }
        }

        Assert.True(testedScan >= 50, $"Expected >= 50 scan vectors, tested {testedScan}");
        Assert.True(testedCondition >= 20, $"Expected >= 20 condition vectors, tested {testedCondition}");
        Assert.Equal(75, testedQuery);
        Assert.Equal(86, testedUpdate);
    }

    private static void AssertItemsEqual(
        IReadOnlyDictionary<string, DynamoAttributeValue> want,
        IReadOnlyDictionary<string, DynamoAttributeValue> got,
        string vid)
    {
        var wantKeys = want.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
        var gotKeys = got.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
        Assert.True(wantKeys.SequenceEqual(gotKeys),
            $"[{vid}] key mismatch: want=[{string.Join(",", wantKeys)}] got=[{string.Join(",", gotKeys)}]");
        foreach (var k in wantKeys)
        {
            Assert.True(AttributeValuesEqual(want[k], got[k]),
                $"[{vid}] attribute '{k}' mismatch: want={JsonSerializer.Serialize(want[k].ToWireMap())} got={JsonSerializer.Serialize(got[k].ToWireMap())}");
        }
    }

    private static bool AttributeValuesEqual(DynamoAttributeValue a, DynamoAttributeValue b)
    {
        if (a.Type != b.Type) return false;
        return a.Type switch
        {
            DynamoAttributeType.S => string.Equals(a.S, b.S, StringComparison.Ordinal),
            DynamoAttributeType.N => string.Equals(
                DynamoDbCodec.EncodeElen(a.N ?? "0"),
                DynamoDbCodec.EncodeElen(b.N ?? "0"),
                StringComparison.Ordinal),
            DynamoAttributeType.B => (a.B ?? []).AsSpan().SequenceEqual(b.B ?? []),
            DynamoAttributeType.Bool => a.Bool == b.Bool,
            DynamoAttributeType.Null => a.Null == b.Null,
            DynamoAttributeType.L => a.L!.Count == b.L!.Count
                && a.L.Zip(b.L, AttributeValuesEqual).All(x => x),
            DynamoAttributeType.M => a.M!.Count == b.M!.Count
                && a.M.All(kv => b.M.TryGetValue(kv.Key, out var bv) && AttributeValuesEqual(kv.Value, bv)),
            DynamoAttributeType.Ss => a.Ss!.OrderBy(x => x, StringComparer.Ordinal)
                .SequenceEqual(b.Ss!.OrderBy(x => x, StringComparer.Ordinal), StringComparer.Ordinal),
            DynamoAttributeType.Ns => a.Ns!.Select(DynamoDbCodec.EncodeElen).OrderBy(x => x, StringComparer.Ordinal)
                .SequenceEqual(b.Ns!.Select(DynamoDbCodec.EncodeElen).OrderBy(x => x, StringComparer.Ordinal), StringComparer.Ordinal),
            DynamoAttributeType.Bs => a.Bs!.Count == b.Bs!.Count
                && a.Bs.All(ab => b.Bs.Any(bb => ab.AsSpan().SequenceEqual(bb))),
            _ => false,
        };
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

    [Fact]
    public async Task QueryAsyncSupXCursorPaginationPreservesAllItemsBaseAndGsiAsync()
    {
        var backend = new PushdownBackend();
        var schema = new Dictionary<string, object?>
        {
            ["name"] = "SupXItems",
            ["pk"] = new Dictionary<string, object?> { ["name"] = "PK", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?> { ["name"] = "SK", ["type"] = "S" },
            ["gsis"] = new Dictionary<string, object?>
            {
                ["by_tag"] = new Dictionary<string, object?>
                {
                    ["name"] = "by_tag",
                    ["isGsi"] = true,
                    ["pk"] = new Dictionary<string, object?> { ["name"] = "tag", ["type"] = "S" },
                    ["sk"] = new Dictionary<string, object?> { ["name"] = "ts", ["type"] = "S" },
                    ["projectionType"] = "ALL",
                },
            },
        };
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "supx-proj",
            Backend = backend,
            TableSchemas = new Dictionary<string, IReadOnlyDictionary<string, object?>> { ["SupXItems"] = schema },
        });

        // 1. Base table: ~x~ -> plain transition with >= limit+1 plain items before cursor
        string[] baseSks = ["a0", "a1", "a1 space", "a2", "a3"];
        foreach (var sk in baseSks)
        {
            await client.PutItemAsync("SupXItems", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("u1"),
                ["SK"] = DynamoAttributeValue.FromS(sk),
            });
        }

        // Plain -> ~x~ transitions with multiple ~x~ items before and after plain cursors
        string[] multiSks = ["a0 space", "a0~tilde", "a1", "a1 space", "a2", "a2 space", "a3"];
        foreach (var sk in multiSks)
        {
            await client.PutItemAsync("SupXItems", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("u2"),
                ["SK"] = DynamoAttributeValue.FromS(sk),
            });
        }

        async Task<List<string>> DrainBaseAsync(string pk, bool forward)
        {
            var collected = new List<string>();
            Dictionary<string, DynamoAttributeValue>? esk = null;
            do
            {
                var page = await client.QueryAsync(
                    "SupXItems",
                    keyConditionExpression: "PK = :pk",
                    expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":pk"] = DynamoAttributeValue.FromS(pk) },
                    exclusiveStartKey: esk,
                    limit: 1,
                    scanIndexForward: forward);
                collected.AddRange(page.Items.Select(i => i["SK"].S!));
                esk = page.LastEvaluatedKey;
            } while (esk is not null);
            return collected;
        }

        Assert.Equal(baseSks, await DrainBaseAsync("u1", forward: true));
        Assert.Equal(Enumerable.Reverse(baseSks).ToArray(), await DrainBaseAsync("u1", forward: false));
        Assert.Equal(multiSks, await DrainBaseAsync("u2", forward: true));
        Assert.Equal(Enumerable.Reverse(multiSks).ToArray(), await DrainBaseAsync("u2", forward: false));

        // 2. GSI: ~x~ -> plain and plain -> ~x~ pagination in forward & reverse
        var gsiRows = new (string Pk, string Sk, string Ts)[]
        {
            ("p00", "s", "t0 space"),
            ("p0", "s", "t0"),
            ("p1", "s", "t1"),
            ("p2", "s", "t1 space"),
            ("p3", "s", "t2"),
        };
        foreach (var (pk, sk, ts) in gsiRows)
        {
            await client.PutItemAsync("SupXItems", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS(pk),
                ["SK"] = DynamoAttributeValue.FromS(sk),
                ["tag"] = DynamoAttributeValue.FromS("hot"),
                ["ts"] = DynamoAttributeValue.FromS(ts),
            });
        }

        async Task<List<string>> DrainGsiAsync(bool forward)
        {
            var collected = new List<string>();
            Dictionary<string, DynamoAttributeValue>? esk = null;
            do
            {
                var page = await client.QueryAsync(
                    "SupXItems",
                    keyConditionExpression: "tag = :t",
                    expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":t"] = DynamoAttributeValue.FromS("hot") },
                    indexName: "by_tag",
                    exclusiveStartKey: esk,
                    limit: 1,
                    scanIndexForward: forward);
                collected.AddRange(page.Items.Select(i => i["PK"].S!));
                esk = page.LastEvaluatedKey;
            } while (esk is not null);
            return collected;
        }

        Assert.Equal(["p0", "p00", "p1", "p2", "p3"], await DrainGsiAsync(forward: true));
        Assert.Equal(["p3", "p2", "p1", "p00", "p0"], await DrainGsiAsync(forward: false));

        // 2b. GSI duplicate sort keys (both plain and ~x~) tie-break cleanly across limit: 1 pages
        var dupGsiRows = new (string Pk, string Sk, string Ts)[]
        {
            ("d1", "s", "t1"),
            ("d2", "s", "t1"),
            ("d3", "s", "t1 space"),
            ("d4", "s", "t1 space"),
            ("d5", "s", "t2"),
        };
        foreach (var (pk, sk, ts) in dupGsiRows)
        {
            await client.PutItemAsync("SupXItems", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS(pk),
                ["SK"] = DynamoAttributeValue.FromS(sk),
                ["tag"] = DynamoAttributeValue.FromS("dup"),
                ["ts"] = DynamoAttributeValue.FromS(ts),
            });
        }
        async Task<List<string>> DrainDupGsiAsync(bool forward)
        {
            var collected = new List<string>();
            Dictionary<string, DynamoAttributeValue>? esk = null;
            do
            {
                var page = await client.QueryAsync(
                    "SupXItems",
                    keyConditionExpression: "tag = :t",
                    expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":t"] = DynamoAttributeValue.FromS("dup") },
                    indexName: "by_tag",
                    exclusiveStartKey: esk,
                    limit: 1,
                    scanIndexForward: forward);
                collected.AddRange(page.Items.Select(i => i["PK"].S!));
                esk = page.LastEvaluatedKey;
            } while (esk is not null);
            return collected;
        }
        Assert.Equal(["d1", "d2", "d3", "d4", "d5"], await DrainDupGsiAsync(forward: true));
        Assert.Equal(["d5", "d4", "d3", "d2", "d1"], await DrainDupGsiAsync(forward: false));

        // 3. Residual scan ceiling is still enforced during ~x~ cursor pagination
        string? prev = Environment.GetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs);
        Environment.SetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs, "4");
        try
        {
            await Assert.ThrowsAsync<ValidationException>(() => client.QueryAsync(
                "SupXItems",
                keyConditionExpression: "PK = :pk",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":pk"] = DynamoAttributeValue.FromS("u2") },
                exclusiveStartKey: new Dictionary<string, DynamoAttributeValue>
                {
                    ["PK"] = DynamoAttributeValue.FromS("u2"),
                    ["SK"] = DynamoAttributeValue.FromS("a1 space"),
                },
                limit: 1));
        }
        finally
        {
            Environment.SetEnvironmentVariable(BridgeQueryKernel.EnvMaxResidualScanDocs, prev);
        }
    }

    [Fact]
    public async Task ExecutePartiQLWithRegisteredSchemaReturnsPlainAndSupXSortKeysAsync()
    {
        var backend = new PushdownBackend();
        var schema = new Dictionary<string, object?>
        {
            ["name"] = "PqlSk",
            ["pk"] = new Dictionary<string, object?> { ["name"] = "PK", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?> { ["name"] = "SK", ["type"] = "S" },
            ["gsis"] = new Dictionary<string, object?>
            {
                ["by_tag"] = new Dictionary<string, object?>
                {
                    ["name"] = "by_tag",
                    ["isGsi"] = true,
                    ["pk"] = new Dictionary<string, object?> { ["name"] = "tag", ["type"] = "S" },
                    ["sk"] = new Dictionary<string, object?> { ["name"] = "ts", ["type"] = "S" },
                    ["projectionType"] = "ALL",
                },
            },
        };
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "pql-supx",
            Backend = backend,
            TableSchemas = new Dictionary<string, IReadOnlyDictionary<string, object?>> { ["PqlSk"] = schema },
        });

        await client.PutItemAsync("PqlSk", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("u1"),
            ["SK"] = DynamoAttributeValue.FromS("plain"),
            ["tag"] = DynamoAttributeValue.FromS("g1"),
            ["ts"] = DynamoAttributeValue.FromS("t_plain"),
        });
        await client.PutItemAsync("PqlSk", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("u1"),
            ["SK"] = DynamoAttributeValue.FromS("with space"),
            ["tag"] = DynamoAttributeValue.FromS("g1"),
            ["ts"] = DynamoAttributeValue.FromS("t space"),
        });

        var baseRes = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ?",
            [DynamoAttributeValue.FromS("u1")]);
        var baseSks = baseRes.Select(i => i["SK"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray();
        Assert.Equal(["plain", "with space"], baseSks);

        var gsiRes = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\".\"by_tag\" WHERE \"tag\" = ?",
            [DynamoAttributeValue.FromS("g1")]);
        var gsiTs = gsiRes.Select(i => i["ts"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray();
        Assert.Equal(["t space", "t_plain"], gsiTs);
    }

    [Fact]
    public async Task QueryAsyncWithoutSchemaOrders38DigitAndScientificNumberSortKeysViaElenAsync()
    {
        var backend = new PushdownBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "num-sk",
            Backend = backend,
        });

        // 38-digit sort keys (overflow decimal.Parse)
        string n38A = "99999999999999999999999999999999999998";
        string n38B = "99999999999999999999999999999999999999";
        await client.PutItemAsync("NoSchemaNumSk", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("p1"),
            ["SK"] = DynamoAttributeValue.FromN(n38B),
        });
        await client.PutItemAsync("NoSchemaNumSk", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("p1"),
            ["SK"] = DynamoAttributeValue.FromN(n38A),
        });

        var bigRes = await client.QueryAsync(
            "NoSchemaNumSk",
            keyConditionExpression: "PK = :pk",
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":pk"] = DynamoAttributeValue.FromS("p1") });
        Assert.Equal([n38A, n38B], bigRes.Items.Select(i => i["SK"].N!).ToArray());

        // Scientific-notation sort keys (fail decimal.Parse FormatException)
        string[] sciInput = ["2e5", "-1e5", "0", "1e5"];
        foreach (var n in sciInput)
        {
            await client.PutItemAsync("NoSchemaSciSk", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("p2"),
                ["SK"] = DynamoAttributeValue.FromN(n),
            });
        }

        var sciFwd = await client.QueryAsync(
            "NoSchemaSciSk",
            keyConditionExpression: "PK = :pk",
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":pk"] = DynamoAttributeValue.FromS("p2") });
        Assert.Equal(["-1e5", "0", "1e5", "2e5"], sciFwd.Items.Select(i => i["SK"].N!).ToArray());

        var sciRev = await client.QueryAsync(
            "NoSchemaSciSk",
            keyConditionExpression: "PK = :pk",
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":pk"] = DynamoAttributeValue.FromS("p2") },
            scanIndexForward: false);
        Assert.Equal(["2e5", "1e5", "0", "-1e5"], sciRev.Items.Select(i => i["SK"].N!).ToArray());

        // Paginated limit: 1 over scientific-notation N sort keys without explicit schema
        var pagedSci = new List<string>();
        Dictionary<string, DynamoAttributeValue>? sciEsk = null;
        do
        {
            var page = await client.QueryAsync(
                "NoSchemaSciSk",
                keyConditionExpression: "PK = :pk",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":pk"] = DynamoAttributeValue.FromS("p2") },
                exclusiveStartKey: sciEsk,
                limit: 1);
            pagedSci.AddRange(page.Items.Select(i => i["SK"].N!));
            sciEsk = page.LastEvaluatedKey;
        } while (sciEsk is not null);
        Assert.Equal(["-1e5", "0", "1e5", "2e5"], pagedSci);
    }

    [Fact]
    public async Task EmptyConditionExpressionHandledConsistentlyAcrossWriteOperationsAsync()
    {
        var backend = new PushdownBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "cond-empty",
            Backend = backend,
        });

        var item = new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("C1"),
            ["SK"] = DynamoAttributeValue.FromS("S1"),
            ["v"] = DynamoAttributeValue.FromS("a"),
        };
        var key = new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("C1"),
            ["SK"] = DynamoAttributeValue.FromS("S1"),
        };

        await client.PutItemAsync("CondEmpty", item, conditionExpression: "");
        var updated = await client.UpdateItemAsync(
            "CondEmpty",
            key,
            "SET v = :v",
            conditionExpression: "",
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("b") },
            returnValues: "ALL_NEW");
        Assert.Equal("b", updated!["v"].S);

        await client.TransactWritePutsAsync([new TransactPutRequest("CondEmpty", item, ConditionExpression: "")]);
        await client.DeleteItemAsync("CondEmpty", key, conditionExpression: "");
        Assert.Null(await client.GetItemAsync("CondEmpty", key));
    }

    private sealed class FirestoreStyleHasMoreFalseBackend : IDocumentStoreBackend
    {
        private readonly PushdownBackend _inner = new();

        public Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default) =>
            _inner.GetAsync(collection, id, ct);

        public Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default) =>
            _inner.SetAsync(collection, id, fields, ct);

        public Task DeleteAsync(string collection, string id, CancellationToken ct = default) =>
            _inner.DeleteAsync(collection, id, ct);

        public async Task<ScanRangeResult> ScanRangeAsync(
            string collection,
            QueryKeyRange keyRange,
            int? maxReadDocs = null,
            CancellationToken ct = default)
        {
            var res = await _inner.ScanRangeAsync(collection, keyRange, maxReadDocs, ct).ConfigureAwait(false);
            return new ScanRangeResult(res.Docs, false);
        }
    }

    [Fact]
    public async Task QueryAsyncSupXRangePredicatesBaseAndGsiAsync()
    {
        IDocumentStoreBackend[] backends = [new PushdownBackend(), new FirestoreStyleHasMoreFalseBackend()];
        var schema = new Dictionary<string, object?>
        {
            ["name"] = "SupXRange",
            ["pk"] = new Dictionary<string, object?> { ["name"] = "PK", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?> { ["name"] = "SK", ["type"] = "S" },
            ["gsis"] = new Dictionary<string, object?>
            {
                ["by_tag"] = new Dictionary<string, object?>
                {
                    ["name"] = "by_tag",
                    ["isGsi"] = true,
                    ["pk"] = new Dictionary<string, object?> { ["name"] = "tag", ["type"] = "S" },
                    ["sk"] = new Dictionary<string, object?> { ["name"] = "ts", ["type"] = "S" },
                    ["projectionType"] = "ALL",
                },
            },
        };

        string[] allSks = ["a0", "a1", "a1 space", "a2", "a2 space", "a3", "z0 space"];

        foreach (var backend in backends)
        {
            var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
            {
                ProjectId = "supx-range",
                Backend = backend,
                TableSchemas = new Dictionary<string, IReadOnlyDictionary<string, object?>> { ["SupXRange"] = schema },
            });

            for (int i = 0; i < allSks.Length; i++)
            {
                await client.PutItemAsync("SupXRange", new Dictionary<string, DynamoAttributeValue>
                {
                    ["PK"] = DynamoAttributeValue.FromS("u1"),
                    ["SK"] = DynamoAttributeValue.FromS(allSks[i]),
                    ["tag"] = DynamoAttributeValue.FromS("hot"),
                    ["ts"] = DynamoAttributeValue.FromS(allSks[i]),
                });
                await client.PutItemAsync("SupXRange", new Dictionary<string, DynamoAttributeValue>
                {
                    ["PK"] = DynamoAttributeValue.FromS($"p{i}"),
                    ["SK"] = DynamoAttributeValue.FromS("s"),
                    ["tag"] = DynamoAttributeValue.FromS("hot tag"),
                    ["ts"] = DynamoAttributeValue.FromS(allSks[i]),
                });
            }

            async Task<List<string>> RunQueryAsync(
                string kce,
                Dictionary<string, DynamoAttributeValue> vals,
                string? indexName,
                string skAttr,
                bool forward,
                int? limit)
            {
                if (!limit.HasValue)
                {
                    var page = await client.QueryAsync(
                        "SupXRange",
                        keyConditionExpression: kce,
                        expressionAttributeValues: vals,
                        indexName: indexName,
                        scanIndexForward: forward);
                    return page.Items.Select(i => i[skAttr].S!).ToList();
                }

                var collected = new List<string>();
                Dictionary<string, DynamoAttributeValue>? esk = null;
                do
                {
                    var page = await client.QueryAsync(
                        "SupXRange",
                        keyConditionExpression: kce,
                        expressionAttributeValues: vals,
                        indexName: indexName,
                        exclusiveStartKey: esk,
                        limit: limit,
                        scanIndexForward: forward);
                    collected.AddRange(page.Items.Select(i => i[skAttr].S!));
                    esk = page.LastEvaluatedKey;
                } while (esk is not null);
                return collected;
            }

            var cases = new (string OpLabel, string BaseKce, string GsiKce, Dictionary<string, DynamoAttributeValue> ExtraVals, string[] WantFwd)[]
            {
                (
                    "begins_with",
                    "PK = :pk AND begins_with(SK, :v1)",
                    "tag = :pk AND begins_with(ts, :v1)",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a") },
                    ["a0", "a1", "a1 space", "a2", "a2 space", "a3"]
                ),
                (
                    "lt",
                    "PK = :pk AND SK < :v1",
                    "tag = :pk AND ts < :v1",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a2") },
                    ["a0", "a1", "a1 space"]
                ),
                (
                    "le",
                    "PK = :pk AND SK <= :v1",
                    "tag = :pk AND ts <= :v1",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a2") },
                    ["a0", "a1", "a1 space", "a2"]
                ),
                (
                    "between",
                    "PK = :pk AND SK BETWEEN :v1 AND :v2",
                    "tag = :pk AND ts BETWEEN :v1 AND :v2",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a0"), [":v2"] = DynamoAttributeValue.FromS("a2") },
                    ["a0", "a1", "a1 space", "a2"]
                ),
                (
                    "gt",
                    "PK = :pk AND SK > :v1",
                    "tag = :pk AND ts > :v1",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a1") },
                    ["a1 space", "a2", "a2 space", "a3", "z0 space"]
                ),
                (
                    "ge",
                    "PK = :pk AND SK >= :v1",
                    "tag = :pk AND ts >= :v1",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a1") },
                    ["a1", "a1 space", "a2", "a2 space", "a3", "z0 space"]
                ),
                (
                    "eq_plain",
                    "PK = :pk AND SK = :v1",
                    "tag = :pk AND ts = :v1",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a1") },
                    ["a1"]
                ),
                (
                    "eq_supx",
                    "PK = :pk AND SK = :v1",
                    "tag = :pk AND ts = :v1",
                    new() { [":v1"] = DynamoAttributeValue.FromS("a1 space") },
                    ["a1 space"]
                ),
            };

            foreach (var c in cases)
            {
                var baseVals = new Dictionary<string, DynamoAttributeValue>(c.ExtraVals) { [":pk"] = DynamoAttributeValue.FromS("u1") };
                var gsiVals = new Dictionary<string, DynamoAttributeValue>(c.ExtraVals) { [":pk"] = DynamoAttributeValue.FromS("hot tag") };
                var wantRev = Enumerable.Reverse(c.WantFwd).ToArray();

                foreach (int? lim in new int?[] { null, 1 })
                {
                    Assert.Equal(c.WantFwd, await RunQueryAsync(c.BaseKce, baseVals, null, "SK", forward: true, lim));
                    Assert.Equal(wantRev, await RunQueryAsync(c.BaseKce, baseVals, null, "SK", forward: false, lim));
                    Assert.Equal(c.WantFwd, await RunQueryAsync(c.GsiKce, gsiVals, "by_tag", "ts", forward: true, lim));
                    Assert.Equal(wantRev, await RunQueryAsync(c.GsiKce, gsiVals, "by_tag", "ts", forward: false, lim));
                }
            }
        }
    }

    [Fact]
    public async Task ExecutePartiQLSupXRangePredicatesFromKeywordAndOrderByAsync()
    {
        var backend = new PushdownBackend();
        var schema = new Dictionary<string, object?>
        {
            ["name"] = "PqlSk",
            ["pk"] = new Dictionary<string, object?> { ["name"] = "PK", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?> { ["name"] = "SK", ["type"] = "S" },
            ["gsis"] = new Dictionary<string, object?>
            {
                ["by_tag"] = new Dictionary<string, object?>
                {
                    ["name"] = "by_tag",
                    ["isGsi"] = true,
                    ["pk"] = new Dictionary<string, object?> { ["name"] = "tag", ["type"] = "S" },
                    ["sk"] = new Dictionary<string, object?> { ["name"] = "ts", ["type"] = "S" },
                    ["projectionType"] = "ALL",
                },
            },
        };
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "pql-range",
            Backend = backend,
            TableSchemas = new Dictionary<string, IReadOnlyDictionary<string, object?>> { ["PqlSk"] = schema },
        });

        string[] allSks = ["a0", "a1", "a1 space", "a2", "a2 space", "a3", "z0 space"];
        foreach (var sk in allSks)
        {
            await client.PutItemAsync("PqlSk", new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("u1"),
                ["SK"] = DynamoAttributeValue.FromS(sk),
                ["tag"] = DynamoAttributeValue.FromS("hot"),
                ["ts"] = DynamoAttributeValue.FromS(sk),
                ["from_col"] = DynamoAttributeValue.FromS("v"),
            });
        }

        // Base table range predicates with ~x~
        var bw = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ? AND begins_with(\"SK\", 'a')",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(["a0", "a1", "a1 space", "a2", "a2 space", "a3"], bw.Select(i => i["SK"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray());

        var lt = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ? AND \"SK\" < 'a2'",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(["a0", "a1", "a1 space"], lt.Select(i => i["SK"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray());

        var le = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ? AND \"SK\" <= 'a2'",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(["a0", "a1", "a1 space", "a2"], le.Select(i => i["SK"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray());

        var bet = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ? AND \"SK\" BETWEEN 'a0' AND 'a2'",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(["a0", "a1", "a1 space", "a2"], bet.Select(i => i["SK"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray());

        // GSI range predicates with ~x~
        var gsiBw = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\".\"by_tag\" WHERE \"tag\" = ? AND begins_with(\"ts\", 'a')",
            [DynamoAttributeValue.FromS("hot")]);
        Assert.Equal(["a0", "a1", "a1 space", "a2", "a2 space", "a3"], gsiBw.Select(i => i["ts"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray());

        var gsiLt = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\".\"by_tag\" WHERE \"tag\" = ? AND \"ts\" < 'a2'",
            [DynamoAttributeValue.FromS("hot")]);
        Assert.Equal(["a0", "a1", "a1 space"], gsiLt.Select(i => i["ts"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray());

        var gsiBet = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\".\"by_tag\" WHERE \"tag\" = ? AND \"ts\" BETWEEN 'a0' AND 'a2'",
            [DynamoAttributeValue.FromS("hot")]);
        Assert.Equal(["a0", "a1", "a1 space", "a2"], gsiBet.Select(i => i["ts"].S!).OrderBy(s => s, StringComparer.Ordinal).ToArray());

        // ExtractPartiQLTableName must ignore "from" inside quoted/unquoted column names or string literals
        var fromColQuoted = await client.ExecutePartiQLAsync(
            "SELECT \"from_col\", \"SK\" FROM \"PqlSk\" WHERE \"PK\" = ?",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(allSks.Length, fromColQuoted.Count);

        var fromLiteral = await client.ExecutePartiQLAsync(
            "SELECT \"from\", \"SK\" FROM \"PqlSk\" WHERE \"PK\" = ? AND \"from_col\" <> 'from here'",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(allSks.Length, fromLiteral.Count);

        var fromColUnquoted = await client.ExecutePartiQLAsync(
            "SELECT from_col, \"SK\" FROM \"PqlSk\" WHERE \"PK\" = ?",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(allSks.Length, fromColUnquoted.Count);

        // ORDER BY ASC / DESC
        var asc = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ? ORDER BY \"SK\" ASC",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(allSks, asc.Select(i => i["SK"].S!).ToArray());

        var desc = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ? ORDER BY \"SK\" DESC",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(Enumerable.Reverse(allSks).ToArray(), desc.Select(i => i["SK"].S!).ToArray());

        var ltDesc = await client.ExecutePartiQLAsync(
            "SELECT * FROM \"PqlSk\" WHERE \"PK\" = ? AND \"SK\" < 'a2' ORDER BY \"SK\" DESC",
            [DynamoAttributeValue.FromS("u1")]);
        Assert.Equal(["a1 space", "a1", "a0"], ltDesc.Select(i => i["SK"].S!).ToArray());
    }

    [Fact]
    public void DynamoDbCodecEncodeElenRejectsOverflowingExponentsWithValidationException()
    {
        Assert.Throws<ValidationException>(() => DynamoDbCodec.EncodeElen("1e999999999999"));
        Assert.Throws<ValidationException>(() => DynamoDbCodec.EncodeElen("1e-999999999999"));
        Assert.Throws<ValidationException>(() => DynamoDbCodec.EncodeElen("1e-2147483648"));
        Assert.Throws<ValidationException>(() => DynamoDbCodec.EncodeElen("1e10001"));
    }
}

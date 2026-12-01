using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;
using Grpc.Core;
using Xunit;

namespace CloudMigrationBridges.Aws.DynamoDb.Tests;

public class DynamoDbBridgeClientTests
{
    private sealed class InMemoryBackend : IDocumentStoreBackend
    {
        public Dictionary<string, Dictionary<string, Dictionary<string, object?>>> Cols { get; } = new();
        public List<string> RecordedReasons { get; } = new();

        public Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default)
        {
            if (!string.IsNullOrEmpty(DynamoDbBridgeClient.CurrentRequestReason))
                RecordedReasons.Add(DynamoDbBridgeClient.CurrentRequestReason);
            if (Cols.TryGetValue(collection, out var col) && col.TryGetValue(id, out var doc))
                return Task.FromResult<Dictionary<string, object?>?>(new Dictionary<string, object?>(doc));
            return Task.FromResult<Dictionary<string, object?>?>(null);
        }

        public Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default)
        {
            if (!string.IsNullOrEmpty(DynamoDbBridgeClient.CurrentRequestReason))
                RecordedReasons.Add(DynamoDbBridgeClient.CurrentRequestReason);
            if (!Cols.TryGetValue(collection, out var col)) Cols[collection] = col = new();
            col[id] = new Dictionary<string, object?>(fields);
            return Task.CompletedTask;
        }

        public Task DeleteAsync(string collection, string id, CancellationToken ct = default)
        {
            if (!string.IsNullOrEmpty(DynamoDbBridgeClient.CurrentRequestReason))
                RecordedReasons.Add(DynamoDbBridgeClient.CurrentRequestReason);
            if (Cols.TryGetValue(collection, out var col)) col.Remove(id);
            return Task.CompletedTask;
        }

        public async Task<T> RunTransactionAsync<T>(Func<ITxContext, Task<T>> fn, CancellationToken ct = default)
        {
            var pending = new List<Func<Task>>();
            var tx = new MemTx(this, pending, ct);
            var res = await fn(tx);
            foreach (var op in pending) await op();
            return res;
        }

        private sealed class MemTx(InMemoryBackend owner, List<Func<Task>> pending, CancellationToken outerCt) : ITxContext
        {
            public Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default) =>
                owner.GetAsync(collection, id, ct == default ? outerCt : ct);

            public void Set(string collection, string id, Dictionary<string, object?> fields) =>
                pending.Add(() => owner.SetAsync(collection, id, fields, outerCt));

            public void Delete(string collection, string id) =>
                pending.Add(() => owner.DeleteAsync(collection, id, outerCt));
        }
    }

    [Fact]
    public void NativeFirestoreDbInstantiatedOfflineAndCallSettingsPropagatesReason()
    {
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "test-proj" });
        var fs = client.Native<FirestoreDb>();
        Assert.Equal("test-proj", fs.ProjectId);
        Assert.Equal(SchemaMode.BilingualNative, client.SchemaMode);

        const string secret = "dotnet-oidc-secret-token";
        var actor = new AuditActor { Actor = "alice@corp.com", OidcToken = secret };
        Assert.DoesNotContain(secret, actor.ToString());
        Assert.DoesNotContain(secret, System.Text.Json.JsonSerializer.Serialize(actor));

        var cs = DynamoDbBridgeClient.CreateAuditCallSettings();
        var md = new Metadata();
        using (client.WithAuditActor(actor))
        {
            var headers = client.BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "dynamodb.GetItem", Table = "Orders" });
            Assert.Contains("actor=alice@corp.com", headers.RequestReason);
            Assert.DoesNotContain(secret, headers.RequestReason);
            cs.HeaderMutation?.Invoke(md);
        }
    }

    [Fact]
    public async Task Stage1Stage2BilingualParityAndDocKeys()
    {
        Assert.Equal("CUST#1", DynamoDbCodec.EncodeDocKeyComponent("CUST#1"));
        Assert.Equal("user:a@b-1_2.3", DynamoDbCodec.EncodeDocKeyComponent("user:a@b-1_2.3"));
        Assert.Equal("~b64u~Lg", DynamoDbCodec.EncodeDocKeyComponent("."));
        Assert.Equal("~b64u~Li4", DynamoDbCodec.EncodeDocKeyComponent(".."));
        Assert.Equal("~b64u~X19wcm90b19f", DynamoDbCodec.EncodeDocKeyComponent("__proto__"));
        Assert.Equal("~b64u~YS9i", DynamoDbCodec.EncodeDocKeyComponent("a/b"));
        Assert.Equal("~b64u~eH55", DynamoDbCodec.EncodeDocKeyComponent("x~y"));
        Assert.StartsWith("~b64u~", DynamoDbCodec.EncodeDocKeyComponent(new string('x', 257)));

        Assert.Equal("ORD#1", DynamoDbCodec.EncodeOrderedStringKey("ORD#1"));
        Assert.Equal("~x~612f62", DynamoDbCodec.EncodeOrderedStringKey("a/b"));
        Assert.Equal("~x~2e2e", DynamoDbCodec.EncodeOrderedStringKey(".."));

        var backend = new InMemoryBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "p", Backend = backend });
        await client.PutItemAsync("BinKeys", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromB([0xDE, 0xAD, 0xBE, 0xEF]),
            ["v"] = DynamoAttributeValue.FromS("ok"),
        });
        Assert.True(backend.Cols["BinKeys"].ContainsKey("deadbeef"));

        var item = new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("ORD#1"),
            ["SK"] = DynamoAttributeValue.FromS("META"),
            ["n"] = DynamoAttributeValue.FromN("-42.5"),
            ["big"] = DynamoAttributeValue.FromN("10000000000000000000000000000000000001"),
            ["trail"] = DynamoAttributeValue.FromN("1.230"),
            ["b"] = DynamoAttributeValue.FromB([0xDE, 0xAD]),
            ["flag"] = DynamoAttributeValue.FromBool(true),
            ["nil"] = DynamoAttributeValue.FromNull(true),
            ["lst"] = DynamoAttributeValue.FromL([
                DynamoAttributeValue.FromS("a"),
                DynamoAttributeValue.FromN("1.230"),
                DynamoAttributeValue.FromSs(["y", "x"]),
            ]),
            ["mp"] = DynamoAttributeValue.FromM(new Dictionary<string, DynamoAttributeValue>
            {
                ["k"] = DynamoAttributeValue.FromBool(false),
                ["sub"] = DynamoAttributeValue.FromN("9999999999999999999999"),
            }),
            ["ss"] = DynamoAttributeValue.FromSs(["b", "a"]),
            ["ns"] = DynamoAttributeValue.FromNs(["10", "2.5", "10000000000000000000000000000000000001"]),
            ["bs"] = DynamoAttributeValue.FromBs(["z"u8.ToArray()]),
        };

        var nativeFields = DynamoDbCodec.ItemToDocumentFields(item, SchemaMode.BilingualNative);
        Assert.Equal("ORD#1", nativeFields["PK"]);
        Assert.Equal(-42.5d, nativeFields["n"]);
        Assert.False(nativeFields.ContainsKey(DynamoDbCodec.StrictRawField));
        var meta = Assert.IsType<Dictionary<string, object>>(nativeFields[DynamoDbCodec.DdbMetaField]);
        Assert.True(meta.ContainsKey("sets"));
        Assert.True(meta.ContainsKey("big_nums"));
        Assert.True(meta.ContainsKey("ns_exact"));
        var bigNums = Assert.IsType<Dictionary<string, string>>(meta["big_nums"]);
        Assert.Equal("1.230", bigNums["trail"]);
        Assert.Equal("1.230", bigNums["lst[1]"]);
        Assert.Equal("9999999999999999999999", bigNums["mp.sub"]);

        var back = DynamoDbCodec.DocumentFieldsToItem(nativeFields);
        Assert.Equal("-42.5", back["n"].N);
        Assert.Equal("10000000000000000000000000000000000001", back["big"].N);
        Assert.Equal("1.230", back["trail"].N);
        Assert.Equal(["a", "b"], back["ss"].Ss);

        var strictFields = DynamoDbCodec.ItemToDocumentFields(item, SchemaMode.StrictEnvelope);
        Assert.IsType<string>(strictFields[DynamoDbCodec.StrictRawField]);
        var strictBack = DynamoDbCodec.DocumentFieldsToItem(strictFields);
        Assert.True(strictBack["nil"].Null);
    }

    [Fact]
    public void ElenOrderingAndValidationErrors()
    {
        var nums = new[]
        {
            "-100", "-2.5", "0", "0.5", "9", "100",
            "10000000000000000000000000000000000000",
            "10000000000000000000000000000000000001",
        };
        var encoded = nums.Select(DynamoDbCodec.EncodeElen).ToList();
        var sorted = encoded.OrderBy(x => x, StringComparer.Ordinal).ToList();
        Assert.Equal(sorted, encoded);
        Assert.NotEqual(encoded[6], encoded[7]);

        Assert.Throws<ValidationException>(() => DynamoDbCodec.EncodeElen("100000000000000000000000000000000000001"));
        Assert.Throws<ValidationException>(() => DynamoAttributeValue.FromSs([]));
        Assert.Throws<ValidationException>(() => DynamoAttributeValue.FromNull(false));
        Assert.Throws<ValidationException>(() =>
            DynamoDbCodec.ValidateItemSize(new Dictionary<string, DynamoAttributeValue>
            {
                ["big"] = DynamoAttributeValue.FromS(new string('x', DynamoDbCodec.MaxDynamoDbItemBytes + 1)),
            }));
    }

    [Fact]
    public async Task CrudAtomicTransactionsAuditReasonAndRedaction()
    {
        var backend = new InMemoryBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "p", Backend = backend });
        const string secret = "dotnet-jwt-secret";
        using var _ = client.WithAuditActor(new AuditActor { Actor = "alice@corp.com", Reason = "dotnet-test", OidcToken = secret });
        Assert.Equal("alice@corp.com", client.EffectiveAuditActor?.Actor);

        await Assert.ThrowsAsync<ValidationException>(() => client.PutItemAsync("Orders", new Dictionary<string, DynamoAttributeValue>()));

        await client.PutItemAsync("Orders", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("C1"),
            ["SK"] = DynamoAttributeValue.FromS("O1"),
        });
        Assert.True(backend.Cols["Orders"].ContainsKey("C1#~#O1"));
        Assert.Contains(backend.RecordedReasons, r => r.Contains("actor=alice@corp.com"));
        Assert.DoesNotContain(backend.RecordedReasons, r => r.Contains(secret));

        var got = await client.GetItemAsync("Orders", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("C1"),
            ["SK"] = DynamoAttributeValue.FromS("O1"),
        });
        Assert.Equal("C1", got!["PK"].S);

        await Assert.ThrowsAsync<ConditionalCheckFailedException>(() => client.PutItemAsync(
            "Orders",
            new Dictionary<string, DynamoAttributeValue> { ["PK"] = DynamoAttributeValue.FromS("C1"), ["SK"] = DynamoAttributeValue.FromS("O1") },
            "attribute_not_exists(PK)"));

        // Atomic rollback check: item 0 must not commit if item 1 fails condition
        await Assert.ThrowsAsync<TransactionCanceledException>(() => client.TransactWritePutsAsync(
        [
            new TransactPutRequest("Orders", new Dictionary<string, DynamoAttributeValue> { ["PK"] = DynamoAttributeValue.FromS("TXROLL"), ["SK"] = DynamoAttributeValue.FromS("1") }),
            new TransactPutRequest("Orders", new Dictionary<string, DynamoAttributeValue> { ["PK"] = DynamoAttributeValue.FromS("C1"), ["SK"] = DynamoAttributeValue.FromS("O1") }, "attribute_not_exists(PK)"),
        ]));
        Assert.False(backend.Cols["Orders"].ContainsKey("TXROLL#~#1"));

        var puts = new[] { new TransactPutRequest("Orders", new Dictionary<string, DynamoAttributeValue> { ["PK"] = DynamoAttributeValue.FromS("TX1") }, "attribute_not_exists(PK)") };
        await client.TransactWritePutsAsync(puts, "tok-1");
        await client.TransactWritePutsAsync(puts, "tok-1");
        await Assert.ThrowsAsync<IdempotentParameterMismatchException>(() => client.TransactWritePutsAsync(
            [new TransactPutRequest("Orders", new Dictionary<string, DynamoAttributeValue> { ["PK"] = DynamoAttributeValue.FromS("TX2") })],
            "tok-1"));
        var txErr = await Assert.ThrowsAsync<TransactionCanceledException>(() => client.TransactWritePutsAsync(puts));
        Assert.Equal("ConditionalCheckFailed", txErr.CancellationReasons[0].Code);
    }
}

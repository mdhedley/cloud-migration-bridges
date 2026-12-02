using System.Net;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;
using Grpc.Core;
using Microsoft.Azure.Cosmos;
using Xunit;
using CosmosClient = Microsoft.Azure.Cosmos.CosmosClient;
using CosmosException = Microsoft.Azure.Cosmos.CosmosException;
using SdkPatchOperation = Microsoft.Azure.Cosmos.PatchOperation;

namespace CloudMigrationBridges.Azure.Cosmos.Tests;

public class CosmosBridgeClientTests
{
    private sealed class InMemoryBackend : ICosmosDocumentStoreBackend
    {
        public Dictionary<string, Dictionary<string, CosmosStoredDoc>> Cols { get; } = new();
        public List<string> RecordedReasons { get; } = new();
        private long _clockNs = 1_700_000_000_000_000_000L;

        public Task<CosmosStoredDoc?> GetAsync(string collection, string id, CancellationToken ct = default)
        {
            if (!string.IsNullOrEmpty(CosmosBridgeClient.CurrentRequestReason))
                RecordedReasons.Add(CosmosBridgeClient.CurrentRequestReason);
            if (Cols.TryGetValue(collection, out var col) && col.TryGetValue(id, out var doc))
                return Task.FromResult<CosmosStoredDoc?>(new CosmosStoredDoc(
                    (Dictionary<string, object?>)CosmosCodec.DeepClone(doc.Fields)!, doc.UpdateTimeNs, id));
            return Task.FromResult<CosmosStoredDoc?>(null);
        }

        public Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default)
        {
            if (!string.IsNullOrEmpty(CosmosBridgeClient.CurrentRequestReason))
                RecordedReasons.Add(CosmosBridgeClient.CurrentRequestReason);
            if (!Cols.TryGetValue(collection, out var col)) Cols[collection] = col = new();
            _clockNs += 1_234_500L;
            col[id] = new CosmosStoredDoc((Dictionary<string, object?>)CosmosCodec.DeepClone(fields)!, _clockNs, id);
            return Task.CompletedTask;
        }

        public Task DeleteAsync(string collection, string id, CancellationToken ct = default)
        {
            if (!string.IsNullOrEmpty(CosmosBridgeClient.CurrentRequestReason))
                RecordedReasons.Add(CosmosBridgeClient.CurrentRequestReason);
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

        public async Task<T> RunTransactionAsync<T>(Func<ICosmosTxContext, Task<T>> fn, CancellationToken ct = default)
        {
            var pending = new List<Func<Task>>();
            var tx = new MemTx(this, pending, ct);
            var res = await fn(tx);
            foreach (var op in pending) await op();
            return res;
        }

        private sealed class MemTx(InMemoryBackend owner, List<Func<Task>> pending, CancellationToken outerCt) : ICosmosTxContext
        {
            public Task<CosmosStoredDoc?> GetAsync(string collection, string id, CancellationToken ct = default) =>
                owner.GetAsync(collection, id, ct == default ? outerCt : ct);

            public void Set(string collection, string id, Dictionary<string, object?> fields) =>
                pending.Add(() => owner.SetAsync(collection, id, fields, outerCt));

            public void Delete(string collection, string id) =>
                pending.Add(() => owner.DeleteAsync(collection, id, outerCt));
        }
    }

    public sealed record SampleOrder(string id, string tenantId, string status, long total);

    [Fact]
    public void NativeFirestoreAndForAuditActorPreserveConcreteTypeAndRedaction()
    {
        var client = new CosmosBridgeClient(new CosmosBridgeOptions { ProjectId = "test-proj" });
        var fs = client.Native<FirestoreDb>();
        Assert.Equal("test-proj", fs.ProjectId);
        Assert.Equal(SchemaMode.BilingualNative, client.SchemaMode);

        const string secret = "dotnet-cosmos-oidc-secret";
        var actor = new AuditActor { Actor = "alice@corp.com", OidcToken = secret };
        Assert.DoesNotContain(secret, actor.ToString());
        Assert.DoesNotContain(secret, System.Text.Json.JsonSerializer.Serialize(actor));

        CosmosBridgeClient bound = client.ForAuditActor(actor);
        Assert.IsType<CosmosBridgeClient>(bound);
        Assert.Equal("alice@corp.com", bound.EffectiveAuditActor?.Actor);

        var cs = CosmosBridgeClient.CreateAuditCallSettings();
        var md = new Metadata();
        using (client.WithAuditActor(actor))
        {
            var headers = client.BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "cosmos.ReadItem", Table = "orders" });
            Assert.Contains("actor=alice@corp.com", headers.RequestReason);
            Assert.DoesNotContain(secret, headers.RequestReason);
            cs.HeaderMutation?.Invoke(md);
        }
    }

    [Fact]
    public void CodecEtagTtlStrictAndSizeValidationParity()
    {
        Assert.Equal("TENANT#77#~#ord-9001", CosmosCodec.CosmosDocId("TENANT#77", "ord-9001"));
        Assert.Equal("~b64u~YS9i#~#~b64u~Yy9k", CosmosCodec.CosmosDocId("a/b", "c/d"));
        Assert.Equal("~b64u~X19wcm90b19f#~#~b64u~X19wcm90b19f", CosmosCodec.CosmosDocId("__proto__", "__proto__"));
        Assert.Equal("p1#~#~x~612f62", CosmosCodec.TableDocId("p1", "a/b"));

        long ns = 1_700_000_000_123_456_789L;
        string etag = CosmosCodec.FormatCosmosEtag(ns);
        Assert.Equal("\"01700000000123456789\"", etag);
        Assert.Equal(ns, CosmosCodec.ParseCosmosEtag(etag));
        Assert.StartsWith("\"0x", CosmosCodec.FormatAzureTableEtag(ns));

        // BILINGUAL_NATIVE must NOT inject synthetic "pk" field when document uses another partition key property
        var item = new Dictionary<string, object?> { ["id"] = "o1", ["tenantId"] = "acme", ["ttl"] = -1, ["total"] = 42L };
        var bilingual = CosmosCodec.ItemToDocumentFields(item, "acme", SchemaMode.BilingualNative);
        Assert.False(bilingual.ContainsKey("pk"));
        Assert.Equal(-1, Convert.ToInt32(bilingual["ttl"]));
        Assert.False(bilingual.ContainsKey(CosmosCodec.ExpireAtField));

        var strict = CosmosCodec.ItemToDocumentFields(item, "acme", SchemaMode.StrictEnvelope);
        Assert.True(strict.ContainsKey(CosmosCodec.StrictRawField));
        Assert.Equal("o1", strict["id"]);
        Assert.Equal(-1, Convert.ToInt32(strict["ttl"]));
        var back = CosmosCodec.DocumentFieldsToCosmosItem(strict, "shop", "orders", "acme#~#o1", ns);
        Assert.Equal(42L, Convert.ToInt64(back["total"]));
        Assert.Equal(-1, Convert.ToInt32(back["ttl"]));
        Assert.Equal("dbs/shop/colls/orders/docs/o1/", back["_self"]);

        // Validation: empty/non-string id and fractional/invalid ttl
        Assert.Throws<CosmosBadRequestException>(() => CosmosCodec.ItemToDocumentFields(
            new Dictionary<string, object?> { ["id"] = "", ["tenantId"] = "p" }, "p", SchemaMode.BilingualNative));
        Assert.Throws<CosmosBadRequestException>(() => CosmosCodec.ItemToDocumentFields(
            new Dictionary<string, object?> { ["id"] = "o1", ["ttl"] = 1.5 }, "p", SchemaMode.BilingualNative));
        Assert.Throws<CosmosBadRequestException>(() => CosmosCodec.ItemToDocumentFields(
            new Dictionary<string, object?> { ["id"] = "o1", ["ttl"] = -2 }, "p", SchemaMode.BilingualNative));
        Assert.Throws<CosmosBadRequestException>(() => CosmosCodec.ItemToDocumentFields(
            new Dictionary<string, object?> { ["id"] = "o1", ["ttl"] = true }, "p", SchemaMode.BilingualNative));

        // StrictItemLimit = true (default): rejects > 2 MiB, while allowing 1.2 MiB under AutoChunk
        Assert.True(new CosmosBridgeOptions().StrictItemLimit);
        Assert.Throws<CosmosPayloadTooLargeException>(() => CosmosCodec.ItemToDocumentFields(
            new Dictionary<string, object?> { ["id"] = "big", ["tenantId"] = "p", ["blob"] = new string('x', CosmosCodec.MaxCosmosItemBytes + 1) },
            "p", SchemaMode.BilingualNative, LargeItemOverflowMode.AutoChunk, strictItemLimit: true));

        var encodedChunked = CosmosCodec.EncodeCosmosDocumentWithOverflow(
            new Dictionary<string, object?> { ["id"] = "mid", ["tenantId"] = "p", ["blob"] = new string('z', 1_200_000) },
            "p", "orders", "p#~#mid", SchemaMode.BilingualNative, LargeItemOverflowMode.AutoChunk, strictItemLimit: true);
        Assert.Equal(2, encodedChunked.OverflowChunks.Count);

        Assert.Throws<CosmosPayloadTooLargeException>(() => CosmosCodec.EncodeCosmosDocumentWithOverflow(
            new Dictionary<string, object?> { ["id"] = "mid", ["tenantId"] = "p", ["blob"] = new string('z', 1_200_000) },
            "p", "orders", "p#~#mid", SchemaMode.BilingualNative, LargeItemOverflowMode.Reject413, strictItemLimit: true));
    }

    [Fact]
    public async Task CosmosCrudPatchBatchRollbackAndTables()
    {
        var backend = new InMemoryBackend();
        var client = new CosmosBridgeClient(new CosmosBridgeOptions { ProjectId = "p", Backend = backend });
        const string secret = "dotnet-cosmos-jwt-secret";
        using var _ = client.WithAuditActor(new AuditActor { Actor = "alice@corp.com", OidcToken = secret });

        var orders = client.GetDatabase("shop").GetContainer("orders");
        var created = await orders.CreateItemAsync(new Dictionary<string, object?>
        {
            ["id"] = "o1", ["tenantId"] = "acme", ["total"] = 10, ["ttl"] = -1,
            ["tags"] = new List<object?> { "a" }, ["src"] = "old",
        }, "acme");
        Assert.Equal(-1, Convert.ToInt32(created["ttl"]));
        Assert.False(created.ContainsKey("pk"));
        string etag = created["_etag"]!.ToString()!;
        Assert.Contains(backend.RecordedReasons, r => r.Contains("actor=alice@corp.com"));
        Assert.DoesNotContain(backend.RecordedReasons, r => r.Contains(secret));

        await Assert.ThrowsAsync<CosmosConflictException>(() =>
            orders.CreateItemAsync(new Dictionary<string, object?> { ["id"] = "o1", ["tenantId"] = "acme" }, "acme"));

        await Assert.ThrowsAsync<CosmosPreconditionFailedException>(() =>
            orders.ReplaceItemAsync("o1", new Dictionary<string, object?> { ["id"] = "o1", ["tenantId"] = "acme" }, "acme", "\"999\""));

        var patched = await orders.PatchItemAsync("o1", "acme", [
            new PatchOperation("incr", "/total", 5),
            new PatchOperation("set", "/note", "ok"),
            new PatchOperation("add", "/tags/-", "b"),
            new PatchOperation("move", "/dst", null, "/src"),
        ], "from c where c.total = 10", etag);
        Assert.Equal(15L, Convert.ToInt64(patched["total"]));
        Assert.Equal("ok", patched["note"]);
        Assert.Equal("old", patched["dst"]);
        Assert.False(patched.ContainsKey("src"));

        var bfe = await Assert.ThrowsAsync<CosmosBatchFailedException>(() =>
            orders.ExecuteTransactionalBatchAsync([
                CosmosBatchOp.Create(new Dictionary<string, object?> { ["id"] = "b1", ["tenantId"] = "acme" }),
                CosmosBatchOp.Replace("o1", "\"stale\"", new Dictionary<string, object?> { ["id"] = "o1", ["tenantId"] = "acme" }),
            ], "acme"));
        Assert.Equal(424, bfe.Results[0].StatusCode);
        Assert.Equal(412, bfe.Results[1].StatusCode);
        await Assert.ThrowsAsync<CosmosNotFoundException>(() => orders.ReadItemAsync("b1", "acme"));

        // TransactionalBatch with Upsert + Patch
        var batchOk = await orders.ExecuteTransactionalBatchAsync([
            CosmosBatchOp.Upsert(new Dictionary<string, object?> { ["id"] = "b2", ["tenantId"] = "acme", ["total"] = 20 }),
            CosmosBatchOp.Patch("b2", [new PatchOperation("incr", "/total", 3)]),
        ], "acme");
        Assert.Equal(2, batchOk.Count);
        var b2 = await orders.ReadItemAsync("b2", "acme");
        Assert.Equal(23L, Convert.ToInt64(b2["total"]));

        // Overflow round-trip > 1 MiB under StrictItemLimit = true
        string bigStr = new('m', 1_200_000);
        await orders.CreateItemAsync(new Dictionary<string, object?> { ["id"] = "huge", ["tenantId"] = "acme", ["blob"] = bigStr }, "acme");
        Assert.True(backend.Cols.ContainsKey(CosmosCodec.OverflowCollection));
        var bigRead = await orders.ReadItemAsync("huge", "acme");
        Assert.Equal(bigStr, bigRead["blob"]);

        // Expired TTL doc must return NotFound and be omitted from queries
        backend.Cols["orders"]["acme#~#expired"] = new CosmosStoredDoc(
            new Dictionary<string, object?>
            {
                ["id"] = "expired",
                ["tenantId"] = "acme",
                [CosmosCodec.ExpireAtField] = DateTime.UtcNow.AddSeconds(-30),
            },
            1_700_000_000_000_000_000L,
            "acme#~#expired");
        await Assert.ThrowsAsync<CosmosNotFoundException>(() => orders.ReadItemAsync("expired", "acme"));

        // Table duplicate detection inside SubmitTransactionAsync
        var tbl = client.GetTableClient("vectable");
        var ent = await tbl.CreateEntityAsync(new Dictionary<string, object?> { ["PartitionKey"] = "p1", ["RowKey"] = "r1", ["v"] = 7 });
        Assert.StartsWith("\"0x", ent["odata.etag"]!.ToString());
        Assert.Equal(7, Convert.ToInt32((await tbl.GetEntityAsync("p1", "r1"))["v"]));
        await Assert.ThrowsAsync<CosmosBadRequestException>(() =>
            tbl.SubmitTransactionAsync([
                new Dictionary<string, object?> { ["PartitionKey"] = "p1", ["RowKey"] = "a" },
                new Dictionary<string, object?> { ["PartitionKey"] = "p2", ["RowKey"] = "b" },
            ]));
        await Assert.ThrowsAsync<CosmosConflictException>(() =>
            tbl.SubmitTransactionAsync([
                new Dictionary<string, object?> { ["PartitionKey"] = "p1", ["RowKey"] = "dup" },
                new Dictionary<string, object?> { ["PartitionKey"] = "p1", ["RowKey"] = "dup" },
            ]));
        await Assert.ThrowsAsync<CosmosConflictException>(() =>
            tbl.SubmitTransactionAsync([
                new Dictionary<string, object?> { ["PartitionKey"] = "p1", ["RowKey"] = "r1" },
            ]));
    }

    [Fact]
    public async Task GcpCosmosClientInheritsCosmosClientAndExecutesQueriesPatchesAndBatches()
    {
        var backend = new InMemoryBackend();
        using var gcpClient = new GcpCosmosClient(new CosmosBridgeOptions
        {
            ProjectId = "test-proj",
            Backend = backend,
        });

        CosmosClient sdkClient = gcpClient;
        Assert.IsAssignableFrom<CosmosClient>(sdkClient);
        Assert.Equal("test-proj", gcpClient.Native<FirestoreDb>().ProjectId);

        const string secret = "cosmos-sdk-secret";
        var actor = new AuditActor { Actor = "bob@corp.com", OidcToken = secret };
        using var scoped = gcpClient.WithAuditActor(actor);

        var container = sdkClient.GetContainer("shop", "orders");
        await container.CreateItemAsync(new SampleOrder("ord-1", "TENANT#77", "open", 100), new PartitionKey("TENANT#77"));
        await container.CreateItemAsync(new SampleOrder("ord-2", "TENANT#77", "closed", 250), new PartitionKey("TENANT#77"));
        await container.CreateItemAsync(new SampleOrder("ord-3", "TENANT#88", "open", 300), new PartitionKey("TENANT#88"));

        // Non-existent item raises CosmosException (NotFound)
        var notFound = await Assert.ThrowsAnyAsync<CosmosException>(() =>
            container.ReadItemAsync<SampleOrder>("missing", new PartitionKey("TENANT#77")));
        Assert.Equal(HttpStatusCode.NotFound, notFound.StatusCode);

        // Query scoped by PartitionKey on tenantId (no "pk" field!) + parameterized SQL WHERE
        var qDef = new QueryDefinition("SELECT * FROM c WHERE c.status = @st AND c.total >= @min")
            .WithParameter("@st", "open")
            .WithParameter("@min", 50);
        var matched = new List<SampleOrder>();
        using (var it = container.GetItemQueryIterator<SampleOrder>(qDef, requestOptions: new QueryRequestOptions { PartitionKey = new PartitionKey("TENANT#77") }))
        {
            while (it.HasMoreResults)
            {
                matched.AddRange(await it.ReadNextAsync());
            }
        }
        Assert.Single(matched);
        Assert.Equal("ord-1", matched[0].id);

        // SELECT VALUE scalar projection
        var ids = new List<string>();
        using (var vit = container.GetItemQueryIterator<string>(new QueryDefinition("SELECT VALUE c.id FROM c WHERE STARTSWITH(c.id, 'ord-') ORDER BY c.id DESC")))
        {
            while (vit.HasMoreResults)
            {
                ids.AddRange(await vit.ReadNextAsync());
            }
        }
        Assert.Equal(["ord-3", "ord-2", "ord-1"], ids);

        // Malformed SQL must fail closed with BadRequest
        await Assert.ThrowsAnyAsync<CosmosException>(async () =>
        {
            using var badIt = container.GetItemQueryIterator<Dictionary<string, object?>>("INVALID SQL SYNTAX");
            await badIt.ReadNextAsync();
        });

        string[] validSciPaginationQueries =
        [
            "SELECT TOP 1e2 * FROM c",
            "SELECT * FROM c OFFSET 1e2 LIMIT 1",
            "SELECT * FROM c OFFSET 0 LIMIT 1e2",
        ];
        foreach (var goodSciSql in validSciPaginationQueries)
        {
            using var okIt = container.GetItemQueryIterator<Dictionary<string, object?>>(goodSciSql);
            await okIt.ReadNextAsync();
        }

        string[] badPaginationAndOverflowQueries =
        [
            "SELECT TOP 1e-2 * FROM c",
            "SELECT TOP 1.5 * FROM c",
            "SELECT TOP 99999999999 * FROM c",
            "SELECT * FROM c OFFSET 1e-2 LIMIT 1",
            "SELECT * FROM c OFFSET 0 LIMIT 1.5",
            "SELECT * FROM c OFFSET 99999999999 LIMIT 1",
            "SELECT * FROM c OFFSET 0 LIMIT 99999999999",
            "SELECT * FROM c WHERE c.total = 1e500",
        ];
        foreach (var badSql in badPaginationAndOverflowQueries)
        {
            var ex = await Assert.ThrowsAnyAsync<CosmosException>(async () =>
            {
                using var badIt = container.GetItemQueryIterator<Dictionary<string, object?>>(badSql);
                await badIt.ReadNextAsync();
            });
            Assert.Equal(HttpStatusCode.BadRequest, ex.StatusCode);
        }

        // Large integer literals exceeding Int64 safely fall back to double without OverflowException
        var bigNumMatched = new List<SampleOrder>();
        using (var bigIt = container.GetItemQueryIterator<SampleOrder>(
            "SELECT * FROM c WHERE c.total = 999999999999999999999999999"))
        {
            while (bigIt.HasMoreResults)
            {
                bigNumMatched.AddRange(await bigIt.ReadNextAsync());
            }
        }
        Assert.Empty(bigNumMatched);

        // SDK PatchItemAsync & TransactionalBatch
        var patched = await container.PatchItemAsync<SampleOrder>(
            "ord-1",
            new PartitionKey("TENANT#77"),
            [SdkPatchOperation.Increment("/total", 25)]);
        Assert.Equal(125L, patched.Resource.total);

        using var batchResp = await container.CreateTransactionalBatch(new PartitionKey("TENANT#77"))
            .UpsertItem(new SampleOrder("ord-4", "TENANT#77", "open", 400))
            .PatchItem("ord-4", [SdkPatchOperation.Set("/status", "shipped")])
            .ExecuteAsync();
        Assert.True(batchResp.IsSuccessStatusCode);
        Assert.Equal(2, batchResp.Count);

        var ord4 = await container.ReadItemAsync<SampleOrder>("ord-4", new PartitionKey("TENANT#77"));
        Assert.Equal("shipped", ord4.Resource.status);

        // Strict SQL builtin error preserves bridge-semantic-strict ErrorOrigin
        var strictEx = await Assert.ThrowsAnyAsync<CosmosBridgeException>(async () =>
        {
            using var it = container.GetItemQueryIterator<object>(
                "SELECT * FROM c WHERE ST_DISTANCE(c.loc, {'type':'Point','coordinates':[0,0]}) < 10");
            await it.ReadNextAsync();
        });
        Assert.Equal(HttpStatusCode.BadRequest, strictEx.StatusCode);
        Assert.Equal("bridge-semantic-strict", strictEx.ErrorOrigin);

        // TableClient QueryEntitiesAsync OData $filter + $select
        var tbl = gcpClient.GetTableClient("orders_tbl");
        await tbl.CreateEntityAsync(new Dictionary<string, object?> { ["PartitionKey"] = "p1", ["RowKey"] = "r1", ["total"] = 50 });
        await tbl.CreateEntityAsync(new Dictionary<string, object?> { ["PartitionKey"] = "p1", ["RowKey"] = "r2", ["total"] = 150 });
        var tblMatches = await tbl.QueryEntitiesAsync("PartitionKey eq 'p1' and total gt 100", ["RowKey", "total"]);
        Assert.Single(tblMatches);
        Assert.Equal("r2", tblMatches[0]["RowKey"]);
        Assert.False(tblMatches[0].ContainsKey("PartitionKey"));
    }

    [Fact]
    public async Task QueryItemsEnforcesMaxResidualScanDocsCeiling()
    {
        var backend = new InMemoryBackend();
        var limitedClient = new CosmosBridgeClient(new CosmosBridgeOptions
        {
            ProjectId = "p",
            Backend = backend,
            MaxResidualScanDocs = 3,
        });
        var container = limitedClient.GetDatabase("db").GetContainer("items");
        for (int i = 0; i < 6; i++)
        {
            await container.CreateItemAsync(new Dictionary<string, object?> { ["id"] = $"i-{i}", ["pk"] = "p1", ["v"] = i }, "p1");
        }

        var ex = await Assert.ThrowsAsync<CosmosBadRequestException>(() =>
            container.QueryItemsAsync("SELECT * FROM c WHERE c.v >= 0"));
        Assert.Equal(HttpStatusCode.BadRequest, ex.StatusCode);
        Assert.Equal("bridge-semantic-strict", ex.ErrorOrigin);

        var unlimitedClient = new CosmosBridgeClient(new CosmosBridgeOptions
        {
            ProjectId = "p",
            Backend = backend,
            MaxResidualScanDocs = 0,
        });
        var all = await unlimitedClient.GetDatabase("db").GetContainer("items")
            .QueryItemsAsync("SELECT * FROM c WHERE c.v >= 0");
        Assert.Equal(6, all.Count);
    }
}

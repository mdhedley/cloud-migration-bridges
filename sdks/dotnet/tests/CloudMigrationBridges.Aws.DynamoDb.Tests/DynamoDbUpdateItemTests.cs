using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;
using Google.Cloud.Firestore.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Xunit;
using FirestoreDocument = Google.Cloud.Firestore.V1.Document;
using FirestoreValue = Google.Cloud.Firestore.V1.Value;
using ProtoTimestamp = Google.Protobuf.WellKnownTypes.Timestamp;

namespace CloudMigrationBridges.Aws.DynamoDb.Tests;

public sealed class DynamoDbUpdateItemTests
{
    private sealed class InMemoryTxBackend : IDocumentStoreBackend
    {
        public Dictionary<string, Dictionary<string, Dictionary<string, object?>>> Cols { get; } = new(StringComparer.Ordinal);
        public int TransactionAttempts { get; private set; }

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

        private static bool MatchesRange(string docId, QueryKeyRange kr)
        {
            if (!string.IsNullOrEmpty(kr.PrefixId) && !docId.StartsWith(kr.PrefixId, StringComparison.Ordinal)) return false;
            if (!string.IsNullOrEmpty(kr.StartAt) && string.CompareOrdinal(docId, kr.StartAt) < 0) return false;
            if (!string.IsNullOrEmpty(kr.AfterId) && string.CompareOrdinal(docId, kr.AfterId) <= 0) return false;
            if (!string.IsNullOrEmpty(kr.EndAt) && string.CompareOrdinal(docId, kr.EndAt) > 0) return false;
            if (!string.IsNullOrEmpty(kr.EndBefore) && string.CompareOrdinal(docId, kr.EndBefore) >= 0) return false;
            if (!string.IsNullOrEmpty(kr.StartAfter))
            {
                if (kr.Descending && string.CompareOrdinal(docId, kr.StartAfter) >= 0) return false;
                if (!kr.Descending && string.CompareOrdinal(docId, kr.StartAfter) <= 0) return false;
            }
            return true;
        }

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
                if (!MatchesRange(id, keyRange)) continue;
                entries.Add(new DocumentEntry(id, new Dictionary<string, object?>(doc, StringComparer.Ordinal)));
            }
            entries.Sort((a, b) =>
            {
                int cmp = string.CompareOrdinal(a.Id, b.Id);
                return keyRange.Descending ? -cmp : cmp;
            });
            bool hasMore = false;
            if (maxReadDocs is > 0 && entries.Count > maxReadDocs.Value)
            {
                hasMore = true;
                entries = entries.Take(maxReadDocs.Value).ToList();
            }
            return Task.FromResult(new ScanRangeResult(entries, hasMore));
        }

        public async Task<T> RunTransactionAsync<T>(Func<ITxContext, Task<T>> fn, CancellationToken ct = default)
        {
            TransactionAttempts++;
            var pending = new List<Func<Task>>();
            var tx = new Tx(this, pending, ct);
            var res = await fn(tx).ConfigureAwait(false);
            foreach (var op in pending)
            {
                await op().ConfigureAwait(false);
            }
            return res;
        }

        private sealed class Tx(InMemoryTxBackend owner, List<Func<Task>> pending, CancellationToken outerCt) : ITxContext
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
    public async Task UpdateItemCoreClausesAndReturnValuesAcrossSchemaModesAsync()
    {
        foreach (var mode in new[] { SchemaMode.BilingualNative, SchemaMode.StrictEnvelope })
        {
            var backend = new InMemoryTxBackend();
            var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
            {
                ProjectId = "test-proj",
                SchemaMode = mode,
                Backend = backend,
            });

            var key = new Dictionary<string, DynamoAttributeValue>
            {
                ["PK"] = DynamoAttributeValue.FromS("USER#1"),
                ["SK"] = DynamoAttributeValue.FromS("PROFILE"),
            };

            // 1. Upsert on missing item with ALL_OLD -> returns null
            var upsertOld = await client.UpdateItemAsync(
                "Users",
                key,
                "SET #st = if_not_exists(#st, :init), tags = :tags, arr = :arr, meta = :meta ADD hits :one, ns :ns",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":init"] = DynamoAttributeValue.FromS("active"),
                    [":tags"] = DynamoAttributeValue.FromSs(["alpha", "beta"]),
                    [":arr"] = DynamoAttributeValue.FromL([DynamoAttributeValue.FromS("first"), DynamoAttributeValue.FromS("second")]),
                    [":meta"] = DynamoAttributeValue.FromM(new Dictionary<string, DynamoAttributeValue>
                    {
                        ["tier"] = DynamoAttributeValue.FromS("gold"),
                        ["legacy"] = DynamoAttributeValue.FromS("drop-me"),
                    }),
                    [":one"] = DynamoAttributeValue.FromN("1"),
                    [":ns"] = DynamoAttributeValue.FromNs(["1", "1.0", "2"]),
                },
                returnValues: "ALL_OLD");
            Assert.Null(upsertOld);

            // 2. Multi-clause update (non-overlapping paths across DELETE, ADD, SET, REMOVE) and UPDATED_OLD
            var updatedOld = await client.UpdateItemAsync(
                "Users",
                key,
                "DELETE ns :rmNum ADD hits :inc SET arr = list_append(arr, :tail) REMOVE meta.legacy, missingAttr",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":rmNum"] = DynamoAttributeValue.FromNs(["1.00"]),
                    [":inc"] = DynamoAttributeValue.FromN("4"),
                    [":tail"] = DynamoAttributeValue.FromL([DynamoAttributeValue.FromS("third")]),
                },
                returnValues: "UPDATED_OLD");
            Assert.NotNull(updatedOld);
            Assert.False(updatedOld!.ContainsKey("status")); // untouched
            Assert.Equal("1", updatedOld["hits"].N);

            // Follow-up updates: OOB append, list element removal shift, arithmetic chain, SS add & delete
            await client.UpdateItemAsync(
                "Users",
                key,
                "SET arr[999] = :oob, hits = hits + :bonus - :sub ADD tags :addTag",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":oob"] = DynamoAttributeValue.FromS("fourth"),
                    [":bonus"] = DynamoAttributeValue.FromN("10"),
                    [":sub"] = DynamoAttributeValue.FromN("2"),
                    [":addTag"] = DynamoAttributeValue.FromSs(["gamma"]),
                });

            await client.UpdateItemAsync(
                "Users",
                key,
                "REMOVE arr[0] DELETE tags :rmTag",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":rmTag"] = DynamoAttributeValue.FromSs(["alpha"]),
                });

            var fetched = await client.GetItemAsync("Users", key);
            Assert.NotNull(fetched);
            // hits: 1 + 4 (ADD) + 10 - 2 (SET) => 13
            Assert.Equal("13", fetched!["hits"].N);
            // arr: [first, second] -> list_append [third] -> arr[999]=fourth -> REMOVE arr[0] => [second, third, fourth]
            Assert.Equal(["second", "third", "fourth"], fetched["arr"].L!.Select(x => x.S!).ToArray());
            Assert.False(fetched["meta"].M!.ContainsKey("legacy"));
            Assert.Equal("gold", fetched["meta"].M!["tier"].S);
            // tags: [alpha, beta] + [gamma] - [alpha] => [beta, gamma]
            Assert.Equal(["beta", "gamma"], fetched["tags"].Ss);
            // ns had ["1", "2"]; DELETE "1.00" removes "1" via ELEN equivalence
            Assert.Equal(["2"], fetched["ns"].Ns);

            // 3. DELETE all remaining elements removes attribute completely; UPDATED_NEW omits deleted attr
            var updNew = await client.UpdateItemAsync(
                "Users",
                key,
                "DELETE ns :allNs SET #st = :vip",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":allNs"] = DynamoAttributeValue.FromNs(["2"]),
                    [":vip"] = DynamoAttributeValue.FromS("vip"),
                },
                returnValues: "UPDATED_NEW");
            Assert.NotNull(updNew);
            Assert.Single(updNew!);
            Assert.Equal("vip", updNew["status"].S);
            Assert.False(updNew.ContainsKey("ns"));

            var afterDel = await client.GetItemAsync("Users", key);
            Assert.False(afterDel!.ContainsKey("ns"));

            // 4. 38-digit decimal arithmetic & BS set add/delete
            await client.UpdateItemAsync(
                "Users",
                key,
                "SET big = :base, bset = :bs",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":base"] = DynamoAttributeValue.FromN("10000000000000000000000000000000000000"),
                    [":bs"] = DynamoAttributeValue.FromBs([[0x01, 0x02]]),
                });
            var bigOut = await client.UpdateItemAsync(
                "Users",
                key,
                "ADD big :delta, bset :bs2",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":delta"] = DynamoAttributeValue.FromN("1"),
                    [":bs2"] = DynamoAttributeValue.FromBs([[0x01, 0x02], [0x03, 0x04]]),
                },
                returnValues: "ALL_NEW");
            Assert.Equal("10000000000000000000000000000000000001", bigOut!["big"].N);
            Assert.Equal(2, bigOut["bset"].Bs!.Count);

            var afterBsDel = await client.UpdateItemAsync(
                "Users",
                key,
                "DELETE bset :delBs",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":delBs"] = DynamoAttributeValue.FromBs([[0x01, 0x02]]),
                },
                returnValues: "UPDATED_NEW");
            Assert.Single(afterBsDel!["bset"].Bs!);
            Assert.Equal([0x03, 0x04], afterBsDel["bset"].Bs![0]);
        }
    }

    [Fact]
    public async Task UpdateItemConditionExpressionAndReturnValuesOnConditionCheckFailureAsync()
    {
        var backend = new InMemoryTxBackend();
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "p", Backend = backend });
        var key = new Dictionary<string, DynamoAttributeValue> { ["PK"] = DynamoAttributeValue.FromS("ORD#1") };

        await client.PutItemAsync("Orders", new Dictionary<string, DynamoAttributeValue>
        {
            ["PK"] = DynamoAttributeValue.FromS("ORD#1"),
            ["status"] = DynamoAttributeValue.FromS("open"),
            ["ver"] = DynamoAttributeValue.FromN("1"),
        });

        // UpdateExpression-only aliases (:newSt, #v) must not fail ConditionExpression compilation
        var updated = await client.UpdateItemAsync(
            "Orders",
            key,
            "SET #st = :newSt, #v = #v + :one",
            conditionExpression: "#st = :expected",
            expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status", ["#v"] = "ver" },
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
            {
                [":newSt"] = DynamoAttributeValue.FromS("paid"),
                [":one"] = DynamoAttributeValue.FromN("1"),
                [":expected"] = DynamoAttributeValue.FromS("open"),
            },
            returnValues: "ALL_NEW");
        Assert.Equal("paid", updated!["status"].S);
        Assert.Equal("2", updated["ver"].N);

        // ReturnValuesOnConditionCheckFailure = ALL_OLD attaches old item
        var failAllOld = await Assert.ThrowsAsync<ConditionalCheckFailedException>(() =>
            client.UpdateItemAsync(
                "Orders",
                key,
                "SET #st = :closed",
                conditionExpression: "#st = :open",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":closed"] = DynamoAttributeValue.FromS("closed"),
                    [":open"] = DynamoAttributeValue.FromS("open"),
                },
                returnValuesOnConditionCheckFailure: "ALL_OLD"));
        Assert.NotNull(failAllOld.Item);
        Assert.Equal("paid", failAllOld.Item!["status"].S);

        // ReturnValuesOnConditionCheckFailure = NONE (and omitted) leave Item == null
        var failNone = await Assert.ThrowsAsync<ConditionalCheckFailedException>(() =>
            client.UpdateItemAsync(
                "Orders",
                key,
                "SET #st = :closed",
                conditionExpression: "#st = :open",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":closed"] = DynamoAttributeValue.FromS("closed"),
                    [":open"] = DynamoAttributeValue.FromS("open"),
                },
                returnValuesOnConditionCheckFailure: "NONE"));
        Assert.Null(failNone.Item);

        var failDefault = await Assert.ThrowsAsync<ConditionalCheckFailedException>(() =>
            client.UpdateItemAsync(
                "Orders",
                key,
                "SET #st = :closed",
                conditionExpression: "#st = :open",
                expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":closed"] = DynamoAttributeValue.FromS("closed"),
                    [":open"] = DynamoAttributeValue.FromS("open"),
                }));
        Assert.Null(failDefault.Item);

        // Invalid ConditionExpression fails fast before opening a transaction
        int attemptsBefore = backend.TransactionAttempts;
        await Assert.ThrowsAsync<ValidationException>(() =>
            client.UpdateItemAsync(
                "Orders",
                key,
                "SET note = :ok",
                conditionExpression: "status = :missing",
                expressionAttributeValues: new Dictionary<string, DynamoAttributeValue>
                {
                    [":ok"] = DynamoAttributeValue.FromS("hi"),
                }));
        Assert.Equal(attemptsBefore, backend.TransactionAttempts);
    }

    [Fact]
    public async Task UpdateItemValidationErrorsRejectedCleanlyAsync()
    {
        var backend = new InMemoryTxBackend();
        var schema = new Dictionary<string, object?>
        {
            ["name"] = "Items",
            ["pk"] = new Dictionary<string, object?> { ["name"] = "pk", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?> { ["name"] = "sk", ["type"] = "S" },
        };
        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "p",
            Backend = backend,
            TableSchemas = new Dictionary<string, IReadOnlyDictionary<string, object?>> { ["Items"] = schema },
        });
        var key = new Dictionary<string, DynamoAttributeValue>
        {
            ["pk"] = DynamoAttributeValue.FromS("P1"),
            ["sk"] = DynamoAttributeValue.FromS("S1"),
        };

        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("", key, "SET a = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", new Dictionary<string, DynamoAttributeValue>(), "SET a = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "   "));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET a = :v SET b = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET nested.tier = :v, nested = :m", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x"), [":m"] = DynamoAttributeValue.FromM(new Dictionary<string, DynamoAttributeValue>()) }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET status = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET _bare = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET a = 3"));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET a = :v", expressionAttributeNames: new Dictionary<string, string> { ["#unused"] = "u" }, expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET a = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x"), [":extra"] = DynamoAttributeValue.FromS("y") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET pk = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("P2") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "REMOVE sk"));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET #m = :v", expressionAttributeNames: new Dictionary<string, string> { ["#m"] = "_ddb_meta" }, expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("bad") }));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET a = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }, returnValues: "BOGUS"));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET a = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS("x") }, returnValuesOnConditionCheckFailure: "ALL_NEW"));
        await Assert.ThrowsAsync<ValidationException>(() => client.UpdateItemAsync("Items", key, "SET big = :v", expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":v"] = DynamoAttributeValue.FromS(new string('z', DynamoDbCodec.MaxDynamoDbItemBytes + 1)) }));
    }

    [Fact]
    public async Task SparseShadowIndexesAndCursorPaginationAcrossCrudUpdateTransactAndAuditViewAsync()
    {
        var backend = new InMemoryTxBackend();
        var ordersSchema = new Dictionary<string, object?>
        {
            ["name"] = "Orders",
            ["pk"] = new Dictionary<string, object?> { ["name"] = "tenantId", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?> { ["name"] = "orderId", ["type"] = "S" },
            ["gsis"] = new Dictionary<string, object?>
            {
                ["by_status"] = new Dictionary<string, object?>
                {
                    ["name"] = "by_status",
                    ["isGsi"] = true,
                    ["pk"] = new Dictionary<string, object?> { ["name"] = "status", ["type"] = "S" },
                    ["sk"] = new Dictionary<string, object?> { ["name"] = "createdAt", ["type"] = "S" },
                    ["projectionType"] = "INCLUDE",
                    ["nonKeyAttributes"] = new[] { "amount" },
                },
            },
            ["lsis"] = new Dictionary<string, object?>
            {
                ["by_amount"] = new Dictionary<string, object?>
                {
                    ["name"] = "by_amount",
                    ["isGsi"] = false,
                    ["pk"] = new Dictionary<string, object?> { ["name"] = "tenantId", ["type"] = "S" },
                    ["sk"] = new Dictionary<string, object?> { ["name"] = "amount", ["type"] = "N" },
                    ["projectionType"] = "KEYS_ONLY",
                },
            },
        };

        var rootClient = new DynamoDbBridgeClient(new DynamoDbBridgeOptions { ProjectId = "idx-proj", Backend = backend });
        rootClient.SetTableSchema("Orders", ordersSchema);
        var auditedClient = rootClient.ForAuditActor(new AuditActor { Actor = "svc@corp.com" });

        // Sparse item without createdAt -> omitted from by_status GSI, included in by_amount LSI
        await auditedClient.PutItemAsync("Orders", new Dictionary<string, DynamoAttributeValue>
        {
            ["tenantId"] = DynamoAttributeValue.FromS("T1"),
            ["orderId"] = DynamoAttributeValue.FromS("O1"),
            ["status"] = DynamoAttributeValue.FromS("open"),
            ["amount"] = DynamoAttributeValue.FromN("100"),
            ["secretNote"] = DynamoAttributeValue.FromS("hidden"),
        });
        Assert.False(backend.Cols.ContainsKey("__idx__Orders__by_status"));
        Assert.Single(backend.Cols["__idx__Orders__by_amount"]);

        // TransactWritePutsAsync populates both indexes
        await auditedClient.TransactWritePutsAsync(
        [
            new TransactPutRequest("Orders", new Dictionary<string, DynamoAttributeValue>
            {
                ["tenantId"] = DynamoAttributeValue.FromS("T1"),
                ["orderId"] = DynamoAttributeValue.FromS("O2"),
                ["status"] = DynamoAttributeValue.FromS("open"),
                ["createdAt"] = DynamoAttributeValue.FromS("2026-01-02"),
                ["amount"] = DynamoAttributeValue.FromN("200"),
                ["secretNote"] = DynamoAttributeValue.FromS("not-projected"),
            }),
            new TransactPutRequest("Orders", new Dictionary<string, DynamoAttributeValue>
            {
                ["tenantId"] = DynamoAttributeValue.FromS("T1"),
                ["orderId"] = DynamoAttributeValue.FromS("O3"),
                ["status"] = DynamoAttributeValue.FromS("open"),
                ["createdAt"] = DynamoAttributeValue.FromS("2026-01-03"),
                ["amount"] = DynamoAttributeValue.FromN("300"),
            }),
        ]);
        Assert.Equal(2, backend.Cols["__idx__Orders__by_status"].Count);

        // Verify INCLUDE projection omits secretNote & KEYS_ONLY omits status
        var gsiPage1 = await auditedClient.ScanPageAsync("Orders", indexName: "by_status", limit: 1);
        Assert.Single(gsiPage1.Items);
        Assert.Equal("O2", gsiPage1.Items[0]["orderId"].S);
        Assert.False(gsiPage1.Items[0].ContainsKey("secretNote"));
        Assert.True(gsiPage1.Items[0].ContainsKey("amount"));
        Assert.NotNull(gsiPage1.LastEvaluatedKey);

        // Indexed ScanPageAsync cursor pagination via CursorDocIdForSchema
        var gsiPage2 = await auditedClient.ScanPageAsync(
            "Orders",
            indexName: "by_status",
            exclusiveStartKey: gsiPage1.LastEvaluatedKey,
            limit: 1);
        Assert.Single(gsiPage2.Items);
        Assert.Equal("O3", gsiPage2.Items[0]["orderId"].S);
        Assert.Null(gsiPage2.LastEvaluatedKey);

        // UpdateItemAsync moves O2 from status=open to status=closed and populates O1's createdAt
        await auditedClient.UpdateItemAsync(
            "Orders",
            new Dictionary<string, DynamoAttributeValue>
            {
                ["tenantId"] = DynamoAttributeValue.FromS("T1"),
                ["orderId"] = DynamoAttributeValue.FromS("O2"),
            },
            "SET #st = :closed",
            expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":closed"] = DynamoAttributeValue.FromS("closed") });

        var openGsi = await auditedClient.QueryAsync(
            "Orders",
            keyConditionExpression: "#st = :open",
            expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":open"] = DynamoAttributeValue.FromS("open") },
            indexName: "by_status");
        Assert.Single(openGsi.Items);
        Assert.Equal("O3", openGsi.Items[0]["orderId"].S);

        // REMOVE createdAt on O3 removes it from sparse GSI shadow index
        await auditedClient.UpdateItemAsync(
            "Orders",
            new Dictionary<string, DynamoAttributeValue>
            {
                ["tenantId"] = DynamoAttributeValue.FromS("T1"),
                ["orderId"] = DynamoAttributeValue.FromS("O3"),
            },
            "REMOVE createdAt");
        var openAfterRemove = await auditedClient.QueryAsync(
            "Orders",
            keyConditionExpression: "#st = :open",
            expressionAttributeNames: new Dictionary<string, string> { ["#st"] = "status" },
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":open"] = DynamoAttributeValue.FromS("open") },
            indexName: "by_status");
        Assert.Empty(openAfterRemove.Items);

        var scanGsiNonKey = await auditedClient.ScanAsync(
            "Orders",
            "amount >= :min",
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":min"] = DynamoAttributeValue.FromN("150") },
            indexName: "by_status");
        Assert.Single(scanGsiNonKey);
        Assert.Equal("O2", scanGsiNonKey[0]["orderId"].S);

        // PartiQL over registered schema secondary index
        var pqlClosed = await auditedClient.ExecutePartiQLAsync(
            "SELECT * FROM \"Orders\".\"by_status\" WHERE \"status\" = ?",
            [DynamoAttributeValue.FromS("closed")]);
        Assert.Single(pqlClosed);
        Assert.Equal("O2", pqlClosed[0]["orderId"].S);

        // DeleteItemAsync removes shadow index entries cleanly
        await auditedClient.DeleteItemAsync(
            "Orders",
            new Dictionary<string, DynamoAttributeValue>
            {
                ["tenantId"] = DynamoAttributeValue.FromS("T1"),
                ["orderId"] = DynamoAttributeValue.FromS("O2"),
            });
        Assert.Empty(backend.Cols["__idx__Orders__by_status"]);
        Assert.Equal(2, backend.Cols["__idx__Orders__by_amount"].Count);
    }

    private sealed class SingleMessageStreamReader<T>(T item) : IAsyncStreamReader<T>
    {
        private bool _consumed;
        public T Current { get; private set; } = default!;

        public Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            if (_consumed) return Task.FromResult(false);
            _consumed = true;
            Current = item;
            return Task.FromResult(true);
        }
    }

    private sealed class FakeFirestoreGrpcCallInvoker : CallInvoker
    {
        private readonly Dictionary<string, FirestoreDocument> _store = new(StringComparer.Ordinal);
        private int _txSeq;
        public int CommitCalls { get; private set; }
        public List<(string Method, string Reason)> RecordedCalls { get; } = [];

        public void Seed(string docPath, FirestoreDocument doc) => _store[docPath] = doc;

        private void Record(string methodName, CallOptions options)
        {
            string reason = options.Headers?.GetValue(AuditSanitizer.MetadataRequestReason) ?? string.Empty;
            RecordedCalls.Add((methodName, reason));
        }

        private TResponse DispatchUnary<TRequest, TResponse>(
            Method<TRequest, TResponse> method,
            CallOptions options,
            TRequest request)
        {
            Record(method.Name, options);
            if (request is BeginTransactionRequest)
            {
                var txId = ByteString.CopyFromUtf8($"tx-{++_txSeq}");
                return (TResponse)(object)new BeginTransactionResponse { Transaction = txId };
            }
            if (request is CommitRequest commitReq)
            {
                CommitCalls++;
                if (CommitCalls == 1)
                {
                    throw new RpcException(new Status(StatusCode.Aborted, "simulated contention"));
                }
                foreach (var w in commitReq.Writes)
                {
                    if (w.OperationCase == Write.OperationOneofCase.Update)
                    {
                        _store[w.Update.Name] = w.Update.Clone();
                    }
                    else if (w.OperationCase == Write.OperationOneofCase.Delete)
                    {
                        _store.Remove(w.Delete);
                    }
                }
                return (TResponse)(object)new CommitResponse
                {
                    CommitTime = ProtoTimestamp.FromDateTime(DateTime.UtcNow),
                };
            }
            if (request is RollbackRequest)
            {
                return (TResponse)(object)new Empty();
            }
            throw new NotSupportedException($"Unexpected unary RPC {method.FullName}");
        }

        public override TResponse BlockingUnaryCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request) =>
            DispatchUnary(method, options, request);

        public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
        {
            try
            {
                var resp = DispatchUnary(method, options, request);
                return new AsyncUnaryCall<TResponse>(
                    Task.FromResult(resp),
                    Task.FromResult(new Metadata()),
                    () => Status.DefaultSuccess,
                    () => new Metadata(),
                    () => { });
            }
            catch (RpcException ex)
            {
                return new AsyncUnaryCall<TResponse>(
                    Task.FromException<TResponse>(ex),
                    Task.FromResult(new Metadata()),
                    () => ex.Status,
                    () => new Metadata(),
                    () => { });
            }
        }

        public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options, TRequest request)
        {
            Record(method.Name, options);
            if (request is BatchGetDocumentsRequest getReq)
            {
                string docName = getReq.Documents[0];
                var resp = new BatchGetDocumentsResponse
                {
                    ReadTime = ProtoTimestamp.FromDateTime(DateTime.UtcNow),
                    Transaction = getReq.Transaction,
                };
                if (_store.TryGetValue(docName, out var found))
                {
                    resp.Found = found.Clone();
                }
                else
                {
                    resp.Missing = docName;
                }
                var reader = (IAsyncStreamReader<TResponse>)(object)new SingleMessageStreamReader<BatchGetDocumentsResponse>(resp);
                return new AsyncServerStreamingCall<TResponse>(
                    reader,
                    Task.FromResult(new Metadata()),
                    () => Status.DefaultSuccess,
                    () => new Metadata(),
                    () => { });
            }
            throw new NotSupportedException($"Unexpected server streaming RPC {method.FullName}");
        }

        public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();

        public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
            Method<TRequest, TResponse> method, string? host, CallOptions options) =>
            throw new NotSupportedException();
    }

    [Fact]
    public async Task FakeFirestoreTransportRetriesAbortedTransactionAndPropagatesRedactedAuditReasonAsync()
    {
        var invoker = new FakeFirestoreGrpcCallInvoker();
        var docName = "projects/fake-proj/databases/(default)/documents/Counters/C1";
        invoker.Seed(docName, new FirestoreDocument
        {
            Name = docName,
            Fields =
            {
                ["PK"] = new FirestoreValue { StringValue = "C1" },
                ["hits"] = new FirestoreValue { IntegerValue = 10 },
            },
        });

        var fsSettings = FirestoreSettings.GetDefault();
        fsSettings.CallSettings = DynamoDbBridgeClient.CreateAuditCallSettings();
        var fsClient = new FirestoreClientBuilder
        {
            CallInvoker = invoker,
            Settings = fsSettings,
        }.Build();
        var fsDb = FirestoreDb.Create("fake-proj", fsClient);

        var client = new DynamoDbBridgeClient(new DynamoDbBridgeOptions
        {
            ProjectId = "fake-proj",
            FirestoreDb = fsDb,
        });

        const string secretOidc = "super-secret-oidc-bearer-token";
        using var _ = client.WithAuditActor(new AuditActor
        {
            Actor = "alice@corp.com",
            OidcToken = secretOidc,
            Reason = "retry-test",
        });

        var result = await client.UpdateItemAsync(
            "Counters",
            new Dictionary<string, DynamoAttributeValue> { ["PK"] = DynamoAttributeValue.FromS("C1") },
            "ADD hits :inc",
            expressionAttributeValues: new Dictionary<string, DynamoAttributeValue> { [":inc"] = DynamoAttributeValue.FromN("5") },
            returnValues: "ALL_NEW");

        Assert.NotNull(result);
        Assert.Equal("15", result!["hits"].N);
        Assert.Equal(2, invoker.CommitCalls);
        Assert.Contains(invoker.RecordedCalls, c => c.Method == "Commit" && c.Reason.Contains("actor=alice@corp.com") && c.Reason.Contains("src=dynamodb.UpdateItem"));
        Assert.All(invoker.RecordedCalls, c => Assert.DoesNotContain(secretOidc, c.Reason));
    }
}

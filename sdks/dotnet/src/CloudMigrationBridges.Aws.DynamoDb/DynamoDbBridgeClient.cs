using System.Text.Json;
using CloudMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.Firestore;
using Google.Cloud.Firestore.V1;

namespace CloudMigrationBridges.Aws.DynamoDb;

public interface ITxContext
{
    Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default);
    void Set(string collection, string id, Dictionary<string, object?> fields);
    void Delete(string collection, string id);
}

public interface IDocumentStoreBackend
{
    Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default);
    Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default);
    Task DeleteAsync(string collection, string id, CancellationToken ct = default);

    Task<IReadOnlyList<Dictionary<string, object?>>> ListAsync(string collection, CancellationToken ct = default) =>
        Task.FromException<IReadOnlyList<Dictionary<string, object?>>>(new NotSupportedException("ListAsync not implemented on backend"));

    async Task<T> RunTransactionAsync<T>(Func<ITxContext, Task<T>> fn, CancellationToken ct = default)
    {
        var pending = new List<Func<Task>>();
        var tx = new FallbackTxContext(this, pending, ct);
        var res = await fn(tx).ConfigureAwait(false);
        foreach (var op in pending)
        {
            await op().ConfigureAwait(false);
        }
        return res;
    }

    private sealed class FallbackTxContext(
        IDocumentStoreBackend inner,
        List<Func<Task>> pending,
        CancellationToken outerCt) : ITxContext
    {
        public Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default) =>
            inner.GetAsync(collection, id, ct == default ? outerCt : ct);

        public void Set(string collection, string id, Dictionary<string, object?> fields) =>
            pending.Add(() => inner.SetAsync(collection, id, fields, outerCt));

        public void Delete(string collection, string id) =>
            pending.Add(() => inner.DeleteAsync(collection, id, outerCt));
    }
}

public sealed record DynamoDbBridgeOptions
{
    public string ProjectId { get; init; } = "cloud-migration-bridges";
    public string DatabaseId { get; init; } = "(default)";
    public SchemaMode? SchemaMode { get; init; }
    public AuditActor? BoundAuditActor { get; init; }
    public FirestoreDb? FirestoreDb { get; init; }
    public IDocumentStoreBackend? Backend { get; init; }
    public bool StrictItemLimit { get; init; } = true;
}

public sealed record TransactPutRequest(
    string TableName,
    IReadOnlyDictionary<string, DynamoAttributeValue> Item,
    string? ConditionExpression = null,
    IReadOnlyDictionary<string, string>? ExpressionAttributeNames = null,
    IReadOnlyDictionary<string, DynamoAttributeValue>? ExpressionAttributeValues = null);

public sealed class DynamoDbBridgeClient : BridgeClient<FirestoreDb>
{
    private static readonly AsyncLocal<string?> CurrentReason = new();
    private readonly IDocumentStoreBackend _backend;
    private readonly bool _strictItemLimit;
    private readonly Dictionary<string, string> _txTokens;

    public static string? CurrentRequestReason => CurrentReason.Value;

    public string ProjectId { get; }
    public string DatabaseId { get; }

    public DynamoDbBridgeClient(DynamoDbBridgeOptions? options = null)
        : this(options ?? new DynamoDbBridgeOptions(), BuildFirestore(options ?? new DynamoDbBridgeOptions()), null)
    {
    }

    private DynamoDbBridgeClient(
        DynamoDbBridgeOptions options,
        FirestoreDb firestore,
        Dictionary<string, string>? sharedTokens)
        : base(
            firestore,
            options.SchemaMode ?? SchemaModeExtensions.FromEnvironment(),
            options.BoundAuditActor)
    {
        ProjectId = options.ProjectId;
        DatabaseId = options.DatabaseId;
        _strictItemLimit = options.StrictItemLimit;
        _backend = options.Backend ?? new FirestoreBackend(firestore);
        _txTokens = sharedTokens ?? new Dictionary<string, string>();
    }

    public static CallSettings CreateAuditCallSettings() =>
        CallSettings.FromHeaderMutation(metadata =>
        {
            var reason = CurrentReason.Value;
            if (!string.IsNullOrEmpty(reason))
            {
                metadata.Add(AuditSanitizer.MetadataRequestReason, reason);
            }
        });

    private static FirestoreDb BuildFirestore(DynamoDbBridgeOptions opts)
    {
        if (opts.FirestoreDb is not null) return opts.FirestoreDb;
        var settings = FirestoreSettings.GetDefault();
        settings.CallSettings = settings.CallSettings is null
            ? CreateAuditCallSettings()
            : settings.CallSettings.MergedWith(CreateAuditCallSettings());
        return new FirestoreDbBuilder
        {
            ProjectId = opts.ProjectId,
            DatabaseId = opts.DatabaseId,
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
            Settings = settings,
        }.Build();
    }

    public new DynamoDbBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new DynamoDbBridgeClient(
            new DynamoDbBridgeOptions
            {
                ProjectId = ProjectId,
                DatabaseId = DatabaseId,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                FirestoreDb = NativeClient,
                Backend = _backend,
                StrictItemLimit = _strictItemLimit,
            },
            NativeClient,
            _txTokens);
    }

    private async Task<T> WithAuditReasonAsync<T>(string op, string table, Func<Task<T>> action)
    {
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = $"dynamodb.{op}", Table = table });
        headers.ToGrpcMetadata().TryGetValue(AuditSanitizer.MetadataRequestReason, out var reason);
        var prev = CurrentReason.Value;
        CurrentReason.Value = string.IsNullOrEmpty(reason) ? null : reason;
        try
        {
            return await action().ConfigureAwait(false);
        }
        finally
        {
            CurrentReason.Value = prev;
        }
    }

    public async Task PutItemAsync(
        string tableName,
        IReadOnlyDictionary<string, DynamoAttributeValue> item,
        string? conditionExpression = null,
        CancellationToken ct = default,
        IReadOnlyDictionary<string, string>? expressionAttributeNames = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null)
    {
        if (item is null || item.Count == 0) throw new ValidationException("Item cannot be empty");
        var id = DocIdForKey(ExtractKey(item));
        var fields = DynamoDbCodec.ItemToDocumentFields(item, SchemaMode, _strictItemLimit);
        await WithAuditReasonAsync<object?>("PutItem", tableName, async () =>
        {
            if (conditionExpression is not null)
            {
                ValidateConditionExpression(conditionExpression, expressionAttributeNames, expressionAttributeValues);
                await _backend.RunTransactionAsync<object?>(async tx =>
                {
                    var existing = await tx.GetAsync(tableName, id, ct).ConfigureAwait(false);
                    var existingItem = existing is null ? null : DynamoDbCodec.DocumentFieldsToItem(existing);
                    if (!EvaluateConditionExpression(conditionExpression, existingItem, expressionAttributeNames, expressionAttributeValues))
                    {
                        throw new ConditionalCheckFailedException(
                            "The conditional request failed",
                            existingItem);
                    }
                    tx.Set(tableName, id, fields);
                    return null;
                }, ct).ConfigureAwait(false);
            }
            else
            {
                await _backend.SetAsync(tableName, id, fields, ct).ConfigureAwait(false);
            }
            return null;
        }).ConfigureAwait(false);
    }

    public async Task<Dictionary<string, DynamoAttributeValue>?> GetItemAsync(
        string tableName,
        IReadOnlyDictionary<string, DynamoAttributeValue> key,
        CancellationToken ct = default)
    {
        var id = DocIdForKey(key);
        return await WithAuditReasonAsync("GetItem", tableName, async () =>
        {
            var fields = await _backend.GetAsync(tableName, id, ct).ConfigureAwait(false);
            return fields is null ? null : DynamoDbCodec.DocumentFieldsToItem(fields);
        }).ConfigureAwait(false);
    }

    public async Task DeleteItemAsync(
        string tableName,
        IReadOnlyDictionary<string, DynamoAttributeValue> key,
        CancellationToken ct = default,
        string? conditionExpression = null,
        IReadOnlyDictionary<string, string>? expressionAttributeNames = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null)
    {
        var id = DocIdForKey(key);
        await WithAuditReasonAsync<object?>("DeleteItem", tableName, async () =>
        {
            if (conditionExpression is not null)
            {
                ValidateConditionExpression(conditionExpression, expressionAttributeNames, expressionAttributeValues);
                await _backend.RunTransactionAsync<object?>(async tx =>
                {
                    var existing = await tx.GetAsync(tableName, id, ct).ConfigureAwait(false);
                    var existingItem = existing is null ? null : DynamoDbCodec.DocumentFieldsToItem(existing);
                    if (!EvaluateConditionExpression(conditionExpression, existingItem, expressionAttributeNames, expressionAttributeValues))
                    {
                        throw new ConditionalCheckFailedException("The conditional request failed", existingItem);
                    }
                    tx.Delete(tableName, id);
                    return null;
                }, ct).ConfigureAwait(false);
            }
            else
            {
                await _backend.DeleteAsync(tableName, id, ct).ConfigureAwait(false);
            }
            return null;
        }).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<Dictionary<string, DynamoAttributeValue>>> ScanAsync(
        string tableName,
        string? filterExpression = null,
        IReadOnlyDictionary<string, string>? expressionAttributeNames = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null,
        int? limit = null,
        CancellationToken ct = default)
    {
        if (limit is <= 0) throw new ValidationException("Limit must be greater than or equal to 1");
        string effectiveFilter = filterExpression ?? string.Empty;
        var compiled = CompileDdbExpression(effectiveFilter, expressionAttributeNames, expressionAttributeValues, tableName);

        return await WithAuditReasonAsync("Scan", tableName, async () =>
        {
            var rawDocs = await _backend.ListAsync(tableName, ct).ConfigureAwait(false);
            var items = new List<Dictionary<string, DynamoAttributeValue>>(rawDocs.Count);
            var wireDocs = new List<IReadOnlyDictionary<string, object?>>(rawDocs.Count);
            foreach (var doc in rawDocs)
            {
                var decoded = DynamoDbCodec.DocumentFieldsToItem(doc);
                items.Add(decoded);
                wireDocs.Add(ToWireObjectMap(decoded));
            }

            if (string.IsNullOrWhiteSpace(effectiveFilter))
            {
                try
                {
                    BridgeQueryKernel.EnforceResidualScanCeiling(items.Count);
                }
                catch (BridgeQueryException ex)
                {
                    throw MapKernelException(ex);
                }
                return limit.HasValue && items.Count > limit.Value ? items.Take(limit.Value).ToList() : items;
            }

            var extraFields = BuildDdbExtraFields(expressionAttributeNames, expressionAttributeValues, wireItems: true);
            int[] matchedIdx;
            try
            {
                matchedIdx = BridgeQueryKernel.Shared.EvalProjectedResidualIndices(
                    "ddb-expr",
                    effectiveFilter,
                    compiled,
                    wireDocs,
                    extraFields,
                    schemaMode: SchemaMode.BilingualNative);
            }
            catch (BridgeQueryException ex)
            {
                throw MapKernelException(ex);
            }

            var matched = new List<Dictionary<string, DynamoAttributeValue>>(matchedIdx.Length);
            foreach (int idx in matchedIdx)
            {
                matched.Add(items[idx]);
                if (limit.HasValue && matched.Count >= limit.Value) break;
            }
            return matched;
        }).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<Dictionary<string, DynamoAttributeValue>>> ExecutePartiQLAsync(
        string statement,
        IReadOnlyList<DynamoAttributeValue>? parameters = null,
        CancellationToken ct = default,
        string? tableName = null)
    {
        if (string.IsNullOrWhiteSpace(statement))
        {
            throw new ValidationException("PartiQL statement cannot be empty");
        }

        var compiled = CompilePartiQL(statement, parameters);
        string resolvedTable = !string.IsNullOrEmpty(tableName)
            ? tableName
            : (!string.IsNullOrEmpty(compiled.PushdownPlan.Query.Collection)
                ? compiled.PushdownPlan.Query.Collection
                : ExtractPartiQLTableName(statement));
        if (string.IsNullOrEmpty(resolvedTable))
        {
            throw new ValidationException("PartiQL statement missing table name");
        }

        return await WithAuditReasonAsync("ExecuteStatement", resolvedTable, async () =>
        {
            var rawDocs = await _backend.ListAsync(resolvedTable, ct).ConfigureAwait(false);
            var items = new List<Dictionary<string, DynamoAttributeValue>>(rawDocs.Count);
            var wireDocs = new List<IReadOnlyDictionary<string, object?>>(rawDocs.Count);
            foreach (var doc in rawDocs)
            {
                var decoded = DynamoDbCodec.DocumentFieldsToItem(doc);
                items.Add(decoded);
                wireDocs.Add(ToWireObjectMap(decoded));
            }

            var extraFields = BuildPartiQLExtraFields(parameters, wireItems: true);
            int[] matchedIdx;
            try
            {
                matchedIdx = BridgeQueryKernel.Shared.EvalProjectedResidualIndices(
                    "ddb-partiql",
                    statement,
                    compiled,
                    wireDocs,
                    extraFields,
                    schemaMode: SchemaMode.BilingualNative);
            }
            catch (BridgeQueryException ex)
            {
                throw MapKernelException(ex);
            }

            var matched = new List<Dictionary<string, DynamoAttributeValue>>(matchedIdx.Length);
            foreach (int idx in matchedIdx)
            {
                matched.Add(items[idx]);
            }
            return matched;
        }).ConfigureAwait(false);
    }

    public async Task TransactWritePutsAsync(
        IReadOnlyList<TransactPutRequest> puts,
        string? clientRequestToken = null,
        CancellationToken ct = default)
    {
        foreach (var p in puts)
        {
            if (p.Item is null || p.Item.Count == 0) throw new ValidationException("Item cannot be empty");
            if (!string.IsNullOrWhiteSpace(p.ConditionExpression))
            {
                ValidateConditionExpression(p.ConditionExpression, p.ExpressionAttributeNames, p.ExpressionAttributeValues);
            }
        }
        var fingerprint = JsonSerializer.Serialize(puts.Select(p => new
        {
            p.TableName,
            Item = p.Item.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToDictionary(kv => kv.Key, kv => kv.Value.ToWireMap()),
        }));
        if (!string.IsNullOrEmpty(clientRequestToken))
        {
            if (_txTokens.TryGetValue(clientRequestToken, out var prev))
            {
                if (!string.Equals(prev, fingerprint, StringComparison.Ordinal))
                    throw new IdempotentParameterMismatchException();
                return;
            }
        }

        await WithAuditReasonAsync<object?>("TransactWriteItems", "<tx>", async () =>
            await _backend.RunTransactionAsync<object?>(async tx =>
            {
                var reasons = new List<CancellationReason>();
                var failed = false;
                var writes = new List<(string Table, string Id, Dictionary<string, object?> Fields)>();
                foreach (var p in puts)
                {
                    var id = DocIdForKey(ExtractKey(p.Item));
                    var existing = await tx.GetAsync(p.TableName, id, ct).ConfigureAwait(false);
                    var existingItem = existing is null ? null : DynamoDbCodec.DocumentFieldsToItem(existing);
                    if (!EvaluateConditionExpression(p.ConditionExpression, existingItem, p.ExpressionAttributeNames, p.ExpressionAttributeValues))
                    {
                        failed = true;
                        reasons.Add(new CancellationReason("ConditionalCheckFailed", "", existingItem));
                    }
                    else
                    {
                        reasons.Add(new CancellationReason("None"));
                        writes.Add((p.TableName, id, DynamoDbCodec.ItemToDocumentFields(p.Item, SchemaMode, _strictItemLimit)));
                    }
                }
                if (failed) throw new TransactionCanceledException("Transaction cancelled", reasons);

                foreach (var (t, id, fields) in writes)
                {
                    tx.Set(t, id, fields);
                }
                return null;
            }, ct).ConfigureAwait(false)).ConfigureAwait(false);

        if (!string.IsNullOrEmpty(clientRequestToken)) _txTokens[clientRequestToken] = fingerprint;
    }

    public static QueryCompileResult CompileDdbExpression(
        string? expression,
        IReadOnlyDictionary<string, string>? names = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values = null,
        string? tableName = null)
    {
        var reqFields = new List<BatchField>(5)
        {
            new("dialect", BatchValue.FromString("ddb-expr")),
            new("query", BatchValue.FromString(expression ?? string.Empty)),
        };
        if (!string.IsNullOrEmpty(tableName))
        {
            reqFields.Add(new("table", BatchValue.FromString(tableName)));
        }
        if (names is { Count: > 0 })
        {
            reqFields.Add(new("names", BatchValue.FromClrObject(names)));
        }
        if (values is { Count: > 0 })
        {
            reqFields.Add(new("values", ToWireValuesBatchValue(values)));
        }
        try
        {
            return BridgeQueryKernel.Shared.CompileQuery(BatchValue.FromObject(reqFields));
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
    }

    public static QueryCompileResult CompilePartiQL(
        string statement,
        IReadOnlyList<DynamoAttributeValue>? parameters = null)
    {
        var reqFields = new List<BatchField>(3)
        {
            new("dialect", BatchValue.FromString("ddb-partiql")),
            new("query", BatchValue.FromString(statement)),
        };
        if (parameters is { Count: > 0 })
        {
            reqFields.Add(new("params", BatchValue.FromArray(parameters.Select(p => BatchValue.FromClrObject(p.ToWireMap())).ToArray())));
        }
        try
        {
            return BridgeQueryKernel.Shared.CompileQuery(BatchValue.FromObject(reqFields));
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
    }

    public static bool EvaluateConditionExpression(
        string? conditionExpression,
        IReadOnlyDictionary<string, DynamoAttributeValue>? existingItem,
        IReadOnlyDictionary<string, string>? names = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values = null)
    {
        if (string.IsNullOrWhiteSpace(conditionExpression))
        {
            return true;
        }
        ValidateConditionExpression(conditionExpression, names, values);
        var wireDoc = existingItem is null
            ? BatchValue.FromObject(Array.Empty<BatchField>())
            : BatchValue.FromClrObject(ToWireObjectMap(existingItem));
        var reqFields = new List<BatchField>(6)
        {
            new("dialect", BatchValue.FromString("ddb-expr")),
            new("query", BatchValue.FromString(conditionExpression)),
            new("wireItems", BatchValue.FromBool(true)),
            new("docs", BatchValue.FromArray([wireDoc])),
        };
        if (names is { Count: > 0 })
        {
            reqFields.Add(new("names", BatchValue.FromClrObject(names)));
        }
        if (values is { Count: > 0 })
        {
            reqFields.Add(new("values", ToWireValuesBatchValue(values)));
        }
        try
        {
            var res = BridgeQueryKernel.Shared.EvalResidualBatch(BatchValue.FromObject(reqFields));
            return res.MatchedIndices.Length > 0;
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
    }

    private static void ValidateConditionExpression(
        string conditionExpression,
        IReadOnlyDictionary<string, string>? names,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values)
    {
        _ = CompileDdbExpression(conditionExpression, names, values);
    }

    private static List<BatchField> BuildDdbExtraFields(
        IReadOnlyDictionary<string, string>? names,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values,
        bool wireItems)
    {
        var fields = new List<BatchField>(3)
        {
            new("wireItems", BatchValue.FromBool(wireItems)),
        };
        if (names is { Count: > 0 })
        {
            fields.Add(new("names", BatchValue.FromClrObject(names)));
        }
        if (values is { Count: > 0 })
        {
            fields.Add(new("values", ToWireValuesBatchValue(values)));
        }
        return fields;
    }

    private static List<BatchField> BuildPartiQLExtraFields(
        IReadOnlyList<DynamoAttributeValue>? parameters,
        bool wireItems)
    {
        var fields = new List<BatchField>(2)
        {
            new("wireItems", BatchValue.FromBool(wireItems)),
        };
        if (parameters is { Count: > 0 })
        {
            fields.Add(new("params", BatchValue.FromArray(parameters.Select(p => BatchValue.FromClrObject(p.ToWireMap())).ToArray())));
        }
        return fields;
    }

    private static BatchValue ToWireValuesBatchValue(IReadOnlyDictionary<string, DynamoAttributeValue> values)
    {
        var fields = new List<BatchField>(values.Count);
        foreach (var (k, v) in values)
        {
            fields.Add(new(k, BatchValue.FromClrObject(v.ToWireMap())));
        }
        return BatchValue.FromObject(fields);
    }

    private static Dictionary<string, object?> ToWireObjectMap(IReadOnlyDictionary<string, DynamoAttributeValue> item)
    {
        var dict = new Dictionary<string, object?>(item.Count, StringComparer.Ordinal);
        foreach (var (k, v) in item)
        {
            dict[k] = v.ToWireMap();
        }
        return dict;
    }

    private static string ExtractPartiQLTableName(string statement)
    {
        var idx = statement.IndexOf("FROM", StringComparison.OrdinalIgnoreCase);
        if (idx < 0) return string.Empty;
        string rest = statement[(idx + 4)..].TrimStart();
        if (rest.StartsWith('"'))
        {
            int end = rest.IndexOf('"', 1);
            if (end > 1)
            {
                string full = rest[1..end];
                int dot = full.IndexOf('.', StringComparison.Ordinal);
                return dot > 0 ? full[..dot] : full;
            }
        }
        int ws = 0;
        while (ws < rest.Length && !char.IsWhiteSpace(rest[ws]) && rest[ws] is not ('.' or ';')) ws++;
        return ws > 0 ? rest[..ws] : string.Empty;
    }

    private static DynamoDbBridgeException MapKernelException(BridgeQueryException ex)
    {
        if (string.Equals(ex.Code, "ConditionalCheckFailedException", StringComparison.Ordinal))
        {
            return new ConditionalCheckFailedException(ex.DiagnosticMessage, errorOrigin: ex.ErrorOrigin);
        }
        return new ValidationException(ex.DiagnosticMessage, ex.ErrorOrigin);
    }

    private static IReadOnlyDictionary<string, DynamoAttributeValue> ExtractKey(IReadOnlyDictionary<string, DynamoAttributeValue> item)
    {
        if (item.TryGetValue("PK", out var pk))
        {
            var dict = new Dictionary<string, DynamoAttributeValue> { ["PK"] = pk };
            if (item.TryGetValue("SK", out var sk)) dict["SK"] = sk;
            return dict;
        }
        return item;
    }

    private static string DocIdForKey(IReadOnlyDictionary<string, DynamoAttributeValue> key)
    {
        if (key.Count == 0) throw new ValidationException("Key cannot be empty");
        if (key.TryGetValue("PK", out var pk))
        {
            var encPk = EncodeKey(pk, false);
            return key.TryGetValue("SK", out var sk) ? $"{encPk}#~#{EncodeKey(sk, true)}" : encPk;
        }
        return string.Join("#~#", key.OrderBy(kv => kv.Key, StringComparer.Ordinal)
            .Select((kv, idx) => EncodeKey(kv.Value, idx > 0)));
    }

    private static string EncodeKey(DynamoAttributeValue av, bool isSortKey) => av.Type switch
    {
        DynamoAttributeType.S => isSortKey
            ? DynamoDbCodec.EncodeOrderedStringKey(av.S ?? "")
            : DynamoDbCodec.EncodeDocKeyComponent(av.S ?? ""),
        DynamoAttributeType.N => DynamoDbCodec.EncodeElen(av.N ?? "0"),
        DynamoAttributeType.B => Convert.ToHexString(av.B ?? []).ToLowerInvariant(),
        _ => throw new ValidationException($"Unsupported key AttributeValue type {av.Type}"),
    };

    private sealed class FirestoreBackend(FirestoreDb fs) : IDocumentStoreBackend
    {
        public async Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct)
        {
            var snap = await fs.Collection(collection).Document(id).GetSnapshotAsync(ct).ConfigureAwait(false);
            return snap.Exists ? snap.ToDictionary() : null;
        }

        public Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct) =>
            fs.Collection(collection).Document(id).SetAsync(fields, cancellationToken: ct);

        public Task DeleteAsync(string collection, string id, CancellationToken ct) =>
            fs.Collection(collection).Document(id).DeleteAsync(cancellationToken: ct);

        public async Task<IReadOnlyList<Dictionary<string, object?>>> ListAsync(string collection, CancellationToken ct)
        {
            var snap = await fs.Collection(collection).GetSnapshotAsync(ct).ConfigureAwait(false);
            var list = new List<Dictionary<string, object?>>(snap.Documents.Count);
            foreach (var doc in snap.Documents)
            {
                list.Add(doc.ToDictionary());
            }
            return list;
        }

        public Task<T> RunTransactionAsync<T>(Func<ITxContext, Task<T>> fn, CancellationToken ct) =>
            fs.RunTransactionAsync(async ftx =>
            {
                var txCtx = new FirestoreTxContext(fs, ftx);
                return await fn(txCtx).ConfigureAwait(false);
            }, cancellationToken: ct);

        private sealed class FirestoreTxContext(FirestoreDb fs, Transaction ftx) : ITxContext
        {
            public async Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct)
            {
                var snap = await ftx.GetSnapshotAsync(fs.Collection(collection).Document(id), ct).ConfigureAwait(false);
                return snap.Exists ? snap.ToDictionary() : null;
            }

            public void Set(string collection, string id, Dictionary<string, object?> fields) =>
                ftx.Set(fs.Collection(collection).Document(id), fields);

            public void Delete(string collection, string id) =>
                ftx.Delete(fs.Collection(collection).Document(id));
        }
    }
}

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

public sealed record DocumentEntry(string Id, Dictionary<string, object?> Fields);

public sealed record ScanRangeResult(IReadOnlyList<DocumentEntry> Docs, bool HasMore);

public sealed record QueryPageResult(
    IReadOnlyList<Dictionary<string, DynamoAttributeValue>> Items,
    int Count,
    int ScannedCount,
    Dictionary<string, DynamoAttributeValue>? LastEvaluatedKey);

public interface IDocumentStoreBackend
{
    Task<Dictionary<string, object?>?> GetAsync(string collection, string id, CancellationToken ct = default);
    Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default);
    Task DeleteAsync(string collection, string id, CancellationToken ct = default);

    Task<IReadOnlyList<Dictionary<string, object?>>> ListAsync(string collection, CancellationToken ct = default) =>
        Task.FromException<IReadOnlyList<Dictionary<string, object?>>>(new NotSupportedException("ListAsync not implemented on backend"));

    async Task<ScanRangeResult> ScanRangeAsync(
        string collection,
        QueryKeyRange keyRange,
        int? maxReadDocs = null,
        CancellationToken ct = default)
    {
        var raw = await ListAsync(collection, ct).ConfigureAwait(false);
        var entries = new List<DocumentEntry>(raw.Count);
        for (int i = 0; i < raw.Count; i++)
        {
            var doc = raw[i];
            var id = DynamoDbBridgeClient.TryDocIdForFields(doc) ?? $"~{i}";
            if (DynamoDbBridgeClient.MatchesKeyRange(id, keyRange))
            {
                entries.Add(new DocumentEntry(id, doc));
            }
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
        return new ScanRangeResult(entries, hasMore);
    }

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

    public async Task<QueryPageResult> QueryAsync(
        string tableName,
        string? keyConditionExpression = null,
        string? filterExpression = null,
        string? projectionExpression = null,
        IReadOnlyDictionary<string, string>? expressionAttributeNames = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null,
        IReadOnlyDictionary<string, object?>? tableSchema = null,
        string? indexName = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? exclusiveStartKey = null,
        int? limit = null,
        bool scanIndexForward = true,
        string? select = null,
        CancellationToken ct = default)
    {
        if (limit is <= 0) throw new ValidationException("Limit must be greater than or equal to 1");
        return await WithAuditReasonAsync("Query", tableName, () => ExecutePagedQueryOrScanAsync(
            tableName,
            keyConditionExpression,
            filterExpression,
            projectionExpression,
            expressionAttributeNames,
            expressionAttributeValues,
            tableSchema,
            indexName,
            exclusiveStartKey,
            limit,
            scanIndexForward,
            select,
            isScan: false,
            ct)).ConfigureAwait(false);
    }

    public async Task<QueryPageResult> ScanPageAsync(
        string tableName,
        string? filterExpression = null,
        string? projectionExpression = null,
        IReadOnlyDictionary<string, string>? expressionAttributeNames = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null,
        IReadOnlyDictionary<string, object?>? tableSchema = null,
        string? indexName = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? exclusiveStartKey = null,
        int? limit = null,
        string? select = null,
        CancellationToken ct = default)
    {
        if (limit is <= 0) throw new ValidationException("Limit must be greater than or equal to 1");
        return await WithAuditReasonAsync("Scan", tableName, () => ExecutePagedQueryOrScanAsync(
            tableName,
            keyConditionExpression: null,
            filterExpression,
            projectionExpression,
            expressionAttributeNames,
            expressionAttributeValues,
            tableSchema,
            indexName,
            exclusiveStartKey,
            limit,
            scanForward: true,
            select,
            isScan: true,
            ct)).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<Dictionary<string, DynamoAttributeValue>>> ScanAsync(
        string tableName,
        string? filterExpression = null,
        IReadOnlyDictionary<string, string>? expressionAttributeNames = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null,
        int? limit = null,
        CancellationToken ct = default)
    {
        var page = await ScanPageAsync(
            tableName,
            filterExpression,
            projectionExpression: null,
            expressionAttributeNames,
            expressionAttributeValues,
            tableSchema: null,
            indexName: null,
            exclusiveStartKey: null,
            limit,
            select: null,
            ct).ConfigureAwait(false);
        return page.Items;
    }

    private async Task<QueryPageResult> ExecutePagedQueryOrScanAsync(
        string tableName,
        string? keyConditionExpression,
        string? filterExpression,
        string? projectionExpression,
        IReadOnlyDictionary<string, string>? expressionAttributeNames,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues,
        IReadOnlyDictionary<string, object?>? tableSchema,
        string? indexName,
        IReadOnlyDictionary<string, DynamoAttributeValue>? exclusiveStartKey,
        int? limit,
        bool scanForward,
        string? select,
        bool isScan,
        CancellationToken ct)
    {
        var resolvedSchema = ResolveTableSchema(tableName, tableSchema, keyConditionExpression, exclusiveStartKey);
        int maxScanDocs = BridgeQueryKernel.MaxResidualScanDocsFromEnv();
        int? fetchLimit = ComputeFetchLimit(limit, maxScanDocs);

        var reqFields = new List<BatchField>(12)
        {
            new("dialect", BatchValue.FromString("ddb-expr")),
            new("query", BatchValue.FromString(filterExpression ?? string.Empty)),
            new("schemaMode", BatchValue.FromString(SchemaModeExtensions.ToWireValue(SchemaMode.BilingualNative))),
            new("maxScanDocs", BatchValue.FromInt64(maxScanDocs)),
            new("scanForward", BatchValue.FromBool(!isScan && scanForward)),
        };
        if (resolvedSchema is { Count: > 0 })
        {
            reqFields.Add(new("tableSchema", BatchValue.FromClrObject(resolvedSchema)));
        }
        else if (!string.IsNullOrEmpty(tableName))
        {
            reqFields.Add(new("table", BatchValue.FromString(tableName)));
        }
        if (!string.IsNullOrEmpty(indexName))
        {
            reqFields.Add(new("indexName", BatchValue.FromString(indexName)));
        }
        if (!isScan && !string.IsNullOrEmpty(keyConditionExpression))
        {
            reqFields.Add(new("keyCondition", BatchValue.FromString(keyConditionExpression)));
        }
        if (!string.IsNullOrEmpty(projectionExpression))
        {
            reqFields.Add(new("projection", BatchValue.FromString(projectionExpression)));
        }
        if (expressionAttributeNames is { Count: > 0 })
        {
            reqFields.Add(new("names", BatchValue.FromClrObject(expressionAttributeNames)));
        }
        if (expressionAttributeValues is { Count: > 0 })
        {
            reqFields.Add(new("values", ToWireValuesBatchValue(expressionAttributeValues)));
        }
        if (exclusiveStartKey is { Count: > 0 })
        {
            reqFields.Add(new("exclusiveStartKey", BatchValue.FromClrObject(ToWireObjectMap(exclusiveStartKey))));
        }
        if (limit.HasValue)
        {
            reqFields.Add(new("limit", BatchValue.FromInt64(limit.Value)));
        }
        if (!string.IsNullOrEmpty(select))
        {
            reqFields.Add(new("select", BatchValue.FromString(select)));
        }

        QueryCompileResult compiled;
        try
        {
            compiled = BridgeQueryKernel.Shared.CompileQuery(BatchValue.FromObject(reqFields));
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }

        var pushdown = compiled.PushdownPlan;
        var baseKr = pushdown.Query.KeyRange;
        string collectionName = !string.IsNullOrEmpty(indexName) && !string.IsNullOrEmpty(baseKr.Collection)
            ? baseKr.Collection
            : tableName;

        string startAfter = baseKr.StartAfter;
        if ((isScan || string.IsNullOrEmpty(keyConditionExpression))
            && string.IsNullOrEmpty(startAfter)
            && exclusiveStartKey is { Count: > 0 })
        {
            startAfter = DocIdForKeyWithSchema(exclusiveStartKey, resolvedSchema);
        }
        bool descending = !isScan && (string.IsNullOrEmpty(keyConditionExpression) ? !scanForward : baseKr.Descending);
        var effectiveKr = new QueryKeyRange(
            collectionName,
            isScan ? string.Empty : baseKr.PrefixId,
            isScan ? string.Empty : baseKr.StartAt,
            isScan ? string.Empty : baseKr.AfterId,
            startAfter,
            isScan ? string.Empty : baseKr.EndAt,
            isScan ? string.Empty : baseKr.EndBefore,
            limit ?? 0,
            descending);

        bool skFallback = !isScan && string.Equals(pushdown.FallbackReason, "unsupported_sk_hex_range", StringComparison.Ordinal);
        QueryKeyRange? supX = !isScan && pushdown.SupplementalXRange is not null
            ? pushdown.SupplementalXRange with { Collection = collectionName }
            : null;

        List<DocumentEntry> rawEntries;
        bool rangeHasMore;
        if (skFallback)
        {
            var prefixKr = new QueryKeyRange(collectionName, effectiveKr.PrefixId, "", "", "", "", "", 0, !scanForward);
            int? capRead = maxScanDocs > 0 ? maxScanDocs + 1 : null;
            var sr = await _backend.ScanRangeAsync(collectionName, prefixKr, capRead, ct).ConfigureAwait(false);
            rawEntries = sr.Docs.ToList();
            rangeHasMore = sr.HasMore;
        }
        else
        {
            var primary = await _backend.ScanRangeAsync(collectionName, effectiveKr, fetchLimit, ct).ConfigureAwait(false);
            rangeHasMore = primary.HasMore;
            if (supX is not null)
            {
                var extra = await _backend.ScanRangeAsync(collectionName, supX, fetchLimit, ct).ConfigureAwait(false);
                rangeHasMore = primary.HasMore || extra.HasMore;
                var byId = new Dictionary<string, DocumentEntry>(StringComparer.Ordinal);
                foreach (var e in primary.Docs) byId[e.Id] = e;
                foreach (var e in extra.Docs) byId[e.Id] = e;
                rawEntries = byId.Values.ToList();
            }
            else
            {
                rawEntries = primary.Docs.ToList();
            }
        }

        try
        {
            BridgeQueryKernel.EnforceResidualScanCeiling(rawEntries.Count, maxScanDocs);
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }

        var entries = rawEntries;
        if (!isScan && !string.IsNullOrEmpty(keyConditionExpression))
        {
            entries = FilterEntriesByExpr(entries, keyConditionExpression, expressionAttributeNames, expressionAttributeValues, maxScanDocs);
        }

        string? skName = SortKeyNameForSchema(resolvedSchema, indexName);
        if (!isScan && (skFallback || supX is not null))
        {
            entries = entries.OrderBy(e => e, Comparer<DocumentEntry>.Create((a, b) =>
            {
                int cmp = 0;
                if (skName is not null)
                {
                    var ia = DynamoDbCodec.DocumentFieldsToItem(a.Fields);
                    var ib = DynamoDbCodec.DocumentFieldsToItem(b.Fields);
                    if (ia.TryGetValue(skName, out var av) && ib.TryGetValue(skName, out var bv))
                    {
                        cmp = CompareScalarAv(av, bv);
                    }
                }
                if (cmp == 0) cmp = string.CompareOrdinal(a.Id, b.Id);
                return scanForward ? cmp : -cmp;
            })).ToList();

            if (exclusiveStartKey is { Count: > 0 })
            {
                int startIdx = entries.FindIndex(e => ItemMatchesKey(DynamoDbCodec.DocumentFieldsToItem(e.Fields), exclusiveStartKey));
                if (startIdx >= 0)
                {
                    entries = entries.Skip(startIdx + 1).ToList();
                }
                else if (supX is not null && skName is not null && exclusiveStartKey.TryGetValue(skName, out var eskSk))
                {
                    string cursorId = DocIdForKeyWithSchema(exclusiveStartKey, resolvedSchema);
                    entries = entries.Where(e =>
                    {
                        var it = DynamoDbCodec.DocumentFieldsToItem(e.Fields);
                        if (!it.TryGetValue(skName, out var itSk)) return true;
                        int cmp = CompareScalarAv(itSk, eskSk);
                        bool drop = scanForward
                            ? cmp < 0 || (cmp == 0 && string.CompareOrdinal(e.Id, cursorId) <= 0)
                            : cmp > 0 || (cmp == 0 && string.CompareOrdinal(e.Id, cursorId) >= 0);
                        return !drop;
                    }).ToList();
                }
            }
        }

        // Pre-filter Limit window (matches AWS DynamoDB & Stage 1 handler_query.go).
        bool hasMore = false;
        var windowEntries = entries;
        if (limit.HasValue)
        {
            if (entries.Count > limit.Value)
            {
                hasMore = true;
                windowEntries = entries.Take(limit.Value).ToList();
            }
            else if (entries.Count == limit.Value && rangeHasMore)
            {
                hasMore = true;
            }
        }

        int scannedCount = windowEntries.Count;
        var matchedEntries = windowEntries;
        if (!string.IsNullOrEmpty(filterExpression))
        {
            matchedEntries = FilterEntriesByExpr(windowEntries, filterExpression, expressionAttributeNames, expressionAttributeValues, maxScanDocs);
        }

        bool isCount = string.Equals(select, "COUNT", StringComparison.OrdinalIgnoreCase);
        var outItems = new List<Dictionary<string, DynamoAttributeValue>>(isCount ? 0 : matchedEntries.Count);
        if (!isCount)
        {
            foreach (var e in matchedEntries)
            {
                var item = DynamoDbCodec.DocumentFieldsToItem(e.Fields);
                if (!string.IsNullOrEmpty(projectionExpression))
                {
                    item = ApplySimpleProjection(item, projectionExpression, expressionAttributeNames);
                }
                outItems.Add(item);
            }
        }

        Dictionary<string, DynamoAttributeValue>? lek = null;
        if (hasMore && windowEntries.Count > 0)
        {
            var lastItem = DynamoDbCodec.DocumentFieldsToItem(windowEntries[^1].Fields);
            var candidateLek = ExtractKeyForSchema(lastItem, resolvedSchema, indexName);
            if (candidateLek.Count > 0) lek = candidateLek;
        }
        return new QueryPageResult(outItems, matchedEntries.Count, scannedCount, lek);
    }

    private static List<DocumentEntry> FilterEntriesByExpr(
        List<DocumentEntry> entries,
        string expr,
        IReadOnlyDictionary<string, string>? names,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values,
        int maxScanDocs)
    {
        if (entries.Count == 0) return entries;
        var subNames = SubsetNames(expr, names);
        var subValues = SubsetValues(expr, values);
        var compiled = CompileDdbExpression(expr, subNames, subValues);
        var wireDocs = new List<IReadOnlyDictionary<string, object?>>(entries.Count);
        foreach (var e in entries)
        {
            wireDocs.Add(ToWireObjectMap(DynamoDbCodec.DocumentFieldsToItem(e.Fields)));
        }
        var extraFields = BuildDdbExtraFields(subNames, subValues, wireItems: true);
        int[] matchedIdx;
        try
        {
            matchedIdx = BridgeQueryKernel.Shared.EvalProjectedResidualIndices(
                "ddb-expr",
                expr,
                compiled,
                wireDocs,
                extraFields,
                schemaMode: SchemaMode.BilingualNative,
                maxScanDocsOverride: maxScanDocs);
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
        var outEntries = new List<DocumentEntry>(matchedIdx.Length);
        foreach (int idx in matchedIdx)
        {
            outEntries.Add(entries[idx]);
        }
        return outEntries;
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
            int maxScanDocs = BridgeQueryKernel.MaxResidualScanDocsFromEnv();
            int? capRead = maxScanDocs > 0 ? maxScanDocs + 1 : null;
            var emptyKr = new QueryKeyRange(resolvedTable, "", "", "", "", "", "", 0, false);
            var scanned = await _backend.ScanRangeAsync(resolvedTable, emptyKr, capRead, ct).ConfigureAwait(false);
            var rawDocs = scanned.Docs.Select(d => d.Fields).ToList();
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

    internal static bool MatchesKeyRange(string docId, QueryKeyRange kr)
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

    internal static string? TryDocIdForFields(Dictionary<string, object?> fields)
    {
        var item = DynamoDbCodec.DocumentFieldsToItem(fields);
        var key = ExtractKey(item);
        if (key.Count == 0) return null;
        foreach (var av in key.Values)
        {
            if (av.Type is not (DynamoAttributeType.S or DynamoAttributeType.N or DynamoAttributeType.B))
            {
                return null;
            }
        }
        return DocIdForKey(key);
    }

    private static int? ComputeFetchLimit(int? limit, int maxScanDocs)
    {
        if (limit is > 0)
        {
            if (maxScanDocs > 0 && limit.Value > maxScanDocs) return maxScanDocs + 1;
            return limit.Value + 1;
        }
        return maxScanDocs > 0 ? maxScanDocs + 1 : null;
    }

    private static string InferAvKeyType(DynamoAttributeValue av) => av.Type switch
    {
        DynamoAttributeType.N => "N",
        DynamoAttributeType.B => "B",
        _ => "S",
    };

    private static IReadOnlyDictionary<string, object?>? ResolveTableSchema(
        string tableName,
        IReadOnlyDictionary<string, object?>? tableSchema,
        string? keyConditionExpression,
        IReadOnlyDictionary<string, DynamoAttributeValue>? exclusiveStartKey)
    {
        if (tableSchema is { Count: > 0 }) return tableSchema;
        if (string.IsNullOrEmpty(keyConditionExpression) && exclusiveStartKey is not { Count: > 0 }) return null;
        if (exclusiveStartKey is { Count: > 0 })
        {
            if (exclusiveStartKey.TryGetValue("PK", out var pkAv))
            {
                var s = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["name"] = tableName,
                    ["pk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = "PK", ["type"] = InferAvKeyType(pkAv) },
                };
                if (exclusiveStartKey.TryGetValue("SK", out var skAv))
                {
                    s["sk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = "SK", ["type"] = InferAvKeyType(skAv) };
                }
                return s;
            }
            if (exclusiveStartKey.TryGetValue("pk", out var lpkAv))
            {
                var s = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["name"] = tableName,
                    ["pk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = "pk", ["type"] = InferAvKeyType(lpkAv) },
                };
                if (exclusiveStartKey.TryGetValue("sk", out var lskAv))
                {
                    s["sk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = "sk", ["type"] = InferAvKeyType(lskAv) };
                }
                return s;
            }
            var sortedKeys = exclusiveStartKey.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
            var gs = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["name"] = tableName,
                ["pk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = sortedKeys[0], ["type"] = InferAvKeyType(exclusiveStartKey[sortedKeys[0]]) },
            };
            if (sortedKeys.Count > 1)
            {
                gs["sk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = sortedKeys[1], ["type"] = InferAvKeyType(exclusiveStartKey[sortedKeys[1]]) };
            }
            return gs;
        }
        bool lowerPk = keyConditionExpression is not null
            && System.Text.RegularExpressions.Regex.IsMatch(keyConditionExpression, @"\bpk\b")
            && !System.Text.RegularExpressions.Regex.IsMatch(keyConditionExpression, @"\bPK\b");
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["name"] = tableName,
            ["pk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = lowerPk ? "pk" : "PK", ["type"] = "S" },
            ["sk"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["name"] = lowerPk ? "sk" : "SK", ["type"] = "S" },
        };
    }

    private static string DocIdForKeyWithSchema(
        IReadOnlyDictionary<string, DynamoAttributeValue> key,
        IReadOnlyDictionary<string, object?>? schema)
    {
        if (schema is not null && schema.TryGetValue("pk", out var pkObj) && pkObj is IReadOnlyDictionary<string, object?> pkSpec
            && pkSpec.TryGetValue("name", out var pkNameObj) && pkNameObj is string pkName
            && key.TryGetValue(pkName, out var pkVal))
        {
            string encPk = EncodeKey(pkVal, false);
            if (schema.TryGetValue("sk", out var skObj) && skObj is IReadOnlyDictionary<string, object?> skSpec
                && skSpec.TryGetValue("name", out var skNameObj) && skNameObj is string skName
                && key.TryGetValue(skName, out var skVal))
            {
                return $"{encPk}#~#{EncodeKey(skVal, true)}";
            }
            return encPk;
        }
        return DocIdForKey(key);
    }

    private static Dictionary<string, DynamoAttributeValue> ExtractKeyForSchema(
        IReadOnlyDictionary<string, DynamoAttributeValue> item,
        IReadOnlyDictionary<string, object?>? schema,
        string? indexName)
    {
        var key = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
        if (schema is not null)
        {
            if (TryGetSchemaAttrName(schema, "pk") is string pkName && item.TryGetValue(pkName, out var pkVal))
            {
                key[pkName] = pkVal;
            }
            if (TryGetSchemaAttrName(schema, "sk") is string skName && item.TryGetValue(skName, out var skVal))
            {
                key[skName] = skVal;
            }
            if (!string.IsNullOrEmpty(indexName))
            {
                var idx = TryGetIndexSpec(schema, indexName);
                if (idx is not null)
                {
                    if (TryGetSchemaAttrName(idx, "pk") is string ipk && item.TryGetValue(ipk, out var ipkVal)) key[ipk] = ipkVal;
                    if (TryGetSchemaAttrName(idx, "sk") is string isk && item.TryGetValue(isk, out var iskVal)) key[isk] = iskVal;
                }
            }
            if (key.Count > 0) return key;
        }
        if (item.TryGetValue("PK", out var dpk))
        {
            key["PK"] = dpk;
            if (item.TryGetValue("SK", out var dsk)) key["SK"] = dsk;
            return key;
        }
        if (item.TryGetValue("pk", out var lpk))
        {
            key["pk"] = lpk;
            if (item.TryGetValue("sk", out var lsk)) key["sk"] = lsk;
            return key;
        }
        return key;
    }

    private static string? TryGetSchemaAttrName(IReadOnlyDictionary<string, object?> spec, string key)
    {
        if (spec.TryGetValue(key, out var raw))
        {
            if (raw is IReadOnlyDictionary<string, object?> ro && ro.TryGetValue("name", out var n) && n is not null)
                return n.ToString();
            if (raw is Dictionary<string, object?> rw && rw.TryGetValue("name", out var nr) && nr is not null)
                return nr.ToString();
        }
        return null;
    }

    private static IReadOnlyDictionary<string, object?>? TryGetIndexSpec(IReadOnlyDictionary<string, object?> schema, string indexName)
    {
        foreach (var group in new[] { "gsis", "lsis" })
        {
            if (schema.TryGetValue(group, out var raw))
            {
                object? idxObj = raw switch
                {
                    IReadOnlyDictionary<string, object?> ro => ro.TryGetValue(indexName, out var v) ? v : null,
                    _ => null,
                };
                return idxObj as IReadOnlyDictionary<string, object?>;
            }
        }
        return null;
    }

    private static string? SortKeyNameForSchema(IReadOnlyDictionary<string, object?>? schema, string? indexName)
    {
        if (schema is null) return null;
        if (!string.IsNullOrEmpty(indexName))
        {
            var idx = TryGetIndexSpec(schema, indexName);
            return idx is null ? null : TryGetSchemaAttrName(idx, "sk");
        }
        return TryGetSchemaAttrName(schema, "sk");
    }

    private static int CompareScalarAv(DynamoAttributeValue a, DynamoAttributeValue b)
    {
        if (a.Type == DynamoAttributeType.S && b.Type == DynamoAttributeType.S)
            return string.CompareOrdinal(a.S ?? "", b.S ?? "");
        if (a.Type == DynamoAttributeType.N && b.Type == DynamoAttributeType.N)
            return decimal.Parse(a.N ?? "0", System.Globalization.CultureInfo.InvariantCulture)
                .CompareTo(decimal.Parse(b.N ?? "0", System.Globalization.CultureInfo.InvariantCulture));
        if (a.Type == DynamoAttributeType.B && b.Type == DynamoAttributeType.B)
            return (a.B ?? []).AsSpan().SequenceCompareTo((b.B ?? []).AsSpan());
        return 0;
    }

    private static bool ItemMatchesKey(
        IReadOnlyDictionary<string, DynamoAttributeValue> item,
        IReadOnlyDictionary<string, DynamoAttributeValue> key)
    {
        foreach (var (k, want) in key)
        {
            if (!item.TryGetValue(k, out var got)) return false;
            if (JsonSerializer.Serialize(got.ToWireMap()) != JsonSerializer.Serialize(want.ToWireMap())) return false;
        }
        return true;
    }

    private static bool HasAliasToken(string expr, string token)
    {
        if (string.IsNullOrEmpty(expr) || string.IsNullOrEmpty(token)) return false;
        string pat = System.Text.RegularExpressions.Regex.Escape(token) + @"(?![A-Za-z0-9_])";
        return System.Text.RegularExpressions.Regex.IsMatch(expr, pat);
    }

    private static IReadOnlyDictionary<string, string>? SubsetNames(string expr, IReadOnlyDictionary<string, string>? names)
    {
        if (names is not { Count: > 0 }) return null;
        var outMap = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (k, v) in names)
        {
            if (HasAliasToken(expr, k)) outMap[k] = v;
        }
        return outMap.Count > 0 ? outMap : null;
    }

    private static IReadOnlyDictionary<string, DynamoAttributeValue>? SubsetValues(
        string expr,
        IReadOnlyDictionary<string, DynamoAttributeValue>? values)
    {
        if (values is not { Count: > 0 }) return null;
        var outMap = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
        foreach (var (k, v) in values)
        {
            if (HasAliasToken(expr, k)) outMap[k] = v;
        }
        return outMap.Count > 0 ? outMap : null;
    }

    private static Dictionary<string, DynamoAttributeValue> ApplySimpleProjection(
        Dictionary<string, DynamoAttributeValue> item,
        string projection,
        IReadOnlyDictionary<string, string>? names)
    {
        var outMap = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
        foreach (var raw in projection.Split(','))
        {
            var part = raw.Trim();
            if (part.Length == 0) continue;
            var top = part.Split(['.', '['], 2)[0].Trim();
            var resolved = names is not null && names.TryGetValue(top, out var mapped) ? mapped : top;
            if (item.TryGetValue(resolved, out var val)) outMap[resolved] = val;
        }
        return outMap;
    }

    private static IReadOnlyDictionary<string, DynamoAttributeValue> ExtractKey(IReadOnlyDictionary<string, DynamoAttributeValue> item)
    {
        if (item.TryGetValue("PK", out var pk))
        {
            var dict = new Dictionary<string, DynamoAttributeValue> { ["PK"] = pk };
            if (item.TryGetValue("SK", out var sk)) dict["SK"] = sk;
            return dict;
        }
        if (item.TryGetValue("pk", out var lpk))
        {
            var dict = new Dictionary<string, DynamoAttributeValue> { ["pk"] = lpk };
            if (item.TryGetValue("sk", out var lsk)) dict["sk"] = lsk;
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

        public async Task<ScanRangeResult> ScanRangeAsync(
            string collection,
            QueryKeyRange keyRange,
            int? maxReadDocs,
            CancellationToken ct)
        {
            var col = fs.Collection(collection);
            Query q = keyRange.Descending
                ? col.OrderByDescending(FieldPath.DocumentId)
                : col.OrderBy(FieldPath.DocumentId);
            if (!string.IsNullOrEmpty(keyRange.PrefixId))
            {
                q = q.WhereGreaterThanOrEqualTo(FieldPath.DocumentId, col.Document(keyRange.PrefixId))
                    .WhereLessThan(FieldPath.DocumentId, col.Document(keyRange.PrefixId + "\uf8ff"));
            }
            if (!string.IsNullOrEmpty(keyRange.StartAt))
            {
                q = q.WhereGreaterThanOrEqualTo(FieldPath.DocumentId, col.Document(keyRange.StartAt));
            }
            if (!string.IsNullOrEmpty(keyRange.AfterId))
            {
                q = q.WhereGreaterThan(FieldPath.DocumentId, col.Document(keyRange.AfterId));
            }
            if (!string.IsNullOrEmpty(keyRange.EndAt))
            {
                q = q.WhereLessThanOrEqualTo(FieldPath.DocumentId, col.Document(keyRange.EndAt));
            }
            if (!string.IsNullOrEmpty(keyRange.EndBefore))
            {
                q = q.WhereLessThan(FieldPath.DocumentId, col.Document(keyRange.EndBefore));
            }
            if (!string.IsNullOrEmpty(keyRange.StartAfter))
            {
                q = keyRange.Descending
                    ? q.WhereLessThan(FieldPath.DocumentId, col.Document(keyRange.StartAfter))
                    : q.WhereGreaterThan(FieldPath.DocumentId, col.Document(keyRange.StartAfter));
            }
            if (maxReadDocs is > 0)
            {
                q = q.Limit(maxReadDocs.Value);
            }
            var snap = await q.GetSnapshotAsync(ct).ConfigureAwait(false);
            var list = new List<DocumentEntry>(snap.Documents.Count);
            foreach (var doc in snap.Documents)
            {
                list.Add(new DocumentEntry(doc.Id, doc.ToDictionary()));
            }
            return new ScanRangeResult(list, false);
        }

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

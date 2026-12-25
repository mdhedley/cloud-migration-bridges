using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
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
    public IReadOnlyDictionary<string, IReadOnlyDictionary<string, object?>>? TableSchemas { get; init; }
}

public sealed record TransactPutRequest(
    string TableName,
    IReadOnlyDictionary<string, DynamoAttributeValue> Item,
    string? ConditionExpression = null,
    IReadOnlyDictionary<string, string>? ExpressionAttributeNames = null,
    IReadOnlyDictionary<string, DynamoAttributeValue>? ExpressionAttributeValues = null,
    IReadOnlyDictionary<string, object?>? TableSchema = null);

public sealed class DynamoDbBridgeClient : BridgeClient<FirestoreDb>
{
    private const string IndexDocDelim = "!~!";
    private static readonly AsyncLocal<string?> CurrentReason = new();
    private readonly IDocumentStoreBackend _backend;
    private readonly bool _strictItemLimit;
    private readonly Dictionary<string, string> _txTokens;
    private readonly ConcurrentDictionary<string, IReadOnlyDictionary<string, object?>> _tableSchemas;

    public static string? CurrentRequestReason => CurrentReason.Value;

    public string ProjectId { get; }
    public string DatabaseId { get; }

    public DynamoDbBridgeClient(DynamoDbBridgeOptions? options = null)
        : this(options ?? new DynamoDbBridgeOptions(), BuildFirestore(options ?? new DynamoDbBridgeOptions()), null, null)
    {
    }

    private DynamoDbBridgeClient(
        DynamoDbBridgeOptions options,
        FirestoreDb firestore,
        Dictionary<string, string>? sharedTokens,
        ConcurrentDictionary<string, IReadOnlyDictionary<string, object?>>? sharedSchemas)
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
        if (sharedSchemas is not null)
        {
            _tableSchemas = sharedSchemas;
        }
        else
        {
            _tableSchemas = new ConcurrentDictionary<string, IReadOnlyDictionary<string, object?>>(StringComparer.Ordinal);
            if (options.TableSchemas is not null)
            {
                foreach (var (k, v) in options.TableSchemas)
                {
                    if (!string.IsNullOrWhiteSpace(k) && v is not null)
                    {
                        _tableSchemas[k] = v;
                    }
                }
            }
        }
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
                TableSchemas = _tableSchemas,
            },
            NativeClient,
            _txTokens,
            _tableSchemas);
    }

    public void SetTableSchema(string tableName, IReadOnlyDictionary<string, object?>? schema)
    {
        if (string.IsNullOrWhiteSpace(tableName))
        {
            throw new ValidationException("TableName cannot be empty");
        }
        if (schema is null)
        {
            _tableSchemas.TryRemove(tableName, out _);
        }
        else
        {
            _tableSchemas[tableName] = schema;
        }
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
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null,
        IReadOnlyDictionary<string, object?>? tableSchema = null)
    {
        if (string.IsNullOrWhiteSpace(tableName)) throw new ValidationException("TableName cannot be empty");
        if (item is null || item.Count == 0) throw new ValidationException("Item cannot be empty");
        var resolvedSchema = ResolveExplicitOrRegisteredSchema(tableName, tableSchema);
        var id = DocIdForItemOrKey(item, resolvedSchema, isFullItem: true);
        var fields = DynamoDbCodec.ItemToDocumentFields(item, SchemaMode, _strictItemLimit);
        bool hasIndexes = HasIndexes(resolvedSchema);
        if (conditionExpression is not null)
        {
            ValidateConditionExpression(conditionExpression, expressionAttributeNames, expressionAttributeValues);
        }
        await WithAuditReasonAsync<object?>("PutItem", tableName, async () =>
        {
            if (conditionExpression is not null || hasIndexes)
            {
                await _backend.RunTransactionAsync<object?>(async tx =>
                {
                    var existing = await tx.GetAsync(tableName, id, ct).ConfigureAwait(false);
                    var existingItem = existing is null ? null : DynamoDbCodec.DocumentFieldsToItem(existing);
                    if (conditionExpression is not null
                        && !EvaluateConditionExpression(conditionExpression, existingItem, expressionAttributeNames, expressionAttributeValues))
                    {
                        throw new ConditionalCheckFailedException(
                            "The conditional request failed",
                            existingItem);
                    }
                    tx.Set(tableName, id, fields);
                    if (hasIndexes)
                    {
                        SyncIndexesInTx(tx, resolvedSchema!, tableName, id, existingItem, item);
                    }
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
        CancellationToken ct = default,
        IReadOnlyDictionary<string, object?>? tableSchema = null)
    {
        if (string.IsNullOrWhiteSpace(tableName)) throw new ValidationException("TableName cannot be empty");
        var resolvedSchema = ResolveExplicitOrRegisteredSchema(tableName, tableSchema);
        var id = DocIdForItemOrKey(key, resolvedSchema, isFullItem: false);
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
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null,
        IReadOnlyDictionary<string, object?>? tableSchema = null)
    {
        if (string.IsNullOrWhiteSpace(tableName)) throw new ValidationException("TableName cannot be empty");
        var resolvedSchema = ResolveExplicitOrRegisteredSchema(tableName, tableSchema);
        var id = DocIdForItemOrKey(key, resolvedSchema, isFullItem: false);
        bool hasIndexes = HasIndexes(resolvedSchema);
        if (conditionExpression is not null)
        {
            ValidateConditionExpression(conditionExpression, expressionAttributeNames, expressionAttributeValues);
        }
        await WithAuditReasonAsync<object?>("DeleteItem", tableName, async () =>
        {
            if (conditionExpression is not null || hasIndexes)
            {
                await _backend.RunTransactionAsync<object?>(async tx =>
                {
                    var existing = await tx.GetAsync(tableName, id, ct).ConfigureAwait(false);
                    var existingItem = existing is null ? null : DynamoDbCodec.DocumentFieldsToItem(existing);
                    if (conditionExpression is not null
                        && !EvaluateConditionExpression(conditionExpression, existingItem, expressionAttributeNames, expressionAttributeValues))
                    {
                        throw new ConditionalCheckFailedException("The conditional request failed", existingItem);
                    }
                    tx.Delete(tableName, id);
                    if (hasIndexes)
                    {
                        SyncIndexesInTx(tx, resolvedSchema!, tableName, id, existingItem, newItem: null);
                    }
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

    public async Task<Dictionary<string, DynamoAttributeValue>?> UpdateItemAsync(
        string tableName,
        IReadOnlyDictionary<string, DynamoAttributeValue> key,
        string updateExpression,
        string? conditionExpression = null,
        IReadOnlyDictionary<string, string>? expressionAttributeNames = null,
        IReadOnlyDictionary<string, DynamoAttributeValue>? expressionAttributeValues = null,
        string? returnValues = null,
        string? returnValuesOnConditionCheckFailure = null,
        IReadOnlyDictionary<string, object?>? tableSchema = null,
        CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(tableName)) throw new ValidationException("TableName cannot be empty");
        if (key is null || key.Count == 0) throw new ValidationException("Key cannot be empty");

        string rv = string.IsNullOrWhiteSpace(returnValues) ? "NONE" : returnValues.Trim().ToUpperInvariant();
        if (rv is not ("NONE" or "ALL_OLD" or "UPDATED_OLD" or "ALL_NEW" or "UPDATED_NEW"))
        {
            throw new ValidationException($"Invalid ReturnValues '{returnValues}'");
        }
        string rvFail = string.IsNullOrWhiteSpace(returnValuesOnConditionCheckFailure)
            ? "NONE"
            : returnValuesOnConditionCheckFailure.Trim().ToUpperInvariant();
        if (rvFail is not ("NONE" or "ALL_OLD"))
        {
            throw new ValidationException($"Invalid ReturnValuesOnConditionCheckFailure '{returnValuesOnConditionCheckFailure}'");
        }

        var plan = DynamoDbUpdateExpression.Parse(updateExpression, expressionAttributeNames, expressionAttributeValues);
        IReadOnlyDictionary<string, string>? condNames = null;
        IReadOnlyDictionary<string, DynamoAttributeValue>? condValues = null;
        if (!string.IsNullOrWhiteSpace(conditionExpression))
        {
            condNames = SubsetNames(conditionExpression, expressionAttributeNames);
            condValues = SubsetValues(conditionExpression, expressionAttributeValues);
            ValidateConditionExpression(conditionExpression, condNames, condValues);
        }
        DynamoDbUpdateExpression.ValidateAliasesUsed(
            expressionAttributeNames,
            expressionAttributeValues,
            conditionExpression,
            updateExpression);

        var resolvedSchema = ResolveExplicitOrRegisteredSchema(tableName, tableSchema);
        ValidateNoKeyMutation(plan, resolvedSchema, key);
        var docId = DocIdForItemOrKey(key, resolvedSchema, isFullItem: false);
        bool hasIndexes = HasIndexes(resolvedSchema);

        return await WithAuditReasonAsync("UpdateItem", tableName, () =>
            _backend.RunTransactionAsync(async tx =>
            {
                var existing = await tx.GetAsync(tableName, docId, ct).ConfigureAwait(false);
                var oldItem = existing is null ? null : DynamoDbCodec.DocumentFieldsToItem(existing);
                if (!string.IsNullOrWhiteSpace(conditionExpression)
                    && !EvaluateConditionExpression(conditionExpression, oldItem, condNames, condValues))
                {
                    throw new ConditionalCheckFailedException(
                        "The conditional request failed",
                        rvFail == "ALL_OLD" ? oldItem : null);
                }

                var baseItem = oldItem is not null
                    ? oldItem
                    : DynamoDbUpdateExpression.DeepCloneItem(key);
                var outcome = DynamoDbUpdateExpression.Apply(baseItem, plan, _strictItemLimit);
                var fields = DynamoDbCodec.ItemToDocumentFields(outcome.NewItem, SchemaMode, _strictItemLimit);
                tx.Set(tableName, docId, fields);
                if (hasIndexes)
                {
                    SyncIndexesInTx(tx, resolvedSchema!, tableName, docId, oldItem, outcome.NewItem);
                }
                return SelectUpdateReturnAttributes(rv, oldItem, outcome.NewItem, outcome.UpdatedTopAttrs);
            }, ct)).ConfigureAwait(false);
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
        CancellationToken ct = default,
        IReadOnlyDictionary<string, object?>? tableSchema = null,
        string? indexName = null)
    {
        var page = await ScanPageAsync(
            tableName,
            filterExpression,
            projectionExpression: null,
            expressionAttributeNames,
            expressionAttributeValues,
            tableSchema,
            indexName,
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
        var resolvedSchema = ResolveTableSchema(
            tableName,
            ResolveExplicitOrRegisteredSchema(tableName, tableSchema),
            keyConditionExpression,
            exclusiveStartKey);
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
            startAfter = CursorDocIdForSchema(exclusiveStartKey, resolvedSchema, indexName);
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
            ? pushdown.SupplementalXRange with { Collection = collectionName, Limit = 0 }
            : null;
        if (supX is null && !isScan && !skFallback)
        {
            supX = SynthesizeSupplementalXRange(baseKr, collectionName, resolvedSchema, indexName, descending);
        }

        string? skName = SortKeyNameForSchema(resolvedSchema, indexName);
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
        else if (supX is not null)
        {
            bool needCursorPagedPrimary = exclusiveStartKey is { Count: > 0 }
                && limit.HasValue
                && string.IsNullOrEmpty(effectiveKr.StartAfter);

            List<DocumentEntry> primaryDocs;
            bool primaryHasMore;
            if (!needCursorPagedPrimary)
            {
                var primary = await _backend.ScanRangeAsync(collectionName, effectiveKr, fetchLimit, ct).ConfigureAwait(false);
                primaryDocs = primary.Docs.ToList();
                primaryHasMore = primary.HasMore;
            }
            else
            {
                primaryDocs = new List<DocumentEntry>();
                primaryHasMore = false;
                var curKr = effectiveKr;
                string cursorIdForLoop = CursorDocIdForSchema(exclusiveStartKey!, resolvedSchema, indexName);
                DynamoAttributeValue? eskSkForLoop = skName is not null && exclusiveStartKey!.TryGetValue(skName, out var tmpEskSk)
                    ? tmpEskSk
                    : null;
                int survivingAfterCursor = 0;
                while (true)
                {
                    int? stepCap = fetchLimit;
                    if (maxScanDocs > 0)
                    {
                        int remaining = (maxScanDocs + 1) - primaryDocs.Count;
                        if (remaining <= 0)
                        {
                            primaryHasMore = true;
                            break;
                        }
                        stepCap = stepCap.HasValue ? Math.Min(stepCap.Value, remaining) : remaining;
                    }
                    var chunk = await _backend.ScanRangeAsync(collectionName, curKr, stepCap, ct).ConfigureAwait(false);
                    if (chunk.Docs.Count == 0)
                    {
                        primaryHasMore = false;
                        break;
                    }
                    primaryDocs.AddRange(chunk.Docs);
                    foreach (var d in chunk.Docs)
                    {
                        var it = DynamoDbCodec.DocumentFieldsToItem(d.Fields);
                        if (ItemMatchesKey(it, exclusiveStartKey!)) continue;
                        if (eskSkForLoop is not null && skName is not null && it.TryGetValue(skName, out var itSk))
                        {
                            int cmp = CompareScalarAv(itSk, eskSkForLoop);
                            bool after = scanForward
                                ? cmp > 0 || (cmp == 0 && string.CompareOrdinal(d.Id, cursorIdForLoop) > 0)
                                : cmp < 0 || (cmp == 0 && string.CompareOrdinal(d.Id, cursorIdForLoop) < 0);
                            if (after) survivingAfterCursor++;
                        }
                        else
                        {
                            survivingAfterCursor++;
                        }
                    }
                    bool moreInRange = chunk.HasMore || (stepCap.HasValue && chunk.Docs.Count == stepCap.Value);
                    if (!moreInRange)
                    {
                        primaryHasMore = false;
                        break;
                    }
                    if (survivingAfterCursor >= limit!.Value + 1)
                    {
                        primaryHasMore = true;
                        break;
                    }
                    if (maxScanDocs > 0 && primaryDocs.Count > maxScanDocs)
                    {
                        primaryHasMore = true;
                        break;
                    }
                    curKr = curKr with { StartAfter = chunk.Docs[^1].Id };
                }
            }

            int? xCap = maxScanDocs > 0 ? maxScanDocs + 1 : null;
            var extra = await _backend.ScanRangeAsync(collectionName, supX, xCap, ct).ConfigureAwait(false);
            rangeHasMore = primaryHasMore || extra.HasMore;
            var byId = new Dictionary<string, DocumentEntry>(StringComparer.Ordinal);
            foreach (var e in primaryDocs) byId[e.Id] = e;
            foreach (var e in extra.Docs) byId[e.Id] = e;
            rawEntries = byId.Values.ToList();
        }
        else
        {
            var primary = await _backend.ScanRangeAsync(collectionName, effectiveKr, fetchLimit, ct).ConfigureAwait(false);
            rangeHasMore = primary.HasMore;
            rawEntries = primary.Docs.ToList();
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
                    string cursorId = CursorDocIdForSchema(exclusiveStartKey, resolvedSchema, indexName);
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
        string? tableName = null,
        IReadOnlyDictionary<string, object?>? tableSchema = null)
    {
        if (string.IsNullOrWhiteSpace(statement))
        {
            throw new ValidationException("PartiQL statement cannot be empty");
        }

        string hintedTable = !string.IsNullOrEmpty(tableName) ? tableName : ExtractPartiQLTableName(statement);
        var resolvedSchema = ResolveExplicitOrRegisteredSchema(hintedTable, tableSchema);
        var compiled = CompilePartiQL(statement, parameters, resolvedSchema);
        string resolvedTable = !string.IsNullOrEmpty(tableName)
            ? tableName
            : (!string.IsNullOrEmpty(compiled.PushdownPlan.Query.Collection)
                ? compiled.PushdownPlan.Query.Collection
                : hintedTable);
        if (string.IsNullOrEmpty(resolvedTable))
        {
            throw new ValidationException("PartiQL statement missing table name");
        }

        string auditTable = !string.IsNullOrEmpty(hintedTable) ? hintedTable : resolvedTable;
        return await WithAuditReasonAsync("ExecuteStatement", auditTable, async () =>
        {
            int maxScanDocs = BridgeQueryKernel.MaxResidualScanDocsFromEnv();
            int? capRead = maxScanDocs > 0 ? maxScanDocs + 1 : null;
            var baseKr = compiled.PushdownPlan.Query.KeyRange;
            string scanCollection = !string.IsNullOrEmpty(baseKr.Collection)
                ? baseKr.Collection
                : (!string.IsNullOrEmpty(compiled.PushdownPlan.Query.Collection)
                    ? compiled.PushdownPlan.Query.Collection
                    : resolvedTable);
            bool skFallback = string.Equals(compiled.PushdownPlan.FallbackReason, "unsupported_sk_hex_range", StringComparison.Ordinal);
            string? partiqlIndexName = ResolveIndexNameForCollection(resolvedSchema, resolvedTable, scanCollection);
            var scanKr = resolvedSchema is not null
                ? (skFallback
                    ? new QueryKeyRange(scanCollection, baseKr.PrefixId, "", "", "", "", "", 0, false)
                    : new QueryKeyRange(scanCollection, baseKr.PrefixId, baseKr.StartAt, baseKr.AfterId, baseKr.StartAfter, baseKr.EndAt, baseKr.EndBefore, 0, baseKr.Descending))
                : new QueryKeyRange(scanCollection, "", "", "", "", "", "", 0, false);
            QueryKeyRange? supX = resolvedSchema is not null && !skFallback && compiled.PushdownPlan.SupplementalXRange is not null
                ? compiled.PushdownPlan.SupplementalXRange with { Collection = scanCollection, Limit = 0 }
                : null;
            if (supX is null && resolvedSchema is not null && !skFallback)
            {
                supX = SynthesizeSupplementalXRange(baseKr, scanCollection, resolvedSchema, partiqlIndexName, baseKr.Descending);
            }

            var scanned = await _backend.ScanRangeAsync(scanCollection, scanKr, capRead, ct).ConfigureAwait(false);
            IReadOnlyList<DocumentEntry> mergedEntries;
            if (supX is not null)
            {
                var extra = await _backend.ScanRangeAsync(scanCollection, supX, capRead, ct).ConfigureAwait(false);
                var byId = new Dictionary<string, DocumentEntry>(StringComparer.Ordinal);
                foreach (var e in scanned.Docs) byId[e.Id] = e;
                foreach (var e in extra.Docs) byId[e.Id] = e;
                mergedEntries = byId.Values.ToList();
            }
            else
            {
                mergedEntries = scanned.Docs;
            }
            try
            {
                BridgeQueryKernel.EnforceResidualScanCeiling(mergedEntries.Count, maxScanDocs);
            }
            catch (BridgeQueryException ex)
            {
                throw MapKernelException(ex);
            }
            var rawDocs = mergedEntries.Select(d => d.Fields).ToList();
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

            var orderBy = compiled.PushdownPlan.Query.OrderBy.Count > 0
                ? compiled.PushdownPlan.Query.OrderBy
                : ParsePartiQLOrderBy(statement);
            if (orderBy.Count > 0 && matchedIdx.Length > 1)
            {
                var rows = new List<(string Id, Dictionary<string, DynamoAttributeValue> Item, int OrigIdx)>(matchedIdx.Length);
                for (int i = 0; i < matchedIdx.Length; i++)
                {
                    int idx = matchedIdx[i];
                    rows.Add((mergedEntries[idx].Id, items[idx], i));
                }
                SortPartiQLRows(rows, orderBy);
                return rows.Select(r => r.Item).ToList();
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
            if (string.IsNullOrWhiteSpace(p.TableName)) throw new ValidationException("TableName cannot be empty");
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
                var writes = new List<(
                    string Table,
                    string Id,
                    Dictionary<string, object?> Fields,
                    IReadOnlyDictionary<string, object?>? Schema,
                    IReadOnlyDictionary<string, DynamoAttributeValue>? OldItem,
                    IReadOnlyDictionary<string, DynamoAttributeValue> NewItem)>();
                foreach (var p in puts)
                {
                    var resolvedSchema = ResolveExplicitOrRegisteredSchema(p.TableName, p.TableSchema);
                    var id = DocIdForItemOrKey(p.Item, resolvedSchema, isFullItem: true);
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
                        writes.Add((
                            p.TableName,
                            id,
                            DynamoDbCodec.ItemToDocumentFields(p.Item, SchemaMode, _strictItemLimit),
                            resolvedSchema,
                            existingItem,
                            p.Item));
                    }
                }
                if (failed) throw new TransactionCanceledException("Transaction cancelled", reasons);

                foreach (var (t, id, fields, schema, oldItem, newItem) in writes)
                {
                    tx.Set(t, id, fields);
                    if (HasIndexes(schema))
                    {
                        SyncIndexesInTx(tx, schema!, t, id, oldItem, newItem);
                    }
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
        IReadOnlyList<DynamoAttributeValue>? parameters = null,
        IReadOnlyDictionary<string, object?>? tableSchema = null)
    {
        var reqFields = new List<BatchField>(4)
        {
            new("dialect", BatchValue.FromString("ddb-partiql")),
            new("query", BatchValue.FromString(statement)),
        };
        if (parameters is { Count: > 0 })
        {
            reqFields.Add(new("params", BatchValue.FromArray(parameters.Select(p => BatchValue.FromClrObject(p.ToWireMap())).ToArray())));
        }
        if (tableSchema is { Count: > 0 })
        {
            reqFields.Add(new("tableSchema", BatchValue.FromClrObject(tableSchema)));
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

    private enum PartiQLTokKind
    {
        Ident,
        DoubleQuoted,
        SingleQuoted,
        Punct,
    }

    private readonly record struct PartiQLTok(PartiQLTokKind Kind, string Value);

    private static List<PartiQLTok> TokenizePartiQLForRouting(string statement)
    {
        var tokens = new List<PartiQLTok>();
        if (string.IsNullOrEmpty(statement)) return tokens;
        int i = 0;
        int n = statement.Length;
        while (i < n)
        {
            char c = statement[i];
            if (char.IsWhiteSpace(c))
            {
                i++;
                continue;
            }
            if (c == '\'')
            {
                i++;
                var sb = new StringBuilder();
                while (i < n)
                {
                    if (statement[i] == '\'')
                    {
                        if (i + 1 < n && statement[i + 1] == '\'')
                        {
                            sb.Append('\'');
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    sb.Append(statement[i]);
                    i++;
                }
                tokens.Add(new PartiQLTok(PartiQLTokKind.SingleQuoted, sb.ToString()));
            }
            else if (c == '"')
            {
                i++;
                var sb = new StringBuilder();
                while (i < n)
                {
                    if (statement[i] == '"')
                    {
                        if (i + 1 < n && statement[i + 1] == '"')
                        {
                            sb.Append('"');
                            i += 2;
                            continue;
                        }
                        i++;
                        break;
                    }
                    sb.Append(statement[i]);
                    i++;
                }
                tokens.Add(new PartiQLTok(PartiQLTokKind.DoubleQuoted, sb.ToString()));
            }
            else if (char.IsLetter(c) || c == '_')
            {
                int start = i;
                i++;
                while (i < n && (char.IsLetterOrDigit(statement[i]) || statement[i] is '_' or '-'))
                {
                    i++;
                }
                tokens.Add(new PartiQLTok(PartiQLTokKind.Ident, statement[start..i]));
            }
            else if (char.IsDigit(c))
            {
                int start = i;
                i++;
                while (i < n && char.IsDigit(statement[i]))
                {
                    i++;
                }
                tokens.Add(new PartiQLTok(PartiQLTokKind.Punct, statement[start..i]));
            }
            else
            {
                tokens.Add(new PartiQLTok(PartiQLTokKind.Punct, statement.Substring(i, 1)));
                i++;
            }
        }
        return tokens;
    }

    private static string ExtractPartiQLTableName(string statement)
    {
        var tokens = TokenizePartiQLForRouting(statement);
        if (tokens.Count == 0) return string.Empty;

        string targetKeyword = "FROM";
        if (tokens[0].Kind == PartiQLTokKind.Ident)
        {
            if (tokens[0].Value.Equals("INSERT", StringComparison.OrdinalIgnoreCase))
            {
                targetKeyword = "INTO";
            }
            else if (tokens[0].Value.Equals("UPDATE", StringComparison.OrdinalIgnoreCase))
            {
                if (tokens.Count > 1 && tokens[1].Kind is PartiQLTokKind.DoubleQuoted or PartiQLTokKind.Ident)
                {
                    return TrimUnquotedTableDot(tokens[1]);
                }
                return string.Empty;
            }
        }

        for (int i = 0; i < tokens.Count - 1; i++)
        {
            if (tokens[i].Kind == PartiQLTokKind.Ident
                && tokens[i].Value.Equals(targetKeyword, StringComparison.OrdinalIgnoreCase))
            {
                var next = tokens[i + 1];
                if (next.Kind is PartiQLTokKind.DoubleQuoted or PartiQLTokKind.Ident)
                {
                    return TrimUnquotedTableDot(next);
                }
                return string.Empty;
            }
        }
        return string.Empty;

        static string TrimUnquotedTableDot(PartiQLTok tok)
        {
            if (tok.Kind == PartiQLTokKind.DoubleQuoted)
            {
                int dot = tok.Value.IndexOf('.', StringComparison.Ordinal);
                return dot > 0 ? tok.Value[..dot] : tok.Value;
            }
            return tok.Value;
        }
    }

    private static IReadOnlyList<QuerySortClause> ParsePartiQLOrderBy(string statement)
    {
        var tokens = TokenizePartiQLForRouting(statement);
        if (tokens.Count < 3) return Array.Empty<QuerySortClause>();

        int i = 0;
        bool found = false;
        for (; i < tokens.Count - 1; i++)
        {
            if (tokens[i].Kind == PartiQLTokKind.Ident
                && tokens[i].Value.Equals("ORDER", StringComparison.OrdinalIgnoreCase)
                && tokens[i + 1].Kind == PartiQLTokKind.Ident
                && tokens[i + 1].Value.Equals("BY", StringComparison.OrdinalIgnoreCase))
            {
                i += 2;
                found = true;
                break;
            }
        }
        if (!found || i >= tokens.Count) return Array.Empty<QuerySortClause>();

        var clauses = new List<QuerySortClause>();
        while (i < tokens.Count)
        {
            if (tokens[i].Kind == PartiQLTokKind.Punct && tokens[i].Value == ";")
            {
                break;
            }
            if (tokens[i].Kind is not (PartiQLTokKind.Ident or PartiQLTokKind.DoubleQuoted))
            {
                break;
            }
            var pathBuilder = new StringBuilder(tokens[i].Value);
            i++;
            while (i < tokens.Count)
            {
                if (tokens[i].Kind == PartiQLTokKind.Punct && tokens[i].Value == "." && i + 1 < tokens.Count
                    && tokens[i + 1].Kind is PartiQLTokKind.Ident or PartiQLTokKind.DoubleQuoted)
                {
                    pathBuilder.Append('.').Append(tokens[i + 1].Value);
                    i += 2;
                }
                else if (tokens[i].Kind == PartiQLTokKind.Punct && tokens[i].Value == "["
                    && i + 2 < tokens.Count
                    && tokens[i + 1].Kind == PartiQLTokKind.Punct
                    && int.TryParse(tokens[i + 1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out _)
                    && tokens[i + 2].Kind == PartiQLTokKind.Punct && tokens[i + 2].Value == "]")
                {
                    pathBuilder.Append('[').Append(tokens[i + 1].Value).Append(']');
                    i += 3;
                }
                else
                {
                    break;
                }
            }
            bool desc = false;
            if (i < tokens.Count && tokens[i].Kind == PartiQLTokKind.Ident)
            {
                if (tokens[i].Value.Equals("DESC", StringComparison.OrdinalIgnoreCase))
                {
                    desc = true;
                    i++;
                }
                else if (tokens[i].Value.Equals("ASC", StringComparison.OrdinalIgnoreCase))
                {
                    i++;
                }
            }
            clauses.Add(new QuerySortClause(pathBuilder.ToString(), desc));
            if (i < tokens.Count && tokens[i].Kind == PartiQLTokKind.Punct && tokens[i].Value == ",")
            {
                i++;
                continue;
            }
            break;
        }
        return clauses;
    }

    private static void SortPartiQLRows(
        List<(string Id, Dictionary<string, DynamoAttributeValue> Item, int OrigIdx)> rows,
        IReadOnlyList<QuerySortClause> orderBy)
    {
        rows.Sort((a, b) =>
        {
            foreach (var cl in orderBy)
            {
                bool hasA = TryResolveAttributePath(a.Item, cl.Path, out var va);
                bool hasB = TryResolveAttributePath(b.Item, cl.Path, out var vb);
                int cmp;
                if (!hasA && !hasB)
                {
                    cmp = 0;
                }
                else if (!hasA)
                {
                    cmp = -1;
                }
                else if (!hasB)
                {
                    cmp = 1;
                }
                else
                {
                    cmp = ComparePartiQLValues(va!, vb!);
                }
                if (cmp != 0)
                {
                    return cl.Descending ? -cmp : cmp;
                }
            }
            int idCmp = string.CompareOrdinal(a.Id, b.Id);
            return idCmp != 0 ? idCmp : a.OrigIdx.CompareTo(b.OrigIdx);
        });
    }

    private static bool TryResolveAttributePath(
        IReadOnlyDictionary<string, DynamoAttributeValue> item,
        string path,
        out DynamoAttributeValue? value)
    {
        if (item.TryGetValue(path, out value)) return true;
        value = null;
        if (string.IsNullOrEmpty(path)) return false;

        int i = 0;
        int n = path.Length;
        DynamoAttributeValue? cur = null;
        bool isFirst = true;
        while (i < n)
        {
            if (path[i] == '[')
            {
                int close = path.IndexOf(']', i + 1);
                if (close <= i + 1 || cur is null || cur.Type != DynamoAttributeType.L || cur.L is null)
                {
                    value = null;
                    return false;
                }
                if (!int.TryParse(path[(i + 1)..close], NumberStyles.None, CultureInfo.InvariantCulture, out int listIdx)
                    || listIdx < 0 || listIdx >= cur.L.Count)
                {
                    value = null;
                    return false;
                }
                cur = cur.L[listIdx];
                i = close + 1;
                if (i < n && path[i] == '.') i++;
                continue;
            }

            int nextSep = path.IndexOfAny(['.', '['], i);
            string attr = nextSep >= 0 ? path[i..nextSep] : path[i..];
            if (isFirst)
            {
                if (!item.TryGetValue(attr, out cur))
                {
                    value = null;
                    return false;
                }
                isFirst = false;
            }
            else
            {
                if (cur is null || cur.Type != DynamoAttributeType.M || cur.M is null || !cur.M.TryGetValue(attr, out cur))
                {
                    value = null;
                    return false;
                }
            }
            if (nextSep < 0)
            {
                break;
            }
            i = path[nextSep] == '.' ? nextSep + 1 : nextSep;
        }
        value = cur;
        return cur is not null;
    }

    private static int ComparePartiQLValues(DynamoAttributeValue a, DynamoAttributeValue b)
    {
        if (a.Type == b.Type)
        {
            switch (a.Type)
            {
                case DynamoAttributeType.S:
                case DynamoAttributeType.N:
                case DynamoAttributeType.B:
                    return CompareScalarAv(a, b);
                case DynamoAttributeType.Bool:
                    return Nullable.Compare(a.Bool, b.Bool);
                case DynamoAttributeType.Null:
                    return 0;
            }
        }
        int ra = AvTypeRank(a);
        int rb = AvTypeRank(b);
        if (ra != rb) return ra.CompareTo(rb);
        return string.CompareOrdinal(a.Type.ToString(), b.Type.ToString());

        static int AvTypeRank(DynamoAttributeValue av) => av.Type switch
        {
            DynamoAttributeType.Null => 0,
            DynamoAttributeType.Bool => 1,
            DynamoAttributeType.N => 2,
            DynamoAttributeType.S => 3,
            DynamoAttributeType.B => 4,
            DynamoAttributeType.L => 5,
            DynamoAttributeType.M => 6,
            DynamoAttributeType.Ss => 7,
            DynamoAttributeType.Ns => 8,
            DynamoAttributeType.Bs => 9,
            _ => 10,
        };
    }

    private static string? ResolveIndexNameForCollection(
        IReadOnlyDictionary<string, object?>? schema,
        string tableName,
        string collectionName)
    {
        if (schema is null || string.IsNullOrEmpty(collectionName) || !collectionName.StartsWith("__idx__", StringComparison.Ordinal))
        {
            return null;
        }
        foreach (string? candidateTable in new[] { TryGetFieldString(schema, "name"), tableName })
        {
            if (string.IsNullOrEmpty(candidateTable)) continue;
            string prefix = $"__idx__{candidateTable}__";
            if (collectionName.StartsWith(prefix, StringComparison.Ordinal))
            {
                return collectionName[prefix.Length..];
            }
        }
        return null;
    }

    private static string? SortKeyTypeForSchema(IReadOnlyDictionary<string, object?>? schema, string? indexName)
    {
        if (schema is null) return null;
        if (!string.IsNullOrEmpty(indexName))
        {
            var idx = TryGetIndexSpec(schema, indexName);
            return idx is null ? null : TryGetSchemaAttrType(idx, "sk");
        }
        return TryGetSchemaAttrType(schema, "sk");
    }

    private static QueryKeyRange? SynthesizeSupplementalXRange(
        QueryKeyRange baseKr,
        string collectionName,
        IReadOnlyDictionary<string, object?>? resolvedSchema,
        string? indexName,
        bool descending)
    {
        if (string.IsNullOrEmpty(baseKr.PrefixId)) return null;
        if (resolvedSchema is not null)
        {
            string? skName = SortKeyNameForSchema(resolvedSchema, indexName);
            if (string.IsNullOrEmpty(skName)) return null;
            string? skType = SortKeyTypeForSchema(resolvedSchema, indexName);
            if (!string.IsNullOrEmpty(skType) && !string.Equals(skType, "S", StringComparison.Ordinal))
            {
                return null;
            }
        }

        int idxBase = baseKr.PrefixId.IndexOf("#~#", StringComparison.Ordinal);
        int idxGsi = baseKr.PrefixId.IndexOf(IndexDocDelim, StringComparison.Ordinal);
        bool hasIndex;
        string pkPrefix;
        if (idxGsi >= 0 && (idxBase < 0 || idxGsi < idxBase))
        {
            hasIndex = true;
            pkPrefix = baseKr.PrefixId[..(idxGsi + IndexDocDelim.Length)];
        }
        else if (idxBase >= 0)
        {
            hasIndex = false;
            pkPrefix = baseKr.PrefixId[..(idxBase + 3)];
        }
        else
        {
            return null;
        }

        string xPrefix = pkPrefix + "~x~";
        if (baseKr.PrefixId.StartsWith(xPrefix, StringComparison.Ordinal))
        {
            return null;
        }

        string prefixRem = baseKr.PrefixId[pkPrefix.Length..];
        if (hasIndex && prefixRem.Contains(IndexDocDelim, StringComparison.Ordinal))
        {
            // Exact index SK = :val point query: "<pk>!~!<encSk>!~!"
            return null;
        }
        if (!string.IsNullOrEmpty(baseKr.StartAt) && string.Equals(baseKr.StartAt, baseKr.EndAt, StringComparison.Ordinal))
        {
            // Exact base-table SK = :val point query
            return null;
        }

        if (prefixRem.Length > 0)
        {
            string hexPfx = Convert.ToHexString(Encoding.UTF8.GetBytes(prefixRem)).ToLowerInvariant();
            return new QueryKeyRange(collectionName, xPrefix + hexPfx, "", "", "", "", "", 0, descending);
        }

        if (string.Equals(baseKr.EndBefore, pkPrefix + "~", StringComparison.Ordinal))
        {
            string xStartAt = EncodePlainBound(baseKr.StartAt, pkPrefix, xPrefix, hasIndex);
            string xAfterId = EncodePlainBound(baseKr.AfterId, pkPrefix, xPrefix, hasIndex);
            return new QueryKeyRange(collectionName, xPrefix, xStartAt, xAfterId, "", "", "", 0, descending);
        }

        if (!string.IsNullOrEmpty(baseKr.EndBefore))
        {
            string xEndBefore = EncodePlainBound(baseKr.EndBefore, pkPrefix, xPrefix, hasIndex);
            return new QueryKeyRange(collectionName, xPrefix, "", "", "", "", xEndBefore, 0, descending);
        }

        if (!string.IsNullOrEmpty(baseKr.EndAt))
        {
            string xStartAt = EncodePlainBound(baseKr.StartAt, pkPrefix, xPrefix, hasIndex);
            string xEndAt = EncodePlainBound(baseKr.EndAt, pkPrefix, xPrefix, hasIndex);
            return new QueryKeyRange(collectionName, xPrefix, xStartAt, "", "", xEndAt, "", 0, descending);
        }

        return null;

        static string EncodePlainBound(string fullBound, string pkPrefix, string xPrefix, bool hasIndex)
        {
            if (string.IsNullOrEmpty(fullBound) || !fullBound.StartsWith(pkPrefix, StringComparison.Ordinal))
            {
                return string.Empty;
            }
            string seg = fullBound[pkPrefix.Length..];
            string suffix = string.Empty;
            const string indexEndSuffix = IndexDocDelim + "\uf8ff";
            if (hasIndex && seg.EndsWith(indexEndSuffix, StringComparison.Ordinal))
            {
                seg = seg[..^indexEndSuffix.Length];
                suffix = indexEndSuffix;
            }
            return xPrefix + Convert.ToHexString(Encoding.UTF8.GetBytes(seg)).ToLowerInvariant() + suffix;
        }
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

    private IReadOnlyDictionary<string, object?>? ResolveExplicitOrRegisteredSchema(
        string? tableName,
        IReadOnlyDictionary<string, object?>? explicitSchema)
    {
        if (explicitSchema is { Count: > 0 }) return explicitSchema;
        if (!string.IsNullOrEmpty(tableName) && _tableSchemas.TryGetValue(tableName, out var registered) && registered is { Count: > 0 })
        {
            return registered;
        }
        return null;
    }

    private static string DocIdForItemOrKey(
        IReadOnlyDictionary<string, DynamoAttributeValue> itemOrKey,
        IReadOnlyDictionary<string, object?>? schema,
        bool isFullItem)
    {
        if (itemOrKey is null || itemOrKey.Count == 0)
        {
            throw new ValidationException(isFullItem ? "Item cannot be empty" : "Key cannot be empty");
        }
        if (schema is not null && TryGetSchemaAttrName(schema, "pk") is string pkName)
        {
            if (!itemOrKey.TryGetValue(pkName, out var pkVal))
            {
                throw new ValidationException($"Missing partition key attribute '{pkName}'");
            }
            ValidateKeyAttrType(pkVal, TryGetSchemaAttrType(schema, "pk"), pkName);
            string encPk = EncodeKey(pkVal, false);
            if (TryGetSchemaAttrName(schema, "sk") is string skName)
            {
                if (!itemOrKey.TryGetValue(skName, out var skVal))
                {
                    throw new ValidationException($"Missing sort key attribute '{skName}'");
                }
                ValidateKeyAttrType(skVal, TryGetSchemaAttrType(schema, "sk"), skName);
                return $"{encPk}#~#{EncodeKey(skVal, true)}";
            }
            return encPk;
        }
        return isFullItem ? DocIdForKey(ExtractKey(itemOrKey)) : DocIdForKey(itemOrKey);
    }

    private static void ValidateKeyAttrType(DynamoAttributeValue av, string? expectedType, string attrName)
    {
        if (string.IsNullOrEmpty(expectedType)) return;
        if (!MatchesKeyType(av, expectedType))
        {
            throw new ValidationException($"Key attribute '{attrName}' type {av.Type} does not match schema type '{expectedType}'");
        }
    }

    private static bool MatchesKeyType(DynamoAttributeValue av, string expectedType) => expectedType switch
    {
        "S" => av.Type == DynamoAttributeType.S,
        "N" => av.Type == DynamoAttributeType.N,
        "B" => av.Type == DynamoAttributeType.B,
        _ => false,
    };

    private static string CursorDocIdForSchema(
        IReadOnlyDictionary<string, DynamoAttributeValue> exclusiveStartKey,
        IReadOnlyDictionary<string, object?>? schema,
        string? indexName)
    {
        string baseDocId = DocIdForKeyWithSchema(exclusiveStartKey, schema);
        if (string.IsNullOrEmpty(indexName) || schema is null)
        {
            return baseDocId;
        }
        var idxSpec = TryGetIndexSpec(schema, indexName);
        if (idxSpec is null)
        {
            return baseDocId;
        }
        var (idxDocId, ok) = ComputeIndexDocId(idxSpec, exclusiveStartKey, baseDocId);
        if (!ok || string.IsNullOrEmpty(idxDocId))
        {
            throw new ValidationException($"Invalid ExclusiveStartKey for index {indexName}");
        }
        return idxDocId;
    }

    private static string DocIdForKeyWithSchema(
        IReadOnlyDictionary<string, DynamoAttributeValue> key,
        IReadOnlyDictionary<string, object?>? schema)
    {
        if (schema is not null && TryGetSchemaAttrName(schema, "pk") is string pkName
            && key.TryGetValue(pkName, out var pkVal))
        {
            string encPk = EncodeKey(pkVal, false);
            if (TryGetSchemaAttrName(schema, "sk") is string skName
                && key.TryGetValue(skName, out var skVal))
            {
                return $"{encPk}#~#{EncodeKey(skVal, true)}";
            }
            return encPk;
        }
        return DocIdForKey(key);
    }

    private static void ValidateNoKeyMutation(
        DynamoDbUpdateExpression.UpdatePlan plan,
        IReadOnlyDictionary<string, object?>? schema,
        IReadOnlyDictionary<string, DynamoAttributeValue> key)
    {
        var keyNames = new HashSet<string>(StringComparer.Ordinal);
        if (schema is not null)
        {
            if (TryGetSchemaAttrName(schema, "pk") is string pkName) keyNames.Add(pkName);
            if (TryGetSchemaAttrName(schema, "sk") is string skName) keyNames.Add(skName);
        }
        if (keyNames.Count == 0)
        {
            foreach (var k in key.Keys) keyNames.Add(k);
        }

        void CheckPath(IReadOnlyList<DynamoDbUpdateExpression.PathSeg> p)
        {
            if (p.Count > 0 && !p[0].IsIndex && keyNames.Contains(p[0].Attr))
            {
                throw new ValidationException($"Cannot update primary key attribute: {p[0].Attr}");
            }
        }

        foreach (var s in plan.Sets) CheckPath(s.Path);
        foreach (var r in plan.Removes) CheckPath(r);
        foreach (var a in plan.Adds) CheckPath(a.Path);
        foreach (var d in plan.Deletes) CheckPath(d.Path);
    }

    private static Dictionary<string, DynamoAttributeValue>? SelectUpdateReturnAttributes(
        string returnValues,
        Dictionary<string, DynamoAttributeValue>? oldItem,
        Dictionary<string, DynamoAttributeValue> newItem,
        HashSet<string> updatedTopAttrs)
    {
        switch (returnValues)
        {
            case "ALL_OLD":
                return oldItem;
            case "ALL_NEW":
                return newItem;
            case "UPDATED_OLD":
                if (oldItem is null) return null;
                var uOld = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
                foreach (var attr in updatedTopAttrs)
                {
                    if (oldItem.TryGetValue(attr, out var v)) uOld[attr] = v;
                }
                return uOld.Count > 0 ? uOld : null;
            case "UPDATED_NEW":
                var uNew = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
                foreach (var attr in updatedTopAttrs)
                {
                    if (newItem.TryGetValue(attr, out var v)) uNew[attr] = v;
                }
                return uNew.Count > 0 ? uNew : null;
            default:
                return null;
        }
    }

    private static bool HasIndexes(IReadOnlyDictionary<string, object?>? schema)
    {
        if (schema is null) return false;
        foreach (var group in new[] { "gsis", "lsis" })
        {
            if (schema.TryGetValue(group, out var raw) && CountDictEntries(raw) > 0)
            {
                return true;
            }
        }
        return false;
    }

    private static int CountDictEntries(object? raw) => raw switch
    {
        IReadOnlyDictionary<string, object?> ro => ro.Count,
        System.Collections.IDictionary id => id.Count,
        _ => 0,
    };

    private static List<(string Name, object Spec)> AllTableIndexes(IReadOnlyDictionary<string, object?> schema)
    {
        var list = new List<(string Name, object Spec)>();
        foreach (var group in new[] { "gsis", "lsis" })
        {
            if (!schema.TryGetValue(group, out var raw) || raw is null) continue;
            if (raw is System.Collections.IDictionary dict)
            {
                foreach (System.Collections.DictionaryEntry entry in dict)
                {
                    if (entry.Key is not string keyName || entry.Value is null) continue;
                    string idxName = TryGetFieldString(entry.Value, "name") ?? keyName;
                    list.Add((idxName, entry.Value));
                }
            }
            else if (raw is IReadOnlyDictionary<string, object?> ro)
            {
                foreach (var (keyName, val) in ro)
                {
                    if (val is null) continue;
                    string idxName = TryGetFieldString(val, "name") ?? keyName;
                    list.Add((idxName, val));
                }
            }
        }
        list.Sort((a, b) => string.CompareOrdinal(a.Name, b.Name));
        return list;
    }

    private static string IndexCollectionName(string tableName, string indexName) =>
        $"__idx__{tableName}__{indexName}";

    private static (string? Id, bool Exists) ComputeIndexDocId(
        object idxSpec,
        IReadOnlyDictionary<string, DynamoAttributeValue>? item,
        string baseDocId)
    {
        if (item is null) return (null, false);
        string? pkName = TryGetSchemaAttrName(idxSpec, "pk");
        if (string.IsNullOrEmpty(pkName) || !item.TryGetValue(pkName, out var pkAv))
        {
            return (null, false);
        }
        string? pkType = TryGetSchemaAttrType(idxSpec, "pk");
        if (!string.IsNullOrEmpty(pkType) && !MatchesKeyType(pkAv, pkType))
        {
            return (null, false);
        }
        string encIdxPk = EncodeKey(pkAv, isSortKey: false);

        string? skName = TryGetSchemaAttrName(idxSpec, "sk");
        if (!string.IsNullOrEmpty(skName))
        {
            if (!item.TryGetValue(skName, out var skAv))
            {
                return (null, false);
            }
            string? skType = TryGetSchemaAttrType(idxSpec, "sk");
            if (!string.IsNullOrEmpty(skType) && !MatchesKeyType(skAv, skType))
            {
                return (null, false);
            }
            string encIdxSk = EncodeKey(skAv, isSortKey: true);
            return ($"{encIdxPk}{IndexDocDelim}{encIdxSk}{IndexDocDelim}{baseDocId}", true);
        }
        return ($"{encIdxPk}{IndexDocDelim}{baseDocId}", true);
    }

    private static Dictionary<string, DynamoAttributeValue> ProjectIndexItem(
        IReadOnlyDictionary<string, object?> tableSchema,
        object idxSpec,
        IReadOnlyDictionary<string, DynamoAttributeValue> item)
    {
        string projType = (TryGetFieldString(idxSpec, "projectionType") ?? "ALL").Trim().ToUpperInvariant();
        if (string.IsNullOrEmpty(projType) || projType == "ALL")
        {
            return DynamoDbUpdateExpression.DeepCloneItem(item);
        }

        var outItem = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
        void CopyKey(string? name)
        {
            if (!string.IsNullOrEmpty(name) && item.TryGetValue(name, out var val))
            {
                outItem[name] = DynamoDbUpdateExpression.DeepCloneAttributeValue(val);
            }
        }

        CopyKey(TryGetSchemaAttrName(tableSchema, "pk"));
        CopyKey(TryGetSchemaAttrName(tableSchema, "sk"));
        CopyKey(TryGetSchemaAttrName(idxSpec, "pk"));
        CopyKey(TryGetSchemaAttrName(idxSpec, "sk"));

        if (projType == "INCLUDE" && TryGetFieldObj(idxSpec, "nonKeyAttributes") is System.Collections.IEnumerable nonKeys && nonKeys is not string)
        {
            foreach (var nk in nonKeys)
            {
                if (nk is string attr) CopyKey(attr);
            }
        }
        return outItem;
    }

    private void SyncIndexesInTx(
        ITxContext tx,
        IReadOnlyDictionary<string, object?> schema,
        string tableName,
        string baseDocId,
        IReadOnlyDictionary<string, DynamoAttributeValue>? oldItem,
        IReadOnlyDictionary<string, DynamoAttributeValue>? newItem)
    {
        var indexes = AllTableIndexes(schema);
        foreach (var (idxName, idxSpec) in indexes)
        {
            string coll = IndexCollectionName(tableName, idxName);
            var (oldIdxId, hasOld) = ComputeIndexDocId(idxSpec, oldItem, baseDocId);
            var (newIdxId, hasNew) = ComputeIndexDocId(idxSpec, newItem, baseDocId);
            if (hasOld && (!hasNew || !string.Equals(oldIdxId, newIdxId, StringComparison.Ordinal)))
            {
                tx.Delete(coll, oldIdxId!);
            }
            if (hasNew)
            {
                var projItem = ProjectIndexItem(schema, idxSpec, newItem!);
                var projFields = DynamoDbCodec.ItemToDocumentFields(projItem, SchemaMode, _strictItemLimit);
                tx.Set(coll, newIdxId!, projFields);
            }
        }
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

    private static object? TryGetFieldObj(object? container, string key)
    {
        if (container is IReadOnlyDictionary<string, object?> ro)
        {
            return ro.TryGetValue(key, out var v) ? v : null;
        }
        if (container is System.Collections.IDictionary id && id.Contains(key))
        {
            return id[key];
        }
        return null;
    }

    private static string? TryGetFieldString(object? container, string key) =>
        TryGetFieldObj(container, key)?.ToString();

    private static string? TryGetSchemaAttrName(object spec, string key)
    {
        var raw = TryGetFieldObj(spec, key);
        return raw is null ? null : TryGetFieldString(raw, "name");
    }

    private static string? TryGetSchemaAttrType(object spec, string key)
    {
        var raw = TryGetFieldObj(spec, key);
        return raw is null ? null : TryGetFieldString(raw, "type");
    }

    private static object? TryGetIndexSpec(IReadOnlyDictionary<string, object?> schema, string indexName)
    {
        foreach (var group in new[] { "gsis", "lsis" })
        {
            if (schema.TryGetValue(group, out var raw) && raw is not null)
            {
                var found = TryGetFieldObj(raw, indexName);
                if (found is not null) return found;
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
            return string.CompareOrdinal(
                DynamoDbCodec.EncodeElen(a.N ?? "0"),
                DynamoDbCodec.EncodeElen(b.N ?? "0"));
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

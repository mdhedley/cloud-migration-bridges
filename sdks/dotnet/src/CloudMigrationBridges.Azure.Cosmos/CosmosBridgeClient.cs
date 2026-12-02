using System.Text.Json;
using CloudMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.Firestore;
using Google.Cloud.Firestore.V1;
using Grpc.Core;

namespace CloudMigrationBridges.Azure.Cosmos;

public sealed record CosmosStoredDoc(Dictionary<string, object?> Fields, long UpdateTimeNs, string Id = "");

public interface ICosmosTxContext
{
    Task<CosmosStoredDoc?> GetAsync(string collection, string id, CancellationToken ct = default);
    void Set(string collection, string id, Dictionary<string, object?> fields);
    void Delete(string collection, string id);
}

public interface ICosmosDocumentStoreBackend
{
    Task<CosmosStoredDoc?> GetAsync(string collection, string id, CancellationToken ct = default);
    Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default);
    Task DeleteAsync(string collection, string id, CancellationToken ct = default);
    Task<IReadOnlyList<CosmosStoredDoc>> ListAsync(string collection, CancellationToken ct = default);
    Task<T> RunTransactionAsync<T>(Func<ICosmosTxContext, Task<T>> fn, CancellationToken ct = default);
}

public sealed class CosmosBridgeOptions
{
    public string ProjectId { get; init; } = "local-project";
    public string DatabaseId { get; init; } = "(default)";
    public SchemaMode SchemaMode { get; init; } = SchemaMode.BilingualNative;
    public AuditActor? BoundAuditActor { get; init; }
    public FirestoreDb? FirestoreDb { get; init; }
    public ICosmosDocumentStoreBackend? Backend { get; init; }
    public LargeItemOverflowMode OverflowMode { get; init; } = LargeItemOverflowMode.AutoChunk;
    public bool StrictItemLimit { get; init; } = true;
    public int? MaxResidualScanDocs { get; init; }
}

public sealed record CosmosBatchOp(
    string OperationType,
    string? Id,
    string? IfMatch,
    IReadOnlyDictionary<string, object?>? ResourceBody,
    IReadOnlyList<PatchOperation>? PatchOperations = null,
    string? Condition = null)
{
    public static CosmosBatchOp Create(IReadOnlyDictionary<string, object?> body) =>
        new("Create", body.TryGetValue("id", out var v) ? v?.ToString() : null, null, body);

    public static CosmosBatchOp Upsert(IReadOnlyDictionary<string, object?> body) =>
        new("Upsert", body.TryGetValue("id", out var v) ? v?.ToString() : null, null, body);

    public static CosmosBatchOp Replace(string id, string? ifMatch, IReadOnlyDictionary<string, object?> body) =>
        new("Replace", id, ifMatch, body);

    public static CosmosBatchOp Patch(string id, IReadOnlyList<PatchOperation> operations, string? condition = null, string? ifMatch = null) =>
        new("Patch", id, ifMatch, null, operations, condition);

    public static CosmosBatchOp Delete(string id) =>
        new("Delete", id, null, null);
}

public sealed class CosmosBridgeClient : BridgeClient<FirestoreDb>
{
    private static readonly AsyncLocal<string?> CurrentReason = new();
    private readonly ICosmosDocumentStoreBackend _backend;
    private readonly LargeItemOverflowMode _overflowMode;
    private readonly bool _strictItemLimit;
    private readonly int? _maxResidualScanDocs;

    public string ProjectId { get; }
    public string DatabaseId { get; }
    public static string? CurrentRequestReason => CurrentReason.Value;

    public CosmosBridgeClient(CosmosBridgeOptions? options = null)
        : this(options ?? new CosmosBridgeOptions(), null)
    {
    }

    private CosmosBridgeClient(CosmosBridgeOptions options, FirestoreDb? sharedFs)
        : base(sharedFs ?? options.FirestoreDb ?? CreateOfflineFirestoreDb(options), options.SchemaMode, options.BoundAuditActor)
    {
        ProjectId = options.ProjectId;
        DatabaseId = options.DatabaseId;
        _overflowMode = options.OverflowMode;
        _strictItemLimit = options.StrictItemLimit;
        _maxResidualScanDocs = options.MaxResidualScanDocs;
        _backend = options.Backend ?? new FirestoreBackend(NativeClient);
    }

    public static CallSettings CreateAuditCallSettings() =>
        CallSettings.FromHeaderMutation(md =>
        {
            var reason = CurrentReason.Value;
            if (!string.IsNullOrEmpty(reason) && !md.Any(e => string.Equals(e.Key, AuditSanitizer.MetadataRequestReason, StringComparison.OrdinalIgnoreCase)))
            {
                md.Add(AuditSanitizer.MetadataRequestReason, reason);
            }
        });

    private static FirestoreDb CreateOfflineFirestoreDb(CosmosBridgeOptions options)
    {
        var settings = new FirestoreSettings { CallSettings = CreateAuditCallSettings() };
        return new FirestoreDbBuilder
        {
            ProjectId = options.ProjectId,
            DatabaseId = options.DatabaseId,
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
            Settings = settings,
        }.Build();
    }

    public new CosmosBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new CosmosBridgeClient(
            new CosmosBridgeOptions
            {
                ProjectId = ProjectId,
                DatabaseId = DatabaseId,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                FirestoreDb = NativeClient,
                Backend = _backend,
                OverflowMode = _overflowMode,
                StrictItemLimit = _strictItemLimit,
                MaxResidualScanDocs = _maxResidualScanDocs,
            },
            NativeClient);
    }

    public CosmosDatabaseProxy GetDatabase(string databaseId) => new(this, databaseId);

    public AzureTableProxy GetTableClient(string tableName) => new(this, tableName);

    internal async Task<T> WithAuditReasonAsync<T>(string svc, string op, string collection, Func<Task<T>> action)
    {
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = $"{svc}.{op}", Table = collection });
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

    public sealed class CosmosDatabaseProxy
    {
        private readonly CosmosBridgeClient _client;
        public string Id { get; }

        internal CosmosDatabaseProxy(CosmosBridgeClient client, string id)
        {
            _client = client;
            Id = id;
        }

        public FirestoreDb NativeClient => _client.NativeClient;
        public CosmosContainerProxy GetContainer(string containerId) => new(_client, Id, containerId);
    }

    public sealed class CosmosContainerProxy
    {
        private readonly CosmosBridgeClient _client;
        private readonly string _databaseId;
        public string Id { get; }

        internal CosmosContainerProxy(CosmosBridgeClient client, string databaseId, string containerId)
        {
            _client = client;
            _databaseId = databaseId;
            Id = containerId;
        }

        public FirestoreDb NativeClient => _client.NativeClient;
        public IDisposable WithAuditActor(AuditActor actor) => _client.WithAuditActor(actor);
        public CosmosContainerProxy ForAuditActor(AuditActor actor) => new(_client.ForAuditActor(actor), _databaseId, Id);

        private async Task<Dictionary<string, object?>> DecodeWithOverflowAsync(CosmosStoredDoc found, string docId, CancellationToken ct)
        {
            if (CosmosCodec.IsDocExpired(found.Fields))
                throw new CosmosNotFoundException($"Item not found: {docId}");

            Dictionary<string, IReadOnlyDictionary<string, object?>?>? chunkCache = null;
            if (found.Fields.TryGetValue(CosmosCodec.OverflowCountField, out var cntObj) && cntObj is not null)
            {
                long nChunks = Convert.ToInt64(cntObj, System.Globalization.CultureInfo.InvariantCulture);
                if (nChunks > 0)
                {
                    chunkCache = new Dictionary<string, IReadOnlyDictionary<string, object?>?>(StringComparer.Ordinal);
                    for (int i = 0; i < (int)nChunks; i++)
                    {
                        string cid = CosmosCodec.OverflowChunkId(Id, docId, i);
                        var chunkDoc = await _client._backend.GetAsync(CosmosCodec.OverflowCollection, cid, ct).ConfigureAwait(false);
                        chunkCache[cid] = chunkDoc?.Fields;
                    }
                }
            }

            return CosmosCodec.DocumentFieldsToCosmosItem(
                found.Fields,
                _databaseId,
                Id,
                docId,
                found.UpdateTimeNs,
                chunkCache is null ? null : cid => chunkCache.TryGetValue(cid, out var c) ? c : null);
        }

        private async Task WriteOverflowChunksAsync(IReadOnlyList<CosmosOverflowChunk> chunks, CancellationToken ct)
        {
            foreach (var chunk in chunks)
            {
                await _client._backend.SetAsync(CosmosCodec.OverflowCollection, chunk.Id, chunk.Fields, ct).ConfigureAwait(false);
            }
        }

        public Task<Dictionary<string, object?>> CreateItemAsync(
            IReadOnlyDictionary<string, object?> item,
            object? partitionKey,
            CancellationToken ct = default)
        {
            var itemId = item.TryGetValue("id", out var idObj) && idObj is string s ? s : "";
            var docId = CosmosCodec.CosmosDocId(partitionKey, itemId);
            var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                item, partitionKey, Id, docId, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
            return _client.WithAuditReasonAsync("cosmos", "CreateItem", Id, async () =>
            {
                var existing = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                if (existing is not null && !CosmosCodec.IsDocExpired(existing.Fields))
                    throw new CosmosConflictException($"Entity already exists: {itemId}");
                await _client._backend.SetAsync(Id, docId, encoded.Fields, ct).ConfigureAwait(false);
                await WriteOverflowChunksAsync(encoded.OverflowChunks, ct).ConfigureAwait(false);
                var saved = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                long ns = saved?.UpdateTimeNs ?? NowNs();
                return await DecodeWithOverflowAsync(saved ?? new CosmosStoredDoc(encoded.Fields, ns, docId), docId, ct).ConfigureAwait(false);
            });
        }

        public Task<Dictionary<string, object?>> UpsertItemAsync(
            IReadOnlyDictionary<string, object?> item,
            object? partitionKey,
            CancellationToken ct = default)
        {
            var itemId = item.TryGetValue("id", out var idObj) && idObj is string s ? s : "";
            var docId = CosmosCodec.CosmosDocId(partitionKey, itemId);
            var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                item, partitionKey, Id, docId, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
            return _client.WithAuditReasonAsync("cosmos", "UpsertItem", Id, async () =>
            {
                await _client._backend.SetAsync(Id, docId, encoded.Fields, ct).ConfigureAwait(false);
                await WriteOverflowChunksAsync(encoded.OverflowChunks, ct).ConfigureAwait(false);
                var saved = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                long ns = saved?.UpdateTimeNs ?? NowNs();
                return await DecodeWithOverflowAsync(saved ?? new CosmosStoredDoc(encoded.Fields, ns, docId), docId, ct).ConfigureAwait(false);
            });
        }

        public Task<Dictionary<string, object?>> ReadItemAsync(
            string itemId,
            object? partitionKey,
            CancellationToken ct = default)
        {
            var docId = CosmosCodec.CosmosDocId(partitionKey, itemId);
            return _client.WithAuditReasonAsync("cosmos", "ReadItem", Id, async () =>
            {
                var found = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false)
                    ?? throw new CosmosNotFoundException($"Item not found: {itemId}");
                return await DecodeWithOverflowAsync(found, docId, ct).ConfigureAwait(false);
            });
        }

        public Task<Dictionary<string, object?>> ReplaceItemAsync(
            string itemId,
            IReadOnlyDictionary<string, object?> item,
            object? partitionKey,
            string? ifMatch = null,
            CancellationToken ct = default)
        {
            var docId = CosmosCodec.CosmosDocId(partitionKey, itemId);
            var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                item, partitionKey, Id, docId, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
            return _client.WithAuditReasonAsync("cosmos", "ReplaceItem", Id, async () =>
            {
                var existing = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                if (existing is null || CosmosCodec.IsDocExpired(existing.Fields))
                    throw new CosmosNotFoundException($"Item not found: {itemId}");
                if (ifMatch is not null && ifMatch != "*" && CosmosCodec.ParseCosmosEtag(ifMatch) != existing.UpdateTimeNs)
                    throw new CosmosPreconditionFailedException("ETag mismatch");
                await _client._backend.SetAsync(Id, docId, encoded.Fields, ct).ConfigureAwait(false);
                await WriteOverflowChunksAsync(encoded.OverflowChunks, ct).ConfigureAwait(false);
                var saved = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                long ns = saved?.UpdateTimeNs ?? NowNs();
                return await DecodeWithOverflowAsync(saved ?? new CosmosStoredDoc(encoded.Fields, ns, docId), docId, ct).ConfigureAwait(false);
            });
        }

        public Task<Dictionary<string, object?>> PatchItemAsync(
            string itemId,
            object? partitionKey,
            IReadOnlyList<PatchOperation> operations,
            string? condition = null,
            string? ifMatch = null,
            CancellationToken ct = default)
        {
            var docId = CosmosCodec.CosmosDocId(partitionKey, itemId);
            return _client.WithAuditReasonAsync("cosmos", "PatchItem", Id, async () =>
            {
                var existing = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                if (existing is null || CosmosCodec.IsDocExpired(existing.Fields))
                    throw new CosmosNotFoundException($"Item not found: {itemId}");
                if (ifMatch is not null && ifMatch != "*" && CosmosCodec.ParseCosmosEtag(ifMatch) != existing.UpdateTimeNs)
                    throw new CosmosPreconditionFailedException("ETag mismatch");
                var decoded = await DecodeWithOverflowAsync(existing, docId, ct).ConfigureAwait(false);
                var patched = CosmosCodec.ApplyPatch(CosmosCodec.StripSystemFields(decoded), operations, condition);
                var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                    patched, partitionKey, Id, docId, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
                await _client._backend.SetAsync(Id, docId, encoded.Fields, ct).ConfigureAwait(false);
                await WriteOverflowChunksAsync(encoded.OverflowChunks, ct).ConfigureAwait(false);
                var saved = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                long ns = saved?.UpdateTimeNs ?? NowNs();
                return await DecodeWithOverflowAsync(saved ?? new CosmosStoredDoc(encoded.Fields, ns, docId), docId, ct).ConfigureAwait(false);
            });
        }

        public Task DeleteItemAsync(string itemId, object? partitionKey, CancellationToken ct = default)
        {
            var docId = CosmosCodec.CosmosDocId(partitionKey, itemId);
            return _client.WithAuditReasonAsync<object?>("cosmos", "DeleteItem", Id, async () =>
            {
                var existing = await _client._backend.GetAsync(Id, docId, ct).ConfigureAwait(false);
                if (existing is null || CosmosCodec.IsDocExpired(existing.Fields))
                    throw new CosmosNotFoundException($"Item not found: {itemId}");
                await _client._backend.DeleteAsync(Id, docId, ct).ConfigureAwait(false);
                return null;
            });
        }

        public async Task<IReadOnlyList<Dictionary<string, object?>>> QueryItemsAsync(
            string? queryText,
            object? partitionKey = null,
            IReadOnlyDictionary<string, object?>? parameters = null,
            CancellationToken ct = default)
        {
            var raw = await QueryItemsRawAsync(queryText, partitionKey, parameters, ct).ConfigureAwait(false);
            var outList = new List<Dictionary<string, object?>>(raw.Count);
            foreach (var r in raw)
            {
                if (r is Dictionary<string, object?> d)
                {
                    outList.Add(d);
                }
                else
                {
                    outList.Add(new Dictionary<string, object?>(StringComparer.Ordinal) { ["$1"] = r });
                }
            }
            return outList;
        }

        public Task<IReadOnlyList<object?>> QueryItemsRawAsync(
            string? queryText,
            object? partitionKey = null,
            IReadOnlyDictionary<string, object?>? parameters = null,
            CancellationToken ct = default)
        {
            string? pkStr = partitionKey is null
                ? null
                : Convert.ToString(partitionKey, System.Globalization.CultureInfo.InvariantCulture);
            string effectiveSql = string.IsNullOrWhiteSpace(queryText) ? "SELECT * FROM c" : queryText;

            // Compile and validate query + compute PushdownPlan / ReferencedFields / SelectKind up front.
            var compiled = CosmosCodec.CompileCosmosSql(
                effectiveSql,
                parameters,
                pkStr,
                _client.SchemaMode,
                Id,
                _client._maxResidualScanDocs ?? 0);

            string? pkPrefix = pkStr is not null
                ? $"{CosmosCodec.EncodeDocKeyComponent(pkStr)}#~#"
                : (!string.IsNullOrEmpty(compiled.PushdownPlan.Query.KeyRange.PrefixId)
                    ? compiled.PushdownPlan.Query.KeyRange.PrefixId
                    : null);

            return _client.WithAuditReasonAsync<IReadOnlyList<object?>>("cosmos", "QueryItems", Id, async () =>
            {
                var storedDocs = await _client._backend.ListAsync(Id, ct).ConfigureAwait(false);
                var candidates = new List<(CosmosStoredDoc Doc, string DocId)>();
                foreach (var stored in storedDocs)
                {
                    if (CosmosCodec.IsDocExpired(stored.Fields))
                        continue;

                    string docId = !string.IsNullOrEmpty(stored.Id)
                        ? stored.Id
                        : (stored.Fields.TryGetValue("id", out var fid) && fid is not null ? fid.ToString()! : "");

                    if (pkPrefix is not null)
                    {
                        if (docId.Contains("#~#", StringComparison.Ordinal))
                        {
                            if (!docId.StartsWith(pkPrefix, StringComparison.Ordinal))
                                continue;
                        }
                        else if (pkStr is not null && stored.Fields.TryGetValue(CosmosCodec.StrictPkField, out var spk))
                        {
                            if (!string.Equals(spk?.ToString(), pkStr, StringComparison.Ordinal))
                                continue;
                        }
                        else if (pkStr is not null && stored.Fields.TryGetValue("pk", out var pkField))
                        {
                            if (!string.Equals(pkField?.ToString(), pkStr, StringComparison.Ordinal))
                                continue;
                        }
                        else
                        {
                            continue;
                        }
                    }

                    candidates.Add((stored, docId));
                }

                try
                {
                    BridgeQueryKernel.EnforceResidualScanCeiling(candidates.Count, _client._maxResidualScanDocs);
                }
                catch (BridgeQueryException ex)
                {
                    throw CosmosCodec.MapKernelException(ex);
                }

                var decodedItems = new List<Dictionary<string, object?>>(candidates.Count);
                foreach (var (stored, docId) in candidates)
                {
                    decodedItems.Add(await DecodeWithOverflowAsync(stored, docId, ct).ConfigureAwait(false));
                }

                var extraFields = new List<BatchField>(1);
                if (parameters is { Count: > 0 })
                {
                    extraFields.Add(new BatchField("params", CosmosCodec.ToKernelBatchValue(parameters)));
                }

                try
                {
                    bool canChunk = !BridgeQueryKernel.HasGlobalCosmosSqlClause(effectiveSql);
                    var rows = BridgeQueryKernel.Shared.EvalProjectedResidualScan(
                        "cosmos-sql",
                        effectiveSql,
                        compiled,
                        decodedItems,
                        extraFields,
                        CosmosCodec.ToKernelBatchValue,
                        SchemaMode.BilingualNative,
                        BridgeQueryKernel.DefaultResidualChunkSize,
                        maxScanDocsOverride: _client._maxResidualScanDocs,
                        canChunk: canChunk);

                    var outList = new List<object?>(rows.Count);
                    for (int i = 0; i < rows.Count; i++)
                    {
                        outList.Add(rows[i].ToClrObject());
                    }
                    return outList;
                }
                catch (BridgeQueryException ex)
                {
                    throw CosmosCodec.MapKernelException(ex);
                }
            });
        }

        public Task<IReadOnlyList<CosmosBatchResultEntry>> ExecuteTransactionalBatchAsync(
            IReadOnlyList<CosmosBatchOp> ops,
            object? partitionKey,
            CancellationToken ct = default)
        {
            if (ops.Count == 0 || ops.Count > 100)
                throw new CosmosBadRequestException("TransactionalBatch requires 1..100 ops");
            return _client.WithAuditReasonAsync<IReadOnlyList<CosmosBatchResultEntry>>("cosmos", "TransactionalBatch", Id, () =>
                _client._backend.RunTransactionAsync<IReadOnlyList<CosmosBatchResultEntry>>(async tx =>
                {
                    var results = new List<CosmosBatchResultEntry>();
                    var working = new Dictionary<string, CosmosStoredDoc?>(StringComparer.Ordinal);
                    var pendingChunks = new Dictionary<string, Dictionary<string, object?>>(StringComparer.Ordinal);
                    for (int idx = 0; idx < ops.Count; idx++)
                    {
                        var op = ops[idx];
                        string itemId = op.Id ?? (op.ResourceBody is not null && op.ResourceBody.TryGetValue("id", out var idv) ? idv?.ToString() ?? "" : "");
                        string did = CosmosCodec.CosmosDocId(partitionKey, itemId);
                        try
                        {
                            var existing = working.TryGetValue(did, out var w)
                                ? w
                                : await tx.GetAsync(Id, did, ct).ConfigureAwait(false);
                            if (existing is not null && CosmosCodec.IsDocExpired(existing.Fields))
                            {
                                existing = null;
                            }

                            async Task<Dictionary<string, object?>> DecodeExistingInTxAsync(CosmosStoredDoc cur)
                            {
                                Dictionary<string, IReadOnlyDictionary<string, object?>?>? chunkCache = null;
                                if (cur.Fields.TryGetValue(CosmosCodec.OverflowCountField, out var cntObj) && cntObj is not null)
                                {
                                    long nChunks = Convert.ToInt64(cntObj, System.Globalization.CultureInfo.InvariantCulture);
                                    if (nChunks > 0)
                                    {
                                        chunkCache = new Dictionary<string, IReadOnlyDictionary<string, object?>?>(StringComparer.Ordinal);
                                        for (int ci = 0; ci < (int)nChunks; ci++)
                                        {
                                            string cid = CosmosCodec.OverflowChunkId(Id, did, ci);
                                            if (pendingChunks.TryGetValue(cid, out var pc))
                                            {
                                                chunkCache[cid] = pc;
                                            }
                                            else
                                            {
                                                var cd = await tx.GetAsync(CosmosCodec.OverflowCollection, cid, ct).ConfigureAwait(false);
                                                chunkCache[cid] = cd?.Fields;
                                            }
                                        }
                                    }
                                }
                                return CosmosCodec.DocumentFieldsToCosmosItem(
                                    cur.Fields, _databaseId, Id, did, cur.UpdateTimeNs,
                                    chunkCache is null ? null : cid => chunkCache.TryGetValue(cid, out var c) ? c : null);
                            }

                            void StageEncoded(CosmosEncodedDocument encoded)
                            {
                                tx.Set(Id, did, encoded.Fields);
                                foreach (var chunk in encoded.OverflowChunks)
                                {
                                    pendingChunks[chunk.Id] = chunk.Fields;
                                    tx.Set(CosmosCodec.OverflowCollection, chunk.Id, chunk.Fields);
                                }
                            }

                            switch (op.OperationType)
                            {
                                case "Create":
                                {
                                    if (existing is not null) throw new CosmosConflictException("Duplicate id");
                                    if (op.ResourceBody is null) throw new CosmosBadRequestException("Create requires body");
                                    var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                                        op.ResourceBody, partitionKey, Id, did, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
                                    long cns = NowNs();
                                    working[did] = new CosmosStoredDoc(encoded.Fields, cns, did);
                                    StageEncoded(encoded);
                                    results.Add(new CosmosBatchResultEntry(201, CosmosCodec.FormatCosmosEtag(cns)));
                                    break;
                                }
                                case "Upsert":
                                {
                                    if (op.ResourceBody is null) throw new CosmosBadRequestException("Upsert requires body");
                                    var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                                        op.ResourceBody, partitionKey, Id, did, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
                                    long uns = NowNs();
                                    working[did] = new CosmosStoredDoc(encoded.Fields, uns, did);
                                    StageEncoded(encoded);
                                    results.Add(new CosmosBatchResultEntry(existing is null ? 201 : 200, CosmosCodec.FormatCosmosEtag(uns)));
                                    break;
                                }
                                case "Replace":
                                {
                                    if (existing is null) throw new CosmosNotFoundException("Missing item");
                                    if (op.ResourceBody is null) throw new CosmosBadRequestException("Replace requires body");
                                    if (op.IfMatch is not null && op.IfMatch != "*" && CosmosCodec.ParseCosmosEtag(op.IfMatch) != existing.UpdateTimeNs)
                                        throw new CosmosPreconditionFailedException("ETag mismatch");
                                    var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                                        op.ResourceBody, partitionKey, Id, did, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
                                    long rns = NowNs();
                                    working[did] = new CosmosStoredDoc(encoded.Fields, rns, did);
                                    StageEncoded(encoded);
                                    results.Add(new CosmosBatchResultEntry(200, CosmosCodec.FormatCosmosEtag(rns)));
                                    break;
                                }
                                case "Patch":
                                {
                                    if (existing is null) throw new CosmosNotFoundException("Missing item");
                                    if (op.IfMatch is not null && op.IfMatch != "*" && CosmosCodec.ParseCosmosEtag(op.IfMatch) != existing.UpdateTimeNs)
                                        throw new CosmosPreconditionFailedException("ETag mismatch");
                                    if (op.PatchOperations is null) throw new CosmosBadRequestException("Patch requires operations");
                                    var decoded = await DecodeExistingInTxAsync(existing).ConfigureAwait(false);
                                    var patched = CosmosCodec.ApplyPatch(CosmosCodec.StripSystemFields(decoded), op.PatchOperations, op.Condition);
                                    var encoded = CosmosCodec.EncodeCosmosDocumentWithOverflow(
                                        patched, partitionKey, Id, did, _client.SchemaMode, _client._overflowMode, _client._strictItemLimit);
                                    long pns = NowNs();
                                    working[did] = new CosmosStoredDoc(encoded.Fields, pns, did);
                                    StageEncoded(encoded);
                                    results.Add(new CosmosBatchResultEntry(200, CosmosCodec.FormatCosmosEtag(pns)));
                                    break;
                                }
                                case "Delete":
                                    if (existing is null) throw new CosmosNotFoundException("Missing item");
                                    working[did] = null;
                                    tx.Delete(Id, did);
                                    results.Add(new CosmosBatchResultEntry(204, null));
                                    break;
                                default:
                                    throw new CosmosBadRequestException($"Unsupported batch op: {op.OperationType}");
                            }
                        }
                        catch (CosmosBridgeException ex)
                        {
                            var rb = Enumerable.Range(0, ops.Count)
                                .Select(j => new CosmosBatchResultEntry(j == idx ? (int)ex.StatusCode : 424, null))
                                .ToList();
                            throw new CosmosBatchFailedException(ex.StatusCode, ex.Message, rb);
                        }
                    }
                    return results;
                }, ct));
        }
    }

    private static long NowNs() =>
        (DateTimeOffset.UtcNow.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) * 100L;

    public sealed class AzureTableProxy
    {
        private readonly CosmosBridgeClient _client;
        public string TableName { get; }

        internal AzureTableProxy(CosmosBridgeClient client, string tableName)
        {
            _client = client;
            TableName = tableName;
        }

        public FirestoreDb NativeClient => _client.NativeClient;

        public Task<Dictionary<string, object?>> CreateEntityAsync(
            IReadOnlyDictionary<string, object?> entity,
            CancellationToken ct = default)
        {
            string pk = entity["PartitionKey"]?.ToString() ?? "";
            string rk = entity["RowKey"]?.ToString() ?? "";
            string did = CosmosCodec.TableDocId(pk, rk);
            return _client.WithAuditReasonAsync("table", "InsertEntity", TableName, async () =>
            {
                if (await _client._backend.GetAsync(TableName, did, ct).ConfigureAwait(false) is not null)
                    throw new CosmosConflictException("Entity already exists");
                var fields = (Dictionary<string, object?>)CosmosCodec.DeepClone(entity)!;
                fields["Timestamp"] = DateTimeOffset.UtcNow.ToString("O");
                await _client._backend.SetAsync(TableName, did, fields, ct).ConfigureAwait(false);
                var saved = await _client._backend.GetAsync(TableName, did, ct).ConfigureAwait(false);
                fields["odata.etag"] = CosmosCodec.FormatAzureTableEtag(saved?.UpdateTimeNs ?? 1L);
                return fields;
            });
        }

        public Task<Dictionary<string, object?>> GetEntityAsync(
            string partitionKey,
            string rowKey,
            CancellationToken ct = default)
        {
            string did = CosmosCodec.TableDocId(partitionKey, rowKey);
            return _client.WithAuditReasonAsync("table", "GetEntity", TableName, async () =>
            {
                var found = await _client._backend.GetAsync(TableName, did, ct).ConfigureAwait(false)
                    ?? throw new CosmosNotFoundException("Entity not found");
                var copy = (Dictionary<string, object?>)CosmosCodec.DeepClone(found.Fields)!;
                copy["odata.etag"] = CosmosCodec.FormatAzureTableEtag(found.UpdateTimeNs);
                return copy;
            });
        }

        public Task SubmitTransactionAsync(
            IReadOnlyList<IReadOnlyDictionary<string, object?>> entities,
            CancellationToken ct = default)
        {
            if (entities.Count == 0 || entities.Count > 100)
                throw new CosmosBadRequestException("Table transaction requires 1..100 entities");
            string? firstPk = entities[0]["PartitionKey"]?.ToString();
            if (entities.Any(e => !string.Equals(firstPk, e["PartitionKey"]?.ToString(), StringComparison.Ordinal)))
                throw new CosmosBadRequestException("All entities in a table transaction must share PartitionKey");

            return _client.WithAuditReasonAsync<object?>("table", "SubmitTransaction", TableName, () =>
                _client._backend.RunTransactionAsync<object?>(async tx =>
                {
                    var seen = new HashSet<string>(StringComparer.Ordinal);
                    foreach (var ent in entities)
                    {
                        string did = CosmosCodec.TableDocId(ent["PartitionKey"]?.ToString() ?? "", ent["RowKey"]?.ToString() ?? "");
                        if (!seen.Add(did))
                            throw new CosmosConflictException($"Duplicate entity in table transaction: {did}");
                        if (await tx.GetAsync(TableName, did, ct).ConfigureAwait(false) is not null)
                            throw new CosmosConflictException($"Entity already exists: {did}");
                        var fields = (Dictionary<string, object?>)CosmosCodec.DeepClone(ent)!;
                        fields["Timestamp"] = DateTimeOffset.UtcNow.ToString("O");
                        tx.Set(TableName, did, fields);
                    }
                    return null;
                }, ct));
        }

        public Task<IReadOnlyList<Dictionary<string, object?>>> QueryEntitiesAsync(
            string? filter = null,
            IReadOnlyList<string>? selectFields = null,
            CancellationToken ct = default)
        {
            return _client.WithAuditReasonAsync<IReadOnlyList<Dictionary<string, object?>>>("table", "QueryEntities", TableName, async () =>
            {
                var storedDocs = await _client._backend.ListAsync(TableName, ct).ConfigureAwait(false);
                var entities = new List<Dictionary<string, object?>>(storedDocs.Count);
                foreach (var doc in storedDocs)
                {
                    if (CosmosCodec.IsDocExpired(doc.Fields)) continue;
                    var copy = (Dictionary<string, object?>)CosmosCodec.DeepClone(doc.Fields)!;
                    copy["odata.etag"] = CosmosCodec.FormatAzureTableEtag(doc.UpdateTimeNs);
                    entities.Add(copy);
                }
                return CosmosCodec.EvaluateTableOData(filter, entities, selectFields, TableName);
            });
        }
    }

    private static long ToUnixNanoseconds(Google.Cloud.Firestore.Timestamp? ut) =>
        ut is { } t
            ? (t.ToDateTimeOffset().UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) * 100L
            : 1L;

    private sealed class FirestoreBackend(FirestoreDb db) : ICosmosDocumentStoreBackend
    {
        public async Task<CosmosStoredDoc?> GetAsync(string collection, string id, CancellationToken ct = default)
        {
            var snap = await db.Collection(collection).Document(id).GetSnapshotAsync(ct).ConfigureAwait(false);
            if (!snap.Exists) return null;
            var fields = snap.ToDictionary();
            if (CosmosCodec.IsDocExpired(fields)) return null;
            return new CosmosStoredDoc(fields, ToUnixNanoseconds(snap.UpdateTime), snap.Id);
        }

        public async Task SetAsync(string collection, string id, Dictionary<string, object?> fields, CancellationToken ct = default) =>
            await db.Collection(collection).Document(id).SetAsync(fields, cancellationToken: ct).ConfigureAwait(false);

        public async Task DeleteAsync(string collection, string id, CancellationToken ct = default) =>
            await db.Collection(collection).Document(id).DeleteAsync(cancellationToken: ct).ConfigureAwait(false);

        public async Task<IReadOnlyList<CosmosStoredDoc>> ListAsync(string collection, CancellationToken ct = default)
        {
            var snap = await db.Collection(collection).GetSnapshotAsync(ct).ConfigureAwait(false);
            var list = new List<CosmosStoredDoc>();
            foreach (var d in snap.Documents)
            {
                var fields = d.ToDictionary();
                if (CosmosCodec.IsDocExpired(fields)) continue;
                list.Add(new CosmosStoredDoc(fields, ToUnixNanoseconds(d.UpdateTime), d.Id));
            }
            return list;
        }

        public Task<T> RunTransactionAsync<T>(Func<ICosmosTxContext, Task<T>> fn, CancellationToken ct = default) =>
            db.RunTransactionAsync(tx => fn(new FsTx(db, tx)), cancellationToken: ct);

        private sealed class FsTx(FirestoreDb db, Transaction tx) : ICosmosTxContext
        {
            public async Task<CosmosStoredDoc?> GetAsync(string collection, string id, CancellationToken ct = default)
            {
                var snap = await tx.GetSnapshotAsync(db.Collection(collection).Document(id), ct).ConfigureAwait(false);
                if (!snap.Exists) return null;
                var fields = snap.ToDictionary();
                if (CosmosCodec.IsDocExpired(fields)) return null;
                return new CosmosStoredDoc(fields, ToUnixNanoseconds(snap.UpdateTime), snap.Id);
            }

            public void Set(string collection, string id, Dictionary<string, object?> fields) =>
                tx.Set(db.Collection(collection).Document(id), fields);

            public void Delete(string collection, string id) =>
                tx.Delete(db.Collection(collection).Document(id));
        }
    }
}

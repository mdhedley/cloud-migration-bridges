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
    string? ConditionExpression = null);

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
        CancellationToken ct = default)
    {
        if (item is null || item.Count == 0) throw new ValidationException("Item cannot be empty");
        var id = DocIdForKey(ExtractKey(item));
        var fields = DynamoDbCodec.ItemToDocumentFields(item, SchemaMode, _strictItemLimit);
        await WithAuditReasonAsync<object?>("PutItem", tableName, async () =>
        {
            if (conditionExpression is not null)
            {
                await _backend.RunTransactionAsync<object?>(async tx =>
                {
                    var existing = await tx.GetAsync(tableName, id, ct).ConfigureAwait(false);
                    var cond = conditionExpression.Replace(" ", "", StringComparison.Ordinal);
                    if (cond.Contains("attribute_not_exists(", StringComparison.Ordinal) && existing is not null)
                    {
                        throw new ConditionalCheckFailedException(
                            "The conditional request failed",
                            DynamoDbCodec.DocumentFieldsToItem(existing));
                    }
                    if (cond.Contains("attribute_exists(", StringComparison.Ordinal) && existing is null)
                    {
                        throw new ConditionalCheckFailedException();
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
        CancellationToken ct = default)
    {
        var id = DocIdForKey(key);
        await WithAuditReasonAsync<object?>("DeleteItem", tableName, async () =>
        {
            await _backend.DeleteAsync(tableName, id, ct).ConfigureAwait(false);
            return null;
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
                    if (p.ConditionExpression?.Replace(" ", "", StringComparison.Ordinal).Contains("attribute_not_exists(", StringComparison.Ordinal) == true && existing is not null)
                    {
                        failed = true;
                        reasons.Add(new CancellationReason("ConditionalCheckFailed", "", DynamoDbCodec.DocumentFieldsToItem(existing)));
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

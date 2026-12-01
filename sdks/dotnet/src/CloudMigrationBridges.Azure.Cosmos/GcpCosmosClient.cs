using System.Collections;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;
using Microsoft.Azure.Cosmos;
using Microsoft.Azure.Cosmos.Fluent;
using Microsoft.Azure.Cosmos.Scripts;
using System.IO;
using CosmosContainer = Microsoft.Azure.Cosmos.Container;
using CosmosDatabase = Microsoft.Azure.Cosmos.Database;

namespace CloudMigrationBridges.Azure.Cosmos;

public sealed class GcpCosmosClient : CosmosClient
{
    private bool _disposed;

    public CosmosBridgeClient Bridge { get; }

    public GcpCosmosClient(CosmosBridgeOptions? options = null)
        : this(new CosmosBridgeClient(options))
    {
    }

    public GcpCosmosClient(CosmosBridgeClient bridge)
        : base()
    {
        ArgumentNullException.ThrowIfNull(bridge);
        Bridge = bridge;
    }

    public override Uri Endpoint => new($"https://{Bridge.ProjectId}.firestore.googleapis.com/");

    public override CosmosClientOptions ClientOptions => new();

    public FirestoreDb NativeClient => Bridge.NativeClient;

    public TNative Native<TNative>() where TNative : class => Bridge.Native<TNative>();

    public IDisposable WithAuditActor(AuditActor actor) => Bridge.WithAuditActor(actor);

    public GcpCosmosClient ForAuditActor(AuditActor actor) => new(Bridge.ForAuditActor(actor));

    public CosmosBridgeClient.AzureTableProxy GetTableClient(string tableName) => Bridge.GetTableClient(tableName);

    public override CosmosDatabase GetDatabase(string id) => new GcpCosmosDatabase(this, id);

    public override CosmosContainer GetContainer(string databaseId, string containerId) =>
        new GcpCosmosContainer(this, databaseId, containerId);

    public override Task<AccountProperties> ReadAccountAsync() =>
        throw new NotSupportedException("ReadAccountAsync is not supported in GCP Cosmos bridge");

    protected override void Dispose(bool disposing)
    {
        if (_disposed) return;
        _disposed = true;
        // Intentionally do NOT call base.Dispose(disposing) because protected CosmosClient() leaves internal native state uninitialized.
    }

    internal static string? ExtractPartitionKey(PartitionKey? partitionKey)
    {
        if (partitionKey is null) return null;
        var pk = partitionKey.Value;
        if (pk == PartitionKey.None || pk == PartitionKey.Null) return null;
        string raw = pk.ToString();
        if (string.IsNullOrEmpty(raw) || raw == "None") return null;
        if (raw.StartsWith('['))
        {
            using var doc = JsonDocument.Parse(raw);
            if (doc.RootElement.ValueKind == JsonValueKind.Array && doc.RootElement.GetArrayLength() > 0)
            {
                if (doc.RootElement.GetArrayLength() == 1)
                {
                    var elem = doc.RootElement[0];
                    return elem.ValueKind switch
                    {
                        JsonValueKind.Null => null,
                        JsonValueKind.String => elem.GetString(),
                        JsonValueKind.True => "true",
                        JsonValueKind.False => "false",
                        JsonValueKind.Number => elem.GetRawText(),
                        _ => elem.GetRawText(),
                    };
                }

                var parts = new List<string>();
                foreach (var elem in doc.RootElement.EnumerateArray())
                {
                    parts.Add(elem.ValueKind == JsonValueKind.String ? (elem.GetString() ?? "") : elem.GetRawText());
                }
                return string.Join("|", parts);
            }
        }
        return raw;
    }

    internal static Dictionary<string, object?> SerializeItemToDict<T>(T item)
    {
        if (item is IReadOnlyDictionary<string, object?> roDict)
        {
            return (Dictionary<string, object?>)CosmosCodec.DeepClone(roDict)!;
        }
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(item);
        using var doc = JsonDocument.Parse(bytes);
        var normalized = CosmosCodec.NormalizeJsonElement(doc.RootElement);
        if (normalized is not Dictionary<string, object?> dict)
        {
            throw new CosmosBadRequestException("Item must serialize to a JSON object");
        }
        return dict;
    }

    internal static T DeserializeDictToItem<T>(object? value)
    {
        if (value is null) return default!;
        if (value is T typed) return typed;
        if (value is Dictionary<string, object?> dict &&
            (typeof(T) == typeof(Dictionary<string, object?>) || typeof(T) == typeof(IDictionary<string, object?>) || typeof(T) == typeof(IReadOnlyDictionary<string, object?>)))
        {
            return (T)(object)dict;
        }
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value);
        return JsonSerializer.Deserialize<T>(bytes)
            ?? throw new InvalidOperationException($"Failed to deserialize item to {typeof(T).Name}");
    }

    internal static Dictionary<string, object?> SerializeStreamToDict(Stream streamPayload)
    {
        using var doc = JsonDocument.Parse(streamPayload);
        var normalized = CosmosCodec.NormalizeJsonElement(doc.RootElement);
        if (normalized is not Dictionary<string, object?> dict)
        {
            throw new CosmosBadRequestException("Stream payload must be a JSON object");
        }
        return dict;
    }

    internal static Stream SerializeDictToStream(Dictionary<string, object?> dict)
    {
        return new MemoryStream(JsonSerializer.SerializeToUtf8Bytes(dict));
    }

    internal static IReadOnlyDictionary<string, object?>? ExtractQueryParameters(QueryDefinition queryDefinition)
    {
        var list = queryDefinition.GetQueryParameters();
        if (list is null || list.Count == 0) return null;
        var map = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var (name, val) in list)
        {
            map[name] = val switch
            {
                null => null,
                JsonElement je => CosmosCodec.NormalizeJsonElement(je),
                _ => val,
            };
        }
        return map;
    }

    internal static List<PatchOperation> ConvertPatchOperations(IReadOnlyList<global::Microsoft.Azure.Cosmos.PatchOperation> ops)
    {
        var converted = new List<PatchOperation>(ops.Count);
        var serializer = new SystemTextJsonCosmosBridgeSerializer();
        foreach (var op in ops)
        {
            object? value = null;
            if (op.OperationType != PatchOperationType.Remove && op.OperationType != PatchOperationType.Move)
            {
                if (op.TrySerializeValueParameter(serializer, out var valStream) && valStream is not null)
                {
                    using (valStream)
                    using (var doc = JsonDocument.Parse(valStream))
                    {
                        value = CosmosCodec.NormalizeJsonElement(doc.RootElement);
                    }
                }
            }

            string opName = op.OperationType switch
            {
                PatchOperationType.Add => "add",
                PatchOperationType.Set => "set",
                PatchOperationType.Replace => "replace",
                PatchOperationType.Remove => "remove",
                PatchOperationType.Increment => "incr",
                PatchOperationType.Move => "move",
                _ => throw new CosmosBadRequestException($"Unsupported patch op: {op.OperationType}"),
            };
            converted.Add(new PatchOperation(opName, op.Path, value, op.From));
        }
        return converted;
    }

    private sealed class SystemTextJsonCosmosBridgeSerializer : CosmosSerializer
    {
        public override T FromStream<T>(Stream stream)
        {
            using (stream)
            {
                return JsonSerializer.Deserialize<T>(stream)!;
            }
        }

        public override Stream ToStream<T>(T input)
        {
            var ms = new MemoryStream();
            JsonSerializer.Serialize(ms, input);
            ms.Position = 0;
            return ms;
        }
    }
}

public sealed class GcpCosmosDatabase : CosmosDatabase
{
    private readonly GcpCosmosClient _client;

    internal GcpCosmosDatabase(GcpCosmosClient client, string id)
    {
        _client = client;
        Id = id;
    }

    public override string Id { get; }
    public override CosmosClient Client => _client;

    public override CosmosContainer GetContainer(string id) => _client.GetContainer(Id, id);

    public override Task<DatabaseResponse> ReadAsync(RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database control-plane ReadAsync is not supported in GCP Cosmos bridge");

    public override Task<ResponseMessage> ReadStreamAsync(RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database control-plane ReadStreamAsync is not supported in GCP Cosmos bridge");

    public override Task<DatabaseResponse> DeleteAsync(RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database control-plane DeleteAsync is not supported in GCP Cosmos bridge");

    public override Task<ResponseMessage> DeleteStreamAsync(RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database control-plane DeleteStreamAsync is not supported in GCP Cosmos bridge");

    public override Task<int?> ReadThroughputAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database throughput operations are not supported in GCP Cosmos bridge");

    public override Task<ThroughputResponse> ReadThroughputAsync(RequestOptions requestOptions, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database throughput operations are not supported in GCP Cosmos bridge");

    public override Task<ThroughputResponse> ReplaceThroughputAsync(int throughput, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database throughput operations are not supported in GCP Cosmos bridge");

    public override Task<ThroughputResponse> ReplaceThroughputAsync(ThroughputProperties throughputProperties, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Database throughput operations are not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> CreateContainerAsync(ContainerProperties containerProperties, int? throughput = null, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerAsync is not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> CreateContainerAsync(ContainerProperties containerProperties, ThroughputProperties throughputProperties, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerAsync is not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> CreateContainerAsync(string id, string partitionKeyPath, int? throughput = null, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerAsync is not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> CreateContainerIfNotExistsAsync(ContainerProperties containerProperties, int? throughput = null, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerIfNotExistsAsync is not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> CreateContainerIfNotExistsAsync(ContainerProperties containerProperties, ThroughputProperties throughputProperties, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerIfNotExistsAsync is not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> CreateContainerIfNotExistsAsync(string id, string partitionKeyPath, int? throughput = null, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerIfNotExistsAsync is not supported in GCP Cosmos bridge");

    public override Task<ResponseMessage> CreateContainerStreamAsync(ContainerProperties containerProperties, int? throughput = null, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerStreamAsync is not supported in GCP Cosmos bridge");

    public override Task<ResponseMessage> CreateContainerStreamAsync(ContainerProperties containerProperties, ThroughputProperties throughputProperties, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane CreateContainerStreamAsync is not supported in GCP Cosmos bridge");

    public override User GetUser(string id) =>
        throw new NotSupportedException("User management is not supported in GCP Cosmos bridge");

    public override Task<UserResponse> CreateUserAsync(string id, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("User management is not supported in GCP Cosmos bridge");

    public override Task<UserResponse> UpsertUserAsync(string id, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("User management is not supported in GCP Cosmos bridge");

    public override FeedIterator<T> GetContainerQueryIterator<T>(string? queryText = null, string? continuationToken = null, QueryRequestOptions? requestOptions = null) =>
        throw new NotSupportedException("Container query iterator is not supported in GCP Cosmos bridge");

    public override FeedIterator<T> GetContainerQueryIterator<T>(QueryDefinition queryDefinition, string? continuationToken = null, QueryRequestOptions? requestOptions = null) =>
        throw new NotSupportedException("Container query iterator is not supported in GCP Cosmos bridge");

    public override FeedIterator GetContainerQueryStreamIterator(string? queryText = null, string? continuationToken = null, QueryRequestOptions? requestOptions = null) =>
        throw new NotSupportedException("Container query stream iterator is not supported in GCP Cosmos bridge");

    public override FeedIterator GetContainerQueryStreamIterator(QueryDefinition queryDefinition, string? continuationToken = null, QueryRequestOptions? requestOptions = null) =>
        throw new NotSupportedException("Container query stream iterator is not supported in GCP Cosmos bridge");

    public override FeedIterator<T> GetUserQueryIterator<T>(string? queryText = null, string? continuationToken = null, QueryRequestOptions? requestOptions = null) =>
        throw new NotSupportedException("User query iterator is not supported in GCP Cosmos bridge");

    public override FeedIterator<T> GetUserQueryIterator<T>(QueryDefinition queryDefinition, string? continuationToken = null, QueryRequestOptions? requestOptions = null) =>
        throw new NotSupportedException("User query iterator is not supported in GCP Cosmos bridge");

    public override ContainerBuilder DefineContainer(string name, string partitionKeyPath) =>
        throw new NotSupportedException("DefineContainer is not supported in GCP Cosmos bridge");

    public override ClientEncryptionKey GetClientEncryptionKey(string id) =>
        throw new NotSupportedException("Client encryption keys are not supported in GCP Cosmos bridge");

    public override FeedIterator<ClientEncryptionKeyProperties> GetClientEncryptionKeyQueryIterator(QueryDefinition queryDefinition, string? continuationToken = null, QueryRequestOptions? requestOptions = null) =>
        throw new NotSupportedException("Client encryption keys are not supported in GCP Cosmos bridge");

    public override Task<ClientEncryptionKeyResponse> CreateClientEncryptionKeyAsync(ClientEncryptionKeyProperties clientEncryptionKeyProperties, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Client encryption keys are not supported in GCP Cosmos bridge");
}

public sealed class GcpCosmosContainer : CosmosContainer
{
    private readonly GcpCosmosClient _client;
    private readonly CosmosDatabase _database;
    private readonly CosmosBridgeClient.CosmosContainerProxy _proxy;

    internal GcpCosmosContainer(GcpCosmosClient client, string databaseId, string containerId)
    {
        _client = client;
        _database = new GcpCosmosDatabase(client, databaseId);
        _proxy = client.Bridge.GetDatabase(databaseId).GetContainer(containerId);
        Id = containerId;
    }

    public override string Id { get; }
    public override CosmosDatabase Database => _database;
    public override Conflicts Conflicts => throw new NotSupportedException("Conflicts are not supported in GCP Cosmos bridge");
    public override Scripts Scripts => throw new NotSupportedException("Scripts are not supported in GCP Cosmos bridge");

    public FirestoreDb NativeClient => _client.NativeClient;
    public IDisposable WithAuditActor(AuditActor actor) => _proxy.WithAuditActor(actor);
    public GcpCosmosContainer ForAuditActor(AuditActor actor) => new(_client.ForAuditActor(actor), _database.Id, Id);

    public override async Task<ItemResponse<T>> CreateItemAsync<T>(
        T item,
        PartitionKey? partitionKey = null,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var dict = GcpCosmosClient.SerializeItemToDict(item);
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.CreateItemAsync(dict, pk, cancellationToken).ConfigureAwait(false);
        string etag = res.TryGetValue("_etag", out var ev) && ev is string es ? es : "";
        return new GcpItemResponse<T>(GcpCosmosClient.DeserializeDictToItem<T>(res), HttpStatusCode.Created, etag);
    }

    public override async Task<ResponseMessage> CreateItemStreamAsync(
        Stream streamPayload,
        PartitionKey partitionKey,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var dict = GcpCosmosClient.SerializeStreamToDict(streamPayload);
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.CreateItemAsync(dict, pk, cancellationToken).ConfigureAwait(false);
        var msg = new ResponseMessage(HttpStatusCode.Created) { Content = GcpCosmosClient.SerializeDictToStream(res) };
        if (res.TryGetValue("_etag", out var ev) && ev is string es) msg.Headers.Set("ETag", es);
        return msg;
    }

    public override async Task<ItemResponse<T>> ReadItemAsync<T>(
        string id,
        PartitionKey partitionKey,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.ReadItemAsync(id, pk, cancellationToken).ConfigureAwait(false);
        string etag = res.TryGetValue("_etag", out var ev) && ev is string es ? es : "";
        return new GcpItemResponse<T>(GcpCosmosClient.DeserializeDictToItem<T>(res), HttpStatusCode.OK, etag);
    }

    public override async Task<ResponseMessage> ReadItemStreamAsync(
        string id,
        PartitionKey partitionKey,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.ReadItemAsync(id, pk, cancellationToken).ConfigureAwait(false);
        var msg = new ResponseMessage(HttpStatusCode.OK) { Content = GcpCosmosClient.SerializeDictToStream(res) };
        if (res.TryGetValue("_etag", out var ev) && ev is string es) msg.Headers.Set("ETag", es);
        return msg;
    }

    public override async Task<ItemResponse<T>> UpsertItemAsync<T>(
        T item,
        PartitionKey? partitionKey = null,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var dict = GcpCosmosClient.SerializeItemToDict(item);
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.UpsertItemAsync(dict, pk, cancellationToken).ConfigureAwait(false);
        string etag = res.TryGetValue("_etag", out var ev) && ev is string es ? es : "";
        return new GcpItemResponse<T>(GcpCosmosClient.DeserializeDictToItem<T>(res), HttpStatusCode.OK, etag);
    }

    public override async Task<ResponseMessage> UpsertItemStreamAsync(
        Stream streamPayload,
        PartitionKey partitionKey,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var dict = GcpCosmosClient.SerializeStreamToDict(streamPayload);
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.UpsertItemAsync(dict, pk, cancellationToken).ConfigureAwait(false);
        var msg = new ResponseMessage(HttpStatusCode.OK) { Content = GcpCosmosClient.SerializeDictToStream(res) };
        if (res.TryGetValue("_etag", out var ev) && ev is string es) msg.Headers.Set("ETag", es);
        return msg;
    }

    public override async Task<ItemResponse<T>> ReplaceItemAsync<T>(
        T item,
        string id,
        PartitionKey? partitionKey = null,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var dict = GcpCosmosClient.SerializeItemToDict(item);
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.ReplaceItemAsync(id, dict, pk, requestOptions?.IfMatchEtag, cancellationToken).ConfigureAwait(false);
        string etag = res.TryGetValue("_etag", out var ev) && ev is string es ? es : "";
        return new GcpItemResponse<T>(GcpCosmosClient.DeserializeDictToItem<T>(res), HttpStatusCode.OK, etag);
    }

    public override async Task<ResponseMessage> ReplaceItemStreamAsync(
        Stream streamPayload,
        string id,
        PartitionKey partitionKey,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var dict = GcpCosmosClient.SerializeStreamToDict(streamPayload);
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var res = await _proxy.ReplaceItemAsync(id, dict, pk, requestOptions?.IfMatchEtag, cancellationToken).ConfigureAwait(false);
        var msg = new ResponseMessage(HttpStatusCode.OK) { Content = GcpCosmosClient.SerializeDictToStream(res) };
        if (res.TryGetValue("_etag", out var ev) && ev is string es) msg.Headers.Set("ETag", es);
        return msg;
    }

    public override async Task<ItemResponse<T>> PatchItemAsync<T>(
        string id,
        PartitionKey partitionKey,
        IReadOnlyList<global::Microsoft.Azure.Cosmos.PatchOperation> patchOperations,
        PatchItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var converted = GcpCosmosClient.ConvertPatchOperations(patchOperations);
        var res = await _proxy.PatchItemAsync(id, pk, converted, requestOptions?.FilterPredicate, requestOptions?.IfMatchEtag, cancellationToken).ConfigureAwait(false);
        string etag = res.TryGetValue("_etag", out var ev) && ev is string es ? es : "";
        return new GcpItemResponse<T>(GcpCosmosClient.DeserializeDictToItem<T>(res), HttpStatusCode.OK, etag);
    }

    public override async Task<ResponseMessage> PatchItemStreamAsync(
        string id,
        PartitionKey partitionKey,
        IReadOnlyList<global::Microsoft.Azure.Cosmos.PatchOperation> patchOperations,
        PatchItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        var converted = GcpCosmosClient.ConvertPatchOperations(patchOperations);
        var res = await _proxy.PatchItemAsync(id, pk, converted, requestOptions?.FilterPredicate, requestOptions?.IfMatchEtag, cancellationToken).ConfigureAwait(false);
        var msg = new ResponseMessage(HttpStatusCode.OK) { Content = GcpCosmosClient.SerializeDictToStream(res) };
        if (res.TryGetValue("_etag", out var ev) && ev is string es) msg.Headers.Set("ETag", es);
        return msg;
    }

    public override async Task<ItemResponse<T>> DeleteItemAsync<T>(
        string id,
        PartitionKey partitionKey,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        await _proxy.DeleteItemAsync(id, pk, cancellationToken).ConfigureAwait(false);
        return new GcpItemResponse<T>(default!, HttpStatusCode.NoContent, "");
    }

    public override async Task<ResponseMessage> DeleteItemStreamAsync(
        string id,
        PartitionKey partitionKey,
        ItemRequestOptions? requestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var pk = GcpCosmosClient.ExtractPartitionKey(partitionKey);
        await _proxy.DeleteItemAsync(id, pk, cancellationToken).ConfigureAwait(false);
        return new ResponseMessage(HttpStatusCode.NoContent);
    }

    public override async Task<FeedResponse<T>> ReadManyItemsAsync<T>(
        IReadOnlyList<(string id, PartitionKey partitionKey)> items,
        ReadManyRequestOptions? readManyRequestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var list = new List<T>(items.Count);
        foreach (var (id, pk) in items)
        {
            try
            {
                var r = await ReadItemAsync<T>(id, pk, null, cancellationToken).ConfigureAwait(false);
                list.Add(r.Resource);
            }
            catch (CosmosNotFoundException)
            {
            }
        }
        return new GcpFeedResponse<T>(list);
    }

    public override async Task<ResponseMessage> ReadManyItemsStreamAsync(
        IReadOnlyList<(string id, PartitionKey partitionKey)> items,
        ReadManyRequestOptions? readManyRequestOptions = null,
        CancellationToken cancellationToken = default)
    {
        var list = new List<Dictionary<string, object?>>(items.Count);
        foreach (var (id, pk) in items)
        {
            try
            {
                var r = await _proxy.ReadItemAsync(id, GcpCosmosClient.ExtractPartitionKey(pk), cancellationToken).ConfigureAwait(false);
                list.Add(r);
            }
            catch (CosmosNotFoundException)
            {
            }
        }
        var payload = new Dictionary<string, object?> { ["Documents"] = list, ["_count"] = list.Count };
        return new ResponseMessage(HttpStatusCode.OK) { Content = GcpCosmosClient.SerializeDictToStream(payload) };
    }

    public override FeedIterator<T> GetItemQueryIterator<T>(
        string? queryText = null,
        string? continuationToken = null,
        QueryRequestOptions? requestOptions = null) =>
        new GcpFeedIterator<T>(
            ct => _proxy.QueryItemsRawAsync(queryText, GcpCosmosClient.ExtractPartitionKey(requestOptions?.PartitionKey), null, ct),
            requestOptions?.MaxItemCount);

    public override FeedIterator<T> GetItemQueryIterator<T>(
        QueryDefinition queryDefinition,
        string? continuationToken = null,
        QueryRequestOptions? requestOptions = null)
    {
        ArgumentNullException.ThrowIfNull(queryDefinition);
        return new GcpFeedIterator<T>(
            ct => _proxy.QueryItemsRawAsync(
                queryDefinition.QueryText,
                GcpCosmosClient.ExtractPartitionKey(requestOptions?.PartitionKey),
                GcpCosmosClient.ExtractQueryParameters(queryDefinition),
                ct),
            requestOptions?.MaxItemCount);
    }

    public override FeedIterator<T> GetItemQueryIterator<T>(
        FeedRange feedRange,
        QueryDefinition queryDefinition,
        string continuationToken,
        QueryRequestOptions? requestOptions = null) =>
        GetItemQueryIterator<T>(queryDefinition, continuationToken, requestOptions);

    public override FeedIterator GetItemQueryStreamIterator(
        string? queryText = null,
        string? continuationToken = null,
        QueryRequestOptions? requestOptions = null) =>
        new GcpStreamFeedIterator(
            ct => _proxy.QueryItemsRawAsync(queryText, GcpCosmosClient.ExtractPartitionKey(requestOptions?.PartitionKey), null, ct),
            requestOptions?.MaxItemCount);

    public override FeedIterator GetItemQueryStreamIterator(
        QueryDefinition queryDefinition,
        string? continuationToken = null,
        QueryRequestOptions? requestOptions = null)
    {
        ArgumentNullException.ThrowIfNull(queryDefinition);
        return new GcpStreamFeedIterator(
            ct => _proxy.QueryItemsRawAsync(
                queryDefinition.QueryText,
                GcpCosmosClient.ExtractPartitionKey(requestOptions?.PartitionKey),
                GcpCosmosClient.ExtractQueryParameters(queryDefinition),
                ct),
            requestOptions?.MaxItemCount);
    }

    public override FeedIterator GetItemQueryStreamIterator(
        FeedRange feedRange,
        QueryDefinition queryDefinition,
        string continuationToken,
        QueryRequestOptions? requestOptions = null) =>
        GetItemQueryStreamIterator(queryDefinition, continuationToken, requestOptions);

    public override TransactionalBatch CreateTransactionalBatch(PartitionKey partitionKey) =>
        new GcpTransactionalBatch(_proxy, GcpCosmosClient.ExtractPartitionKey(partitionKey));

    public override IOrderedQueryable<T> GetItemLinqQueryable<T>(
        bool allowSynchronousQueryExecution = false,
        string? continuationToken = null,
        QueryRequestOptions? requestOptions = null,
        CosmosLinqSerializerOptions? linqSerializerOptions = null) =>
        throw new NotSupportedException("LINQ queryable is not supported in GCP Cosmos bridge; use GetItemQueryIterator");

    public override Task<ContainerResponse> ReadContainerAsync(ContainerRequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane ReadContainerAsync is not supported in GCP Cosmos bridge");

    public override Task<ResponseMessage> ReadContainerStreamAsync(ContainerRequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane ReadContainerStreamAsync is not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> ReplaceContainerAsync(ContainerProperties containerProperties, ContainerRequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane ReplaceContainerAsync is not supported in GCP Cosmos bridge");

    public override Task<ResponseMessage> ReplaceContainerStreamAsync(ContainerProperties containerProperties, ContainerRequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane ReplaceContainerStreamAsync is not supported in GCP Cosmos bridge");

    public override Task<ContainerResponse> DeleteContainerAsync(ContainerRequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane DeleteContainerAsync is not supported in GCP Cosmos bridge");

    public override Task<ResponseMessage> DeleteContainerStreamAsync(ContainerRequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container control-plane DeleteContainerStreamAsync is not supported in GCP Cosmos bridge");

    public override Task<int?> ReadThroughputAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container throughput operations are not supported in GCP Cosmos bridge");

    public override Task<ThroughputResponse> ReadThroughputAsync(RequestOptions requestOptions, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container throughput operations are not supported in GCP Cosmos bridge");

    public override Task<ThroughputResponse> ReplaceThroughputAsync(int throughput, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container throughput operations are not supported in GCP Cosmos bridge");

    public override Task<ThroughputResponse> ReplaceThroughputAsync(ThroughputProperties throughputProperties, RequestOptions? requestOptions = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("Container throughput operations are not supported in GCP Cosmos bridge");

    public override ChangeFeedProcessorBuilder GetChangeFeedProcessorBuilder<T>(string processorName, ChangesHandler<T> onChangesDelegate) =>
        throw new NotSupportedException("Change feed is not supported in GCP Cosmos bridge");

    public override ChangeFeedProcessorBuilder GetChangeFeedProcessorBuilder<T>(string processorName, ChangeFeedHandler<T> onChangesDelegate) =>
        throw new NotSupportedException("Change feed is not supported in GCP Cosmos bridge");

    public override ChangeFeedProcessorBuilder GetChangeFeedProcessorBuilderWithManualCheckpoint<T>(string processorName, ChangeFeedHandlerWithManualCheckpoint<T> onChangesDelegate) =>
        throw new NotSupportedException("Change feed is not supported in GCP Cosmos bridge");

    public override ChangeFeedProcessorBuilder GetChangeFeedProcessorBuilder(string processorName, ChangeFeedStreamHandler onChangesDelegate) =>
        throw new NotSupportedException("Change feed is not supported in GCP Cosmos bridge");

    public override ChangeFeedProcessorBuilder GetChangeFeedProcessorBuilderWithManualCheckpoint(string processorName, ChangeFeedStreamHandlerWithManualCheckpoint onChangesDelegate) =>
        throw new NotSupportedException("Change feed is not supported in GCP Cosmos bridge");

    public override ChangeFeedProcessorBuilder GetChangeFeedEstimatorBuilder(string processorName, ChangesEstimationHandler estimationDelegate, TimeSpan? estimationPeriod = null) =>
        throw new NotSupportedException("Change feed estimator is not supported in GCP Cosmos bridge");

    public override ChangeFeedEstimator GetChangeFeedEstimator(string processorName, CosmosContainer leaseContainer) =>
        throw new NotSupportedException("Change feed estimator is not supported in GCP Cosmos bridge");

    public override Task<IReadOnlyList<FeedRange>> GetFeedRangesAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("GetFeedRangesAsync is not supported in GCP Cosmos bridge");

    public override FeedIterator GetChangeFeedStreamIterator(ChangeFeedStartFrom changeFeedStartFrom, ChangeFeedMode changeFeedMode, ChangeFeedRequestOptions? changeFeedRequestOptions = null) =>
        throw new NotSupportedException("Change feed iterator is not supported in GCP Cosmos bridge");

    public override FeedIterator<T> GetChangeFeedIterator<T>(ChangeFeedStartFrom changeFeedStartFrom, ChangeFeedMode changeFeedMode, ChangeFeedRequestOptions? changeFeedRequestOptions = null) =>
        throw new NotSupportedException("Change feed iterator is not supported in GCP Cosmos bridge");
}

internal sealed class GcpItemResponse<T> : ItemResponse<T>
{
    private readonly Headers _headers;

    internal GcpItemResponse(T resource, HttpStatusCode statusCode, string etag)
        : base()
    {
        Resource = resource;
        StatusCode = statusCode;
        _headers = new Headers();
        if (!string.IsNullOrEmpty(etag)) _headers.Set("ETag", etag);
    }

    public override Headers Headers => _headers;
    public override T Resource { get; }
    public override HttpStatusCode StatusCode { get; }
    public override CosmosDiagnostics Diagnostics => null!;
    public override double RequestCharge => 1.0;
    public override string ActivityId => "";
    public override string ETag => _headers.ETag;
}

internal sealed class GcpFeedResponse<T> : FeedResponse<T>
{
    private readonly IReadOnlyList<T> _items;
    private readonly Headers _headers = new();

    internal GcpFeedResponse(IReadOnlyList<T> items, string? continuationToken = null)
        : base()
    {
        _items = items;
        ContinuationToken = continuationToken;
    }

    public override string? ContinuationToken { get; }
    public override int Count => _items.Count;
    public override string IndexMetrics => "";
    public override Headers Headers => _headers;
    public override IEnumerable<T> Resource => _items;
    public override HttpStatusCode StatusCode => HttpStatusCode.OK;
    public override CosmosDiagnostics Diagnostics => null!;

    public override IEnumerator<T> GetEnumerator() => _items.GetEnumerator();
}

internal sealed class GcpFeedIterator<T> : FeedIterator<T>
{
    private readonly Func<CancellationToken, Task<IReadOnlyList<object?>>> _fetcher;
    private readonly int? _maxItemCount;
    private IReadOnlyList<T>? _all;
    private int _offset;
    private bool _done;

    internal GcpFeedIterator(Func<CancellationToken, Task<IReadOnlyList<object?>>> fetcher, int? maxItemCount)
        : base()
    {
        _fetcher = fetcher;
        _maxItemCount = maxItemCount;
    }

    public override bool HasMoreResults => !_done;

    public override async Task<FeedResponse<T>> ReadNextAsync(CancellationToken cancellationToken = default)
    {
        if (_done)
        {
            return new GcpFeedResponse<T>([]);
        }

        _all ??= (await _fetcher(cancellationToken).ConfigureAwait(false))
            .Select(GcpCosmosClient.DeserializeDictToItem<T>)
            .ToList();

        int take = _maxItemCount is > 0 ? Math.Min(_maxItemCount.Value, _all.Count - _offset) : (_all.Count - _offset);
        var page = _all.Skip(_offset).Take(take).ToList();
        _offset += take;
        if (_offset >= _all.Count)
        {
            _done = true;
            return new GcpFeedResponse<T>(page, null);
        }
        return new GcpFeedResponse<T>(page, _offset.ToString(CultureInfo.InvariantCulture));
    }
}

internal sealed class GcpStreamFeedIterator : FeedIterator
{
    private readonly Func<CancellationToken, Task<IReadOnlyList<object?>>> _fetcher;
    private readonly int? _maxItemCount;
    private IReadOnlyList<object?>? _all;
    private int _offset;
    private bool _done;

    internal GcpStreamFeedIterator(Func<CancellationToken, Task<IReadOnlyList<object?>>> fetcher, int? maxItemCount)
        : base()
    {
        _fetcher = fetcher;
        _maxItemCount = maxItemCount;
    }

    public override bool HasMoreResults => !_done;

    public override async Task<ResponseMessage> ReadNextAsync(CancellationToken cancellationToken = default)
    {
        if (_done)
        {
            var emptyPayload = new Dictionary<string, object?> { ["Documents"] = Array.Empty<object>(), ["_count"] = 0 };
            return new ResponseMessage(HttpStatusCode.OK) { Content = GcpCosmosClient.SerializeDictToStream(emptyPayload) };
        }

        _all ??= await _fetcher(cancellationToken).ConfigureAwait(false);
        int take = _maxItemCount is > 0 ? Math.Min(_maxItemCount.Value, _all.Count - _offset) : (_all.Count - _offset);
        var page = _all.Skip(_offset).Take(take).ToList();
        _offset += take;
        if (_offset >= _all.Count) _done = true;

        var payload = new Dictionary<string, object?> { ["Documents"] = page, ["_count"] = page.Count };
        var msg = new ResponseMessage(HttpStatusCode.OK) { Content = GcpCosmosClient.SerializeDictToStream(payload) };
        if (!_done) msg.Headers.Set("x-ms-continuation", _offset.ToString(CultureInfo.InvariantCulture));
        return msg;
    }
}

internal sealed class GcpTransactionalBatch : TransactionalBatch
{
    private readonly CosmosBridgeClient.CosmosContainerProxy _proxy;
    private readonly string? _partitionKey;
    private readonly List<CosmosBatchOp> _ops = [];

    internal GcpTransactionalBatch(CosmosBridgeClient.CosmosContainerProxy proxy, string? partitionKey)
        : base()
    {
        _proxy = proxy;
        _partitionKey = partitionKey;
    }

    public override TransactionalBatch CreateItem<T>(T item, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Create(GcpCosmosClient.SerializeItemToDict(item)));
        return this;
    }

    public override TransactionalBatch CreateItemStream(Stream streamPayload, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Create(GcpCosmosClient.SerializeStreamToDict(streamPayload)));
        return this;
    }

    public override TransactionalBatch ReadItem(string id, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        throw new NotSupportedException("Batch ReadItem is not supported in GCP Cosmos bridge");
    }

    public override TransactionalBatch UpsertItem<T>(T item, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Upsert(GcpCosmosClient.SerializeItemToDict(item)));
        return this;
    }

    public override TransactionalBatch UpsertItemStream(Stream streamPayload, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Upsert(GcpCosmosClient.SerializeStreamToDict(streamPayload)));
        return this;
    }

    public override TransactionalBatch ReplaceItem<T>(string id, T item, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Replace(id, requestOptions?.IfMatchEtag, GcpCosmosClient.SerializeItemToDict(item)));
        return this;
    }

    public override TransactionalBatch ReplaceItemStream(string id, Stream streamPayload, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Replace(id, requestOptions?.IfMatchEtag, GcpCosmosClient.SerializeStreamToDict(streamPayload)));
        return this;
    }

    public override TransactionalBatch DeleteItem(string id, TransactionalBatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Delete(id));
        return this;
    }

    public override TransactionalBatch PatchItem(
        string id,
        IReadOnlyList<global::Microsoft.Azure.Cosmos.PatchOperation> patchOperations,
        TransactionalBatchPatchItemRequestOptions? requestOptions = null)
    {
        _ops.Add(CosmosBatchOp.Patch(id, GcpCosmosClient.ConvertPatchOperations(patchOperations), requestOptions?.FilterPredicate, requestOptions?.IfMatchEtag));
        return this;
    }

    public override Task<TransactionalBatchResponse> ExecuteAsync(CancellationToken cancellationToken = default) =>
        ExecuteAsync(null!, cancellationToken);

    public override async Task<TransactionalBatchResponse> ExecuteAsync(TransactionalBatchRequestOptions? requestOptions, CancellationToken cancellationToken = default)
    {
        try
        {
            var entries = await _proxy.ExecuteTransactionalBatchAsync(_ops, _partitionKey, cancellationToken).ConfigureAwait(false);
            return new GcpTransactionalBatchResponse(HttpStatusCode.OK, entries, null);
        }
        catch (CosmosBatchFailedException ex)
        {
            return new GcpTransactionalBatchResponse(ex.StatusCode, ex.Results, ex.Message);
        }
    }
}

internal sealed class GcpTransactionalBatchResponse : TransactionalBatchResponse
{
    private readonly HttpStatusCode _statusCode;
    private readonly string? _errorMessage;
    private readonly IReadOnlyList<GcpTransactionalBatchOperationResult> _results;
    private readonly Headers _headers = new();

    internal GcpTransactionalBatchResponse(HttpStatusCode statusCode, IReadOnlyList<CosmosBatchResultEntry> entries, string? errorMessage)
        : base()
    {
        _statusCode = statusCode;
        _errorMessage = errorMessage;
        _results = entries.Select(e => new GcpTransactionalBatchOperationResult((HttpStatusCode)e.StatusCode, e.ETag)).ToList();
    }

    public override HttpStatusCode StatusCode => _statusCode;
    public override bool IsSuccessStatusCode => (int)_statusCode is >= 200 and < 300;
    public override string? ErrorMessage => _errorMessage;
    public override Headers Headers => _headers;
    public override int Count => _results.Count;

    public override TransactionalBatchOperationResult<T> GetOperationResultAtIndex<T>(int index)
    {
        var r = _results[index];
        return new GcpTransactionalBatchOperationResult<T>(r, default!);
    }

    public override IEnumerator<TransactionalBatchOperationResult> GetEnumerator() => _results.GetEnumerator();

    protected override void Dispose(bool disposing)
    {
    }
}

internal sealed class GcpTransactionalBatchOperationResult : TransactionalBatchOperationResult
{
    private readonly HttpStatusCode _statusCode;
    private readonly string? _etag;

    internal GcpTransactionalBatchOperationResult(HttpStatusCode statusCode, string? etag)
        : base()
    {
        _statusCode = statusCode;
        _etag = etag;
    }

    public override HttpStatusCode StatusCode => _statusCode;
    public override string? ETag => _etag;
    public override Stream? ResourceStream => null;
    public override bool IsSuccessStatusCode => (int)_statusCode is >= 200 and < 300;
}

internal sealed class GcpTransactionalBatchOperationResult<T> : TransactionalBatchOperationResult<T>
{
    private readonly GcpTransactionalBatchOperationResult _inner;
    private T _resource;

    internal GcpTransactionalBatchOperationResult(GcpTransactionalBatchOperationResult inner, T resource)
        : base()
    {
        _inner = inner;
        _resource = resource;
    }

    public override HttpStatusCode StatusCode => _inner.StatusCode;
    public override string? ETag => _inner.ETag;
    public override Stream? ResourceStream => _inner.ResourceStream;
    public override bool IsSuccessStatusCode => _inner.IsSuccessStatusCode;
    public override T Resource { get => _resource; set => _resource = value; }
}

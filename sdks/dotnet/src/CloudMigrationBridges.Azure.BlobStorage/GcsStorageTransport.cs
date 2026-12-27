using Google.Apis.Storage.v1.Data;
using Google.Cloud.Storage.V1;
using GcsObject = Google.Apis.Storage.v1.Data.Object;

namespace CloudMigrationBridges.Azure.BlobStorage;

public sealed record GcsObjectListPage(
    IReadOnlyList<GcsObject> Items,
    IReadOnlyList<string> Prefixes,
    bool IsTruncated,
    string? NextPageToken);

public interface IGcsStorageTransport
{
    GcsObject UploadObject(GcsObject destination, Stream source, UploadObjectOptions? options = null);

    Task<GcsObject> UploadObjectAsync(
        GcsObject destination,
        Stream source,
        UploadObjectOptions? options = null,
        CancellationToken cancellationToken = default);

    GcsObject DownloadObject(string bucket, string objectName, Stream destination, DownloadObjectOptions? options = null);

    Task<GcsObject> DownloadObjectAsync(
        string bucket,
        string objectName,
        Stream destination,
        DownloadObjectOptions? options = null,
        CancellationToken cancellationToken = default);

    GcsObject GetObject(string bucket, string objectName, GetObjectOptions? options = null);

    Task<GcsObject> GetObjectAsync(
        string bucket,
        string objectName,
        GetObjectOptions? options = null,
        CancellationToken cancellationToken = default);

    void DeleteObject(string bucket, string objectName, DeleteObjectOptions? options = null);

    Task DeleteObjectAsync(
        string bucket,
        string objectName,
        DeleteObjectOptions? options = null,
        CancellationToken cancellationToken = default);

    GcsObjectListPage ListObjects(
        string bucket,
        string? prefix = null,
        string? delimiter = null,
        int? maxResults = null,
        string? pageToken = null);

    Task<GcsObjectListPage> ListObjectsAsync(
        string bucket,
        string? prefix = null,
        string? delimiter = null,
        int? maxResults = null,
        string? pageToken = null,
        CancellationToken cancellationToken = default);

    IReadOnlyList<Bucket> ListBuckets(string projectId, string? prefix = null);

    Task<IReadOnlyList<Bucket>> ListBucketsAsync(
        string projectId,
        string? prefix = null,
        CancellationToken cancellationToken = default);

    GcsObject ComposeObjects(string destinationBucket, string destinationObject, ComposeRequest request);

    Task<GcsObject> ComposeObjectsAsync(
        string destinationBucket,
        string destinationObject,
        ComposeRequest request,
        CancellationToken cancellationToken = default);

    GcsObject CopyObject(
        string sourceBucket,
        string sourceObjectName,
        string destinationBucket,
        string destinationObjectName,
        CopyObjectOptions? options = null);

    Task<GcsObject> CopyObjectAsync(
        string sourceBucket,
        string sourceObjectName,
        string destinationBucket,
        string destinationObjectName,
        CopyObjectOptions? options = null,
        CancellationToken cancellationToken = default);
}

internal sealed class GcsStorageTransport(StorageClient client) : IGcsStorageTransport
{
    private readonly StorageClient _client = client ?? throw new ArgumentNullException(nameof(client));

    public GcsObject UploadObject(GcsObject destination, Stream source, UploadObjectOptions? options = null) =>
        _client.UploadObject(destination, source, options);

    public Task<GcsObject> UploadObjectAsync(
        GcsObject destination,
        Stream source,
        UploadObjectOptions? options = null,
        CancellationToken cancellationToken = default) =>
        _client.UploadObjectAsync(destination, source, options, cancellationToken);

    public GcsObject DownloadObject(string bucket, string objectName, Stream destination, DownloadObjectOptions? options = null) =>
        _client.DownloadObject(bucket, objectName, destination, options);

    public Task<GcsObject> DownloadObjectAsync(
        string bucket,
        string objectName,
        Stream destination,
        DownloadObjectOptions? options = null,
        CancellationToken cancellationToken = default) =>
        _client.DownloadObjectAsync(bucket, objectName, destination, options, cancellationToken);

    public GcsObject GetObject(string bucket, string objectName, GetObjectOptions? options = null) =>
        _client.GetObject(bucket, objectName, options);

    public Task<GcsObject> GetObjectAsync(
        string bucket,
        string objectName,
        GetObjectOptions? options = null,
        CancellationToken cancellationToken = default) =>
        _client.GetObjectAsync(bucket, objectName, options, cancellationToken);

    public void DeleteObject(string bucket, string objectName, DeleteObjectOptions? options = null) =>
        _client.DeleteObject(bucket, objectName, options);

    public Task DeleteObjectAsync(
        string bucket,
        string objectName,
        DeleteObjectOptions? options = null,
        CancellationToken cancellationToken = default) =>
        _client.DeleteObjectAsync(bucket, objectName, options, cancellationToken);

    public GcsObjectListPage ListObjects(
        string bucket,
        string? prefix = null,
        string? delimiter = null,
        int? maxResults = null,
        string? pageToken = null)
    {
        var opts = new ListObjectsOptions
        {
            Delimiter = string.IsNullOrEmpty(delimiter) ? null : delimiter,
            PageSize = maxResults,
            PageToken = string.IsNullOrEmpty(pageToken) ? null : pageToken,
        };
        var raw = _client.ListObjects(bucket, string.IsNullOrEmpty(prefix) ? null : prefix, opts).AsRawResponses();
        using var enumerator = raw.GetEnumerator();
        if (!enumerator.MoveNext() || enumerator.Current is null)
        {
            return new GcsObjectListPage([], [], false, null);
        }
        var page = enumerator.Current;
        var items = page.Items is null ? [] : page.Items.ToList();
        var prefixes = page.Prefixes is null ? [] : page.Prefixes.ToList();
        return new GcsObjectListPage(items, prefixes, !string.IsNullOrEmpty(page.NextPageToken), page.NextPageToken);
    }

    public async Task<GcsObjectListPage> ListObjectsAsync(
        string bucket,
        string? prefix = null,
        string? delimiter = null,
        int? maxResults = null,
        string? pageToken = null,
        CancellationToken cancellationToken = default)
    {
        var opts = new ListObjectsOptions
        {
            Delimiter = string.IsNullOrEmpty(delimiter) ? null : delimiter,
            PageSize = maxResults,
            PageToken = string.IsNullOrEmpty(pageToken) ? null : pageToken,
        };
        var raw = _client.ListObjectsAsync(bucket, string.IsNullOrEmpty(prefix) ? null : prefix, opts).AsRawResponses();
        await using var enumerator = raw.GetAsyncEnumerator(cancellationToken);
        if (!await enumerator.MoveNextAsync().ConfigureAwait(false) || enumerator.Current is null)
        {
            return new GcsObjectListPage([], [], false, null);
        }
        var page = enumerator.Current;
        var items = page.Items is null ? [] : page.Items.ToList();
        var prefixes = page.Prefixes is null ? [] : page.Prefixes.ToList();
        return new GcsObjectListPage(items, prefixes, !string.IsNullOrEmpty(page.NextPageToken), page.NextPageToken);
    }

    public IReadOnlyList<Bucket> ListBuckets(string projectId, string? prefix = null)
    {
        var opts = string.IsNullOrEmpty(prefix) ? null : new ListBucketsOptions { Prefix = prefix };
        return _client.ListBuckets(projectId, opts).ToList();
    }

    public async Task<IReadOnlyList<Bucket>> ListBucketsAsync(
        string projectId,
        string? prefix = null,
        CancellationToken cancellationToken = default)
    {
        var opts = string.IsNullOrEmpty(prefix) ? null : new ListBucketsOptions { Prefix = prefix };
        var buckets = new List<Bucket>();
        await foreach (var b in _client.ListBucketsAsync(projectId, opts).WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            buckets.Add(b);
        }
        return buckets;
    }

    public GcsObject ComposeObjects(string destinationBucket, string destinationObject, ComposeRequest request) =>
        _client.Service.Objects.Compose(request, destinationBucket, destinationObject).Execute();

    public Task<GcsObject> ComposeObjectsAsync(
        string destinationBucket,
        string destinationObject,
        ComposeRequest request,
        CancellationToken cancellationToken = default) =>
        _client.Service.Objects.Compose(request, destinationBucket, destinationObject).ExecuteAsync(cancellationToken);

    public GcsObject CopyObject(
        string sourceBucket,
        string sourceObjectName,
        string destinationBucket,
        string destinationObjectName,
        CopyObjectOptions? options = null) =>
        _client.CopyObject(sourceBucket, sourceObjectName, destinationBucket, destinationObjectName, options);

    public Task<GcsObject> CopyObjectAsync(
        string sourceBucket,
        string sourceObjectName,
        string destinationBucket,
        string destinationObjectName,
        CopyObjectOptions? options = null,
        CancellationToken cancellationToken = default) =>
        _client.CopyObjectAsync(sourceBucket, sourceObjectName, destinationBucket, destinationObjectName, options, cancellationToken);
}

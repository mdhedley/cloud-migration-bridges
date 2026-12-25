using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using CloudMigrationBridges.Core;
using Google;
using Google.Apis.Storage.v1.Data;
using Google.Cloud.Storage.V1;
using GcsObject = Google.Apis.Storage.v1.Data.Object;

namespace CloudMigrationBridges.Azure.BlobStorage;

public sealed class AzureBlobBridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }

    public AzureBlobBridgeException(string code, string message, int statusCode = 400, Exception? inner = null)
        : base($"{code}: {message}", inner)
    {
        Code = code;
        StatusCode = statusCode;
    }
}

public sealed class BlobLeaseHandle
{
    private readonly Action<BlobLeaseHandle>? _onRelease;
    private bool _active;
    private long _expiresAtTimestamp;

    public string LeaseId { get; private set; }

    public bool IsActive =>
        _active && (_expiresAtTimestamp == long.MaxValue || Stopwatch.GetTimestamp() < _expiresAtTimestamp);

    public BlobLeaseHandle(string? leaseId = null)
        : this(leaseId, null)
    {
    }

    internal BlobLeaseHandle(string? leaseId, Action<BlobLeaseHandle>? onRelease)
    {
        LeaseId = string.IsNullOrWhiteSpace(leaseId) ? Guid.NewGuid().ToString("D") : leaseId;
        _onRelease = onRelease;
    }

    public string Acquire(int durationSeconds = 30)
    {
        ValidateDuration(durationSeconds);
        if (IsActive)
            throw new AzureBlobBridgeException("LeaseAlreadyPresent", "Lease already present", 409);
        _active = true;
        _expiresAtTimestamp = ComputeDeadline(durationSeconds);
        return LeaseId;
    }

    public void Renew(int durationSeconds = 30)
    {
        ValidateDuration(durationSeconds);
        if (!IsActive)
            throw new AzureBlobBridgeException("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
        _expiresAtTimestamp = ComputeDeadline(durationSeconds);
    }

    public string Change(string proposedLeaseId)
    {
        if (string.IsNullOrWhiteSpace(proposedLeaseId))
            throw new AzureBlobBridgeException("InvalidHeaderValue", "Proposed lease ID must not be empty", 400);
        if (!IsActive)
            throw new AzureBlobBridgeException("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
        LeaseId = proposedLeaseId;
        return LeaseId;
    }

    public void Release()
    {
        if (!IsActive)
            throw new AzureBlobBridgeException("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
        _active = false;
        _onRelease?.Invoke(this);
    }

    private static void ValidateDuration(int durationSeconds)
    {
        if (durationSeconds != -1 && (durationSeconds < 15 || durationSeconds > 60))
            throw new AzureBlobBridgeException("InvalidHeaderValue", "Duration must be -1 or 15..60", 400);
    }

    private static long ComputeDeadline(int durationSeconds) =>
        durationSeconds == -1
            ? long.MaxValue
            : Stopwatch.GetTimestamp() + (long)(durationSeconds * (double)Stopwatch.Frequency);
}

public sealed class BlobServiceBridgeClient : BridgeClient<StorageClient>, IDisposable
{
    public const int MaxComposeSources = 32;
    private const string StagingPrefix = "_bridge_staging/";

    private readonly IGcsStorageTransport _transport;
    private readonly ConcurrentDictionary<string, string> _staged;
    private readonly ConcurrentDictionary<string, BlobLeaseHandle> _leases;
    private readonly string? _projectId;
    private readonly bool _ownsClient;
    private int _disposed;

    public BlobServiceBridgeClient(
        StorageClient nativeClient,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null,
        bool ownsClient = false)
        : this(
            nativeClient,
            new GcsStorageTransport(nativeClient),
            schemaMode,
            boundAuditActor,
            ownsClient,
            projectId: null,
            new ConcurrentDictionary<string, string>(StringComparer.Ordinal),
            new ConcurrentDictionary<string, BlobLeaseHandle>(StringComparer.Ordinal))
    {
    }

    public BlobServiceBridgeClient(
        StorageClient nativeClient,
        IGcsStorageTransport transport,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null,
        bool ownsClient = false)
        : this(
            nativeClient,
            transport,
            schemaMode,
            boundAuditActor,
            ownsClient,
            projectId: null,
            new ConcurrentDictionary<string, string>(StringComparer.Ordinal),
            new ConcurrentDictionary<string, BlobLeaseHandle>(StringComparer.Ordinal))
    {
    }

    private BlobServiceBridgeClient(
        StorageClient nativeClient,
        IGcsStorageTransport transport,
        SchemaMode schemaMode,
        AuditActor? boundAuditActor,
        bool ownsClient,
        string? projectId,
        ConcurrentDictionary<string, string> staged,
        ConcurrentDictionary<string, BlobLeaseHandle> leases)
        : base(nativeClient, schemaMode, boundAuditActor)
    {
        _transport = transport ?? throw new ArgumentNullException(nameof(transport));
        _ownsClient = ownsClient;
        _projectId = projectId;
        _staged = staged;
        _leases = leases;
    }

    public static BlobServiceBridgeClient CreateOfflineUnauthenticated(
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
    {
        var client = new StorageClientBuilder { UnauthenticatedAccess = true }.Build();
        return new BlobServiceBridgeClient(client, schemaMode, boundAuditActor, ownsClient: true);
    }

    public static BlobServiceBridgeClient CreateForTesting(
        IGcsStorageTransport transport,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null,
        string? projectId = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        var client = new StorageClientBuilder { UnauthenticatedAccess = true }.Build();
        return new BlobServiceBridgeClient(
            client,
            transport,
            schemaMode,
            boundAuditActor,
            ownsClient: true,
            projectId,
            new ConcurrentDictionary<string, string>(StringComparer.Ordinal),
            new ConcurrentDictionary<string, BlobLeaseHandle>(StringComparer.Ordinal));
    }

    public new BlobServiceBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new BlobServiceBridgeClient(
            NativeClient,
            _transport,
            SchemaMode,
            actor,
            ownsClient: false,
            _projectId,
            _staged,
            _leases);
    }

    public IReadOnlyList<string> ListContainers(string? nameStartsWith = null, string? projectId = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.ListContainers" });
        var effectiveProject = ResolveProjectId(projectId);
        try
        {
            var buckets = _transport.ListBuckets(effectiveProject, nameStartsWith);
            return buckets
                .Where(b => !string.IsNullOrEmpty(b.Name))
                .Select(b => b.Name)
                .ToList();
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex);
        }
    }

    public async Task<IReadOnlyList<string>> ListContainersAsync(
        string? nameStartsWith = null,
        string? projectId = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.ListContainers" });
        var effectiveProject = ResolveProjectId(projectId);
        try
        {
            var buckets = await _transport.ListBucketsAsync(effectiveProject, nameStartsWith, cancellationToken).ConfigureAwait(false);
            return buckets
                .Where(b => !string.IsNullOrEmpty(b.Name))
                .Select(b => b.Name)
                .ToList();
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex);
        }
    }

    public IReadOnlyList<string> ListBlobs(string container, string? nameStartsWith = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.ListBlobs", Table = container });

        var names = new List<string>();
        string? pageToken = null;
        try
        {
            do
            {
                var page = _transport.ListObjects(container, nameStartsWith, delimiter: null, maxResults: null, pageToken: pageToken);
                foreach (var item in page.Items)
                {
                    if (!string.IsNullOrEmpty(item.Name) && !item.Name.StartsWith(StagingPrefix, StringComparison.Ordinal))
                    {
                        names.Add(item.Name);
                    }
                }
                pageToken = page.NextPageToken;
            } while (!string.IsNullOrEmpty(pageToken));
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container);
        }

        return names;
    }

    public async Task<IReadOnlyList<string>> ListBlobsAsync(
        string container,
        string? nameStartsWith = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.ListBlobs", Table = container });

        var names = new List<string>();
        string? pageToken = null;
        try
        {
            do
            {
                var page = await _transport.ListObjectsAsync(
                    container,
                    nameStartsWith,
                    delimiter: null,
                    maxResults: null,
                    pageToken: pageToken,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                foreach (var item in page.Items)
                {
                    if (!string.IsNullOrEmpty(item.Name) && !item.Name.StartsWith(StagingPrefix, StringComparison.Ordinal))
                    {
                        names.Add(item.Name);
                    }
                }
                pageToken = page.NextPageToken;
            } while (!string.IsNullOrEmpty(pageToken));
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container);
        }

        return names;
    }

    public (string ContentCrc64, string ContentMd5) UploadBlockBlob(
        string container,
        string blobName,
        byte[] data,
        string contentType = "application/octet-stream",
        IReadOnlyDictionary<string, string>? metadata = null,
        bool overwrite = true)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentNullException.ThrowIfNull(data);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutBlob", Table = container });
        var obj = new GcsObject
        {
            Bucket = container,
            Name = blobName,
            ContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType,
            Metadata = MergeMetadata(metadata, hdrs.GcsHeaders),
        };
        var opts = overwrite ? null : new UploadObjectOptions { IfGenerationMatch = 0 };

        try
        {
            using var ms = new MemoryStream(data, writable: false);
            _transport.UploadObject(obj, ms, opts);
        }
        catch (GoogleApiException ex)
        {
            throw MapUploadException(ex, container, blobName, overwrite);
        }

        return (BlobBridgeChecksums.Crc64NvmeAzureBase64(data), BlobBridgeChecksums.Md5Base64(data));
    }

    public async Task<(string ContentCrc64, string ContentMd5)> UploadBlockBlobAsync(
        string container,
        string blobName,
        byte[] data,
        string contentType = "application/octet-stream",
        IReadOnlyDictionary<string, string>? metadata = null,
        bool overwrite = true,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentNullException.ThrowIfNull(data);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutBlob", Table = container });
        var obj = new GcsObject
        {
            Bucket = container,
            Name = blobName,
            ContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType,
            Metadata = MergeMetadata(metadata, hdrs.GcsHeaders),
        };
        var opts = overwrite ? null : new UploadObjectOptions { IfGenerationMatch = 0 };

        try
        {
            await using var ms = new MemoryStream(data, writable: false);
            await _transport.UploadObjectAsync(obj, ms, opts, cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapUploadException(ex, container, blobName, overwrite);
        }

        return (BlobBridgeChecksums.Crc64NvmeAzureBase64(data), BlobBridgeChecksums.Md5Base64(data));
    }

    public byte[] DownloadBlob(string container, string blobName, long? offset = null, long? length = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.GetBlob", Table = container });
        var opts = BuildDownloadOptions(offset, length);
        using var ms = new MemoryStream();
        try
        {
            _transport.DownloadObject(container, blobName, ms, opts);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }

        return ms.ToArray();
    }

    public async Task<byte[]> DownloadBlobAsync(
        string container,
        string blobName,
        long? offset = null,
        long? length = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.GetBlob", Table = container });
        var opts = BuildDownloadOptions(offset, length);
        await using var ms = new MemoryStream();
        try
        {
            await _transport.DownloadObjectAsync(container, blobName, ms, opts, cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }

        return ms.ToArray();
    }

    public void DeleteBlob(string container, string blobName)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.DeleteBlob", Table = container });
        try
        {
            _transport.DeleteObject(container, blobName);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
    }

    public async Task DeleteBlobAsync(
        string container,
        string blobName,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.DeleteBlob", Table = container });
        try
        {
            await _transport.DeleteObjectAsync(container, blobName, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
    }

    public string StageBlock(string container, string blobName, string blockId, byte[] data)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentException.ThrowIfNullOrEmpty(blockId);
        ArgumentNullException.ThrowIfNull(data);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutBlock", Table = container });
        var stagingKey = StageBlockKey(container, blobName, blockId);
        var stagingObj = new GcsObject
        {
            Bucket = container,
            Name = stagingKey,
            ContentType = "application/octet-stream",
            Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
        };

        try
        {
            using var ms = new MemoryStream(data, writable: false);
            _transport.UploadObject(stagingObj, ms);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }

        _staged[StagedBlockMapKey(container, blobName, blockId)] = stagingKey;
        return BlobBridgeChecksums.Crc64NvmeAzureBase64(data);
    }

    public async Task<string> StageBlockAsync(
        string container,
        string blobName,
        string blockId,
        byte[] data,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentException.ThrowIfNullOrEmpty(blockId);
        ArgumentNullException.ThrowIfNull(data);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutBlock", Table = container });
        var stagingKey = StageBlockKey(container, blobName, blockId);
        var stagingObj = new GcsObject
        {
            Bucket = container,
            Name = stagingKey,
            ContentType = "application/octet-stream",
            Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
        };

        try
        {
            await using var ms = new MemoryStream(data, writable: false);
            await _transport.UploadObjectAsync(stagingObj, ms, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }

        _staged[StagedBlockMapKey(container, blobName, blockId)] = stagingKey;
        return BlobBridgeChecksums.Crc64NvmeAzureBase64(data);
    }

    public string CommitBlockList(
        string container,
        string blobName,
        IReadOnlyList<string> blockIds,
        string contentType = "application/octet-stream")
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentNullException.ThrowIfNull(blockIds);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutBlockList", Table = container });
        var effectiveContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType;

        if (blockIds.Count == 0)
        {
            try
            {
                using var empty = new MemoryStream([], writable: false);
                var emptyObj = _transport.UploadObject(
                    new GcsObject
                    {
                        Bucket = container,
                        Name = blobName,
                        ContentType = effectiveContentType,
                        Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
                    },
                    empty);
                return FormatQuotedEtag(emptyObj.ETag, emptyObj.Generation);
            }
            catch (GoogleApiException ex)
            {
                throw MapGcsException(ex, container, blobName);
            }
        }

        var sources = ResolveStagedBlocks(container, blobName, blockIds);
        var intermediates = new List<string>();
        bool completed = false;
        GcsObject destObj;
        try
        {
            IReadOnlyList<string> layer = sources;
            int level = 0;
            while (layer.Count > MaxComposeSources)
            {
                var nextLayer = new List<string>((layer.Count + MaxComposeSources - 1) / MaxComposeSources);
                for (int i = 0; i < layer.Count; i += MaxComposeSources)
                {
                    var batch = layer.Skip(i).Take(MaxComposeSources).ToList();
                    var tmpName = $"{StagingPrefix}compose/{Guid.NewGuid():N}-{level}-{i}";
                    var req = BuildComposeRequest(container, tmpName, "application/octet-stream", metadata: null, batch);
                    _transport.ComposeObjects(container, tmpName, req);
                    intermediates.Add(tmpName);
                    nextLayer.Add(tmpName);
                }
                layer = nextLayer;
                level++;
            }

            var finalReq = BuildComposeRequest(
                container,
                blobName,
                effectiveContentType,
                new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
                layer);
            destObj = _transport.ComposeObjects(container, blobName, finalReq);
            completed = true;
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
        finally
        {
            CleanupStagingObjects(container, intermediates);
            if (completed)
            {
                CleanupStagingObjects(container, sources.Distinct(StringComparer.Ordinal));
                foreach (var bid in blockIds)
                {
                    _staged.TryRemove(StagedBlockMapKey(container, blobName, bid), out _);
                }
            }
        }

        return FormatQuotedEtag(destObj.ETag, destObj.Generation);
    }

    public async Task<string> CommitBlockListAsync(
        string container,
        string blobName,
        IReadOnlyList<string> blockIds,
        string contentType = "application/octet-stream",
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentNullException.ThrowIfNull(blockIds);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutBlockList", Table = container });
        var effectiveContentType = string.IsNullOrWhiteSpace(contentType) ? "application/octet-stream" : contentType;

        if (blockIds.Count == 0)
        {
            try
            {
                await using var empty = new MemoryStream([], writable: false);
                var emptyObj = await _transport.UploadObjectAsync(
                    new GcsObject
                    {
                        Bucket = container,
                        Name = blobName,
                        ContentType = effectiveContentType,
                        Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
                    },
                    empty,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                return FormatQuotedEtag(emptyObj.ETag, emptyObj.Generation);
            }
            catch (GoogleApiException ex)
            {
                throw MapGcsException(ex, container, blobName);
            }
        }

        var sources = ResolveStagedBlocks(container, blobName, blockIds);
        var intermediates = new List<string>();
        bool completed = false;
        GcsObject destObj;
        try
        {
            IReadOnlyList<string> layer = sources;
            int level = 0;
            while (layer.Count > MaxComposeSources)
            {
                var nextLayer = new List<string>((layer.Count + MaxComposeSources - 1) / MaxComposeSources);
                for (int i = 0; i < layer.Count; i += MaxComposeSources)
                {
                    var batch = layer.Skip(i).Take(MaxComposeSources).ToList();
                    var tmpName = $"{StagingPrefix}compose/{Guid.NewGuid():N}-{level}-{i}";
                    var req = BuildComposeRequest(container, tmpName, "application/octet-stream", metadata: null, batch);
                    await _transport.ComposeObjectsAsync(container, tmpName, req, cancellationToken).ConfigureAwait(false);
                    intermediates.Add(tmpName);
                    nextLayer.Add(tmpName);
                }
                layer = nextLayer;
                level++;
            }

            var finalReq = BuildComposeRequest(
                container,
                blobName,
                effectiveContentType,
                new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
                layer);
            destObj = await _transport.ComposeObjectsAsync(container, blobName, finalReq, cancellationToken).ConfigureAwait(false);
            completed = true;
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
        finally
        {
            await CleanupStagingObjectsAsync(container, intermediates).ConfigureAwait(false);
            if (completed)
            {
                await CleanupStagingObjectsAsync(container, sources.Distinct(StringComparer.Ordinal)).ConfigureAwait(false);
                foreach (var bid in blockIds)
                {
                    _staged.TryRemove(StagedBlockMapKey(container, blobName, bid), out _);
                }
            }
        }

        return FormatQuotedEtag(destObj.ETag, destObj.Generation);
    }

    public void UploadPages(string container, string blobName, byte[] data, long offset, long length)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentNullException.ThrowIfNull(data);

        ValidatePageRange(offset, length);
        if (data.LongLength != length)
        {
            throw new AzureBlobBridgeException("InvalidPageRange", "Data length must match page range length.", 400);
        }

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutPage", Table = container });
        var extentKey = $"{StagingPrefix}pages/{blobName}/{offset}-{length}";
        var extentObj = new GcsObject
        {
            Bucket = container,
            Name = extentKey,
            ContentType = "application/octet-stream",
            Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
        };
        try
        {
            using var ms = new MemoryStream(data, writable: false);
            _transport.UploadObject(extentObj, ms);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
    }

    public async Task UploadPagesAsync(
        string container,
        string blobName,
        byte[] data,
        long offset,
        long length,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentNullException.ThrowIfNull(data);

        ValidatePageRange(offset, length);
        if (data.LongLength != length)
        {
            throw new AzureBlobBridgeException("InvalidPageRange", "Data length must match page range length.", 400);
        }

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutPage", Table = container });
        var extentKey = $"{StagingPrefix}pages/{blobName}/{offset}-{length}";
        var extentObj = new GcsObject
        {
            Bucket = container,
            Name = extentKey,
            ContentType = "application/octet-stream",
            Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
        };
        try
        {
            await using var ms = new MemoryStream(data, writable: false);
            await _transport.UploadObjectAsync(extentObj, ms, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
    }

    public void SetStandardBlobTier(string container, string blobName, string standardBlobTier)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);

        var storageClass = MapStandardBlobTier(standardBlobTier);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.SetBlobTier", Table = container });
        var opts = new CopyObjectOptions
        {
            ExtraMetadata = new GcsObject { StorageClass = storageClass },
        };

        try
        {
            _transport.CopyObject(container, blobName, container, blobName, opts);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
    }

    public async Task SetStandardBlobTierAsync(
        string container,
        string blobName,
        string standardBlobTier,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);

        var storageClass = MapStandardBlobTier(standardBlobTier);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.SetBlobTier", Table = container });
        var opts = new CopyObjectOptions
        {
            ExtraMetadata = new GcsObject { StorageClass = storageClass },
        };

        try
        {
            await _transport.CopyObjectAsync(container, blobName, container, blobName, opts, cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, container, blobName);
        }
    }

    public BlobLeaseHandle AcquireLease(
        string container,
        string blobName,
        int durationSeconds = 30,
        string? proposedLeaseId = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.LeaseBlob", Table = container });
        var leaseKey = $"{container}\0{blobName}";
        if (_leases.TryGetValue(leaseKey, out var existing) && existing.IsActive)
        {
            throw new AzureBlobBridgeException("LeaseAlreadyPresent", "Lease already present", 409);
        }

        var handle = new BlobLeaseHandle(
            proposedLeaseId,
            released => _leases.TryRemove(new KeyValuePair<string, BlobLeaseHandle>(leaseKey, released)));
        handle.Acquire(durationSeconds);
        _leases[leaseKey] = handle;
        return handle;
    }

    public Task<BlobLeaseHandle> AcquireLeaseAsync(
        string container,
        string blobName,
        int durationSeconds = 30,
        string? proposedLeaseId = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(AcquireLease(container, blobName, durationSeconds, proposedLeaseId));
    }

    public void ValidatePageRange(long offset, long length)
    {
        if (offset < 0 || length <= 0 || offset % 512 != 0 || length % 512 != 0)
            throw new AzureBlobBridgeException("InvalidPageRange", "Page range must be 512-byte aligned", 400);
    }

    public string StageBlockKey(string container, string blobName, string blockId)
    {
        ArgumentException.ThrowIfNullOrEmpty(container);
        ArgumentException.ThrowIfNullOrEmpty(blobName);
        ArgumentException.ThrowIfNullOrEmpty(blockId);
        return $"{StagingPrefix}blocks/{blobName}/{ToUrlSafeBase64NoPad(blockId)}";
    }

    internal static AzureBlobBridgeException MapGcsException(GoogleApiException ex, string container = "", string blob = "")
    {
        return ex.HttpStatusCode switch
        {
            HttpStatusCode.NotFound => !string.IsNullOrEmpty(blob)
                ? new AzureBlobBridgeException("BlobNotFound", $"Blob '{blob}' not found.", 404, ex)
                : new AzureBlobBridgeException("ContainerNotFound", $"Container '{container}' not found.", 404, ex),
            HttpStatusCode.PreconditionFailed => new AzureBlobBridgeException("ConditionNotMet", ex.Message, 412, ex),
            HttpStatusCode.Forbidden => new AzureBlobBridgeException("AuthorizationFailure", ex.Message, 403, ex),
            HttpStatusCode.Conflict => new AzureBlobBridgeException(
                !string.IsNullOrEmpty(blob) ? "BlobAlreadyExists" : "ContainerAlreadyExists",
                ex.Message,
                409,
                ex),
            HttpStatusCode.RequestedRangeNotSatisfiable => new AzureBlobBridgeException("InvalidRange", ex.Message, 416, ex),
            HttpStatusCode.TooManyRequests or HttpStatusCode.ServiceUnavailable =>
                new AzureBlobBridgeException("ServerBusy", ex.Message, 503, ex),
            _ => new AzureBlobBridgeException(
                "InternalError",
                ex.Message,
                (int)ex.HttpStatusCode > 0 ? (int)ex.HttpStatusCode : 500,
                ex),
        };
    }

    private static AzureBlobBridgeException MapUploadException(
        GoogleApiException ex,
        string container,
        string blob,
        bool overwrite)
    {
        if (!overwrite && (ex.HttpStatusCode == HttpStatusCode.PreconditionFailed || ex.HttpStatusCode == HttpStatusCode.Conflict))
        {
            return new AzureBlobBridgeException("BlobAlreadyExists", $"Blob '{blob}' already exists.", 409, ex);
        }
        return MapGcsException(ex, container, blob);
    }

    private static string MapStandardBlobTier(string standardBlobTier)
    {
        if (string.IsNullOrWhiteSpace(standardBlobTier))
        {
            throw new AzureBlobBridgeException("InvalidHeaderValue", "Unsupported blob tier.", 400);
        }
        return standardBlobTier.Trim().ToLowerInvariant() switch
        {
            "hot" => "STANDARD",
            "cool" => "NEARLINE",
            "cold" => "COLDLINE",
            "archive" => "ARCHIVE",
            _ => throw new AzureBlobBridgeException("InvalidHeaderValue", $"Unsupported tier '{standardBlobTier}'.", 400),
        };
    }

    private static DownloadObjectOptions? BuildDownloadOptions(long? offset, long? length)
    {
        if (offset is null && length is null)
        {
            return null;
        }
        if (offset is < 0)
        {
            throw new AzureBlobBridgeException("InvalidRange", "Offset must be non-negative.", 416);
        }
        if (length is <= 0)
        {
            throw new AzureBlobBridgeException("InvalidRange", "Length must be positive.", 416);
        }
        long start = offset ?? 0;
        long? end = length.HasValue ? start + length.Value - 1 : null;
        return new DownloadObjectOptions { Range = new RangeHeaderValue(start, end) };
    }

    private List<string> ResolveStagedBlocks(string container, string blobName, IReadOnlyList<string> blockIds)
    {
        var sources = new List<string>(blockIds.Count);
        foreach (var bid in blockIds)
        {
            if (string.IsNullOrEmpty(bid) || !_staged.TryGetValue(StagedBlockMapKey(container, blobName, bid), out var key))
            {
                throw new AzureBlobBridgeException("InvalidBlockList", $"Block '{bid}' not staged.", 400);
            }
            sources.Add(key);
        }
        return sources;
    }

    private static ComposeRequest BuildComposeRequest(
        string container,
        string destinationObject,
        string contentType,
        Dictionary<string, string>? metadata,
        IReadOnlyList<string> sourceNames) =>
        new()
        {
            Destination = new GcsObject
            {
                Bucket = container,
                Name = destinationObject,
                ContentType = contentType,
                Metadata = metadata,
            },
            SourceObjects = sourceNames
                .Select(n => new ComposeRequest.SourceObjectsData { Name = n })
                .ToList(),
        };

    private void CleanupStagingObjects(string container, IEnumerable<string> objectNames)
    {
        foreach (var name in objectNames)
        {
            try
            {
                _transport.DeleteObject(container, name);
            }
            catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
            {
                Trace.TraceInformation("Staging object gs://{0}/{1} already absent during cleanup: {2}", container, name, ex.Message);
            }
            catch (Exception ex)
            {
                Trace.TraceWarning("Best-effort cleanup failed for staging object gs://{0}/{1}: {2}", container, name, ex.Message);
            }
        }
    }

    private async Task CleanupStagingObjectsAsync(string container, IEnumerable<string> objectNames)
    {
        foreach (var name in objectNames)
        {
            try
            {
                await _transport.DeleteObjectAsync(container, name, cancellationToken: CancellationToken.None).ConfigureAwait(false);
            }
            catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
            {
                Trace.TraceInformation("Staging object gs://{0}/{1} already absent during cleanup: {2}", container, name, ex.Message);
            }
            catch (Exception ex)
            {
                Trace.TraceWarning("Best-effort cleanup failed for staging object gs://{0}/{1}: {2}", container, name, ex.Message);
            }
        }
    }

    private string ResolveProjectId(string? explicitProjectId) =>
        !string.IsNullOrWhiteSpace(explicitProjectId)
            ? explicitProjectId
            : _projectId
                ?? Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT")
                ?? Environment.GetEnvironmentVariable("GCP_PROJECT_ID")
                ?? "";

    private static string StagedBlockMapKey(string container, string blobName, string blockId) =>
        $"{container}\0{blobName}\0{blockId}";

    private static string ToUrlSafeBase64NoPad(string blockId) =>
        Convert.ToBase64String(Encoding.UTF8.GetBytes(blockId))
            .TrimEnd('=')
            .Replace('+', '-')
            .Replace('/', '_');

    private static Dictionary<string, string> MergeMetadata(
        IReadOnlyDictionary<string, string>? userMetadata,
        IReadOnlyDictionary<string, string> auditHeaders)
    {
        var merged = new Dictionary<string, string>(StringComparer.Ordinal);
        if (userMetadata is not null)
        {
            foreach (var (k, v) in userMetadata)
            {
                merged[k] = v;
            }
        }
        foreach (var (k, v) in auditHeaders)
        {
            merged[k] = v;
        }
        return merged;
    }

    private static string FormatQuotedEtag(string? rawEtag, long? generation)
    {
        if (!string.IsNullOrWhiteSpace(rawEtag))
        {
            return $"\"{rawEtag.Trim('"')}\"";
        }
        return $"\"{(generation ?? 1L)}\"";
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsClient)
        {
            NativeClient.Dispose();
        }
    }
}

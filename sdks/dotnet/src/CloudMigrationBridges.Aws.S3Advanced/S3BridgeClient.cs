using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using CloudMigrationBridges.Core;
using Google;
using Google.Apis.Storage.v1.Data;
using Google.Cloud.Storage.V1;
using GcsObject = Google.Apis.Storage.v1.Data.Object;

namespace CloudMigrationBridges.Aws.S3Advanced;

public sealed class S3BridgeException : Exception
{
    public string Code { get; }
    public int StatusCode { get; }

    public S3BridgeException(string code, string message, int statusCode = 400, Exception? inner = null)
        : base($"{code}: {message}", inner)
    {
        Code = code;
        StatusCode = statusCode;
    }
}

public sealed record CompletedPartInfo(int PartNumber, string ETag, long Size);

public sealed record S3PutObjectResult(
    string ETag,
    string ServerSideEncryption,
    string ChecksumType,
    string? ChecksumCRC32 = null,
    string? ChecksumCRC32C = null,
    string? ChecksumCRC64NVME = null,
    string? ChecksumSHA256 = null);

public sealed record S3GetObjectResult(
    byte[] Body,
    long ContentLength,
    string ETag,
    string ChecksumCRC32,
    string ServerSideEncryption,
    string ContentType = "binary/octet-stream",
    IReadOnlyDictionary<string, string>? Metadata = null);

public sealed record S3DeleteObjectResult(int HttpStatusCode = 204);

public sealed record S3DeletedObject(string Key);

public sealed record S3DeleteError(string Key, string Code, string Message);

public sealed record S3DeleteObjectsResult(
    IReadOnlyList<S3DeletedObject> Deleted,
    IReadOnlyList<S3DeleteError> Errors);

public sealed record S3ObjectSummary(string Key, long Size, string ETag);

public sealed record S3ListObjectsV2Result(
    string Name,
    int KeyCount,
    IReadOnlyList<S3ObjectSummary> Contents,
    IReadOnlyList<string> CommonPrefixes,
    bool IsTruncated,
    string? NextContinuationToken = null);

public sealed record S3Tag(string Key, string Value);

public sealed record S3GetBucketTaggingResult(IReadOnlyList<S3Tag> TagSet);

public sealed record S3CreateMultipartUploadResult(string Bucket, string Key, string UploadId);

public sealed record S3UploadPartResult(string ETag);

public sealed record S3CompleteMultipartUploadResult(string Bucket, string Key, string ETag);

public sealed class S3BridgeClient : BridgeClient<StorageClient>, IDisposable
{
    public const long MinMpuPartBytes = 5L * 1024L * 1024L;
    public const int MaxComposeSources = 32;
    public const int MaxDeleteObjectsBatch = 1000;
    private const string StagingPrefix = "_bridge_staging/";

    private sealed record StagedPart(string StagingName, string ETag, long Size);

    private sealed class MultipartUploadState(string bucket, string key)
    {
        public string Bucket { get; } = bucket;
        public string Key { get; } = key;
        public ConcurrentDictionary<int, StagedPart> Parts { get; } = new();
    }

    private readonly IGcsStorageTransport _transport;
    private readonly ConcurrentDictionary<string, MultipartUploadState> _uploads;
    private readonly bool _ownsClient;
    private int _disposed;

    public S3BridgeClient(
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
            new ConcurrentDictionary<string, MultipartUploadState>(StringComparer.Ordinal))
    {
    }

    public S3BridgeClient(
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
            new ConcurrentDictionary<string, MultipartUploadState>(StringComparer.Ordinal))
    {
    }

    private S3BridgeClient(
        StorageClient nativeClient,
        IGcsStorageTransport transport,
        SchemaMode schemaMode,
        AuditActor? boundAuditActor,
        bool ownsClient,
        ConcurrentDictionary<string, MultipartUploadState> uploads)
        : base(nativeClient, schemaMode, boundAuditActor)
    {
        _transport = transport ?? throw new ArgumentNullException(nameof(transport));
        _ownsClient = ownsClient;
        _uploads = uploads;
    }

    public static S3BridgeClient CreateOfflineUnauthenticated(
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
    {
        var client = new StorageClientBuilder { UnauthenticatedAccess = true }.Build();
        return new S3BridgeClient(client, schemaMode, boundAuditActor, ownsClient: true);
    }

    public static S3BridgeClient CreateForTesting(
        IGcsStorageTransport transport,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        var client = new StorageClientBuilder { UnauthenticatedAccess = true }.Build();
        return new S3BridgeClient(client, transport, schemaMode, boundAuditActor, ownsClient: true);
    }

    public new S3BridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new S3BridgeClient(NativeClient, _transport, SchemaMode, actor, ownsClient: false, _uploads);
    }

    public S3PutObjectResult PutObject(
        string bucket,
        string key,
        byte[] body,
        string contentType = "binary/octet-stream",
        IReadOnlyDictionary<string, string>? metadata = null,
        string checksumAlgorithm = "CRC32")
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(body);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.PutObject", Table = bucket });
        var mergedMeta = MergeMetadata(metadata, hdrs.GcsHeaders);
        var destination = new GcsObject
        {
            Bucket = bucket,
            Name = key,
            ContentType = string.IsNullOrWhiteSpace(contentType) ? "binary/octet-stream" : contentType,
            Metadata = mergedMeta,
        };

        try
        {
            using var ms = new MemoryStream(body, writable: false);
            _transport.UploadObject(destination, ms);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        return BuildPutObjectResult(body, checksumAlgorithm);
    }

    public async Task<S3PutObjectResult> PutObjectAsync(
        string bucket,
        string key,
        byte[] body,
        string contentType = "binary/octet-stream",
        IReadOnlyDictionary<string, string>? metadata = null,
        string checksumAlgorithm = "CRC32",
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(body);

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.PutObject", Table = bucket });
        var mergedMeta = MergeMetadata(metadata, hdrs.GcsHeaders);
        var destination = new GcsObject
        {
            Bucket = bucket,
            Name = key,
            ContentType = string.IsNullOrWhiteSpace(contentType) ? "binary/octet-stream" : contentType,
            Metadata = mergedMeta,
        };

        try
        {
            await using var ms = new MemoryStream(body, writable: false);
            await _transport.UploadObjectAsync(destination, ms, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        return BuildPutObjectResult(body, checksumAlgorithm);
    }

    public S3GetObjectResult GetObject(string bucket, string key, string? range = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.GetObject", Table = bucket });
        var opts = range is null ? null : new DownloadObjectOptions { Range = ParseByteRange(range) };
        using var ms = new MemoryStream();
        GcsObject obj;
        try
        {
            obj = _transport.DownloadObject(bucket, key, ms, opts);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        return BuildGetObjectResult(ms.ToArray(), obj);
    }

    public async Task<S3GetObjectResult> GetObjectAsync(
        string bucket,
        string key,
        string? range = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.GetObject", Table = bucket });
        var opts = range is null ? null : new DownloadObjectOptions { Range = ParseByteRange(range) };
        await using var ms = new MemoryStream();
        GcsObject obj;
        try
        {
            obj = await _transport.DownloadObjectAsync(bucket, key, ms, opts, cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        return BuildGetObjectResult(ms.ToArray(), obj);
    }

    public S3DeleteObjectResult DeleteObject(string bucket, string key)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.DeleteObject", Table = bucket });
        try
        {
            _transport.DeleteObject(bucket, key);
        }
        catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
        {
            return new S3DeleteObjectResult(204);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        return new S3DeleteObjectResult(204);
    }

    public async Task<S3DeleteObjectResult> DeleteObjectAsync(
        string bucket,
        string key,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.DeleteObject", Table = bucket });
        try
        {
            await _transport.DeleteObjectAsync(bucket, key, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
        {
            return new S3DeleteObjectResult(204);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        return new S3DeleteObjectResult(204);
    }

    public S3DeleteObjectsResult DeleteObjects(string bucket, IReadOnlyList<string> keys, bool quiet = false)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count > MaxDeleteObjectsBatch)
        {
            throw new S3BridgeException("MalformedXML", $"Maximum {MaxDeleteObjectsBatch} keys per DeleteObjects request.", 400);
        }

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.DeleteObjects", Table = bucket });
        var deleted = new List<S3DeletedObject>();
        var errors = new List<S3DeleteError>();

        foreach (var key in keys)
        {
            try
            {
                _transport.DeleteObject(bucket, key);
                if (!quiet)
                {
                    deleted.Add(new S3DeletedObject(key));
                }
            }
            catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
            {
                if (!quiet)
                {
                    deleted.Add(new S3DeletedObject(key));
                }
            }
            catch (GoogleApiException ex)
            {
                var mapped = MapGcsException(ex, bucket, key);
                errors.Add(new S3DeleteError(key, mapped.Code, ex.Message));
            }
        }

        return new S3DeleteObjectsResult(deleted, errors);
    }

    public async Task<S3DeleteObjectsResult> DeleteObjectsAsync(
        string bucket,
        IReadOnlyList<string> keys,
        bool quiet = false,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count > MaxDeleteObjectsBatch)
        {
            throw new S3BridgeException("MalformedXML", $"Maximum {MaxDeleteObjectsBatch} keys per DeleteObjects request.", 400);
        }

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.DeleteObjects", Table = bucket });
        var deleted = new List<S3DeletedObject>();
        var errors = new List<S3DeleteError>();

        foreach (var key in keys)
        {
            try
            {
                await _transport.DeleteObjectAsync(bucket, key, cancellationToken: cancellationToken).ConfigureAwait(false);
                if (!quiet)
                {
                    deleted.Add(new S3DeletedObject(key));
                }
            }
            catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
            {
                if (!quiet)
                {
                    deleted.Add(new S3DeletedObject(key));
                }
            }
            catch (GoogleApiException ex)
            {
                var mapped = MapGcsException(ex, bucket, key);
                errors.Add(new S3DeleteError(key, mapped.Code, ex.Message));
            }
        }

        return new S3DeleteObjectsResult(deleted, errors);
    }

    public S3ListObjectsV2Result ListObjectsV2(
        string bucket,
        string? prefix = null,
        string? delimiter = null,
        int maxKeys = 1000,
        string? continuationToken = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        if (maxKeys <= 0)
        {
            throw new S3BridgeException("InvalidArgument", "MaxKeys must be positive.", 400);
        }

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.ListObjectsV2", Table = bucket });
        var contents = new List<S3ObjectSummary>();
        var commonPrefixes = new List<string>();
        var seenPrefixes = new HashSet<string>(StringComparer.Ordinal);
        string? pageToken = continuationToken;
        bool isTruncated = false;

        try
        {
            while (contents.Count + commonPrefixes.Count < maxKeys)
            {
                int remaining = maxKeys - contents.Count - commonPrefixes.Count;
                var page = _transport.ListObjects(bucket, prefix, delimiter, remaining, pageToken);
                bool overflow = AppendListPage(page, maxKeys, contents, commonPrefixes, seenPrefixes);
                isTruncated = page.IsTruncated || overflow;
                pageToken = page.NextPageToken;
                if (!isTruncated || string.IsNullOrEmpty(pageToken))
                {
                    break;
                }
            }
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket);
        }

        return new S3ListObjectsV2Result(
            Name: bucket,
            KeyCount: contents.Count,
            Contents: contents,
            CommonPrefixes: commonPrefixes,
            IsTruncated: isTruncated,
            NextContinuationToken: isTruncated ? pageToken : null);
    }

    public async Task<S3ListObjectsV2Result> ListObjectsV2Async(
        string bucket,
        string? prefix = null,
        string? delimiter = null,
        int maxKeys = 1000,
        string? continuationToken = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        if (maxKeys <= 0)
        {
            throw new S3BridgeException("InvalidArgument", "MaxKeys must be positive.", 400);
        }

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.ListObjectsV2", Table = bucket });
        var contents = new List<S3ObjectSummary>();
        var commonPrefixes = new List<string>();
        var seenPrefixes = new HashSet<string>(StringComparer.Ordinal);
        string? pageToken = continuationToken;
        bool isTruncated = false;

        try
        {
            while (contents.Count + commonPrefixes.Count < maxKeys)
            {
                int remaining = maxKeys - contents.Count - commonPrefixes.Count;
                var page = await _transport.ListObjectsAsync(
                    bucket,
                    prefix,
                    delimiter,
                    remaining,
                    pageToken,
                    cancellationToken).ConfigureAwait(false);
                bool overflow = AppendListPage(page, maxKeys, contents, commonPrefixes, seenPrefixes);
                isTruncated = page.IsTruncated || overflow;
                pageToken = page.NextPageToken;
                if (!isTruncated || string.IsNullOrEmpty(pageToken))
                {
                    break;
                }
            }
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket);
        }

        return new S3ListObjectsV2Result(
            Name: bucket,
            KeyCount: contents.Count,
            Contents: contents,
            CommonPrefixes: commonPrefixes,
            IsTruncated: isTruncated,
            NextContinuationToken: isTruncated ? pageToken : null);
    }

    public S3GetBucketTaggingResult GetBucketTagging(string bucket)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.GetBucketTagging", Table = bucket });
        Bucket gcsBucket;
        try
        {
            gcsBucket = _transport.GetBucket(bucket);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket);
        }

        return BuildBucketTaggingResult(gcsBucket);
    }

    public async Task<S3GetBucketTaggingResult> GetBucketTaggingAsync(
        string bucket,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.GetBucketTagging", Table = bucket });
        Bucket gcsBucket;
        try
        {
            gcsBucket = await _transport.GetBucketAsync(bucket, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket);
        }

        return BuildBucketTaggingResult(gcsBucket);
    }

    public S3CreateMultipartUploadResult CreateMultipartUpload(string bucket, string key)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);

        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.CreateMultipartUpload", Table = bucket });
        var uploadId = Guid.NewGuid().ToString("N");
        _uploads[uploadId] = new MultipartUploadState(bucket, key);
        return new S3CreateMultipartUploadResult(bucket, key, uploadId);
    }

    public Task<S3CreateMultipartUploadResult> CreateMultipartUploadAsync(
        string bucket,
        string key,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(CreateMultipartUpload(bucket, key));
    }

    public S3UploadPartResult UploadPart(string bucket, string key, string uploadId, int partNumber, byte[] body)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentException.ThrowIfNullOrEmpty(uploadId);
        ArgumentNullException.ThrowIfNull(body);
        if (partNumber is < 1 or > 10_000)
        {
            throw new S3BridgeException("InvalidArgument", "PartNumber must be between 1 and 10000.", 400);
        }
        if (!_uploads.TryGetValue(uploadId, out var state) || state.Bucket != bucket || state.Key != key)
        {
            throw new S3BridgeException("NoSuchUpload", "Multipart upload not found.", 404);
        }

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.UploadPart", Table = bucket });
        var stagingName = $"{StagingPrefix}mpu/{uploadId}/part-{partNumber:D5}";
        var stagingObj = new GcsObject
        {
            Bucket = bucket,
            Name = stagingName,
            ContentType = "application/octet-stream",
            Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
        };

        try
        {
            using var ms = new MemoryStream(body, writable: false);
            _transport.UploadObject(stagingObj, ms);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        var etag = ComputeQuotedMd5Etag(body);
        state.Parts[partNumber] = new StagedPart(stagingName, etag, body.LongLength);
        return new S3UploadPartResult(etag);
    }

    public async Task<S3UploadPartResult> UploadPartAsync(
        string bucket,
        string key,
        string uploadId,
        int partNumber,
        byte[] body,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentException.ThrowIfNullOrEmpty(uploadId);
        ArgumentNullException.ThrowIfNull(body);
        if (partNumber is < 1 or > 10_000)
        {
            throw new S3BridgeException("InvalidArgument", "PartNumber must be between 1 and 10000.", 400);
        }
        if (!_uploads.TryGetValue(uploadId, out var state) || state.Bucket != bucket || state.Key != key)
        {
            throw new S3BridgeException("NoSuchUpload", "Multipart upload not found.", 404);
        }

        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.UploadPart", Table = bucket });
        var stagingName = $"{StagingPrefix}mpu/{uploadId}/part-{partNumber:D5}";
        var stagingObj = new GcsObject
        {
            Bucket = bucket,
            Name = stagingName,
            ContentType = "application/octet-stream",
            Metadata = new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
        };

        try
        {
            await using var ms = new MemoryStream(body, writable: false);
            await _transport.UploadObjectAsync(stagingObj, ms, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }

        var etag = ComputeQuotedMd5Etag(body);
        state.Parts[partNumber] = new StagedPart(stagingName, etag, body.LongLength);
        return new S3UploadPartResult(etag);
    }

    public S3CompleteMultipartUploadResult CompleteMultipartUpload(
        string bucket,
        string key,
        string uploadId,
        IReadOnlyList<CompletedPartInfo> parts)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentException.ThrowIfNullOrEmpty(uploadId);
        ArgumentNullException.ThrowIfNull(parts);

        var ordered = ValidateAndResolveParts(bucket, key, uploadId, parts);
        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.CompleteMultipartUpload", Table = bucket });

        var intermediates = new List<string>();
        bool completed = false;
        GcsObject composed;
        try
        {
            IReadOnlyList<string> layer = ordered.Select(p => p.StagingName).ToList();
            int level = 0;
            while (layer.Count > MaxComposeSources)
            {
                var nextLayer = new List<string>((layer.Count + MaxComposeSources - 1) / MaxComposeSources);
                for (int i = 0; i < layer.Count; i += MaxComposeSources)
                {
                    var batch = layer.Skip(i).Take(MaxComposeSources).ToList();
                    var tmpName = $"{StagingPrefix}compose/{Guid.NewGuid():N}-{level}-{i}";
                    var req = BuildComposeRequest(bucket, tmpName, "application/octet-stream", metadata: null, batch);
                    _transport.ComposeObjects(bucket, tmpName, req);
                    intermediates.Add(tmpName);
                    nextLayer.Add(tmpName);
                }
                layer = nextLayer;
                level++;
            }

            var finalReq = BuildComposeRequest(
                bucket,
                key,
                "binary/octet-stream",
                new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
                layer);
            composed = _transport.ComposeObjects(bucket, key, finalReq);
            completed = true;
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }
        finally
        {
            CleanupStagingObjects(bucket, intermediates);
            if (completed)
            {
                CleanupStagingObjects(bucket, ordered.Select(p => p.StagingName).Distinct(StringComparer.Ordinal));
                _uploads.TryRemove(uploadId, out _);
            }
        }

        var etag = !string.IsNullOrWhiteSpace(composed.ETag)
            ? FormatQuotedEtag(composed.ETag)
            : $"\"{Guid.NewGuid():N}-{ordered.Count}\"";
        return new S3CompleteMultipartUploadResult(bucket, key, etag);
    }

    public async Task<S3CompleteMultipartUploadResult> CompleteMultipartUploadAsync(
        string bucket,
        string key,
        string uploadId,
        IReadOnlyList<CompletedPartInfo> parts,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrEmpty(bucket);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentException.ThrowIfNullOrEmpty(uploadId);
        ArgumentNullException.ThrowIfNull(parts);

        var ordered = ValidateAndResolveParts(bucket, key, uploadId, parts);
        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "s3.CompleteMultipartUpload", Table = bucket });

        var intermediates = new List<string>();
        bool completed = false;
        GcsObject composed;
        try
        {
            IReadOnlyList<string> layer = ordered.Select(p => p.StagingName).ToList();
            int level = 0;
            while (layer.Count > MaxComposeSources)
            {
                var nextLayer = new List<string>((layer.Count + MaxComposeSources - 1) / MaxComposeSources);
                for (int i = 0; i < layer.Count; i += MaxComposeSources)
                {
                    var batch = layer.Skip(i).Take(MaxComposeSources).ToList();
                    var tmpName = $"{StagingPrefix}compose/{Guid.NewGuid():N}-{level}-{i}";
                    var req = BuildComposeRequest(bucket, tmpName, "application/octet-stream", metadata: null, batch);
                    await _transport.ComposeObjectsAsync(bucket, tmpName, req, cancellationToken).ConfigureAwait(false);
                    intermediates.Add(tmpName);
                    nextLayer.Add(tmpName);
                }
                layer = nextLayer;
                level++;
            }

            var finalReq = BuildComposeRequest(
                bucket,
                key,
                "binary/octet-stream",
                new Dictionary<string, string>(hdrs.GcsHeaders, StringComparer.Ordinal),
                layer);
            composed = await _transport.ComposeObjectsAsync(bucket, key, finalReq, cancellationToken).ConfigureAwait(false);
            completed = true;
        }
        catch (GoogleApiException ex)
        {
            throw MapGcsException(ex, bucket, key);
        }
        finally
        {
            await CleanupStagingObjectsAsync(bucket, intermediates).ConfigureAwait(false);
            if (completed)
            {
                await CleanupStagingObjectsAsync(
                    bucket,
                    ordered.Select(p => p.StagingName).Distinct(StringComparer.Ordinal)).ConfigureAwait(false);
                _uploads.TryRemove(uploadId, out _);
            }
        }

        var etag = !string.IsNullOrWhiteSpace(composed.ETag)
            ? FormatQuotedEtag(composed.ETag)
            : $"\"{Guid.NewGuid():N}-{ordered.Count}\"";
        return new S3CompleteMultipartUploadResult(bucket, key, etag);
    }

    public void ValidateMultipartParts(IReadOnlyList<CompletedPartInfo> parts)
    {
        if (parts.Count == 0)
            throw new S3BridgeException("MalformedXML", "Parts must not be empty", 400);
        int prev = 0;
        foreach (var p in parts)
        {
            if (p.PartNumber <= prev)
                throw new S3BridgeException("InvalidPartOrder", "Parts must be strictly ascending", 400);
            prev = p.PartNumber;
        }
        for (int i = 0; i < parts.Count - 1; i++)
        {
            if (parts[i].Size < MinMpuPartBytes)
                throw new S3BridgeException("EntityTooSmall", "Non-final part must be >= 5 MiB", 400);
        }
    }

    internal static S3BridgeException MapGcsException(GoogleApiException ex, string bucket = "", string key = "")
    {
        return ex.HttpStatusCode switch
        {
            HttpStatusCode.NotFound => !string.IsNullOrEmpty(key)
                ? new S3BridgeException("NoSuchKey", $"The specified key '{key}' does not exist.", 404, ex)
                : new S3BridgeException("NoSuchBucket", $"The specified bucket '{bucket}' does not exist.", 404, ex),
            HttpStatusCode.Forbidden => new S3BridgeException("AccessDenied", ex.Message, 403, ex),
            HttpStatusCode.PreconditionFailed => new S3BridgeException("PreconditionFailed", ex.Message, 412, ex),
            HttpStatusCode.RequestedRangeNotSatisfiable => new S3BridgeException("InvalidRange", ex.Message, 416, ex),
            HttpStatusCode.TooManyRequests or HttpStatusCode.ServiceUnavailable =>
                new S3BridgeException("SlowDown", ex.Message, 503, ex),
            _ => new S3BridgeException(
                "InternalError",
                ex.Message,
                (int)ex.HttpStatusCode > 0 ? (int)ex.HttpStatusCode : 500,
                ex),
        };
    }

    internal static RangeHeaderValue ParseByteRange(string rangeHeader)
    {
        if (rangeHeader is null)
        {
            throw new S3BridgeException("InvalidRange", "Range header must not be null.", 416);
        }
        var trimmed = rangeHeader.Trim();
        if (!trimmed.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
        {
            throw new S3BridgeException("InvalidRange", $"Unsupported Range header: '{rangeHeader}'", 416);
        }
        var spec = trimmed[6..].Trim();
        int dash = spec.IndexOf('-');
        if (dash < 0 || spec.IndexOf('-', dash + 1) >= 0)
        {
            throw new S3BridgeException("InvalidRange", $"Malformed Range header: '{rangeHeader}'", 416);
        }

        var startStr = spec[..dash].Trim();
        var endStr = spec[(dash + 1)..].Trim();
        if (startStr.Length == 0 && endStr.Length == 0)
        {
            throw new S3BridgeException("InvalidRange", $"Empty byte range: '{rangeHeader}'", 416);
        }

        long? start = null;
        if (startStr.Length > 0)
        {
            if (!IsAsciiDigits(startStr) || !long.TryParse(startStr, out long startVal))
            {
                throw new S3BridgeException("InvalidRange", $"Invalid Range start: '{rangeHeader}'", 416);
            }
            start = startVal;
        }

        long? end = null;
        if (endStr.Length > 0)
        {
            if (!IsAsciiDigits(endStr) || !long.TryParse(endStr, out long endVal))
            {
                throw new S3BridgeException("InvalidRange", $"Invalid Range end: '{rangeHeader}'", 416);
            }
            if (start is null && endVal == 0)
            {
                throw new S3BridgeException("InvalidRange", $"Invalid suffix Range length 0: '{rangeHeader}'", 416);
            }
            end = endVal;
        }

        if (start.HasValue && end.HasValue && start.Value > end.Value)
        {
            throw new S3BridgeException("InvalidRange", $"Range start exceeds end: '{rangeHeader}'", 416);
        }

        return new RangeHeaderValue(start, end);
    }

    private static bool IsAsciiDigits(string value)
    {
        foreach (char c in value)
        {
            if (!char.IsAsciiDigit(c)) return false;
        }
        return value.Length > 0;
    }

    private List<StagedPart> ValidateAndResolveParts(
        string bucket,
        string key,
        string uploadId,
        IReadOnlyList<CompletedPartInfo> parts)
    {
        if (!_uploads.TryGetValue(uploadId, out var state) || state.Bucket != bucket || state.Key != key)
        {
            throw new S3BridgeException("NoSuchUpload", "Multipart upload not found.", 404);
        }
        if (parts.Count == 0)
        {
            throw new S3BridgeException("MalformedXML", "Parts must not be empty.", 400);
        }

        int prev = 0;
        var ordered = new List<StagedPart>(parts.Count);
        foreach (var p in parts)
        {
            if (p.PartNumber <= prev)
            {
                throw new S3BridgeException("InvalidPartOrder", "Parts must be strictly ascending.", 400);
            }
            prev = p.PartNumber;

            if (!state.Parts.TryGetValue(p.PartNumber, out var staged) ||
                !string.Equals(staged.ETag.Trim('"'), (p.ETag ?? "").Trim('"'), StringComparison.OrdinalIgnoreCase))
            {
                throw new S3BridgeException("InvalidPart", $"Part {p.PartNumber} is missing or ETag does not match.", 400);
            }
            ordered.Add(staged);
        }

        for (int i = 0; i < ordered.Count - 1; i++)
        {
            if (ordered[i].Size < MinMpuPartBytes)
            {
                throw new S3BridgeException("EntityTooSmall", "Non-final part must be >= 5 MiB.", 400);
            }
        }

        return ordered;
    }

    private static ComposeRequest BuildComposeRequest(
        string bucket,
        string destinationObject,
        string contentType,
        Dictionary<string, string>? metadata,
        IReadOnlyList<string> sourceNames) =>
        new()
        {
            Destination = new GcsObject
            {
                Bucket = bucket,
                Name = destinationObject,
                ContentType = contentType,
                Metadata = metadata,
            },
            SourceObjects = sourceNames
                .Select(n => new ComposeRequest.SourceObjectsData { Name = n })
                .ToList(),
        };

    private void CleanupStagingObjects(string bucket, IEnumerable<string> objectNames)
    {
        foreach (var name in objectNames)
        {
            try
            {
                _transport.DeleteObject(bucket, name);
            }
            catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
            {
                Trace.TraceInformation("Staging object gs://{0}/{1} already absent during cleanup: {2}", bucket, name, ex.Message);
            }
            catch (Exception ex)
            {
                Trace.TraceWarning("Best-effort cleanup failed for staging object gs://{0}/{1}: {2}", bucket, name, ex.Message);
            }
        }
    }

    private async Task CleanupStagingObjectsAsync(string bucket, IEnumerable<string> objectNames)
    {
        foreach (var name in objectNames)
        {
            try
            {
                await _transport.DeleteObjectAsync(bucket, name, cancellationToken: CancellationToken.None).ConfigureAwait(false);
            }
            catch (GoogleApiException ex) when (ex.HttpStatusCode == HttpStatusCode.NotFound)
            {
                Trace.TraceInformation("Staging object gs://{0}/{1} already absent during cleanup: {2}", bucket, name, ex.Message);
            }
            catch (Exception ex)
            {
                Trace.TraceWarning("Best-effort cleanup failed for staging object gs://{0}/{1}: {2}", bucket, name, ex.Message);
            }
        }
    }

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

    private static S3PutObjectResult BuildPutObjectResult(byte[] body, string checksumAlgorithm)
    {
        var etag = ComputeQuotedMd5Etag(body);
        var alg = (checksumAlgorithm ?? "CRC32").Trim().ToUpperInvariant();
        return new S3PutObjectResult(
            ETag: etag,
            ServerSideEncryption: "AES256",
            ChecksumType: "FULL_OBJECT",
            ChecksumCRC32: alg == "CRC32" ? S3BridgeChecksums.Crc32Base64(body) : null,
            ChecksumCRC32C: alg == "CRC32C" ? S3BridgeChecksums.Crc32CBase64(body) : null,
            ChecksumCRC64NVME: alg == "CRC64NVME" ? S3BridgeChecksums.Crc64NvmeS3Base64(body) : null,
            ChecksumSHA256: alg == "SHA256" ? Convert.ToBase64String(SHA256.HashData(body)) : null);
    }

    private static S3GetObjectResult BuildGetObjectResult(byte[] data, GcsObject obj)
    {
        var meta = obj.Metadata is null ? null : new Dictionary<string, string>(obj.Metadata, StringComparer.Ordinal);
        return new S3GetObjectResult(
            Body: data,
            ContentLength: data.LongLength,
            ETag: ComputeQuotedMd5Etag(data),
            ChecksumCRC32: S3BridgeChecksums.Crc32Base64(data),
            ServerSideEncryption: "AES256",
            ContentType: string.IsNullOrWhiteSpace(obj.ContentType) ? "binary/octet-stream" : obj.ContentType,
            Metadata: meta);
    }

    private static bool AppendListPage(
        GcsObjectListPage page,
        int maxKeys,
        List<S3ObjectSummary> contents,
        List<string> commonPrefixes,
        HashSet<string> seenPrefixes)
    {
        bool overflow = false;
        foreach (var b in page.Items)
        {
            if (string.IsNullOrEmpty(b.Name) || b.Name.StartsWith(StagingPrefix, StringComparison.Ordinal))
            {
                continue;
            }
            if (contents.Count + commonPrefixes.Count >= maxKeys)
            {
                overflow = true;
                break;
            }
            contents.Add(new S3ObjectSummary(
                b.Name,
                checked((long)(b.Size ?? 0UL)),
                FormatQuotedEtag(string.IsNullOrWhiteSpace(b.ETag) ? "1" : b.ETag)));
        }

        foreach (var p in page.Prefixes)
        {
            if (string.IsNullOrEmpty(p) ||
                p.StartsWith(StagingPrefix, StringComparison.Ordinal) ||
                seenPrefixes.Contains(p))
            {
                continue;
            }
            if (contents.Count + commonPrefixes.Count >= maxKeys)
            {
                overflow = true;
                break;
            }
            seenPrefixes.Add(p);
            commonPrefixes.Add(p);
        }

        return overflow;
    }

    private static S3GetBucketTaggingResult BuildBucketTaggingResult(Bucket gcsBucket)
    {
        var tagSet = gcsBucket.Labels is null
            ? []
            : gcsBucket.Labels
                .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                .Select(kv => new S3Tag(kv.Key, kv.Value))
                .ToList();
        return new S3GetBucketTaggingResult(tagSet);
    }

    private static string ComputeQuotedMd5Etag(byte[] data) =>
        $"\"{Convert.ToHexString(MD5.HashData(data)).ToLowerInvariant()}\"";

    private static string FormatQuotedEtag(string raw)
    {
        var trimmed = raw.Trim('"');
        return $"\"{trimmed}\"";
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsClient)
        {
            NativeClient.Dispose();
        }
    }
}

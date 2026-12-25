using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Web;
using CloudMigrationBridges.Aws.S3Advanced;
using CloudMigrationBridges.Core;
using Google;
using Google.Apis.Json;
using Google.Apis.Storage.v1.Data;
using Google.Cloud.Storage.V1;
using Xunit;
using GcsObject = Google.Apis.Storage.v1.Data.Object;

namespace CloudMigrationBridges.Aws.S3Advanced.Tests;

public class S3BridgeClientTests
{
    private sealed class FakeGcsStorageTransport : IGcsStorageTransport
    {
        private sealed record StoredEntry(
            byte[] Data,
            string ContentType,
            Dictionary<string, string> Metadata,
            string ETag,
            long Generation);

        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, StoredEntry>> _buckets = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, Dictionary<string, string>> _bucketLabels = new(StringComparer.Ordinal);
        private long _nextGeneration = 1;

        public List<(string Bucket, string Destination, List<string> Sources)> ComposeCalls { get; } = [];
        public List<(string Bucket, string Key)> DeleteCalls { get; } = [];
        public Func<string, string, GoogleApiException?>? DeleteErrorInjector { get; set; }
        public GoogleApiException? NextUploadError { get; set; }
        public GoogleApiException? NextDownloadError { get; set; }
        public GoogleApiException? NextListError { get; set; }
        public GoogleApiException? NextGetBucketError { get; set; }

        public void EnsureBucket(string bucket, Dictionary<string, string>? labels = null)
        {
            _buckets.TryAdd(bucket, new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));
            _bucketLabels[bucket] = labels is null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(labels, StringComparer.Ordinal);
        }

        public byte[]? GetRawBytes(string bucket, string key) =>
            _buckets.TryGetValue(bucket, out var objs) && objs.TryGetValue(key, out var e) ? e.Data : null;

        public IReadOnlyDictionary<string, string>? GetRawMetadata(string bucket, string key) =>
            _buckets.TryGetValue(bucket, out var objs) && objs.TryGetValue(key, out var e) ? e.Metadata : null;

        public IReadOnlyList<string> ListAllRawKeys(string bucket) =>
            _buckets.TryGetValue(bucket, out var objs)
                ? objs.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList()
                : [];

        public GcsObject UploadObject(GcsObject destination, Stream source, UploadObjectOptions? options = null)
        {
            if (NextUploadError is not null)
            {
                var err = NextUploadError;
                NextUploadError = null;
                throw err;
            }
            var objs = _buckets.GetOrAdd(destination.Bucket, _ => new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));
            using var ms = new MemoryStream();
            source.CopyTo(ms);
            var data = ms.ToArray();
            var gen = Interlocked.Increment(ref _nextGeneration);
            var etag = $"\"{Convert.ToHexString(MD5.HashData(data)).ToLowerInvariant()}\"";
            var meta = destination.Metadata is null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(destination.Metadata, StringComparer.Ordinal);
            objs[destination.Name] = new StoredEntry(
                data,
                destination.ContentType ?? "application/octet-stream",
                meta,
                etag,
                gen);
            return ToGcsObject(destination.Bucket, destination.Name, objs[destination.Name]);
        }

        public Task<GcsObject> UploadObjectAsync(
            GcsObject destination,
            Stream source,
            UploadObjectOptions? options = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(UploadObject(destination, source, options));

        public GcsObject DownloadObject(string bucket, string objectName, Stream destination, DownloadObjectOptions? options = null)
        {
            if (NextDownloadError is not null)
            {
                var err = NextDownloadError;
                NextDownloadError = null;
                throw err;
            }
            if (!_buckets.TryGetValue(bucket, out var objs) || !objs.TryGetValue(objectName, out var entry))
            {
                throw CreateApiException(HttpStatusCode.NotFound, $"No such object: {bucket}/{objectName}");
            }

            byte[] payload = entry.Data;
            if (options?.Range is not null)
            {
                var rangeItem = options.Range.Ranges.Single();
                int len = payload.Length;
                long start;
                long end;
                if (rangeItem.From.HasValue)
                {
                    start = rangeItem.From.Value;
                    if (start >= len)
                    {
                        throw CreateApiException(HttpStatusCode.RequestedRangeNotSatisfiable, "Range start beyond EOF");
                    }
                    end = rangeItem.To.HasValue ? Math.Min(rangeItem.To.Value, len - 1) : len - 1;
                }
                else if (rangeItem.To.HasValue)
                {
                    long suffix = rangeItem.To.Value;
                    if (len == 0)
                    {
                        throw CreateApiException(HttpStatusCode.RequestedRangeNotSatisfiable, "Empty object suffix range");
                    }
                    start = Math.Max(0, len - suffix);
                    end = len - 1;
                }
                else
                {
                    start = 0;
                    end = len - 1;
                }
                int count = checked((int)(end - start + 1));
                destination.Write(payload, checked((int)start), count);
            }
            else
            {
                destination.Write(payload, 0, payload.Length);
            }

            return ToGcsObject(bucket, objectName, entry);
        }

        public Task<GcsObject> DownloadObjectAsync(
            string bucket,
            string objectName,
            Stream destination,
            DownloadObjectOptions? options = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(DownloadObject(bucket, objectName, destination, options));

        public GcsObject GetObject(string bucket, string objectName, GetObjectOptions? options = null)
        {
            if (!_buckets.TryGetValue(bucket, out var objs) || !objs.TryGetValue(objectName, out var entry))
            {
                throw CreateApiException(HttpStatusCode.NotFound, $"No such object: {bucket}/{objectName}");
            }
            return ToGcsObject(bucket, objectName, entry);
        }

        public Task<GcsObject> GetObjectAsync(
            string bucket,
            string objectName,
            GetObjectOptions? options = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(GetObject(bucket, objectName, options));

        public void DeleteObject(string bucket, string objectName, DeleteObjectOptions? options = null)
        {
            DeleteCalls.Add((bucket, objectName));
            var injected = DeleteErrorInjector?.Invoke(bucket, objectName);
            if (injected is not null)
            {
                if (injected.HttpStatusCode == HttpStatusCode.NotFound && _buckets.TryGetValue(bucket, out var existing))
                {
                    existing.TryRemove(objectName, out _);
                }
                throw injected;
            }
            if (!_buckets.TryGetValue(bucket, out var objs) || !objs.TryRemove(objectName, out _))
            {
                throw CreateApiException(HttpStatusCode.NotFound, $"No such object: {bucket}/{objectName}");
            }
        }

        public Task DeleteObjectAsync(
            string bucket,
            string objectName,
            DeleteObjectOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            DeleteObject(bucket, objectName, options);
            return Task.CompletedTask;
        }

        public GcsObjectListPage ListObjects(
            string bucket,
            string? prefix = null,
            string? delimiter = null,
            int? maxResults = null,
            string? pageToken = null)
        {
            if (NextListError is not null)
            {
                var err = NextListError;
                NextListError = null;
                throw err;
            }
            if (!_buckets.TryGetValue(bucket, out var objs))
            {
                throw CreateApiException(HttpStatusCode.NotFound, $"No such bucket: {bucket}");
            }

            var matching = objs
                .Where(kv => string.IsNullOrEmpty(prefix) || kv.Key.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                .ToList();

            var items = new List<GcsObject>();
            var prefixes = new SortedSet<string>(StringComparer.Ordinal);
            foreach (var kv in matching)
            {
                if (!string.IsNullOrEmpty(delimiter))
                {
                    int startIdx = prefix?.Length ?? 0;
                    int delimIdx = kv.Key.IndexOf(delimiter, startIdx, StringComparison.Ordinal);
                    if (delimIdx >= 0)
                    {
                        prefixes.Add(kv.Key[..(delimIdx + delimiter.Length)]);
                        continue;
                    }
                }
                items.Add(ToGcsObject(bucket, kv.Key, kv.Value));
            }

            int offset = string.IsNullOrEmpty(pageToken) ? 0 : int.Parse(pageToken);
            int take = maxResults ?? int.MaxValue;
            var sliced = items.Skip(offset).Take(take).ToList();
            bool truncated = offset + sliced.Count < items.Count;
            string? next = truncated ? (offset + sliced.Count).ToString() : null;
            return new GcsObjectListPage(sliced, prefixes.ToList(), truncated, next);
        }

        public Task<GcsObjectListPage> ListObjectsAsync(
            string bucket,
            string? prefix = null,
            string? delimiter = null,
            int? maxResults = null,
            string? pageToken = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(ListObjects(bucket, prefix, delimiter, maxResults, pageToken));

        public Bucket GetBucket(string bucket, GetBucketOptions? options = null)
        {
            if (NextGetBucketError is not null)
            {
                var err = NextGetBucketError;
                NextGetBucketError = null;
                throw err;
            }
            if (!_bucketLabels.TryGetValue(bucket, out var labels))
            {
                throw CreateApiException(HttpStatusCode.NotFound, $"No such bucket: {bucket}");
            }
            return new Bucket { Name = bucket, Labels = new Dictionary<string, string>(labels, StringComparer.Ordinal) };
        }

        public Task<Bucket> GetBucketAsync(
            string bucket,
            GetBucketOptions? options = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(GetBucket(bucket, options));

        public GcsObject ComposeObjects(string destinationBucket, string destinationObject, ComposeRequest request)
        {
            var srcNames = request.SourceObjects.Select(s => s.Name).ToList();
            ComposeCalls.Add((destinationBucket, destinationObject, srcNames));
            if (srcNames.Count > 32)
            {
                throw CreateApiException(HttpStatusCode.BadRequest, $"Compose exceeds 32 sources ({srcNames.Count})");
            }
            var objs = _buckets.GetOrAdd(destinationBucket, _ => new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));
            using var ms = new MemoryStream();
            foreach (var src in srcNames)
            {
                if (!objs.TryGetValue(src, out var part))
                {
                    throw CreateApiException(HttpStatusCode.NotFound, $"Missing compose source: {src}");
                }
                ms.Write(part.Data, 0, part.Data.Length);
            }
            var combined = ms.ToArray();
            var gen = Interlocked.Increment(ref _nextGeneration);
            var etag = $"\"{Convert.ToHexString(MD5.HashData(combined)).ToLowerInvariant()}-{srcNames.Count}\"";
            var meta = request.Destination?.Metadata is null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(request.Destination.Metadata, StringComparer.Ordinal);
            objs[destinationObject] = new StoredEntry(
                combined,
                request.Destination?.ContentType ?? "application/octet-stream",
                meta,
                etag,
                gen);
            return ToGcsObject(destinationBucket, destinationObject, objs[destinationObject]);
        }

        public Task<GcsObject> ComposeObjectsAsync(
            string destinationBucket,
            string destinationObject,
            ComposeRequest request,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(ComposeObjects(destinationBucket, destinationObject, request));

        private static GcsObject ToGcsObject(string bucket, string name, StoredEntry entry) =>
            new()
            {
                Bucket = bucket,
                Name = name,
                ContentType = entry.ContentType,
                Size = (ulong)entry.Data.LongLength,
                ETag = entry.ETag,
                Generation = entry.Generation,
                Metadata = new Dictionary<string, string>(entry.Metadata, StringComparer.Ordinal),
            };

        public static GoogleApiException CreateApiException(HttpStatusCode status, string message) =>
            new("storage", message) { HttpStatusCode = status };
    }

    [Fact]
    public void S3ChecksumsAndAwsChunkedDecodeMatchGolden()
    {
        byte[] vec = Encoding.UTF8.GetBytes("123456789");
        Assert.Equal("rosUhgp5mIg=", S3BridgeChecksums.Crc64NvmeS3Base64(vec));
        string c32c = S3BridgeChecksums.Crc32CBase64(vec);
        string framed = $"9\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:{c32c}\r\n\r\n";
        var (body, trailers) = S3BridgeChecksums.DecodeAwsChunked(Encoding.ASCII.GetBytes(framed));
        Assert.Equal(vec, body);
        Assert.Equal(c32c, trailers["x-amz-checksum-crc32c"]);
        Assert.Equal("gzip", S3BridgeChecksums.StripAwsChunkedEncoding("aws-chunked, gzip"));
        var empty = S3BridgeChecksums.DecodeAwsChunked(Encoding.ASCII.GetBytes("0\r\n\r\n"));
        Assert.Empty(empty.Body);
        Assert.Empty(empty.Trailers);
    }

    [Theory]
    [InlineData("-6\r\nhi\r\n")]
    [InlineData("-5\r\nhello\r\n0\r\n\r\n")]
    [InlineData("10\r\nhi\r\n0\r\n\r\n")]
    [InlineData("nothex\r\n")]
    [InlineData("ffffffff\r\nhi\r\n0\r\n\r\n")]
    [InlineData("2\r\nhiXX0\r\n\r\n")]
    [InlineData("0\r\n")]
    [InlineData("")]
    public void DecodeAwsChunkedRejectsMalformedFramesWithS3BridgeException(string raw)
    {
        Assert.Throws<S3BridgeException>(() => S3BridgeChecksums.DecodeAwsChunked(Encoding.ASCII.GetBytes(raw)));
    }

    [Fact]
    public void DoubleDisposeAndMultipartValidationWork()
    {
        using var baseClient = S3BridgeClient.CreateOfflineUnauthenticated();
        Assert.IsAssignableFrom<StorageClient>(baseClient.NativeClient);
        using var scoped = baseClient.ForAuditActor(new AuditActor { Actor = "s3@corp.com" });
        Assert.Equal("s3@corp.com", scoped.EffectiveAuditActor?.Actor);

        var ordEx = Assert.Throws<S3BridgeException>(() => scoped.ValidateMultipartParts(new[]
        {
            new CompletedPartInfo(2, "\"e2\"", 1024),
            new CompletedPartInfo(1, "\"e1\"", 1024),
        }));
        Assert.Equal("InvalidPartOrder", ordEx.Code);

        var smallEx = Assert.Throws<S3BridgeException>(() => scoped.ValidateMultipartParts(new[]
        {
            new CompletedPartInfo(1, "\"e1\"", 1024),
            new CompletedPartInfo(2, "\"e2\"", 1024),
        }));
        Assert.Equal("EntityTooSmall", smallEx.Code);

        scoped.Dispose();
        scoped.Dispose();
        baseClient.Dispose();
        baseClient.Dispose();
    }

    [Fact]
    public async Task PutGetWithChecksumsMetadataAndAuditRedactionWorksSyncAndAsync()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("raw-bucket");
        const string secret = "oidc-secret-never-logged";
        using var baseClient = S3BridgeClient.CreateForTesting(transport);
        using var client = baseClient.ForAuditActor(new AuditActor
        {
            Actor = "arn:aws:sts::123456789012:assumed-role/etl/job",
            OidcToken = secret,
            Reason = "daily-export",
        });

        byte[] payload = Encoding.UTF8.GetBytes("0123456789abcdef");
        var put32 = client.PutObject("raw-bucket", "k-crc32", payload, "text/plain", new Dictionary<string, string> { ["env"] = "prod" }, "CRC32");
        Assert.Equal("AES256", put32.ServerSideEncryption);
        Assert.Equal("FULL_OBJECT", put32.ChecksumType);
        Assert.Equal(S3BridgeChecksums.Crc32Base64(payload), put32.ChecksumCRC32);

        var put32c = await client.PutObjectAsync("raw-bucket", "k-crc32c", payload, checksumAlgorithm: "CRC32C");
        Assert.Equal(S3BridgeChecksums.Crc32CBase64(payload), put32c.ChecksumCRC32C);

        var put64 = client.PutObject("raw-bucket", "k-crc64", payload, checksumAlgorithm: "CRC64NVME");
        Assert.Equal(S3BridgeChecksums.Crc64NvmeS3Base64(payload), put64.ChecksumCRC64NVME);

        var putSha = await client.PutObjectAsync("raw-bucket", "k-sha", payload, checksumAlgorithm: "SHA256");
        Assert.Equal(Convert.ToBase64String(SHA256.HashData(payload)), putSha.ChecksumSHA256);

        var rawMeta = transport.GetRawMetadata("raw-bucket", "k-crc32")!;
        Assert.Equal("prod", rawMeta["env"]);
        Assert.Equal("arn:aws:sts::123456789012:assumed-role/etl/job", rawMeta[AuditSanitizer.HeaderGcsAuditActor]);
        Assert.Equal("s3.PutObject", rawMeta[AuditSanitizer.HeaderGcsAuditSrcOp]);
        Assert.DoesNotContain(secret, string.Join(";", rawMeta.Values));

        var got = await client.GetObjectAsync("raw-bucket", "k-crc32");
        Assert.Equal(payload, got.Body);
        Assert.Equal(payload.LongLength, got.ContentLength);
        Assert.Equal(put32.ETag, got.ETag);
        Assert.Equal("text/plain", got.ContentType);

        var closed = client.GetObject("raw-bucket", "k-crc32", "bytes=2-5");
        Assert.Equal("2345", Encoding.UTF8.GetString(closed.Body));

        var open = await client.GetObjectAsync("raw-bucket", "k-crc32", "BYTES=12-");
        Assert.Equal("cdef", Encoding.UTF8.GetString(open.Body));

        var suffix = client.GetObject("raw-bucket", "k-crc32", "bytes=-4");
        Assert.Equal("cdef", Encoding.UTF8.GetString(suffix.Body));
    }

    [Theory]
    [InlineData("bytes=abc-def")]
    [InlineData("bytes=bad")]
    [InlineData("bytes=10-5")]
    [InlineData("bytes=-0")]
    [InlineData("bytes=0--1")]
    [InlineData("bytes=-")]
    [InlineData("items=0-3")]
    [InlineData("")]
    [InlineData("bytes=1-2-3")]
    public async Task GetObjectRejectsInvalidRangesWith416InvalidRange(string invalidRange)
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("b");
        using var client = S3BridgeClient.CreateForTesting(transport);
        client.PutObject("b", "k", Encoding.UTF8.GetBytes("hello"));

        var syncEx = Assert.Throws<S3BridgeException>(() => client.GetObject("b", "k", invalidRange));
        Assert.Equal("InvalidRange", syncEx.Code);
        Assert.Equal(416, syncEx.StatusCode);

        var asyncEx = await Assert.ThrowsAsync<S3BridgeException>(() => client.GetObjectAsync("b", "k", invalidRange));
        Assert.Equal("InvalidRange", asyncEx.Code);
        Assert.Equal(416, asyncEx.StatusCode);
    }

    [Fact]
    public async Task GetObjectOutOfBoundsRangeReturns416InvalidRange()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("b");
        using var client = S3BridgeClient.CreateForTesting(transport);
        client.PutObject("b", "k", Encoding.UTF8.GetBytes("hello"));

        var ex = await Assert.ThrowsAsync<S3BridgeException>(() => client.GetObjectAsync("b", "k", "bytes=100-"));
        Assert.Equal("InvalidRange", ex.Code);
        Assert.Equal(416, ex.StatusCode);
    }

    [Fact]
    public async Task DeleteObjectDeleteObjectsListObjectsV2AndGetBucketTaggingWork()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("b1", new Dictionary<string, string> { ["z"] = "last", ["a"] = "first" });
        using var client = S3BridgeClient.CreateForTesting(transport);

        client.PutObject("b1", "logs/2026/a.txt", Encoding.UTF8.GetBytes("a"));
        client.PutObject("b1", "logs/2026/b.txt", Encoding.UTF8.GetBytes("bb"));
        client.PutObject("b1", "data/c.txt", Encoding.UTF8.GetBytes("ccc"));
        // Inject internal staging object that must never leak through ListObjectsV2
        await transport.UploadObjectAsync(
            new GcsObject { Bucket = "b1", Name = "_bridge_staging/mpu/123/part-00001" },
            new MemoryStream([1, 2, 3]));

        // Idempotent DeleteObject on missing key -> 204
        var delMissing = client.DeleteObject("b1", "does-not-exist");
        Assert.Equal(204, delMissing.HttpStatusCode);

        var delExisting = await client.DeleteObjectAsync("b1", "logs/2026/b.txt");
        Assert.Equal(204, delExisting.HttpStatusCode);
        Assert.Null(transport.GetRawBytes("b1", "logs/2026/b.txt"));

        // ListObjectsV2 filters _bridge_staging/ and supports prefix/delimiter/maxKeys
        var listed = client.ListObjectsV2("b1");
        Assert.Equal(["data/c.txt", "logs/2026/a.txt"], listed.Contents.Select(c => c.Key).ToList());
        Assert.Equal(2, listed.KeyCount);

        var delimited = await client.ListObjectsV2Async("b1", delimiter: "/");
        Assert.Empty(delimited.Contents);
        Assert.Equal(["data/", "logs/"], delimited.CommonPrefixes);

        var paged = client.ListObjectsV2("b1", maxKeys: 1);
        Assert.True(paged.IsTruncated);
        Assert.Single(paged.Contents);
        Assert.NotNull(paged.NextContinuationToken);

        // DeleteObjects: existing + missing (idempotent Deleted) + forbidden (Errors)
        transport.DeleteErrorInjector = (_, key) =>
            key == "locked/key" ? FakeGcsStorageTransport.CreateApiException(HttpStatusCode.Forbidden, "Retention lock") : null;

        var batchRes = await client.DeleteObjectsAsync("b1", ["data/c.txt", "never-existed", "locked/key"], quiet: false);
        Assert.Equal(["data/c.txt", "never-existed"], batchRes.Deleted.Select(d => d.Key).ToList());
        var err = Assert.Single(batchRes.Errors);
        Assert.Equal("locked/key", err.Key);
        Assert.Equal("AccessDenied", err.Code);

        var quietRes = client.DeleteObjects("b1", ["logs/2026/a.txt", "locked/key"], quiet: true);
        Assert.Empty(quietRes.Deleted);
        Assert.Single(quietRes.Errors);

        // GetBucketTagging: sorted TagSet + 404 NoSuchBucket
        var tags = await client.GetBucketTaggingAsync("b1");
        Assert.Equal([new S3Tag("a", "first"), new S3Tag("z", "last")], tags.TagSet);

        var noBucketEx = Assert.Throws<S3BridgeException>(() => client.GetBucketTagging("missing-bucket"));
        Assert.Equal("NoSuchBucket", noBucketEx.Code);
        Assert.Equal(404, noBucketEx.StatusCode);
    }

    [Fact]
    public async Task MultipartUploadOver32PartsExecutes32AryComposeTreeAndCleansStaging()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("mpu-bucket");
        using var client = S3BridgeClient.CreateForTesting(transport);

        var init = await client.CreateMultipartUploadAsync("mpu-bucket", "big/archive.bin");
        const int partCount = 35;
        var fiveMib = new byte[S3BridgeClient.MinMpuPartBytes];
        var completedParts = new List<CompletedPartInfo>(partCount);

        for (int i = 1; i <= partCount; i++)
        {
            byte[] partBytes;
            if (i < partCount)
            {
                partBytes = (byte[])fiveMib.Clone();
                partBytes[0] = (byte)i;
                partBytes[^1] = (byte)(i * 3);
            }
            else
            {
                partBytes = Encoding.UTF8.GetBytes("final-tail");
            }

            var up = i % 2 == 0
                ? await client.UploadPartAsync("mpu-bucket", "big/archive.bin", init.UploadId, i, partBytes)
                : client.UploadPart("mpu-bucket", "big/archive.bin", init.UploadId, i, partBytes);
            completedParts.Add(new CompletedPartInfo(i, up.ETag, partBytes.LongLength));
        }

        // Simulate one intermediate cleanup returning 404 and one staged part cleanup returning 500
        // to prove cleanup catches are resilient and do not fail the completed upload.
        transport.DeleteErrorInjector = (_, objName) =>
        {
            if (objName.StartsWith("_bridge_staging/compose/", StringComparison.Ordinal) && objName.EndsWith("-0-32", StringComparison.Ordinal))
            {
                return FakeGcsStorageTransport.CreateApiException(HttpStatusCode.NotFound, "already removed");
            }
            if (objName.EndsWith("part-00001", StringComparison.Ordinal))
            {
                return FakeGcsStorageTransport.CreateApiException(HttpStatusCode.InternalServerError, "transient delete hiccup");
            }
            return null;
        };

        var done = await client.CompleteMultipartUploadAsync("mpu-bucket", "big/archive.bin", init.UploadId, completedParts);
        Assert.Equal("mpu-bucket", done.Bucket);
        Assert.Equal("big/archive.bin", done.Key);
        Assert.NotEmpty(done.ETag);

        // 35 parts -> batch 32 + batch 3 -> final compose of 2 (3 compose calls total, each <= 32 sources)
        Assert.Equal(3, transport.ComposeCalls.Count);
        Assert.All(transport.ComposeCalls, c => Assert.InRange(c.Sources.Count, 1, 32));
        Assert.Equal(32, transport.ComposeCalls[0].Sources.Count);
        Assert.Equal(3, transport.ComposeCalls[1].Sources.Count);
        Assert.Equal(2, transport.ComposeCalls[2].Sources.Count);

        // Verify reassembled payload size & boundary bytes
        byte[] finalBytes = transport.GetRawBytes("mpu-bucket", "big/archive.bin")!;
        long expectedLen = (partCount - 1) * S3BridgeClient.MinMpuPartBytes + "final-tail".Length;
        Assert.Equal(expectedLen, finalBytes.LongLength);
        Assert.Equal(1, finalBytes[0]);
        Assert.Equal(2, finalBytes[S3BridgeClient.MinMpuPartBytes]);
        Assert.Equal("final-tail", Encoding.UTF8.GetString(finalBytes[^"final-tail".Length..]));

        // Verify all intermediate compose objects are cleaned up
        var remainingKeys = transport.ListAllRawKeys("mpu-bucket");
        Assert.DoesNotContain(remainingKeys, k => k.StartsWith("_bridge_staging/compose/", StringComparison.Ordinal));
        // Only final key appears in ListObjectsV2 (part-00001 whose delete returned 500 is still under _bridge_staging/)
        var listed = client.ListObjectsV2("mpu-bucket");
        Assert.Equal(["big/archive.bin"], listed.Contents.Select(c => c.Key).ToList());

        // Reusing completed UploadId must throw NoSuchUpload
        var reuseEx = Assert.Throws<S3BridgeException>(() =>
            client.CompleteMultipartUpload("mpu-bucket", "big/archive.bin", init.UploadId, completedParts));
        Assert.Equal("NoSuchUpload", reuseEx.Code);
        Assert.Equal(404, reuseEx.StatusCode);
    }

    [Fact]
    public void MultipartNegativeValidationsAndGoogleApiErrorMappingsWork()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("b");
        using var client = S3BridgeClient.CreateForTesting(transport);

        var missingUpload = Assert.Throws<S3BridgeException>(() =>
            client.UploadPart("b", "k", "nonexistent", 1, [1, 2, 3]));
        Assert.Equal("NoSuchUpload", missingUpload.Code);
        Assert.Equal(404, missingUpload.StatusCode);

        var init = client.CreateMultipartUpload("b", "k");
        Assert.Throws<S3BridgeException>(() => client.UploadPart("b", "other-key", init.UploadId, 1, [1, 2]));

        var emptyParts = Assert.Throws<S3BridgeException>(() =>
            client.CompleteMultipartUpload("b", "k", init.UploadId, []));
        Assert.Equal("MalformedXML", emptyParts.Code);

        var p1 = client.UploadPart("b", "k", init.UploadId, 1, [1, 2, 3]);
        var p2 = client.UploadPart("b", "k", init.UploadId, 2, [4, 5, 6]);

        var badOrder = Assert.Throws<S3BridgeException>(() =>
            client.CompleteMultipartUpload("b", "k", init.UploadId,
            [
                new CompletedPartInfo(2, p2.ETag, 3),
                new CompletedPartInfo(1, p1.ETag, 3),
            ]));
        Assert.Equal("InvalidPartOrder", badOrder.Code);

        var badEtag = Assert.Throws<S3BridgeException>(() =>
            client.CompleteMultipartUpload("b", "k", init.UploadId,
            [
                new CompletedPartInfo(1, "\"wrong-etag\"", 3),
            ]));
        Assert.Equal("InvalidPart", badEtag.Code);

        var tooSmall = Assert.Throws<S3BridgeException>(() =>
            client.CompleteMultipartUpload("b", "k", init.UploadId,
            [
                new CompletedPartInfo(1, p1.ETag, 3),
                new CompletedPartInfo(2, p2.ETag, 3),
            ]));
        Assert.Equal("EntityTooSmall", tooSmall.Code);

        // GoogleApiException error mapping coverage
        Assert.Equal("NoSuchKey", Assert.Throws<S3BridgeException>(() => client.GetObject("b", "absent")).Code);

        transport.NextUploadError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.Forbidden, "IAM denied");
        var ex403 = Assert.Throws<S3BridgeException>(() => client.PutObject("b", "k", [1]));
        Assert.Equal("AccessDenied", ex403.Code);
        Assert.Equal(403, ex403.StatusCode);

        transport.NextUploadError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.PreconditionFailed, "gen mismatch");
        var ex412 = Assert.Throws<S3BridgeException>(() => client.PutObject("b", "k", [1]));
        Assert.Equal("PreconditionFailed", ex412.Code);
        Assert.Equal(412, ex412.StatusCode);

        transport.NextListError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.TooManyRequests, "rate limit");
        var ex429 = Assert.Throws<S3BridgeException>(() => client.ListObjectsV2("b"));
        Assert.Equal("SlowDown", ex429.Code);
        Assert.Equal(503, ex429.StatusCode);

        transport.NextDownloadError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.ServiceUnavailable, "unavailable");
        var ex503 = Assert.Throws<S3BridgeException>(() => client.GetObject("b", "k"));
        Assert.Equal("SlowDown", ex503.Code);
        Assert.Equal(503, ex503.StatusCode);
    }

    [Fact]
    public async Task ListObjectsV2WithDelimiterAndMaxKeysCapsCombinedResultsAndSetsTruncated()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("b-delim");
        using var client = S3BridgeClient.CreateForTesting(transport);

        client.PutObject("b-delim", "a.txt", [1]);
        client.PutObject("b-delim", "dir1/x.txt", [2]);
        client.PutObject("b-delim", "dir2/y.txt", [3]);
        client.PutObject("b-delim", "dir3/z.txt", [4]);
        await transport.UploadObjectAsync(
            new GcsObject { Bucket = "b-delim", Name = "_bridge_staging/mpu/1/part-00001" },
            new MemoryStream([5]));

        // Combined Contents (1) + CommonPrefixes (3) must be capped at MaxKeys = 2 and IsTruncated = true
        var cappedMixed = client.ListObjectsV2("b-delim", delimiter: "/", maxKeys: 2);
        Assert.Equal(["a.txt"], cappedMixed.Contents.Select(c => c.Key).ToList());
        Assert.Equal(["dir1/"], cappedMixed.CommonPrefixes);
        Assert.Equal(2, cappedMixed.Contents.Count + cappedMixed.CommonPrefixes.Count);
        Assert.True(cappedMixed.IsTruncated);

        // Async path with only prefixes exceeding MaxKeys (prefix filter excludes a.txt)
        var cappedPrefixes = await client.ListObjectsV2Async("b-delim", prefix: "dir", delimiter: "/", maxKeys: 2);
        Assert.Empty(cappedPrefixes.Contents);
        Assert.Equal(["dir1/", "dir2/"], cappedPrefixes.CommonPrefixes);
        Assert.True(cappedPrefixes.IsTruncated);

        // Exact fit including _bridge_staging/ prefix filtered out -> not truncated
        var exactFit = client.ListObjectsV2("b-delim", delimiter: "/", maxKeys: 4);
        Assert.Equal(["a.txt"], exactFit.Contents.Select(c => c.Key).ToList());
        Assert.Equal(["dir1/", "dir2/", "dir3/"], exactFit.CommonPrefixes);
        Assert.False(exactFit.IsTruncated);
    }

    [Fact]
    public async Task RealStorageClientOverHttpExercisesGcsStorageTransportAndGzipCompose()
    {
        using var server = new InProcessGcsHttpServer();
        server.EnsureBucket("http-bkt", new Dictionary<string, string> { ["env"] = "ga", ["team"] = "storage" });

        using var storageClient = new StorageClientBuilder
        {
            BaseUri = server.BaseUri,
            UnauthenticatedAccess = true,
        }.Build();

        using var client = new S3BridgeClient(storageClient, SchemaMode.BilingualNative);
        using var scoped = client.ForAuditActor(new AuditActor { Actor = "http-probe@corp.com", Reason = "verify-real-transport" });

        // 1. PutObject + GetObject (full, range, out-of-bounds 416, missing 404)
        byte[] content = Encoding.UTF8.GetBytes("0123456789");
        var put = await scoped.PutObjectAsync("http-bkt", "data/hello.txt", content, "text/plain", new Dictionary<string, string> { ["k"] = "v" });
        Assert.Equal(S3BridgeChecksums.Crc32Base64(content), put.ChecksumCRC32);

        var full = await scoped.GetObjectAsync("http-bkt", "data/hello.txt");
        Assert.Equal(content, full.Body);
        Assert.Equal("text/plain", full.ContentType);

        Assert.Equal("0123", Encoding.UTF8.GetString(scoped.GetObject("http-bkt", "data/hello.txt", "bytes=0-3").Body));
        Assert.Equal("789", Encoding.UTF8.GetString(scoped.GetObject("http-bkt", "data/hello.txt", "bytes=7-").Body));
        Assert.Equal("6789", Encoding.UTF8.GetString(scoped.GetObject("http-bkt", "data/hello.txt", "bytes=-4").Body));
        Assert.Equal("0123456789", Encoding.UTF8.GetString(scoped.GetObject("http-bkt", "data/hello.txt", "bytes=-100").Body));

        var oob = await Assert.ThrowsAsync<S3BridgeException>(() => scoped.GetObjectAsync("http-bkt", "data/hello.txt", "bytes=100-"));
        Assert.Equal("InvalidRange", oob.Code);
        Assert.Equal(416, oob.StatusCode);

        var notFound = Assert.Throws<S3BridgeException>(() => scoped.GetObject("http-bkt", "missing.txt"));
        Assert.Equal("NoSuchKey", notFound.Code);
        Assert.Equal(404, notFound.StatusCode);

        // 2. GetBucketTagging via real StorageClient.GetBucket
        var tags = await scoped.GetBucketTaggingAsync("http-bkt");
        Assert.Equal([new S3Tag("env", "ga"), new S3Tag("team", "storage")], tags.TagSet);

        // 3. ListObjectsV2 filtering _bridge_staging/ across pages + Delimiter + MaxKeys
        await scoped.PutObjectAsync("http-bkt", "a/1.txt", Encoding.UTF8.GetBytes("1"));
        await scoped.PutObjectAsync("http-bkt", "b/2.txt", Encoding.UTF8.GetBytes("2"));
        await scoped.PutObjectAsync("http-bkt", "c/3.txt", Encoding.UTF8.GetBytes("3"));
        server.SeedObject("http-bkt", "_bridge_staging/mpu/seed/part-00001", [9, 9]);

        var listed = await scoped.ListObjectsV2Async("http-bkt", delimiter: "/", maxKeys: 2);
        Assert.Empty(listed.Contents);
        Assert.Equal(["a/", "b/"], listed.CommonPrefixes);
        Assert.True(listed.IsTruncated);

        // 4. Multipart Upload (> 32 parts) exercising real StorageClient.Service.Objects.Compose (gzip POST) + DeleteObject cleanup
        var init = await scoped.CreateMultipartUploadAsync("http-bkt", "composed/archive.bin");
        const int partCount = 34;
        var basePart = new byte[S3BridgeClient.MinMpuPartBytes];
        var completed = new List<CompletedPartInfo>(partCount);
        for (int i = 1; i <= partCount; i++)
        {
            byte[] partBytes;
            if (i < partCount)
            {
                partBytes = (byte[])basePart.Clone();
                partBytes[0] = (byte)i;
                partBytes[^1] = (byte)(i + 10);
            }
            else
            {
                partBytes = Encoding.UTF8.GetBytes("http-tail");
            }
            var up = await scoped.UploadPartAsync("http-bkt", "composed/archive.bin", init.UploadId, i, partBytes);
            completed.Add(new CompletedPartInfo(i, up.ETag, partBytes.LongLength));
        }

        var done = await scoped.CompleteMultipartUploadAsync("http-bkt", "composed/archive.bin", init.UploadId, completed);
        Assert.NotEmpty(done.ETag);
        Assert.True(server.GzipComposeRequestCount >= 2, $"Expected >= 2 gzip-encoded Compose requests, got {server.GzipComposeRequestCount}");

        var composedGot = await scoped.GetObjectAsync("http-bkt", "composed/archive.bin", "bytes=0-1");
        Assert.Equal([1, 0], composedGot.Body);
        var composedTail = await scoped.GetObjectAsync("http-bkt", "composed/archive.bin", "bytes=-9");
        Assert.Equal("http-tail", Encoding.UTF8.GetString(composedTail.Body));

        // Verify staging objects for compose & mpu were cleaned up via DeleteObjectAsync
        Assert.DoesNotContain(server.ListAllRawKeys("http-bkt"), k => k.StartsWith("_bridge_staging/compose/", StringComparison.Ordinal));
        Assert.DoesNotContain(server.ListAllRawKeys("http-bkt"), k => k.StartsWith($"_bridge_staging/mpu/{init.UploadId}/", StringComparison.Ordinal));

        // 5. DeleteObject (existing + idempotent missing)
        var del = await scoped.DeleteObjectAsync("http-bkt", "data/hello.txt");
        Assert.Equal(204, del.HttpStatusCode);
        var delMissing = scoped.DeleteObject("http-bkt", "data/hello.txt");
        Assert.Equal(204, delMissing.HttpStatusCode);
    }

    private sealed class InProcessGcsHttpServer : IDisposable
    {
        private sealed record StoredEntry(
            byte[] Data,
            string ContentType,
            Dictionary<string, string> Metadata,
            string ETag,
            long Generation);

        private sealed class ResumableSession(string bucket, string name, string contentType, Dictionary<string, string> metadata, long? ifGenMatch)
        {
            public string Bucket { get; } = bucket;
            public string Name { get; } = name;
            public string ContentType { get; } = contentType;
            public Dictionary<string, string> Metadata { get; } = metadata;
            public long? IfGenerationMatch { get; } = ifGenMatch;
            public MemoryStream Buffer { get; } = new();
        }

        private readonly HttpListener _listener;
        private readonly string _baseRoot;
        private readonly CancellationTokenSource _cts = new();
        private readonly Task _acceptLoop;
        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, StoredEntry>> _buckets = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, Dictionary<string, string>> _bucketLabels = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, ResumableSession> _sessions = new(StringComparer.Ordinal);
        private long _nextGeneration = 1;
        private int _gzipComposeRequestCount;

        public string BaseUri => $"{_baseRoot}/storage/v1/";
        public int GzipComposeRequestCount => Volatile.Read(ref _gzipComposeRequestCount);

        public InProcessGcsHttpServer()
        {
            for (int attempt = 0; attempt < 5; attempt++)
            {
                using var probe = new TcpListener(IPAddress.Loopback, 0);
                probe.Start();
                int port = ((IPEndPoint)probe.LocalEndpoint).Port;
                probe.Stop();

                var root = $"http://127.0.0.1:{port}";
                var listener = new HttpListener();
                listener.Prefixes.Add($"{root}/");
                try
                {
                    listener.Start();
                    _listener = listener;
                    _baseRoot = root;
                    _acceptLoop = Task.Run(AcceptLoopAsync);
                    return;
                }
                catch (HttpListenerException ex) when (attempt < 4)
                {
                    Trace.TraceWarning("Port {0} bind retry: {1}", port, ex.Message);
                    listener.Close();
                }
            }
            throw new InvalidOperationException("Unable to bind InProcessGcsHttpServer listener.");
        }

        public void EnsureBucket(string bucket, Dictionary<string, string>? labels = null)
        {
            _buckets.TryAdd(bucket, new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));
            _bucketLabels[bucket] = labels is null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(labels, StringComparer.Ordinal);
        }

        public void SeedObject(string bucket, string name, byte[] data)
        {
            var objs = _buckets.GetOrAdd(bucket, _ => new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));
            long gen = Interlocked.Increment(ref _nextGeneration);
            objs[name] = new StoredEntry(
                data,
                "application/octet-stream",
                new Dictionary<string, string>(StringComparer.Ordinal),
                $"\"{Convert.ToHexString(MD5.HashData(data)).ToLowerInvariant()}\"",
                gen);
        }

        public IReadOnlyList<string> ListAllRawKeys(string bucket) =>
            _buckets.TryGetValue(bucket, out var objs)
                ? objs.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList()
                : [];

        private async Task AcceptLoopAsync()
        {
            while (!_cts.IsCancellationRequested)
            {
                HttpListenerContext context;
                try
                {
                    context = await _listener.GetContextAsync().WaitAsync(_cts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (HttpListenerException) when (_cts.IsCancellationRequested)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }

                _ = Task.Run(() => HandleRequestAsync(context));
            }
        }

        private Task HandleRequestAsync(HttpListenerContext context)
        {
            try
            {
                var req = context.Request;
                var rawUrl = req.RawUrl ?? "/";
                int qIdx = rawUrl.IndexOf('?');
                var rawPath = qIdx >= 0 ? rawUrl[..qIdx] : rawUrl;
                var rawQuery = qIdx >= 0 ? rawUrl[(qIdx + 1)..] : string.Empty;
                var query = HttpUtility.ParseQueryString(rawQuery);
                var segments = rawPath
                    .Split('/', StringSplitOptions.RemoveEmptyEntries)
                    .Select(Uri.UnescapeDataString)
                    .ToArray();

                // Upload endpoint: /upload/storage/v1/b/{bucket}/o
                if (segments.Length == 6 &&
                    segments[0] == "upload" &&
                    segments[1] == "storage" &&
                    segments[2] == "v1" &&
                    segments[3] == "b" &&
                    segments[5] == "o")
                {
                    HandleUpload(req, context.Response, segments[4], query);
                    return Task.CompletedTask;
                }

                // Download or API endpoint: /(download/)?storage/v1/b/...
                var apiSegs = segments.Length > 0 && segments[0] == "download"
                    ? segments[1..]
                    : segments;

                if (apiSegs.Length >= 3 && apiSegs[0] == "storage" && apiSegs[1] == "v1" && apiSegs[2] == "b")
                {
                    HandleStorageApi(req, context.Response, apiSegs, query);
                    return Task.CompletedTask;
                }

                WriteJsonError(context.Response, HttpStatusCode.NotFound, $"Unhandled path: {rawPath}");
            }
            catch (Exception ex)
            {
                Trace.TraceWarning("InProcessGcsHttpServer request failed: {0}", ex.Message);
                try
                {
                    WriteJsonError(context.Response, HttpStatusCode.InternalServerError, ex.Message);
                }
                catch (ObjectDisposedException disposedEx)
                {
                    Trace.TraceInformation("Response already closed during error write: {0}", disposedEx.Message);
                }
                catch (HttpListenerException listenerEx)
                {
                    Trace.TraceInformation("Client disconnected before error response could be sent: {0}", listenerEx.Message);
                }
            }
            return Task.CompletedTask;
        }

        private void HandleUpload(
            HttpListenerRequest req,
            HttpListenerResponse resp,
            string bucket,
            System.Collections.Specialized.NameValueCollection query)
        {
            if (!_buckets.TryGetValue(bucket, out var objs))
            {
                WriteJsonError(resp, HttpStatusCode.NotFound, $"No such bucket: {bucket}");
                return;
            }

            var uploadType = query["uploadType"];
            if (req.HttpMethod == "POST" && uploadType == "resumable")
            {
                var (body, _) = ReadRequestBody(req);
                var metaObj = body.Length > 0
                    ? NewtonsoftJsonSerializer.Instance.Deserialize<GcsObject>(Encoding.UTF8.GetString(body))
                    : new GcsObject();
                var name = metaObj?.Name ?? query["name"] ?? string.Empty;
                long? ifGenMatch = long.TryParse(query["ifGenerationMatch"], out var g) ? g : null;
                if (ifGenMatch == 0 && objs.ContainsKey(name))
                {
                    WriteJsonError(resp, HttpStatusCode.PreconditionFailed, "ifGenerationMatch=0 precondition failed");
                    return;
                }

                var uploadId = Guid.NewGuid().ToString("N");
                var meta = metaObj?.Metadata is null
                    ? new Dictionary<string, string>(StringComparer.Ordinal)
                    : new Dictionary<string, string>(metaObj.Metadata, StringComparer.Ordinal);
                _sessions[uploadId] = new ResumableSession(
                    bucket,
                    name,
                    metaObj?.ContentType ?? "application/octet-stream",
                    meta,
                    ifGenMatch);
                resp.StatusCode = (int)HttpStatusCode.OK;
                resp.Headers["Location"] = $"{_baseRoot}/upload/storage/v1/b/{Uri.EscapeDataString(bucket)}/o?uploadType=resumable&upload_id={uploadId}";
                resp.Headers["X-GUploader-UploadID"] = uploadId;
                resp.Close();
                return;
            }

            if (req.HttpMethod == "PUT" && uploadType == "resumable")
            {
                var uploadId = query["upload_id"] ?? string.Empty;
                if (!_sessions.TryGetValue(uploadId, out var session))
                {
                    WriteJsonError(resp, HttpStatusCode.NotFound, "Unknown upload session");
                    return;
                }
                using var chunk = new MemoryStream();
                req.InputStream.CopyTo(chunk);
                var chunkBytes = chunk.ToArray();
                if (chunkBytes.Length > 0)
                {
                    session.Buffer.Write(chunkBytes, 0, chunkBytes.Length);
                }

                var contentRange = req.Headers["Content-Range"];
                bool isFinal = string.IsNullOrEmpty(contentRange) || !contentRange.EndsWith("/*", StringComparison.Ordinal);
                if (!isFinal)
                {
                    resp.StatusCode = 308;
                    long uploaded = session.Buffer.Length;
                    if (uploaded > 0)
                    {
                        resp.Headers["Range"] = $"bytes=0-{uploaded - 1}";
                    }
                    resp.Close();
                    return;
                }

                _sessions.TryRemove(uploadId, out _);
                if (session.IfGenerationMatch == 0 && objs.ContainsKey(session.Name))
                {
                    WriteJsonError(resp, HttpStatusCode.PreconditionFailed, "ifGenerationMatch=0 precondition failed");
                    return;
                }

                var data = session.Buffer.ToArray();
                long gen = Interlocked.Increment(ref _nextGeneration);
                var entry = new StoredEntry(
                    data,
                    session.ContentType,
                    session.Metadata,
                    $"\"{Convert.ToHexString(MD5.HashData(data)).ToLowerInvariant()}\"",
                    gen);
                objs[session.Name] = entry;
                WriteJson(resp, HttpStatusCode.OK, ToGcsObject(bucket, session.Name, entry));
                return;
            }

            WriteJsonError(resp, HttpStatusCode.BadRequest, $"Unsupported uploadType={uploadType} method={req.HttpMethod}");
        }

        private void HandleStorageApi(
            HttpListenerRequest req,
            HttpListenerResponse resp,
            string[] segs,
            System.Collections.Specialized.NameValueCollection query)
        {
            // GET /storage/v1/b/{bucket}
            if (segs.Length == 4 && req.HttpMethod == "GET")
            {
                var bucket = segs[3];
                if (!_bucketLabels.TryGetValue(bucket, out var labels))
                {
                    WriteJsonError(resp, HttpStatusCode.NotFound, $"No such bucket: {bucket}");
                    return;
                }
                WriteJson(resp, HttpStatusCode.OK, new Bucket
                {
                    Kind = "storage#bucket",
                    Name = bucket,
                    Labels = new Dictionary<string, string>(labels, StringComparer.Ordinal),
                });
                return;
            }

            // GET /storage/v1/b/{bucket}/o
            if (segs.Length == 5 && segs[4] == "o" && req.HttpMethod == "GET")
            {
                var bucket = segs[3];
                if (!_buckets.TryGetValue(bucket, out var objs))
                {
                    WriteJsonError(resp, HttpStatusCode.NotFound, $"No such bucket: {bucket}");
                    return;
                }
                var prefix = query["prefix"];
                var delimiter = query["delimiter"];
                int maxResults = int.TryParse(query["maxResults"], out var mr) ? mr : int.MaxValue;
                int offset = int.TryParse(query["pageToken"], out var pt) ? pt : 0;

                var items = new List<GcsObject>();
                var prefixes = new SortedSet<string>(StringComparer.Ordinal);
                foreach (var kv in objs.OrderBy(k => k.Key, StringComparer.Ordinal))
                {
                    if (!string.IsNullOrEmpty(prefix) && !kv.Key.StartsWith(prefix, StringComparison.Ordinal))
                    {
                        continue;
                    }
                    if (!string.IsNullOrEmpty(delimiter))
                    {
                        int startIdx = prefix?.Length ?? 0;
                        int delimIdx = kv.Key.IndexOf(delimiter, startIdx, StringComparison.Ordinal);
                        if (delimIdx >= 0)
                        {
                            prefixes.Add(kv.Key[..(delimIdx + delimiter.Length)]);
                            continue;
                        }
                    }
                    items.Add(ToGcsObject(bucket, kv.Key, kv.Value));
                }

                var sliced = items.Skip(offset).Take(maxResults).ToList();
                string? next = offset + sliced.Count < items.Count ? (offset + sliced.Count).ToString() : null;
                WriteJson(resp, HttpStatusCode.OK, new Objects
                {
                    Kind = "storage#objects",
                    Items = sliced,
                    Prefixes = prefixes.Count > 0 ? prefixes.ToList() : null,
                    NextPageToken = next,
                });
                return;
            }

            // /storage/v1/b/{bucket}/o/{object}
            if (segs.Length == 6 && segs[4] == "o")
            {
                var bucket = segs[3];
                var objectName = segs[5];
                if (!_buckets.TryGetValue(bucket, out var objs))
                {
                    WriteJsonError(resp, HttpStatusCode.NotFound, $"No such bucket: {bucket}");
                    return;
                }

                if (req.HttpMethod == "GET")
                {
                    if (!objs.TryGetValue(objectName, out var entry))
                    {
                        WriteJsonError(resp, HttpStatusCode.NotFound, $"No such object: {bucket}/{objectName}");
                        return;
                    }
                    if (query["alt"] == "media")
                    {
                        WriteObjectMedia(req, resp, entry);
                        return;
                    }
                    WriteJson(resp, HttpStatusCode.OK, ToGcsObject(bucket, objectName, entry));
                    return;
                }

                if (req.HttpMethod == "DELETE")
                {
                    if (!objs.TryRemove(objectName, out _))
                    {
                        WriteJsonError(resp, HttpStatusCode.NotFound, $"No such object: {bucket}/{objectName}");
                        return;
                    }
                    resp.StatusCode = (int)HttpStatusCode.NoContent;
                    resp.Close();
                    return;
                }
            }

            // POST /storage/v1/b/{bucket}/o/{object}/compose
            if (segs.Length == 7 && segs[4] == "o" && segs[6] == "compose" && req.HttpMethod == "POST")
            {
                var bucket = segs[3];
                var destObject = segs[5];
                if (!_buckets.TryGetValue(bucket, out var objs))
                {
                    WriteJsonError(resp, HttpStatusCode.NotFound, $"No such bucket: {bucket}");
                    return;
                }
                var (body, wasGzip) = ReadRequestBody(req);
                if (wasGzip)
                {
                    Interlocked.Increment(ref _gzipComposeRequestCount);
                }
                var composeReq = NewtonsoftJsonSerializer.Instance.Deserialize<ComposeRequest>(Encoding.UTF8.GetString(body));
                if (composeReq?.SourceObjects is null || composeReq.SourceObjects.Count == 0 || composeReq.SourceObjects.Count > 32)
                {
                    WriteJsonError(resp, HttpStatusCode.BadRequest, "Invalid compose source count");
                    return;
                }

                using var combined = new MemoryStream();
                foreach (var src in composeReq.SourceObjects)
                {
                    if (!objs.TryGetValue(src.Name, out var part))
                    {
                        WriteJsonError(resp, HttpStatusCode.NotFound, $"Missing compose source: {src.Name}");
                        return;
                    }
                    combined.Write(part.Data, 0, part.Data.Length);
                }
                var bytes = combined.ToArray();
                long gen = Interlocked.Increment(ref _nextGeneration);
                var meta = composeReq.Destination?.Metadata is null
                    ? new Dictionary<string, string>(StringComparer.Ordinal)
                    : new Dictionary<string, string>(composeReq.Destination.Metadata, StringComparer.Ordinal);
                var entry = new StoredEntry(
                    bytes,
                    composeReq.Destination?.ContentType ?? "application/octet-stream",
                    meta,
                    $"\"{Convert.ToHexString(MD5.HashData(bytes)).ToLowerInvariant()}-{composeReq.SourceObjects.Count}\"",
                    gen);
                objs[destObject] = entry;
                WriteJson(resp, HttpStatusCode.OK, ToGcsObject(bucket, destObject, entry));
                return;
            }

            WriteJsonError(resp, HttpStatusCode.NotFound, $"Unsupported route: {req.HttpMethod} /{string.Join('/', segs)}");
        }

        private static void WriteObjectMedia(HttpListenerRequest req, HttpListenerResponse resp, StoredEntry entry)
        {
            var data = entry.Data;
            var rangeHeader = req.Headers["Range"];
            if (string.IsNullOrEmpty(rangeHeader))
            {
                resp.StatusCode = (int)HttpStatusCode.OK;
                resp.ContentType = entry.ContentType;
                resp.ContentLength64 = data.LongLength;
                resp.OutputStream.Write(data, 0, data.Length);
                resp.Close();
                return;
            }

            var spec = rangeHeader.Trim();
            if (!spec.StartsWith("bytes=", StringComparison.OrdinalIgnoreCase))
            {
                WriteJsonError(resp, HttpStatusCode.RequestedRangeNotSatisfiable, "Invalid range");
                return;
            }
            var parts = spec[6..].Split('-');
            if (parts.Length != 2 || data.Length == 0)
            {
                resp.Headers["Content-Range"] = $"bytes */{data.Length}";
                WriteJsonError(resp, HttpStatusCode.RequestedRangeNotSatisfiable, "Requested range not satisfiable");
                return;
            }

            long start;
            long end;
            if (parts[0].Length > 0)
            {
                start = long.Parse(parts[0]);
                if (start >= data.Length)
                {
                    resp.Headers["Content-Range"] = $"bytes */{data.Length}";
                    WriteJsonError(resp, HttpStatusCode.RequestedRangeNotSatisfiable, "Requested range not satisfiable");
                    return;
                }
                end = parts[1].Length > 0 ? Math.Min(long.Parse(parts[1]), data.Length - 1) : data.Length - 1;
            }
            else
            {
                long suffix = long.Parse(parts[1]);
                start = Math.Max(0, data.Length - suffix);
                end = data.Length - 1;
            }

            int count = checked((int)(end - start + 1));
            resp.StatusCode = (int)HttpStatusCode.PartialContent;
            resp.ContentType = entry.ContentType;
            resp.Headers["Content-Range"] = $"bytes {start}-{end}/{data.Length}";
            resp.ContentLength64 = count;
            resp.OutputStream.Write(data, checked((int)start), count);
            resp.Close();
        }

        private GcsObject ToGcsObject(string bucket, string name, StoredEntry entry) =>
            new()
            {
                Kind = "storage#object",
                Bucket = bucket,
                Name = name,
                ContentType = entry.ContentType,
                Size = (ulong)entry.Data.LongLength,
                ETag = entry.ETag,
                Generation = entry.Generation,
                MediaLink = $"{_baseRoot}/download/storage/v1/b/{Uri.EscapeDataString(bucket)}/o/{Uri.EscapeDataString(name)}?alt=media",
                Metadata = new Dictionary<string, string>(entry.Metadata, StringComparer.Ordinal),
            };

        private static (byte[] Body, bool WasGzip) ReadRequestBody(HttpListenerRequest req)
        {
            using var raw = new MemoryStream();
            req.InputStream.CopyTo(raw);
            var bytes = raw.ToArray();
            var encoding = req.Headers["Content-Encoding"];
            bool isGzip = (!string.IsNullOrEmpty(encoding) && encoding.Contains("gzip", StringComparison.OrdinalIgnoreCase))
                || (bytes.Length >= 2 && bytes[0] == 0x1F && bytes[1] == 0x8B);
            if (!isGzip || bytes.Length == 0)
            {
                return (bytes, false);
            }
            using var compressed = new MemoryStream(bytes);
            using var gzip = new GZipStream(compressed, CompressionMode.Decompress);
            using var decompressed = new MemoryStream();
            gzip.CopyTo(decompressed);
            return (decompressed.ToArray(), true);
        }

        private static void WriteJson(HttpListenerResponse resp, HttpStatusCode status, object payload)
        {
            var json = NewtonsoftJsonSerializer.Instance.Serialize(payload);
            var bytes = Encoding.UTF8.GetBytes(json);
            resp.StatusCode = (int)status;
            resp.ContentType = "application/json; charset=utf-8";
            resp.ContentLength64 = bytes.Length;
            resp.OutputStream.Write(bytes, 0, bytes.Length);
            resp.Close();
        }

        private static void WriteJsonError(HttpListenerResponse resp, HttpStatusCode status, string message)
        {
            var payload = new
            {
                error = new
                {
                    code = (int)status,
                    message,
                    errors = new[] { new { domain = "global", reason = status.ToString(), message } },
                },
            };
            var json = NewtonsoftJsonSerializer.Instance.Serialize(payload);
            var bytes = Encoding.UTF8.GetBytes(json);
            resp.StatusCode = (int)status;
            resp.ContentType = "application/json; charset=utf-8";
            resp.ContentLength64 = bytes.Length;
            resp.OutputStream.Write(bytes, 0, bytes.Length);
            resp.Close();
        }

        public void Dispose()
        {
            _cts.Cancel();
            try
            {
                _listener.Stop();
                _listener.Close();
            }
            catch (ObjectDisposedException ex)
            {
                Trace.TraceInformation("Listener already disposed: {0}", ex.Message);
            }
            try
            {
                _acceptLoop.Wait(TimeSpan.FromSeconds(2));
            }
            catch (AggregateException ex) when (ex.InnerExceptions.All(e => e is OperationCanceledException or ObjectDisposedException))
            {
                Trace.TraceInformation("Accept loop exited on shutdown: {0}", ex.Message);
            }
            _cts.Dispose();
        }
    }
}

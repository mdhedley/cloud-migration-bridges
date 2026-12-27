using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Web;
using CloudMigrationBridges.Azure.BlobStorage;
using CloudMigrationBridges.Core;
using Google;
using Google.Apis.Json;
using Google.Apis.Storage.v1.Data;
using Google.Cloud.Storage.V1;
using Xunit;
using GcsObject = Google.Apis.Storage.v1.Data.Object;

namespace CloudMigrationBridges.Azure.BlobStorage.Tests;

public class BlobServiceBridgeClientTests
{
    private sealed class FakeGcsStorageTransport : IGcsStorageTransport
    {
        private sealed record StoredEntry(
            byte[] Data,
            string ContentType,
            Dictionary<string, string> Metadata,
            string ETag,
            long Generation,
            string StorageClass);

        private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, StoredEntry>> _buckets = new(StringComparer.Ordinal);
        private long _nextGeneration = 1;

        public List<(string Bucket, string Destination, List<string> Sources)> ComposeCalls { get; } = [];
        public List<(string Bucket, string Blob, string StorageClass)> CopyCalls { get; } = [];
        public Func<string, string, GoogleApiException?>? DeleteErrorInjector { get; set; }
        public GoogleApiException? NextUploadError { get; set; }
        public GoogleApiException? NextDownloadError { get; set; }
        public GoogleApiException? NextListError { get; set; }
        public GoogleApiException? NextCopyError { get; set; }

        public void EnsureBucket(string bucket) =>
            _buckets.TryAdd(bucket, new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));

        public byte[]? GetRawBytes(string bucket, string blob) =>
            _buckets.TryGetValue(bucket, out var objs) && objs.TryGetValue(blob, out var e) ? e.Data : null;

        public string? GetStorageClass(string bucket, string blob) =>
            _buckets.TryGetValue(bucket, out var objs) && objs.TryGetValue(blob, out var e) ? e.StorageClass : null;

        public IReadOnlyDictionary<string, string>? GetRawMetadata(string bucket, string blob) =>
            _buckets.TryGetValue(bucket, out var objs) && objs.TryGetValue(blob, out var e) ? e.Metadata : null;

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
            if (options?.IfGenerationMatch == 0 && objs.ContainsKey(destination.Name))
            {
                throw CreateApiException(HttpStatusCode.PreconditionFailed, "ifGenerationMatch=0 failed");
            }
            using var ms = new MemoryStream();
            source.CopyTo(ms);
            var data = ms.ToArray();
            var gen = Interlocked.Increment(ref _nextGeneration);
            var etag = $"\"0x{gen:X}\"";
            var meta = destination.Metadata is null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(destination.Metadata, StringComparer.Ordinal);
            objs[destination.Name] = new StoredEntry(
                data,
                destination.ContentType ?? "application/octet-stream",
                meta,
                etag,
                gen,
                destination.StorageClass ?? "STANDARD");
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
                long start = rangeItem.From ?? 0;
                if (start >= payload.Length)
                {
                    throw CreateApiException(HttpStatusCode.RequestedRangeNotSatisfiable, "Range start beyond EOF");
                }
                long end = rangeItem.To.HasValue ? Math.Min(rangeItem.To.Value, payload.Length - 1) : payload.Length - 1;
                destination.Write(payload, checked((int)start), checked((int)(end - start + 1)));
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
            var items = objs
                .Where(kv => string.IsNullOrEmpty(prefix) || kv.Key.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                .Select(kv => ToGcsObject(bucket, kv.Key, kv.Value))
                .ToList();

            int offset = string.IsNullOrEmpty(pageToken) ? 0 : int.Parse(pageToken);
            int pageSize = maxResults ?? 2; // Force multi-page iteration in tests when >= 3 items exist
            var sliced = items.Skip(offset).Take(pageSize).ToList();
            bool truncated = offset + sliced.Count < items.Count;
            string? next = truncated ? (offset + sliced.Count).ToString() : null;
            return new GcsObjectListPage(sliced, [], truncated, next);
        }

        public Task<GcsObjectListPage> ListObjectsAsync(
            string bucket,
            string? prefix = null,
            string? delimiter = null,
            int? maxResults = null,
            string? pageToken = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(ListObjects(bucket, prefix, delimiter, maxResults, pageToken));

        public IReadOnlyList<Bucket> ListBuckets(string projectId, string? prefix = null) =>
            _buckets.Keys
                .Where(name => string.IsNullOrEmpty(prefix) || name.StartsWith(prefix, StringComparison.Ordinal))
                .OrderBy(name => name, StringComparer.Ordinal)
                .Select(name => new Bucket { Name = name })
                .ToList();

        public Task<IReadOnlyList<Bucket>> ListBucketsAsync(
            string projectId,
            string? prefix = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(ListBuckets(projectId, prefix));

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
            var etag = $"\"0x{gen:X}\"";
            var meta = request.Destination?.Metadata is null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(request.Destination.Metadata, StringComparer.Ordinal);
            objs[destinationObject] = new StoredEntry(
                combined,
                request.Destination?.ContentType ?? "application/octet-stream",
                meta,
                etag,
                gen,
                "STANDARD");
            return ToGcsObject(destinationBucket, destinationObject, objs[destinationObject]);
        }

        public Task<GcsObject> ComposeObjectsAsync(
            string destinationBucket,
            string destinationObject,
            ComposeRequest request,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(ComposeObjects(destinationBucket, destinationObject, request));

        public GcsObject CopyObject(
            string sourceBucket,
            string sourceObjectName,
            string destinationBucket,
            string destinationObjectName,
            CopyObjectOptions? options = null)
        {
            if (NextCopyError is not null)
            {
                var err = NextCopyError;
                NextCopyError = null;
                throw err;
            }
            if (!_buckets.TryGetValue(sourceBucket, out var srcObjs) || !srcObjs.TryGetValue(sourceObjectName, out var src))
            {
                throw CreateApiException(HttpStatusCode.NotFound, $"No such object: {sourceBucket}/{sourceObjectName}");
            }
            var dstObjs = _buckets.GetOrAdd(destinationBucket, _ => new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));
            var newClass = options?.ExtraMetadata?.StorageClass ?? src.StorageClass;
            var gen = Interlocked.Increment(ref _nextGeneration);
            var updated = src with { Generation = gen, ETag = $"\"0x{gen:X}\"", StorageClass = newClass };
            dstObjs[destinationObjectName] = updated;
            CopyCalls.Add((destinationBucket, destinationObjectName, newClass));
            return ToGcsObject(destinationBucket, destinationObjectName, updated);
        }

        public Task<GcsObject> CopyObjectAsync(
            string sourceBucket,
            string sourceObjectName,
            string destinationBucket,
            string destinationObjectName,
            CopyObjectOptions? options = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(CopyObject(sourceBucket, sourceObjectName, destinationBucket, destinationObjectName, options));

        private static GcsObject ToGcsObject(string bucket, string name, StoredEntry entry) =>
            new()
            {
                Bucket = bucket,
                Name = name,
                ContentType = entry.ContentType,
                Size = (ulong)entry.Data.LongLength,
                ETag = entry.ETag,
                Generation = entry.Generation,
                StorageClass = entry.StorageClass,
                Metadata = new Dictionary<string, string>(entry.Metadata, StringComparer.Ordinal),
            };

        public static GoogleApiException CreateApiException(HttpStatusCode status, string message) =>
            new("storage", message) { HttpStatusCode = status };
    }

    [Fact]
    public void Crc64NvmeAzureMatchesGoldenVector()
    {
        byte[] vec = Encoding.UTF8.GetBytes("hello-gcp-bridge");
        Assert.Equal("z+QzxxH3fnY=", BlobBridgeChecksums.Crc64NvmeAzureBase64(vec));
    }

    [Fact]
    public void DoubleDisposeAndCloneWithActorForwardingAreSafe()
    {
        using var baseClient = BlobServiceBridgeClient.CreateOfflineUnauthenticated();
        Assert.IsAssignableFrom<StorageClient>(baseClient.NativeClient);
        var actor = new AuditActor { Actor = "alice@corp.com", OidcToken = "secret-tok" };
        using var cloned = baseClient.ForAuditActor(actor);

        Assert.Equal("alice@corp.com", cloned.EffectiveAuditActor?.Actor);
        Assert.Throws<AzureBlobBridgeException>(() => cloned.ValidatePageRange(0, 100));
        cloned.ValidatePageRange(512, 512);

        var lease = new BlobLeaseHandle();
        Assert.NotEmpty(lease.Acquire(30));
        lease.Release();

        // Idempotent double Dispose across clone & base
        cloned.Dispose();
        cloned.Dispose();
        baseClient.Dispose();
        baseClient.Dispose();
    }

    [Fact]
    public async Task ContainersBlobsUploadDownloadDeleteAndAuditRedactionWork()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("alpha-logs");
        transport.EnsureBucket("alpha-data");
        transport.EnsureBucket("beta-archive");
        const string secret = "azure-oidc-secret";

        using var baseClient = BlobServiceBridgeClient.CreateForTesting(transport, projectId: "test-proj");
        using var client = baseClient.ForAuditActor(new AuditActor
        {
            Actor = "ingestor@corp.com",
            OidcToken = secret,
            Reason = "etl-load",
        });

        Assert.Equal(["alpha-data", "alpha-logs", "beta-archive"], client.ListContainers());
        Assert.Equal(["alpha-data", "alpha-logs"], await client.ListContainersAsync("alpha-"));

        byte[] payload = Encoding.UTF8.GetBytes("0123456789abcdef");
        var (crc64, md5) = client.UploadBlockBlob(
            "alpha-data",
            "2026/item.txt",
            payload,
            "text/plain",
            new Dictionary<string, string> { ["owner"] = "data-eng" },
            overwrite: false);
        Assert.Equal(BlobBridgeChecksums.Crc64NvmeAzureBase64(payload), crc64);
        Assert.Equal(BlobBridgeChecksums.Md5Base64(payload), md5);

        // overwrite=false on existing blob -> 409 BlobAlreadyExists
        var existsEx = await Assert.ThrowsAsync<AzureBlobBridgeException>(() =>
            client.UploadBlockBlobAsync("alpha-data", "2026/item.txt", payload, overwrite: false));
        Assert.Equal("BlobAlreadyExists", existsEx.Code);
        Assert.Equal(409, existsEx.StatusCode);

        // Verify audit metadata stamped & OidcToken never persisted
        var meta = transport.GetRawMetadata("alpha-data", "2026/item.txt")!;
        Assert.Equal("data-eng", meta["owner"]);
        Assert.Equal("ingestor@corp.com", meta[AuditSanitizer.HeaderGcsAuditActor]);
        Assert.Equal("blob.PutBlob", meta[AuditSanitizer.HeaderGcsAuditSrcOp]);
        Assert.DoesNotContain(secret, string.Join(";", meta.Values));

        // Download full & range
        Assert.Equal(payload, client.DownloadBlob("alpha-data", "2026/item.txt"));
        Assert.Equal("2345", Encoding.UTF8.GetString(await client.DownloadBlobAsync("alpha-data", "2026/item.txt", offset: 2, length: 4)));
        Assert.Equal("cdef", Encoding.UTF8.GetString(client.DownloadBlob("alpha-data", "2026/item.txt", offset: 12)));
        Assert.Equal("012", Encoding.UTF8.GetString(client.DownloadBlob("alpha-data", "2026/item.txt", length: 3)));

        Assert.Equal("InvalidRange", Assert.Throws<AzureBlobBridgeException>(() => client.DownloadBlob("alpha-data", "2026/item.txt", offset: -1)).Code);
        Assert.Equal("InvalidRange", Assert.Throws<AzureBlobBridgeException>(() => client.DownloadBlob("alpha-data", "2026/item.txt", offset: 0, length: 0)).Code);

        // ListBlobs paginates and excludes _bridge_staging/
        await client.UploadBlockBlobAsync("alpha-data", "2026/other.txt", Encoding.UTF8.GetBytes("x"));
        await client.UploadBlockBlobAsync("alpha-data", "2025/old.txt", Encoding.UTF8.GetBytes("y"));
        await transport.UploadObjectAsync(
            new GcsObject { Bucket = "alpha-data", Name = "_bridge_staging/blocks/tmp/abc" },
            new MemoryStream([1]));

        Assert.Equal(["2025/old.txt", "2026/item.txt", "2026/other.txt"], client.ListBlobs("alpha-data"));
        Assert.Equal(["2026/item.txt", "2026/other.txt"], await client.ListBlobsAsync("alpha-data", "2026/"));

        // DeleteBlob + 404 BlobNotFound
        await client.DeleteBlobAsync("alpha-data", "2025/old.txt");
        Assert.Null(transport.GetRawBytes("alpha-data", "2025/old.txt"));
        var notFound = Assert.Throws<AzureBlobBridgeException>(() => client.DeleteBlob("alpha-data", "2025/old.txt"));
        Assert.Equal("BlobNotFound", notFound.Code);
        Assert.Equal(404, notFound.StatusCode);
    }

    [Fact]
    public async Task StageBlockAndCommitBlockListHandleEmptyMissingUrlSafeIdsAnd32AryComposeTree()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("blk-container");
        using var client = BlobServiceBridgeClient.CreateForTesting(transport);

        // Empty block list writes 0-byte blob
        var emptyEtag = await client.CommitBlockListAsync("blk-container", "empty.bin", [], "application/octet-stream");
        Assert.NotEmpty(emptyEtag);
        Assert.Equal(Array.Empty<byte>(), transport.GetRawBytes("blk-container", "empty.bin")!);

        // Unstaged block -> InvalidBlockList 400
        var invalidEx = Assert.Throws<AzureBlobBridgeException>(() =>
            client.CommitBlockList("blk-container", "missing.bin", ["not-staged"]));
        Assert.Equal("InvalidBlockList", invalidEx.Code);
        Assert.Equal(400, invalidEx.StatusCode);

        // URL-safe base64 without padding for block IDs containing '+', '/', '='
        const string trickyId = "blk+1/2==";
        string expectedSafe = Convert.ToBase64String(Encoding.UTF8.GetBytes(trickyId))
            .TrimEnd('=')
            .Replace('+', '-')
            .Replace('/', '_');
        string blockKey = client.StageBlockKey("blk-container", "tricky.bin", trickyId);
        Assert.Equal($"_bridge_staging/blocks/tricky.bin/{expectedSafe}", blockKey);
        Assert.DoesNotContain('=', blockKey);
        Assert.DoesNotContain('+', blockKey);

        byte[] trickyBytes = Encoding.UTF8.GetBytes("tricky-payload");
        string blockCrc = client.StageBlock("blk-container", "tricky.bin", trickyId, trickyBytes);
        Assert.Equal(BlobBridgeChecksums.Crc64NvmeAzureBase64(trickyBytes), blockCrc);
        Assert.Equal(trickyBytes, transport.GetRawBytes("blk-container", blockKey));

        // 35 blocks -> 2-level 32-ary compose tree + cleanup
        var ids = new List<string>(35);
        using var expected = new MemoryStream();
        for (int i = 0; i < 35; i++)
        {
            var id = $"blk-{i:D4}";
            var data = Encoding.UTF8.GetBytes($"[{i:D2}]");
            expected.Write(data);
            if (i % 2 == 0)
            {
                await client.StageBlockAsync("blk-container", "big.bin", id, data);
            }
            else
            {
                client.StageBlock("blk-container", "big.bin", id, data);
            }
            ids.Add(id);
        }

        // Inject 404 + 500 during cleanup to verify resilience (no exception masked, zero empty catches)
        transport.DeleteErrorInjector = (_, key) =>
        {
            if (key.StartsWith("_bridge_staging/compose/", StringComparison.Ordinal) && key.EndsWith("-0-32", StringComparison.Ordinal))
            {
                return FakeGcsStorageTransport.CreateApiException(HttpStatusCode.NotFound, "already deleted");
            }
            if (key.EndsWith(Convert.ToBase64String(Encoding.UTF8.GetBytes("blk-0000")).TrimEnd('='), StringComparison.Ordinal))
            {
                return FakeGcsStorageTransport.CreateApiException(HttpStatusCode.InternalServerError, "transient delete error");
            }
            return null;
        };

        var bigEtag = await client.CommitBlockListAsync("blk-container", "big.bin", ids, "application/octet-stream");
        Assert.NotEmpty(bigEtag);
        Assert.Equal(3, transport.ComposeCalls.Count);
        Assert.Equal(32, transport.ComposeCalls[0].Sources.Count);
        Assert.Equal(3, transport.ComposeCalls[1].Sources.Count);
        Assert.Equal(2, transport.ComposeCalls[2].Sources.Count);
        Assert.Equal(expected.ToArray(), transport.GetRawBytes("blk-container", "big.bin"));
        Assert.DoesNotContain(
            transport.ListAllRawKeys("blk-container"),
            k => k.StartsWith("_bridge_staging/compose/", StringComparison.Ordinal));
    }

    [Fact]
    public async Task UploadPagesSetStandardBlobTierLeasesAndErrorMappingsWork()
    {
        var transport = new FakeGcsStorageTransport();
        transport.EnsureBucket("page-bucket");
        using var client = BlobServiceBridgeClient.CreateForTesting(
            transport,
            boundAuditActor: new AuditActor { Actor = "page-writer@corp.com" });

        // UploadPages valid + invalid alignment + length mismatch
        var page = new byte[512];
        page[0] = 0xAB;
        await client.UploadPagesAsync("page-bucket", "vhd/state.bin", page, offset: 512, length: 512);
        Assert.Equal(page, transport.GetRawBytes("page-bucket", "_bridge_staging/pages/vhd/state.bin/512-512"));

        Assert.Equal("InvalidPageRange", Assert.Throws<AzureBlobBridgeException>(() => client.UploadPages("page-bucket", "b", page, 1, 512)).Code);
        Assert.Equal("InvalidPageRange", Assert.Throws<AzureBlobBridgeException>(() => client.UploadPages("page-bucket", "b", new byte[100], 0, 512)).Code);

        // SetStandardBlobTier (Hot/Cool/Cold/Archive) + invalid + 404
        client.UploadBlockBlob("page-bucket", "tier.txt", Encoding.UTF8.GetBytes("tier"));
        client.SetStandardBlobTier("page-bucket", "tier.txt", "Cool");
        Assert.Equal("NEARLINE", transport.GetStorageClass("page-bucket", "tier.txt"));
        await client.SetStandardBlobTierAsync("page-bucket", "tier.txt", "cold");
        Assert.Equal("COLDLINE", transport.GetStorageClass("page-bucket", "tier.txt"));
        client.SetStandardBlobTier("page-bucket", "tier.txt", "ARCHIVE");
        Assert.Equal("ARCHIVE", transport.GetStorageClass("page-bucket", "tier.txt"));
        client.SetStandardBlobTier("page-bucket", "tier.txt", "Hot");
        Assert.Equal("STANDARD", transport.GetStorageClass("page-bucket", "tier.txt"));

        var badTier = Assert.Throws<AzureBlobBridgeException>(() => client.SetStandardBlobTier("page-bucket", "tier.txt", "glacier"));
        Assert.Equal("InvalidHeaderValue", badTier.Code);
        Assert.Equal(400, badTier.StatusCode);

        var missingTier = await Assert.ThrowsAsync<AzureBlobBridgeException>(() => client.SetStandardBlobTierAsync("page-bucket", "absent.txt", "Cool"));
        Assert.Equal("BlobNotFound", missingTier.Code);
        Assert.Equal(404, missingTier.StatusCode);

        // Leases: Acquire, Renew, Change, Release, double acquire, invalid duration, post-release ops
        Assert.Equal("InvalidHeaderValue", Assert.Throws<AzureBlobBridgeException>(() => client.AcquireLease("page-bucket", "tier.txt", 10)).Code);
        Assert.Equal("InvalidHeaderValue", Assert.Throws<AzureBlobBridgeException>(() => client.AcquireLease("page-bucket", "tier.txt", 61)).Code);

        var lease = await client.AcquireLeaseAsync("page-bucket", "tier.txt", durationSeconds: 20);
        Assert.True(lease.IsActive);
        Assert.Equal("LeaseAlreadyPresent", Assert.Throws<AzureBlobBridgeException>(() => client.AcquireLease("page-bucket", "tier.txt", 30)).Code);

        lease.Renew(-1);
        var changedId = lease.Change("proposed-lease-id-123");
        Assert.Equal("proposed-lease-id-123", changedId);
        Assert.Equal("proposed-lease-id-123", lease.LeaseId);
        lease.Release();
        Assert.False(lease.IsActive);

        Assert.Equal("LeaseNotPresentWithLeaseOperation", Assert.Throws<AzureBlobBridgeException>(() => lease.Renew(30)).Code);
        Assert.Equal("LeaseNotPresentWithLeaseOperation", Assert.Throws<AzureBlobBridgeException>(() => lease.Change("x")).Code);
        Assert.Equal("LeaseNotPresentWithLeaseOperation", Assert.Throws<AzureBlobBridgeException>(() => lease.Release()).Code);

        // Re-acquiring after release succeeds
        var lease2 = client.AcquireLease("page-bucket", "tier.txt", -1);
        Assert.True(lease2.IsActive);
        lease2.Release();

        // GoogleApiException error mappings
        transport.NextDownloadError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.Forbidden, "forbidden");
        var ex403 = Assert.Throws<AzureBlobBridgeException>(() => client.DownloadBlob("page-bucket", "tier.txt"));
        Assert.Equal("AuthorizationFailure", ex403.Code);
        Assert.Equal(403, ex403.StatusCode);

        transport.NextUploadError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.PreconditionFailed, "etag mismatch");
        var ex412 = Assert.Throws<AzureBlobBridgeException>(() => client.UploadBlockBlob("page-bucket", "tier.txt", [1]));
        Assert.Equal("ConditionNotMet", ex412.Code);
        Assert.Equal(412, ex412.StatusCode);

        transport.NextListError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.TooManyRequests, "throttled");
        var ex429 = Assert.Throws<AzureBlobBridgeException>(() => client.ListBlobs("page-bucket"));
        Assert.Equal("ServerBusy", ex429.Code);
        Assert.Equal(503, ex429.StatusCode);

        transport.NextCopyError = FakeGcsStorageTransport.CreateApiException(HttpStatusCode.ServiceUnavailable, "down");
        var ex503 = Assert.Throws<AzureBlobBridgeException>(() => client.SetStandardBlobTier("page-bucket", "tier.txt", "Cool"));
        Assert.Equal("ServerBusy", ex503.Code);
        Assert.Equal(503, ex503.StatusCode);
    }

    [Fact]
    public async Task RealStorageClientOverHttpExercisesGcsStorageTransportComposeAndCopy()
    {
        using var server = new InProcessGcsHttpServer();
        server.EnsureBucket("az-alpha");
        server.EnsureBucket("az-beta");

        using var storageClient = new StorageClientBuilder
        {
            BaseUri = server.BaseUri,
            UnauthenticatedAccess = true,
        }.Build();

        using var client = new BlobServiceBridgeClient(storageClient, SchemaMode.BilingualNative);
        using var scoped = client.ForAuditActor(new AuditActor { Actor = "blob-http@corp.com", Reason = "verify-real-transport" });

        // 1. ListContainers via real StorageClient.ListBuckets
        Assert.Equal(["az-alpha", "az-beta"], await scoped.ListContainersAsync(projectId: "proj-1"));
        Assert.Equal(["az-alpha"], scoped.ListContainers("az-a", projectId: "proj-1"));

        // 2. UploadBlockBlob (with overwrite=false conflict -> 409) + DownloadBlob (full, offset/length, 416, 404)
        byte[] payload = Encoding.UTF8.GetBytes("0123456789abcdef");
        var (crc64, md5) = await scoped.UploadBlockBlobAsync(
            "az-alpha",
            "folder/blob.txt",
            payload,
            "text/plain",
            new Dictionary<string, string> { ["k"] = "v" },
            overwrite: false);
        Assert.Equal(BlobBridgeChecksums.Crc64NvmeAzureBase64(payload), crc64);
        Assert.Equal(BlobBridgeChecksums.Md5Base64(payload), md5);

        var conflict = await Assert.ThrowsAsync<AzureBlobBridgeException>(() =>
            scoped.UploadBlockBlobAsync("az-alpha", "folder/blob.txt", payload, overwrite: false));
        Assert.Equal("BlobAlreadyExists", conflict.Code);
        Assert.Equal(409, conflict.StatusCode);

        Assert.Equal(payload, await scoped.DownloadBlobAsync("az-alpha", "folder/blob.txt"));
        Assert.Equal("2345", Encoding.UTF8.GetString(await scoped.DownloadBlobAsync("az-alpha", "folder/blob.txt", offset: 2, length: 4)));
        Assert.Equal("cdef", Encoding.UTF8.GetString(scoped.DownloadBlob("az-alpha", "folder/blob.txt", offset: 12)));

        var oob = await Assert.ThrowsAsync<AzureBlobBridgeException>(() => scoped.DownloadBlobAsync("az-alpha", "folder/blob.txt", offset: 100));
        Assert.Equal("InvalidRange", oob.Code);
        Assert.Equal(416, oob.StatusCode);

        var missing = Assert.Throws<AzureBlobBridgeException>(() => scoped.DownloadBlob("az-alpha", "missing.txt"));
        Assert.Equal("BlobNotFound", missing.Code);
        Assert.Equal(404, missing.StatusCode);

        // 3. StageBlock + CommitBlockList (empty 0-byte blob + 35-block 32-ary ComposeObjects with gzip POST + cleanup)
        var emptyEtag = await scoped.CommitBlockListAsync("az-alpha", "empty.bin", []);
        Assert.NotEmpty(emptyEtag);
        Assert.Empty(await scoped.DownloadBlobAsync("az-alpha", "empty.bin"));

        var blockIds = new List<string>(35);
        using var expected = new MemoryStream();
        for (int i = 0; i < 35; i++)
        {
            var bid = $"blk-{i:D4}";
            var part = Encoding.UTF8.GetBytes($"[{i:D2}]");
            expected.Write(part);
            await scoped.StageBlockAsync("az-alpha", "composed/big.bin", bid, part);
            blockIds.Add(bid);
        }

        var composedEtag = await scoped.CommitBlockListAsync("az-alpha", "composed/big.bin", blockIds, "application/octet-stream");
        Assert.NotEmpty(composedEtag);
        Assert.True(server.GzipComposeRequestCount >= 3, $"Expected >= 3 gzip-encoded Compose requests, got {server.GzipComposeRequestCount}");
        Assert.Equal(expected.ToArray(), await scoped.DownloadBlobAsync("az-alpha", "composed/big.bin"));

        // Verify staging objects were cleaned up and ListBlobs excludes _bridge_staging/
        Assert.DoesNotContain(server.ListAllRawKeys("az-alpha"), k => k.StartsWith("_bridge_staging/", StringComparison.Ordinal));
        Assert.Equal(["composed/big.bin", "empty.bin", "folder/blob.txt"], await scoped.ListBlobsAsync("az-alpha"));

        // 4. SetStandardBlobTier via real StorageClient.CopyObject (Objects.Rewrite)
        await scoped.SetStandardBlobTierAsync("az-alpha", "folder/blob.txt", "Cool");
        Assert.Equal("NEARLINE", server.GetStorageClass("az-alpha", "folder/blob.txt"));
        scoped.SetStandardBlobTier("az-alpha", "folder/blob.txt", "Archive");
        Assert.Equal("ARCHIVE", server.GetStorageClass("az-alpha", "folder/blob.txt"));
        Assert.True(server.RewriteRequestCount >= 2);

        // 5. DeleteBlob via real StorageClient.DeleteObject
        await scoped.DeleteBlobAsync("az-alpha", "empty.bin");
        Assert.Equal(["composed/big.bin", "folder/blob.txt"], scoped.ListBlobs("az-alpha"));
    }

    private sealed class InProcessGcsHttpServer : IDisposable
    {
        private sealed record StoredEntry(
            byte[] Data,
            string ContentType,
            Dictionary<string, string> Metadata,
            string ETag,
            long Generation,
            string StorageClass);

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
        private readonly ConcurrentDictionary<string, ResumableSession> _sessions = new(StringComparer.Ordinal);
        private long _nextGeneration = 1;
        private int _gzipComposeRequestCount;
        private int _rewriteRequestCount;

        public string BaseUri => $"{_baseRoot}/storage/v1/";
        public int GzipComposeRequestCount => Volatile.Read(ref _gzipComposeRequestCount);
        public int RewriteRequestCount => Volatile.Read(ref _rewriteRequestCount);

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

        public void EnsureBucket(string bucket) =>
            _buckets.TryAdd(bucket, new ConcurrentDictionary<string, StoredEntry>(StringComparer.Ordinal));

        public string? GetStorageClass(string bucket, string name) =>
            _buckets.TryGetValue(bucket, out var objs) && objs.TryGetValue(name, out var e) ? e.StorageClass : null;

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

                // Download or API endpoint: /(download/)?storage/v1/b...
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
                    $"\"0x{gen:X}\"",
                    gen,
                    "STANDARD");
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
            // GET /storage/v1/b?project=...&prefix=...
            if (segs.Length == 3 && req.HttpMethod == "GET")
            {
                var prefix = query["prefix"];
                var items = _buckets.Keys
                    .Where(name => string.IsNullOrEmpty(prefix) || name.StartsWith(prefix, StringComparison.Ordinal))
                    .OrderBy(name => name, StringComparer.Ordinal)
                    .Select(name => new Bucket { Kind = "storage#bucket", Name = name })
                    .ToList();
                WriteJson(resp, HttpStatusCode.OK, new Buckets
                {
                    Kind = "storage#buckets",
                    Items = items,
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
                int maxResults = int.TryParse(query["maxResults"], out var mr) ? mr : 2;
                int offset = int.TryParse(query["pageToken"], out var pt) ? pt : 0;

                var items = objs
                    .Where(kv => string.IsNullOrEmpty(prefix) || kv.Key.StartsWith(prefix, StringComparison.Ordinal))
                    .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                    .Select(kv => ToGcsObject(bucket, kv.Key, kv.Value))
                    .ToList();

                var sliced = items.Skip(offset).Take(maxResults).ToList();
                string? next = offset + sliced.Count < items.Count ? (offset + sliced.Count).ToString() : null;
                WriteJson(resp, HttpStatusCode.OK, new Objects
                {
                    Kind = "storage#objects",
                    Items = sliced,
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
                    $"\"0x{gen:X}\"",
                    gen,
                    "STANDARD");
                objs[destObject] = entry;
                WriteJson(resp, HttpStatusCode.OK, ToGcsObject(bucket, destObject, entry));
                return;
            }

            // POST /storage/v1/b/{srcBucket}/o/{srcObj}/rewriteTo/b/{dstBucket}/o/{dstObj}
            if (segs.Length == 11 &&
                segs[4] == "o" &&
                segs[6] == "rewriteTo" &&
                segs[7] == "b" &&
                segs[9] == "o" &&
                req.HttpMethod == "POST")
            {
                var srcBucket = segs[3];
                var srcObj = segs[5];
                var dstBucket = segs[8];
                var dstObj = segs[10];
                if (!_buckets.TryGetValue(srcBucket, out var srcObjs) || !srcObjs.TryGetValue(srcObj, out var srcEntry))
                {
                    WriteJsonError(resp, HttpStatusCode.NotFound, $"No such object: {srcBucket}/{srcObj}");
                    return;
                }
                if (!_buckets.TryGetValue(dstBucket, out var dstObjs))
                {
                    WriteJsonError(resp, HttpStatusCode.NotFound, $"No such bucket: {dstBucket}");
                    return;
                }

                var (body, _) = ReadRequestBody(req);
                var extraMeta = body.Length > 0
                    ? NewtonsoftJsonSerializer.Instance.Deserialize<GcsObject>(Encoding.UTF8.GetString(body))
                    : null;

                Interlocked.Increment(ref _rewriteRequestCount);
                long gen = Interlocked.Increment(ref _nextGeneration);
                var updated = srcEntry with
                {
                    Generation = gen,
                    ETag = $"\"0x{gen:X}\"",
                    StorageClass = extraMeta?.StorageClass ?? srcEntry.StorageClass,
                };
                dstObjs[dstObj] = updated;
                WriteJson(resp, HttpStatusCode.OK, new RewriteResponse
                {
                    Kind = "storage#rewriteResponse",
                    Done = true,
                    TotalBytesRewritten = updated.Data.LongLength,
                    ObjectSize = updated.Data.LongLength,
                    Resource = ToGcsObject(dstBucket, dstObj, updated),
                });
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
                StorageClass = entry.StorageClass,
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

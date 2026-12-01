using System.Collections.Concurrent;
using CloudMigrationBridges.Core;
using Google.Cloud.Storage.V1;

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
    public string LeaseId { get; }
    private bool _active;

    public BlobLeaseHandle(string? leaseId = null)
    {
        LeaseId = string.IsNullOrWhiteSpace(leaseId) ? Guid.NewGuid().ToString("D") : leaseId;
    }

    public string Acquire(int durationSeconds = 30)
    {
        if (durationSeconds != -1 && (durationSeconds < 15 || durationSeconds > 60))
            throw new AzureBlobBridgeException("InvalidHeaderValue", "Duration must be -1 or 15..60", 400);
        if (_active)
            throw new AzureBlobBridgeException("LeaseAlreadyPresent", "Lease already present", 409);
        _active = true;
        return LeaseId;
    }

    public void Release()
    {
        if (!_active)
            throw new AzureBlobBridgeException("LeaseNotPresentWithLeaseOperation", "No active lease", 409);
        _active = false;
    }
}

public sealed class BlobServiceBridgeClient : BridgeClient<StorageClient>, IDisposable
{
    public const int MaxComposeSources = 32;
    private const string StagingPrefix = "_bridge_staging/";

    private readonly bool _ownsClient;
    private readonly ConcurrentDictionary<string, string> _staged = new();
    private int _disposed;

    public BlobServiceBridgeClient(
        StorageClient nativeClient,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null,
        bool ownsClient = false)
        : base(nativeClient, schemaMode, boundAuditActor)
    {
        _ownsClient = ownsClient;
    }

    public static BlobServiceBridgeClient CreateOfflineUnauthenticated(
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
    {
        var client = new StorageClientBuilder { UnauthenticatedAccess = true }.Build();
        return new BlobServiceBridgeClient(client, schemaMode, boundAuditActor, ownsClient: true);
    }

    public new BlobServiceBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new BlobServiceBridgeClient(NativeClient, SchemaMode, actor, ownsClient: false);
    }

    public (string ContentCrc64, string ContentMd5) UploadBlockBlob(
        string container,
        string blobName,
        byte[] data,
        string contentType = "application/octet-stream")
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "blob.PutBlob", Table = container });
        using var ms = new MemoryStream(data, writable: false);
        var obj = new Google.Apis.Storage.v1.Data.Object
        {
            Bucket = container,
            Name = blobName,
            ContentType = contentType,
            Metadata = new Dictionary<string, string>(hdrs.GcsHeaders),
        };
        NativeClient.UploadObject(obj, ms);
        return (BlobBridgeChecksums.Crc64NvmeAzureBase64(data), BlobBridgeChecksums.Md5Base64(data));
    }

    public void ValidatePageRange(long offset, long length)
    {
        if (offset < 0 || length <= 0 || offset % 512 != 0 || length % 512 != 0)
            throw new AzureBlobBridgeException("InvalidPageRange", "Page range must be 512-byte aligned", 400);
    }

    public string StageBlockKey(string container, string blobName, string blockId)
    {
        string key = $"{StagingPrefix}blocks/{blobName}/{Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(blockId)).TrimEnd('=')}";
        _staged[$"{container}/{blobName}/{blockId}"] = key;
        return key;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsClient)
        {
            NativeClient.Dispose();
        }
    }
}

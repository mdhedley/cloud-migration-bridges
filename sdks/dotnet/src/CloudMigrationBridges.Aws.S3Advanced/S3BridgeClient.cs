using CloudMigrationBridges.Core;
using Google.Cloud.Storage.V1;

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

public sealed class S3BridgeClient : BridgeClient<StorageClient>, IDisposable
{
    public const long MinMpuPartBytes = 5L * 1024L * 1024L;
    private readonly bool _ownsClient;
    private int _disposed;

    public S3BridgeClient(
        StorageClient nativeClient,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null,
        bool ownsClient = false)
        : base(nativeClient, schemaMode, boundAuditActor)
    {
        _ownsClient = ownsClient;
    }

    public static S3BridgeClient CreateOfflineUnauthenticated(
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
    {
        var client = new StorageClientBuilder { UnauthenticatedAccess = true }.Build();
        return new S3BridgeClient(client, schemaMode, boundAuditActor, ownsClient: true);
    }

    public new S3BridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new S3BridgeClient(NativeClient, SchemaMode, actor, ownsClient: false);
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

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0 && _ownsClient)
        {
            NativeClient.Dispose();
        }
    }
}

using GcpMigrationBridges.Core;

namespace GcpMigrationBridges.Serverless;

public sealed record NativeInvocation(
    string Method = "POST",
    string Path = "/",
    string QueryString = "",
    IReadOnlyDictionary<string, string>? Headers = null,
    byte[]? Body = null,
    string TraceContext = "");

public sealed record HttpShimResponse(
    int StatusCode,
    IReadOnlyDictionary<string, string> Headers,
    byte[] Body,
    IReadOnlyList<string>? Cookies = null);

public sealed class ServerlessShimOptions<TNative> where TNative : class
{
    public required TNative NativeClient { get; init; }
    public string ProjectId { get; init; } = "gcp-migration-bridges";
    public string Region { get; init; } = "us-central1";
    public string AwsRegion { get; init; } = "us-east-1";
    public string AwsAccountId { get; init; } = "000000000000";
    public string FunctionName { get; init; } = "serverless-runtime-shims";
    public SchemaMode SchemaMode { get; init; } = SchemaMode.BilingualNative;
    public AuditActor? BoundAuditActor { get; init; }
    public Action? OnDispose { get; init; }
}

public class ServerlessShimClient<TNative> : BridgeClient<TNative>, IDisposable where TNative : class
{
    private readonly ServerlessShimOptions<TNative> _options;
    private readonly bool _ownsDispose;
    private int _disposed;

    public string ProjectId => _options.ProjectId;
    public string Region => _options.Region;
    public string AwsRegion => _options.AwsRegion;
    public string AwsAccountId => _options.AwsAccountId;
    public string FunctionName => _options.FunctionName;

    public ServerlessShimClient(ServerlessShimOptions<TNative> options)
        : this(options ?? throw new ArgumentNullException(nameof(options)), ownsDispose: true)
    {
    }

    protected ServerlessShimClient(ServerlessShimOptions<TNative> options, bool ownsDispose)
        : base(options.NativeClient, options.SchemaMode, options.BoundAuditActor)
    {
        _options = options;
        _ownsDispose = ownsDispose;
    }

    public new ServerlessShimClient<TNative> ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new ServerlessShimClient<TNative>(
            new ServerlessShimOptions<TNative>
            {
                NativeClient = NativeClient,
                ProjectId = _options.ProjectId,
                Region = _options.Region,
                AwsRegion = _options.AwsRegion,
                AwsAccountId = _options.AwsAccountId,
                FunctionName = _options.FunctionName,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                OnDispose = null,
            },
            ownsDispose: false);
    }

    protected virtual void Dispose(bool disposing)
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        if (disposing && _ownsDispose)
        {
            _options.OnDispose?.Invoke();
        }
    }

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }
}

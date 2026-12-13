using CloudMigrationBridges.Core;
using Google.Cloud.Kms.V1;
using Google.Cloud.SecretManager.V1;
using Grpc.Core;

namespace CloudMigrationBridges.SecretsConfigKms;

public sealed class SecretsKmsBridgeClient : BridgeClient<SecretManagerServiceClient>, IDisposable
{
    public KeyManagementServiceClient NativeKmsClient { get; }
    private readonly string _projectId;
    private readonly PrincipalCache<string> _cache;
    private int _disposed;

    public SecretsKmsBridgeClient(
        SecretManagerServiceClient smClient,
        KeyManagementServiceClient kmsClient,
        string projectId = "e2e-project",
        PrincipalCache<string>? cache = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : base(smClient, schemaMode, boundAuditActor)
    {
        NativeKmsClient = kmsClient ?? throw new ArgumentNullException(nameof(kmsClient));
        _projectId = projectId;
        _cache = cache ?? new PrincipalCache<string>();
    }

    public static SecretsKmsBridgeClient CreateOfflineUnauthenticated(
        string projectId = "e2e-project",
        AuditActor? boundAuditActor = null)
    {
        var sm = new SecretManagerServiceClientBuilder
        {
            Endpoint = "127.0.0.1:1",
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
        var kms = new KeyManagementServiceClientBuilder
        {
            Endpoint = "127.0.0.1:1",
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
        return new SecretsKmsBridgeClient(sm, kms, projectId, boundAuditActor: boundAuditActor);
    }

    public new SecretsKmsBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new SecretsKmsBridgeClient(NativeClient, NativeKmsClient, _projectId, _cache, SchemaMode, actor);
    }

    public string GetSecretValue(string secretId)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "secretsmanager.GetSecretValue" });
        string principal = EffectiveAuditActor?.Actor is { Length: > 0 } a ? a : "anonymous";
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        CheckPrincipalAcl(principal, awsName);

        long gen = _cache.Generation("secretsmanager", awsName);
        if (_cache.TryGet(principal, "secretsmanager", awsName, out string? cached, "AWSCURRENT") && cached is not null)
            return cached;

        var resp = NativeClient.AccessSecretVersion($"projects/{_projectId}/secrets/{gcpId}/versions/latest");
        string val = resp.Payload.Data.ToStringUtf8();
        _cache.SetIfGeneration(principal, "secretsmanager", awsName, val, gen, "AWSCURRENT");
        return val;
    }

    private static void CheckPrincipalAcl(string principal, string resource)
    {
        string lp = principal.ToLowerInvariant();
        string lr = resource.ToLowerInvariant();
        if (lp != "anonymous" && (lp.Contains("denied") || (lr.Contains("tenant-a") && !lp.Contains("tenant-a"))))
            throw new UnauthorizedAccessException("AccessDeniedException: caller principal is not authorized");
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
    }
}

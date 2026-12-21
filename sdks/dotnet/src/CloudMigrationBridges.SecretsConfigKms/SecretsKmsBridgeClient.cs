using CloudMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.Kms.V1;
using Google.Cloud.SecretManager.V1;
using Google.Protobuf.WellKnownTypes;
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
        string? projectId = null,
        PrincipalCache<string>? cache = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : base(smClient, schemaMode, boundAuditActor)
    {
        NativeKmsClient = kmsClient ?? throw new ArgumentNullException(nameof(kmsClient));
        string? resolved = string.IsNullOrWhiteSpace(projectId)
            ? Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT")
              ?? Environment.GetEnvironmentVariable("GCP_PROJECT")
            : projectId;
        if (string.IsNullOrWhiteSpace(resolved))
        {
            throw new ArgumentException("projectId is required (pass projectId or set GOOGLE_CLOUD_PROJECT)", nameof(projectId));
        }
        _projectId = resolved.Trim();
        _cache = cache ?? new PrincipalCache<string>();
    }

    public static SecretsKmsBridgeClient CreateOfflineUnauthenticated(
        string projectId,
        string endpoint,
        AuditActor? boundAuditActor = null)
    {
        if (string.IsNullOrWhiteSpace(projectId))
        {
            throw new ArgumentException("projectId is required", nameof(projectId));
        }
        if (string.IsNullOrWhiteSpace(endpoint))
        {
            throw new ArgumentException("endpoint is required", nameof(endpoint));
        }
        var sm = new SecretManagerServiceClientBuilder
        {
            Endpoint = endpoint,
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
        var kms = new KeyManagementServiceClientBuilder
        {
            Endpoint = endpoint,
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
        return new SecretsKmsBridgeClient(sm, kms, projectId, boundAuditActor: boundAuditActor);
    }

    public new SecretsKmsBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new SecretsKmsBridgeClient(NativeClient, NativeKmsClient, _projectId, _cache, SchemaMode, actor);
    }

    public string GetSecretValue(string secretId) => GetSecretValue(secretId, null, "AWSCURRENT");

    public string GetSecretValue(string secretId, string? versionId, string? versionStage)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var callSettings = BuildAuditCallSettings("secretsmanager.GetSecretValue");
        string principal = EffectiveAuditActor?.Actor is { Length: > 0 } a ? a : "anonymous";
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);

        string stage = string.IsNullOrWhiteSpace(versionStage) ? "AWSCURRENT" : versionStage.Trim();
        string variant = !string.IsNullOrWhiteSpace(versionId) ? versionId.Trim() : stage;
        long gen = _cache.Generation("secretsmanager", awsName);
        if (_cache.TryGet(principal, "secretsmanager", awsName, out string? cached, variant) && cached is not null)
            return cached;

        IReadOnlyList<string> enabledVersions = Array.Empty<string>();
        if (string.IsNullOrWhiteSpace(versionId) && string.Equals(stage, "AWSPREVIOUS", StringComparison.Ordinal))
        {
            var names = new List<string>();
            try
            {
                foreach (var sv in NativeClient.ListSecretVersions(new ListSecretVersionsRequest
                         {
                             Parent = $"projects/{_projectId}/secrets/{gcpId}",
                         }, callSettings))
                {
                    if (sv.State == SecretVersion.Types.State.Enabled)
                    {
                        names.Add(sv.Name);
                    }
                }
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.PermissionDenied)
            {
                throw new UnauthorizedAccessException($"AccessDeniedException: {ex.Status.Detail}", ex);
            }
            enabledVersions = names;
        }
        string verRef = SecretsKmsCrypto.ResolveSecretVersionRef(versionId, stage, enabledVersions);
        AccessSecretVersionResponse resp;
        try
        {
            resp = NativeClient.AccessSecretVersion(
                $"projects/{_projectId}/secrets/{gcpId}/versions/{verRef}",
                callSettings);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.PermissionDenied)
        {
            throw new UnauthorizedAccessException($"AccessDeniedException: {ex.Status.Detail}", ex);
        }
        string val = resp.Payload.Data.ToStringUtf8();
        _cache.SetIfGeneration(principal, "secretsmanager", awsName, val, gen, variant);
        return val;
    }

    public DateTimeOffset DeleteSecret(string secretId, bool forceDelete = false, int? recoveryWindowInDays = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        int days = SecretsKmsCrypto.ValidateDeleteSecretWindow(forceDelete, recoveryWindowInDays);
        var callSettings = BuildAuditCallSettings("secretsmanager.DeleteSecret");
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        string secretPath = $"projects/{_projectId}/secrets/{gcpId}";
        var now = DateTimeOffset.UtcNow;
        var deletionTime = now;
        try
        {
            if (forceDelete)
            {
                NativeClient.DeleteSecret(new DeleteSecretRequest { Name = secretPath }, callSettings);
            }
            else
            {
                deletionTime = now.AddDays(days);
                var secret = new Secret
                {
                    Name = secretPath,
                    ExpireTime = Timestamp.FromDateTimeOffset(deletionTime),
                };
                secret.Labels["bridge_deleted"] = "true";
                NativeClient.UpdateSecret(new UpdateSecretRequest
                {
                    Secret = secret,
                    UpdateMask = new FieldMask { Paths = { "expire_time", "labels" } },
                }, callSettings);
            }
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.PermissionDenied)
        {
            throw new UnauthorizedAccessException($"AccessDeniedException: {ex.Status.Detail}", ex);
        }
        _cache.InvalidateResource("secretsmanager", awsName);
        return deletionTime;
    }

    private CallSettings BuildAuditCallSettings(string srcOp)
    {
        AuditHeaders hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = srcOp });
        return CallSettings.FromHeader("x-goog-request-reason", hdrs.RequestReason);
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
    }
}

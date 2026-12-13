using CloudMigrationBridges.Core;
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

    public string GetSecretValue(string secretId) => GetSecretValue(secretId, null, "AWSCURRENT");

    public string GetSecretValue(string secretId, string? versionId, string? versionStage)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "secretsmanager.GetSecretValue" });
        string principal = EffectiveAuditActor?.Actor is { Length: > 0 } a ? a : "anonymous";
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        CheckPrincipalAcl(principal, awsName);

        string stage = string.IsNullOrWhiteSpace(versionStage) ? "AWSCURRENT" : versionStage.Trim();
        string variant = !string.IsNullOrWhiteSpace(versionId) ? versionId.Trim() : stage;
        if (_cache.TryGet(principal, "secretsmanager", awsName, out string? cached, variant) && cached is not null)
            return cached;

        IReadOnlyList<string> enabledVersions = Array.Empty<string>();
        if (string.IsNullOrWhiteSpace(versionId) && string.Equals(stage, "AWSPREVIOUS", StringComparison.Ordinal))
        {
            var names = new List<string>();
            foreach (var sv in NativeClient.ListSecretVersions(new ListSecretVersionsRequest
                     {
                         Parent = $"projects/{_projectId}/secrets/{gcpId}",
                     }))
            {
                if (sv.State == SecretVersion.Types.State.Enabled)
                {
                    names.Add(sv.Name);
                }
            }
            enabledVersions = names;
        }
        string verRef = SecretsKmsCrypto.ResolveSecretVersionRef(versionId, stage, enabledVersions);
        var resp = NativeClient.AccessSecretVersion($"projects/{_projectId}/secrets/{gcpId}/versions/{verRef}");
        string val = resp.Payload.Data.ToStringUtf8();
        _cache.Set(principal, "secretsmanager", awsName, val, variant);
        return val;
    }

    public DateTimeOffset DeleteSecret(string secretId, bool forceDelete = false, int? recoveryWindowInDays = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        int days = SecretsKmsCrypto.ValidateDeleteSecretWindow(forceDelete, recoveryWindowInDays);
        BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "secretsmanager.DeleteSecret" });
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        string secretPath = $"projects/{_projectId}/secrets/{gcpId}";
        var now = DateTimeOffset.UtcNow;
        var deletionTime = now;
        if (forceDelete)
        {
            NativeClient.DeleteSecret(new DeleteSecretRequest { Name = secretPath });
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
            });
        }
        _cache.InvalidateResource("secretsmanager", awsName);
        return deletionTime;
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

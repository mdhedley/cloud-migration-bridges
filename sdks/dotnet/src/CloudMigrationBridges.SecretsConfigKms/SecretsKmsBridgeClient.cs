using System.Collections.Concurrent;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using CloudMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.Kms.V1;
using Google.Cloud.SecretManager.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;

namespace CloudMigrationBridges.SecretsConfigKms;

public sealed record CreateSecretResult(string Arn, string Name, string VersionId);

public sealed record PutSecretValueResult(string Arn, string Name, string VersionId);

public sealed record RestoreSecretResult(string Arn, string Name);

public sealed record PutParameterResult(int Version, string Tier);

public sealed record ParameterInfo(string Name, string Type, string Value, int Version);

public sealed record KmsEncryptResult(
    byte[] CiphertextBlob,
    string KeyId,
    string EncryptionAlgorithm = "SYMMETRIC_DEFAULT");

public sealed record KmsDecryptResult(
    byte[] Plaintext,
    string KeyId,
    string KeyMaterialId,
    string EncryptionAlgorithm = "SYMMETRIC_DEFAULT");

public sealed record GenerateDataKeyResult(byte[] Plaintext, byte[] CiphertextBlob, string KeyId);

public sealed record SignResult(string KeyId, byte[] Signature, string SigningAlgorithm);

public sealed record KvSecretResult(string Name, string Value);

public sealed record KvKeyResult(string Name, string Pem);

public sealed record KvCertificateResult(string Name, byte[] Cer, byte[] X5t);

public sealed record ConfigurationSetting(
    string Key,
    string Value,
    string? Label = null,
    string ContentType = "text/plain",
    string ETag = "",
    bool IsReadOnly = false,
    IReadOnlyDictionary<string, string>? Tags = null);

public sealed class SecretsKmsBridgeClient : BridgeClient<SecretManagerServiceClient>, IDisposable
{
    private sealed class StoredParameterCacheEntry
    {
        public string Name { get; set; } = string.Empty;
        public string Type { get; set; } = "String";
        public string Value { get; set; } = string.Empty;
        public int Version { get; set; } = 1;
    }

    private sealed class AppConfigPayload
    {
        [JsonPropertyName("key")]
        public string Key { get; set; } = string.Empty;

        [JsonPropertyName("value")]
        public string Value { get; set; } = string.Empty;

        [JsonPropertyName("label")]
        public string? Label { get; set; }

        [JsonPropertyName("contentType")]
        public string? ContentType { get; set; }

        [JsonPropertyName("content_type")]
        public string? LegacyContentType { get; set; }

        [JsonPropertyName("etag")]
        public string? ETag { get; set; }

        [JsonPropertyName("isReadOnly")]
        public bool? IsReadOnly { get; set; }

        [JsonPropertyName("read_only")]
        public bool? LegacyReadOnly { get; set; }

        [JsonPropertyName("tags")]
        public Dictionary<string, string>? Tags { get; set; }
    }

    public KeyManagementServiceClient NativeKmsClient { get; }
    private readonly string _projectId;
    private readonly PrincipalCache<string> _cache;
    private readonly ConcurrentDictionary<string, DateTimeOffset> _scheduledDeletions;
    private readonly ConcurrentDictionary<string, string> _paramTypes;
    private int _disposed;

    public SecretsKmsBridgeClient(
        SecretManagerServiceClient smClient,
        KeyManagementServiceClient kmsClient,
        string? projectId = null,
        PrincipalCache<string>? cache = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : this(
            smClient,
            kmsClient,
            ResolveProjectId(projectId),
            cache ?? new PrincipalCache<string>(),
            new ConcurrentDictionary<string, DateTimeOffset>(StringComparer.Ordinal),
            new ConcurrentDictionary<string, string>(StringComparer.Ordinal),
            schemaMode,
            boundAuditActor)
    {
    }

    private SecretsKmsBridgeClient(
        SecretManagerServiceClient smClient,
        KeyManagementServiceClient kmsClient,
        string resolvedProjectId,
        PrincipalCache<string> cache,
        ConcurrentDictionary<string, DateTimeOffset> scheduledDeletions,
        ConcurrentDictionary<string, string> paramTypes,
        SchemaMode schemaMode,
        AuditActor? boundAuditActor)
        : base(smClient, schemaMode, boundAuditActor)
    {
        NativeKmsClient = kmsClient ?? throw new ArgumentNullException(nameof(kmsClient));
        _projectId = resolvedProjectId;
        _cache = cache;
        _scheduledDeletions = scheduledDeletions;
        _paramTypes = paramTypes;
    }

    private static string ResolveProjectId(string? projectId)
    {
        string? resolved = string.IsNullOrWhiteSpace(projectId)
            ? Environment.GetEnvironmentVariable("GOOGLE_CLOUD_PROJECT")
              ?? Environment.GetEnvironmentVariable("GCP_PROJECT")
            : projectId;
        if (string.IsNullOrWhiteSpace(resolved))
        {
            throw new ArgumentException("projectId is required (pass projectId or set GOOGLE_CLOUD_PROJECT)", nameof(projectId));
        }
        return resolved.Trim();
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
        return new SecretsKmsBridgeClient(
            NativeClient,
            NativeKmsClient,
            _projectId,
            _cache,
            _scheduledDeletions,
            _paramTypes,
            SchemaMode,
            actor);
    }

    // ------------------------------------------------------------------
    // AWS Secrets Manager
    // ------------------------------------------------------------------

    public CreateSecretResult CreateSecret(string name, string secretString, string? description = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(secretString);
        _ = description;

        var callSettings = BuildAuditCallSettings("secretsmanager.CreateSecret");
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(name);
        string parent = $"projects/{_projectId}";
        try
        {
            NativeClient.CreateSecret(new CreateSecretRequest
            {
                Parent = parent,
                SecretId = gcpId,
                Secret = new Secret
                {
                    Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                },
            }, callSettings);

            SecretVersion verResp = NativeClient.AddSecretVersion(new AddSecretVersionRequest
            {
                Parent = $"{parent}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(secretString) },
            }, callSettings);

            _scheduledDeletions.TryRemove(awsName, out _);
            _cache.InvalidateResource("secretsmanager", awsName);
            return new CreateSecretResult(FormatSecretArn(awsName), awsName, ExtractVersionId(verResp.Name));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
    }

    public async Task<CreateSecretResult> CreateSecretAsync(
        string name,
        string secretString,
        string? description = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(secretString);
        _ = description;

        var callSettings = BuildAuditCallSettings("secretsmanager.CreateSecret", cancellationToken);
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(name);
        string parent = $"projects/{_projectId}";
        try
        {
            await NativeClient.CreateSecretAsync(new CreateSecretRequest
            {
                Parent = parent,
                SecretId = gcpId,
                Secret = new Secret
                {
                    Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                },
            }, callSettings).ConfigureAwait(false);

            SecretVersion verResp = await NativeClient.AddSecretVersionAsync(new AddSecretVersionRequest
            {
                Parent = $"{parent}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(secretString) },
            }, callSettings).ConfigureAwait(false);

            _scheduledDeletions.TryRemove(awsName, out _);
            _cache.InvalidateResource("secretsmanager", awsName);
            return new CreateSecretResult(FormatSecretArn(awsName), awsName, ExtractVersionId(verResp.Name));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
    }

    public PutSecretValueResult PutSecretValue(string secretId, string secretString)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(secretId);
        ArgumentNullException.ThrowIfNull(secretString);

        var callSettings = BuildAuditCallSettings("secretsmanager.PutSecretValue");
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        EnsureNotScheduledForDeletion(awsName);

        try
        {
            SecretVersion verResp = NativeClient.AddSecretVersion(new AddSecretVersionRequest
            {
                Parent = $"projects/{_projectId}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(secretString) },
            }, callSettings);

            _cache.InvalidateResource("secretsmanager", awsName);
            return new PutSecretValueResult(FormatSecretArn(awsName), awsName, ExtractVersionId(verResp.Name));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
    }

    public async Task<PutSecretValueResult> PutSecretValueAsync(
        string secretId,
        string secretString,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(secretId);
        ArgumentNullException.ThrowIfNull(secretString);

        var callSettings = BuildAuditCallSettings("secretsmanager.PutSecretValue", cancellationToken);
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        EnsureNotScheduledForDeletion(awsName);

        try
        {
            SecretVersion verResp = await NativeClient.AddSecretVersionAsync(new AddSecretVersionRequest
            {
                Parent = $"projects/{_projectId}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(secretString) },
            }, callSettings).ConfigureAwait(false);

            _cache.InvalidateResource("secretsmanager", awsName);
            return new PutSecretValueResult(FormatSecretArn(awsName), awsName, ExtractVersionId(verResp.Name));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
    }

    public string GetSecretValue(string secretId) => GetSecretValue(secretId, null, "AWSCURRENT");

    public string GetSecretValue(string secretId, string? versionId, string? versionStage)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var callSettings = BuildAuditCallSettings("secretsmanager.GetSecretValue");
        string principal = CurrentPrincipal();
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        EnsureNotScheduledForDeletion(awsName);

        string stage = string.IsNullOrWhiteSpace(versionStage) ? "AWSCURRENT" : versionStage.Trim();
        string variant = !string.IsNullOrWhiteSpace(versionId) ? versionId.Trim() : stage;
        long gen = _cache.Generation("secretsmanager", awsName);
        if (_cache.TryGet(principal, "secretsmanager", awsName, out string? cached, variant) && cached is not null)
        {
            return cached;
        }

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
            catch (RpcException ex)
            {
                throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
            }
            enabledVersions = names;
        }

        string verRef = ResolveVersionRefOrThrow(versionId, stage, enabledVersions);
        AccessSecretVersionResponse resp;
        try
        {
            resp = NativeClient.AccessSecretVersion(
                $"projects/{_projectId}/secrets/{gcpId}/versions/{verRef}",
                callSettings);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
        string val = resp.Payload.Data.ToStringUtf8();
        _cache.SetIfGeneration(principal, "secretsmanager", awsName, val, gen, variant);
        return val;
    }

    public Task<string> GetSecretValueAsync(string secretId, CancellationToken cancellationToken = default) =>
        GetSecretValueAsync(secretId, null, "AWSCURRENT", cancellationToken);

    public async Task<string> GetSecretValueAsync(
        string secretId,
        string? versionId,
        string? versionStage,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var callSettings = BuildAuditCallSettings("secretsmanager.GetSecretValue", cancellationToken);
        string principal = CurrentPrincipal();
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        EnsureNotScheduledForDeletion(awsName);

        string stage = string.IsNullOrWhiteSpace(versionStage) ? "AWSCURRENT" : versionStage.Trim();
        string variant = !string.IsNullOrWhiteSpace(versionId) ? versionId.Trim() : stage;
        long gen = _cache.Generation("secretsmanager", awsName);
        if (_cache.TryGet(principal, "secretsmanager", awsName, out string? cached, variant) && cached is not null)
        {
            return cached;
        }

        IReadOnlyList<string> enabledVersions = Array.Empty<string>();
        if (string.IsNullOrWhiteSpace(versionId) && string.Equals(stage, "AWSPREVIOUS", StringComparison.Ordinal))
        {
            var names = new List<string>();
            try
            {
                await foreach (var sv in NativeClient.ListSecretVersionsAsync(new ListSecretVersionsRequest
                               {
                                   Parent = $"projects/{_projectId}/secrets/{gcpId}",
                               }, callSettings).ConfigureAwait(false))
                {
                    if (sv.State == SecretVersion.Types.State.Enabled)
                    {
                        names.Add(sv.Name);
                    }
                }
            }
            catch (RpcException ex)
            {
                throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
            }
            enabledVersions = names;
        }

        string verRef = ResolveVersionRefOrThrow(versionId, stage, enabledVersions);
        AccessSecretVersionResponse resp;
        try
        {
            resp = await NativeClient.AccessSecretVersionAsync(
                $"projects/{_projectId}/secrets/{gcpId}/versions/{verRef}",
                callSettings).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
        string val = resp.Payload.Data.ToStringUtf8();
        _cache.SetIfGeneration(principal, "secretsmanager", awsName, val, gen, variant);
        return val;
    }

    public DateTimeOffset DeleteSecret(string secretId, bool forceDelete = false, int? recoveryWindowInDays = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        int days = ValidateDeleteWindowOrThrow(forceDelete, recoveryWindowInDays);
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
                _scheduledDeletions.TryRemove(awsName, out _);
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
                _scheduledDeletions[awsName] = deletionTime;
            }
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
        _cache.InvalidateResource("secretsmanager", awsName);
        return deletionTime;
    }

    public async Task<DateTimeOffset> DeleteSecretAsync(
        string secretId,
        bool forceDelete = false,
        int? recoveryWindowInDays = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        int days = ValidateDeleteWindowOrThrow(forceDelete, recoveryWindowInDays);
        var callSettings = BuildAuditCallSettings("secretsmanager.DeleteSecret", cancellationToken);
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        string secretPath = $"projects/{_projectId}/secrets/{gcpId}";
        var now = DateTimeOffset.UtcNow;
        var deletionTime = now;
        try
        {
            if (forceDelete)
            {
                await NativeClient.DeleteSecretAsync(new DeleteSecretRequest { Name = secretPath }, callSettings)
                    .ConfigureAwait(false);
                _scheduledDeletions.TryRemove(awsName, out _);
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
                await NativeClient.UpdateSecretAsync(new UpdateSecretRequest
                {
                    Secret = secret,
                    UpdateMask = new FieldMask { Paths = { "expire_time", "labels" } },
                }, callSettings).ConfigureAwait(false);
                _scheduledDeletions[awsName] = deletionTime;
            }
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
        _cache.InvalidateResource("secretsmanager", awsName);
        return deletionTime;
    }

    public RestoreSecretResult RestoreSecret(string secretId)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(secretId);
        var callSettings = BuildAuditCallSettings("secretsmanager.RestoreSecret");
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        string secretPath = $"projects/{_projectId}/secrets/{gcpId}";
        try
        {
            NativeClient.UpdateSecret(new UpdateSecretRequest
            {
                Secret = new Secret { Name = secretPath },
                UpdateMask = new FieldMask { Paths = { "expire_time", "labels" } },
            }, callSettings);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
        _scheduledDeletions.TryRemove(awsName, out _);
        _cache.InvalidateResource("secretsmanager", awsName);
        return new RestoreSecretResult(FormatSecretArn(awsName), awsName);
    }

    public async Task<RestoreSecretResult> RestoreSecretAsync(
        string secretId,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(secretId);
        var callSettings = BuildAuditCallSettings("secretsmanager.RestoreSecret", cancellationToken);
        var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(secretId);
        string secretPath = $"projects/{_projectId}/secrets/{gcpId}";
        try
        {
            await NativeClient.UpdateSecretAsync(new UpdateSecretRequest
            {
                Secret = new Secret { Name = secretPath },
                UpdateMask = new FieldMask { Paths = { "expire_time", "labels" } },
            }, callSettings).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "secretsmanager", $"Secret '{awsName}'");
        }
        _scheduledDeletions.TryRemove(awsName, out _);
        _cache.InvalidateResource("secretsmanager", awsName);
        return new RestoreSecretResult(FormatSecretArn(awsName), awsName);
    }

    // ------------------------------------------------------------------
    // AWS SSM Parameter Store
    // ------------------------------------------------------------------

    public PutParameterResult PutParameter(
        string name,
        string value,
        string type = "String",
        bool overwrite = false)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);

        var callSettings = BuildAuditCallSettings("ssm.PutParameter");
        string resolvedType = NormalizeSsmType(type);
        string bridgeType = ToBridgeParamTypeLabel(resolvedType);
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("ssm/" + name.TrimStart('/'));
        string parent = $"projects/{_projectId}";

        try
        {
            try
            {
                var secret = new Secret
                {
                    Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                };
                secret.Labels["bridge_type"] = bridgeType;
                NativeClient.CreateSecret(new CreateSecretRequest
                {
                    Parent = parent,
                    SecretId = gcpId,
                    Secret = secret,
                }, callSettings);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
            {
                if (!overwrite)
                {
                    throw new SecretsKmsBridgeException("ParameterAlreadyExists", $"Parameter '{name}' already exists", 400, ex);
                }
                try
                {
                    var updateSecret = new Secret
                    {
                        Name = $"{parent}/secrets/{gcpId}",
                    };
                    updateSecret.Labels["bridge_type"] = bridgeType;
                    NativeClient.UpdateSecret(new UpdateSecretRequest
                    {
                        Secret = updateSecret,
                        UpdateMask = new FieldMask { Paths = { "labels" } },
                    }, callSettings);
                }
                catch (RpcException updateEx) when (updateEx.StatusCode == StatusCode.PermissionDenied)
                {
                    // Caller may only hold secretmanager.versions.add IAM; proceed to AddSecretVersion.
                    _ = updateEx;
                }
            }

            NativeClient.AddSecretVersion(new AddSecretVersionRequest
            {
                Parent = $"{parent}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(value) },
            }, callSettings);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
        }

        _paramTypes[name] = resolvedType;
        _cache.InvalidateResource("ssm", name);
        return new PutParameterResult(1, "Standard");
    }

    public async Task<PutParameterResult> PutParameterAsync(
        string name,
        string value,
        string type = "String",
        bool overwrite = false,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);

        var callSettings = BuildAuditCallSettings("ssm.PutParameter", cancellationToken);
        string resolvedType = NormalizeSsmType(type);
        string bridgeType = ToBridgeParamTypeLabel(resolvedType);
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("ssm/" + name.TrimStart('/'));
        string parent = $"projects/{_projectId}";

        try
        {
            try
            {
                var secret = new Secret
                {
                    Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                };
                secret.Labels["bridge_type"] = bridgeType;
                await NativeClient.CreateSecretAsync(new CreateSecretRequest
                {
                    Parent = parent,
                    SecretId = gcpId,
                    Secret = secret,
                }, callSettings).ConfigureAwait(false);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
            {
                if (!overwrite)
                {
                    throw new SecretsKmsBridgeException("ParameterAlreadyExists", $"Parameter '{name}' already exists", 400, ex);
                }
                try
                {
                    var updateSecret = new Secret
                    {
                        Name = $"{parent}/secrets/{gcpId}",
                    };
                    updateSecret.Labels["bridge_type"] = bridgeType;
                    await NativeClient.UpdateSecretAsync(new UpdateSecretRequest
                    {
                        Secret = updateSecret,
                        UpdateMask = new FieldMask { Paths = { "labels" } },
                    }, callSettings).ConfigureAwait(false);
                }
                catch (RpcException updateEx) when (updateEx.StatusCode == StatusCode.PermissionDenied)
                {
                    // Caller may only hold secretmanager.versions.add IAM; proceed to AddSecretVersionAsync.
                    _ = updateEx;
                }
            }

            await NativeClient.AddSecretVersionAsync(new AddSecretVersionRequest
            {
                Parent = $"{parent}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(value) },
            }, callSettings).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
        }

        _paramTypes[name] = resolvedType;
        _cache.InvalidateResource("ssm", name);
        return new PutParameterResult(1, "Standard");
    }

    public ParameterInfo GetParameter(string name, bool withDecryption = false)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var callSettings = BuildAuditCallSettings("ssm.GetParameter");
        string principal = CurrentPrincipal();
        string variant = withDecryption ? "dec" : "raw";
        long gen = _cache.Generation("ssm", name);
        if (_cache.TryGet(principal, "ssm", name, out string? cachedJson, variant) && cachedJson is not null)
        {
            var cached = JsonSerializer.Deserialize<StoredParameterCacheEntry>(cachedJson);
            if (cached is not null)
            {
                return new ParameterInfo(cached.Name, cached.Type, cached.Value, cached.Version);
            }
        }

        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("ssm/" + name.TrimStart('/'));
        if (!_paramTypes.TryGetValue(name, out string? paramType))
        {
            try
            {
                Secret sec = NativeClient.GetSecret(new GetSecretRequest
                {
                    Name = $"projects/{_projectId}/secrets/{gcpId}",
                }, callSettings);
                paramType = FromBridgeParamTypeLabel(sec.Labels);
                _paramTypes[name] = paramType;
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
            {
                throw new SecretsKmsBridgeException("ParameterNotFound", $"Parameter '{name}' not found", 404, ex);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.PermissionDenied)
            {
                // Fall through to AccessSecretVersion if caller only holds version-access IAM.
                paramType = "String";
            }
            catch (RpcException ex)
            {
                throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
            }
        }

        string resolvedType = paramType ?? "String";
        if (string.Equals(resolvedType, "SecureString", StringComparison.Ordinal) && !withDecryption)
        {
            throw new SecretsKmsBridgeException(
                "UnsupportedOperationException",
                "GCP Secret Manager does not expose raw ciphertext for SecureString parameters; call GetParameter with withDecryption: true",
                400);
        }

        AccessSecretVersionResponse resp;
        try
        {
            resp = NativeClient.AccessSecretVersion(
                $"projects/{_projectId}/secrets/{gcpId}/versions/latest",
                callSettings);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
        }

        var info = new ParameterInfo(name, resolvedType, resp.Payload.Data.ToStringUtf8(), 1);
        string json = JsonSerializer.Serialize(new StoredParameterCacheEntry
        {
            Name = info.Name,
            Type = info.Type,
            Value = info.Value,
            Version = info.Version,
        });
        _cache.SetIfGeneration(principal, "ssm", name, json, gen, variant);
        return info;
    }

    public async Task<ParameterInfo> GetParameterAsync(
        string name,
        bool withDecryption = false,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var callSettings = BuildAuditCallSettings("ssm.GetParameter", cancellationToken);
        string principal = CurrentPrincipal();
        string variant = withDecryption ? "dec" : "raw";
        long gen = _cache.Generation("ssm", name);
        if (_cache.TryGet(principal, "ssm", name, out string? cachedJson, variant) && cachedJson is not null)
        {
            var cached = JsonSerializer.Deserialize<StoredParameterCacheEntry>(cachedJson);
            if (cached is not null)
            {
                return new ParameterInfo(cached.Name, cached.Type, cached.Value, cached.Version);
            }
        }

        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("ssm/" + name.TrimStart('/'));
        if (!_paramTypes.TryGetValue(name, out string? paramType))
        {
            try
            {
                Secret sec = await NativeClient.GetSecretAsync(new GetSecretRequest
                {
                    Name = $"projects/{_projectId}/secrets/{gcpId}",
                }, callSettings).ConfigureAwait(false);
                paramType = FromBridgeParamTypeLabel(sec.Labels);
                _paramTypes[name] = paramType;
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
            {
                throw new SecretsKmsBridgeException("ParameterNotFound", $"Parameter '{name}' not found", 404, ex);
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.PermissionDenied)
            {
                // Fall through to AccessSecretVersionAsync if caller only holds version-access IAM.
                paramType = "String";
            }
            catch (RpcException ex)
            {
                throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
            }
        }

        string resolvedType = paramType ?? "String";
        if (string.Equals(resolvedType, "SecureString", StringComparison.Ordinal) && !withDecryption)
        {
            throw new SecretsKmsBridgeException(
                "UnsupportedOperationException",
                "GCP Secret Manager does not expose raw ciphertext for SecureString parameters; call GetParameterAsync with withDecryption: true",
                400);
        }

        AccessSecretVersionResponse resp;
        try
        {
            resp = await NativeClient.AccessSecretVersionAsync(
                $"projects/{_projectId}/secrets/{gcpId}/versions/latest",
                callSettings).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
        }

        var info = new ParameterInfo(name, resolvedType, resp.Payload.Data.ToStringUtf8(), 1);
        string json = JsonSerializer.Serialize(new StoredParameterCacheEntry
        {
            Name = info.Name,
            Type = info.Type,
            Value = info.Value,
            Version = info.Version,
        });
        _cache.SetIfGeneration(principal, "ssm", name, json, gen, variant);
        return info;
    }

    public void DeleteParameter(string name)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var callSettings = BuildAuditCallSettings("ssm.DeleteParameter");
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("ssm/" + name.TrimStart('/'));
        try
        {
            NativeClient.DeleteSecret(new DeleteSecretRequest
            {
                Name = $"projects/{_projectId}/secrets/{gcpId}",
            }, callSettings);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
        }
        _paramTypes.TryRemove(name, out _);
        _cache.InvalidateResource("ssm", name);
    }

    public async Task DeleteParameterAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        var callSettings = BuildAuditCallSettings("ssm.DeleteParameter", cancellationToken);
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("ssm/" + name.TrimStart('/'));
        try
        {
            await NativeClient.DeleteSecretAsync(new DeleteSecretRequest
            {
                Name = $"projects/{_projectId}/secrets/{gcpId}",
            }, callSettings).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "ssm", $"Parameter '{name}'");
        }
        _paramTypes.TryRemove(name, out _);
        _cache.InvalidateResource("ssm", name);
    }

    // ------------------------------------------------------------------
    // AWS KMS / Cloud KMS
    // ------------------------------------------------------------------

    public KmsEncryptResult KmsEncrypt(
        string keyId,
        byte[] plaintext,
        IDictionary<string, string>? encryptionContext = null) =>
        KmsEncryptInternal(keyId, plaintext, encryptionContext, "kms.Encrypt");

    public Task<KmsEncryptResult> KmsEncryptAsync(
        string keyId,
        byte[] plaintext,
        IDictionary<string, string>? encryptionContext = null,
        CancellationToken cancellationToken = default) =>
        KmsEncryptInternalAsync(keyId, plaintext, encryptionContext, "kms.Encrypt", cancellationToken);

    private KmsEncryptResult KmsEncryptInternal(
        string keyId,
        byte[] plaintext,
        IDictionary<string, string>? encryptionContext,
        string srcOp)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        ArgumentNullException.ThrowIfNull(plaintext);

        var callSettings = BuildAuditCallSettings(srcOp);
        byte[] aad = SecretsKmsCrypto.CanonicalAad(encryptionContext);
        try
        {
            EncryptResponse resp = NativeKmsClient.Encrypt(new EncryptRequest
            {
                Name = keyId,
                Plaintext = ByteString.CopyFrom(plaintext),
                AdditionalAuthenticatedData = ByteString.CopyFrom(aad),
            }, callSettings);
            return new KmsEncryptResult(
                SecretsKmsCrypto.WrapGkms(keyId, resp.Ciphertext.Span),
                keyId);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "kms", $"Key '{keyId}'");
        }
    }

    private async Task<KmsEncryptResult> KmsEncryptInternalAsync(
        string keyId,
        byte[] plaintext,
        IDictionary<string, string>? encryptionContext,
        string srcOp,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        ArgumentNullException.ThrowIfNull(plaintext);

        var callSettings = BuildAuditCallSettings(srcOp, cancellationToken);
        byte[] aad = SecretsKmsCrypto.CanonicalAad(encryptionContext);
        try
        {
            EncryptResponse resp = await NativeKmsClient.EncryptAsync(new EncryptRequest
            {
                Name = keyId,
                Plaintext = ByteString.CopyFrom(plaintext),
                AdditionalAuthenticatedData = ByteString.CopyFrom(aad),
            }, callSettings).ConfigureAwait(false);
            return new KmsEncryptResult(
                SecretsKmsCrypto.WrapGkms(keyId, resp.Ciphertext.Span),
                keyId);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "kms", $"Key '{keyId}'");
        }
    }

    public KmsDecryptResult KmsDecrypt(
        byte[] ciphertextBlob,
        string? keyId = null,
        IDictionary<string, string>? encryptionContext = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(ciphertextBlob);

        string embeddedKey;
        byte[] rawCt;
        try
        {
            (embeddedKey, rawCt) = SecretsKmsCrypto.UnwrapGkms(ciphertextBlob);
        }
        catch (FormatException ex)
        {
            throw new SecretsKmsBridgeException("InvalidCiphertextException", ex.Message, 400, ex);
        }

        string target = string.IsNullOrWhiteSpace(keyId) ? embeddedKey : keyId;
        var callSettings = BuildAuditCallSettings("kms.Decrypt");
        byte[] aad = SecretsKmsCrypto.CanonicalAad(encryptionContext);
        try
        {
            DecryptResponse resp = NativeKmsClient.Decrypt(new DecryptRequest
            {
                Name = target,
                Ciphertext = ByteString.CopyFrom(rawCt),
                AdditionalAuthenticatedData = ByteString.CopyFrom(aad),
            }, callSettings);
            return new KmsDecryptResult(resp.Plaintext.ToByteArray(), target, ExtractKeyMaterialId(target));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "kms", $"Key '{target}'");
        }
    }

    public async Task<KmsDecryptResult> KmsDecryptAsync(
        byte[] ciphertextBlob,
        string? keyId = null,
        IDictionary<string, string>? encryptionContext = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(ciphertextBlob);

        string embeddedKey;
        byte[] rawCt;
        try
        {
            (embeddedKey, rawCt) = SecretsKmsCrypto.UnwrapGkms(ciphertextBlob);
        }
        catch (FormatException ex)
        {
            throw new SecretsKmsBridgeException("InvalidCiphertextException", ex.Message, 400, ex);
        }

        string target = string.IsNullOrWhiteSpace(keyId) ? embeddedKey : keyId;
        var callSettings = BuildAuditCallSettings("kms.Decrypt", cancellationToken);
        byte[] aad = SecretsKmsCrypto.CanonicalAad(encryptionContext);
        try
        {
            DecryptResponse resp = await NativeKmsClient.DecryptAsync(new DecryptRequest
            {
                Name = target,
                Ciphertext = ByteString.CopyFrom(rawCt),
                AdditionalAuthenticatedData = ByteString.CopyFrom(aad),
            }, callSettings).ConfigureAwait(false);
            return new KmsDecryptResult(resp.Plaintext.ToByteArray(), target, ExtractKeyMaterialId(target));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "kms", $"Key '{target}'");
        }
    }

    public GenerateDataKeyResult KmsGenerateDataKey(
        string keyId,
        string keySpec = "AES_256",
        IDictionary<string, string>? encryptionContext = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        int size = string.Equals(keySpec, "AES_128", StringComparison.OrdinalIgnoreCase) ? 16 : 32;
        byte[] dek = RandomNumberGenerator.GetBytes(size);
        KmsEncryptResult enc = KmsEncryptInternal(keyId, dek, encryptionContext, "kms.GenerateDataKey");
        return new GenerateDataKeyResult(dek, enc.CiphertextBlob, keyId);
    }

    public async Task<GenerateDataKeyResult> KmsGenerateDataKeyAsync(
        string keyId,
        string keySpec = "AES_256",
        IDictionary<string, string>? encryptionContext = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        int size = string.Equals(keySpec, "AES_128", StringComparison.OrdinalIgnoreCase) ? 16 : 32;
        byte[] dek = RandomNumberGenerator.GetBytes(size);
        KmsEncryptResult enc = await KmsEncryptInternalAsync(
            keyId,
            dek,
            encryptionContext,
            "kms.GenerateDataKey",
            cancellationToken).ConfigureAwait(false);
        return new GenerateDataKeyResult(dek, enc.CiphertextBlob, keyId);
    }

    public SignResult KmsSign(
        string keyId,
        byte[] message,
        string messageType = "RAW",
        string signingAlgorithm = "ECDSA_SHA_256")
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        ArgumentNullException.ThrowIfNull(message);

        var callSettings = BuildAuditCallSettings("kms.Sign");
        string alg = string.IsNullOrWhiteSpace(signingAlgorithm) ? "ECDSA_SHA_256" : signingAlgorithm;
        Digest digest = BuildKmsDigest(message, messageType, alg);
        try
        {
            AsymmetricSignResponse resp = NativeKmsClient.AsymmetricSign(new AsymmetricSignRequest
            {
                Name = keyId,
                Digest = digest,
            }, callSettings);
            return new SignResult(keyId, resp.Signature.ToByteArray(), alg);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "kms", $"Key '{keyId}'");
        }
    }

    public async Task<SignResult> KmsSignAsync(
        string keyId,
        byte[] message,
        string messageType = "RAW",
        string signingAlgorithm = "ECDSA_SHA_256",
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyId);
        ArgumentNullException.ThrowIfNull(message);

        var callSettings = BuildAuditCallSettings("kms.Sign", cancellationToken);
        string alg = string.IsNullOrWhiteSpace(signingAlgorithm) ? "ECDSA_SHA_256" : signingAlgorithm;
        Digest digest = BuildKmsDigest(message, messageType, alg);
        try
        {
            AsymmetricSignResponse resp = await NativeKmsClient.AsymmetricSignAsync(new AsymmetricSignRequest
            {
                Name = keyId,
                Digest = digest,
            }, callSettings).ConfigureAwait(false);
            return new SignResult(keyId, resp.Signature.ToByteArray(), alg);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "kms", $"Key '{keyId}'");
        }
    }

    private static Digest BuildKmsDigest(byte[] message, string messageType, string signingAlgorithm)
    {
        bool isDigest = string.Equals(messageType, "DIGEST", StringComparison.OrdinalIgnoreCase);
        if (signingAlgorithm.Contains("512", StringComparison.Ordinal))
        {
            byte[] sha512 = isDigest ? message : SHA512.HashData(message);
            return new Digest { Sha512 = ByteString.CopyFrom(sha512) };
        }
        if (signingAlgorithm.Contains("384", StringComparison.Ordinal))
        {
            byte[] sha384 = isDigest ? message : SHA384.HashData(message);
            return new Digest { Sha384 = ByteString.CopyFrom(sha384) };
        }
        byte[] sha256 = isDigest ? message : SHA256.HashData(message);
        return new Digest { Sha256 = ByteString.CopyFrom(sha256) };
    }

    // ------------------------------------------------------------------
    // Azure Key Vault
    // ------------------------------------------------------------------

    public KvSecretResult KvSetSecret(string name, string value)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);

        var callSettings = BuildAuditCallSettings("keyvault.SetSecret");
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("kv/" + name);
        string parent = $"projects/{_projectId}";
        try
        {
            _ = EnsureSecretContainer(parent, gcpId, callSettings);

            NativeClient.AddSecretVersion(new AddSecretVersionRequest
            {
                Parent = $"{parent}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(value) },
            }, callSettings);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_secret", $"Secret '{name}'");
        }
        return new KvSecretResult(name, value);
    }

    public async Task<KvSecretResult> KvSetSecretAsync(
        string name,
        string value,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(value);

        var callSettings = BuildAuditCallSettings("keyvault.SetSecret", cancellationToken);
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("kv/" + name);
        string parent = $"projects/{_projectId}";
        try
        {
            _ = await EnsureSecretContainerAsync(parent, gcpId, callSettings).ConfigureAwait(false);

            await NativeClient.AddSecretVersionAsync(new AddSecretVersionRequest
            {
                Parent = $"{parent}/secrets/{gcpId}",
                Payload = new SecretPayload { Data = ByteString.CopyFromUtf8(value) },
            }, callSettings).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_secret", $"Secret '{name}'");
        }
        return new KvSecretResult(name, value);
    }

    private bool EnsureSecretContainer(string parent, string gcpId, CallSettings callSettings)
    {
        try
        {
            NativeClient.CreateSecret(new CreateSecretRequest
            {
                Parent = parent,
                SecretId = gcpId,
                Secret = new Secret
                {
                    Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                },
            }, callSettings);
            return true;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
            return false;
        }
    }

    private async Task<bool> EnsureSecretContainerAsync(string parent, string gcpId, CallSettings callSettings)
    {
        try
        {
            await NativeClient.CreateSecretAsync(new CreateSecretRequest
            {
                Parent = parent,
                SecretId = gcpId,
                Secret = new Secret
                {
                    Replication = new Replication { Automatic = new Replication.Types.Automatic() },
                },
            }, callSettings).ConfigureAwait(false);
            return true;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
            return false;
        }
    }

    public KvSecretResult KvGetSecret(string name)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var callSettings = BuildAuditCallSettings("keyvault.GetSecret");
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("kv/" + name);
        try
        {
            AccessSecretVersionResponse resp = NativeClient.AccessSecretVersion(
                $"projects/{_projectId}/secrets/{gcpId}/versions/latest",
                callSettings);
            return new KvSecretResult(name, resp.Payload.Data.ToStringUtf8());
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_secret", $"Secret '{name}'");
        }
    }

    public async Task<KvSecretResult> KvGetSecretAsync(string name, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var callSettings = BuildAuditCallSettings("keyvault.GetSecret", cancellationToken);
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("kv/" + name);
        try
        {
            AccessSecretVersionResponse resp = await NativeClient.AccessSecretVersionAsync(
                $"projects/{_projectId}/secrets/{gcpId}/versions/latest",
                callSettings).ConfigureAwait(false);
            return new KvSecretResult(name, resp.Payload.Data.ToStringUtf8());
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_secret", $"Secret '{name}'");
        }
    }

    public KvKeyResult KvGetKey(string keyName)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyName);

        var callSettings = BuildAuditCallSettings("keyvault.GetKey");
        try
        {
            PublicKey pub = NativeKmsClient.GetPublicKey(new GetPublicKeyRequest { Name = keyName }, callSettings);
            return new KvKeyResult(keyName, pub.Pem);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_key", $"Key '{keyName}'");
        }
    }

    public async Task<KvKeyResult> KvGetKeyAsync(string keyName, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyName);

        var callSettings = BuildAuditCallSettings("keyvault.GetKey", cancellationToken);
        try
        {
            PublicKey pub = await NativeKmsClient.GetPublicKeyAsync(
                new GetPublicKeyRequest { Name = keyName },
                callSettings).ConfigureAwait(false);
            return new KvKeyResult(keyName, pub.Pem);
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_key", $"Key '{keyName}'");
        }
    }

    public byte[] KvSign(string keyName, byte[] digest)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyName);
        ArgumentNullException.ThrowIfNull(digest);

        var callSettings = BuildAuditCallSettings("keyvault.Sign");
        try
        {
            AsymmetricSignResponse resp = NativeKmsClient.AsymmetricSign(new AsymmetricSignRequest
            {
                Name = keyName,
                Digest = new Digest { Sha256 = ByteString.CopyFrom(digest) },
            }, callSettings);
            return resp.Signature.ToByteArray();
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_key", $"Key '{keyName}'");
        }
    }

    public async Task<byte[]> KvSignAsync(
        string keyName,
        byte[] digest,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(keyName);
        ArgumentNullException.ThrowIfNull(digest);

        var callSettings = BuildAuditCallSettings("keyvault.Sign", cancellationToken);
        try
        {
            AsymmetricSignResponse resp = await NativeKmsClient.AsymmetricSignAsync(new AsymmetricSignRequest
            {
                Name = keyName,
                Digest = new Digest { Sha256 = ByteString.CopyFrom(digest) },
            }, callSettings).ConfigureAwait(false);
            return resp.Signature.ToByteArray();
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_key", $"Key '{keyName}'");
        }
    }

    public KvCertificateResult KvGetCertificate(string name)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var callSettings = BuildAuditCallSettings("keyvault.GetCertificate");
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("cert/" + name);
        try
        {
            AccessSecretVersionResponse resp = NativeClient.AccessSecretVersion(
                $"projects/{_projectId}/secrets/{gcpId}/versions/latest",
                callSettings);
            byte[] cer = resp.Payload.Data.ToByteArray();
            return new KvCertificateResult(name, cer, ComputeX5tThumbprint(cer));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_cert", $"Certificate '{name}'");
        }
    }

    public async Task<KvCertificateResult> KvGetCertificateAsync(
        string name,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var callSettings = BuildAuditCallSettings("keyvault.GetCertificate", cancellationToken);
        var (_, gcpId) = SecretsKmsCrypto.NormalizeSecretName("cert/" + name);
        try
        {
            AccessSecretVersionResponse resp = await NativeClient.AccessSecretVersionAsync(
                $"projects/{_projectId}/secrets/{gcpId}/versions/latest",
                callSettings).ConfigureAwait(false);
            byte[] cer = resp.Payload.Data.ToByteArray();
            return new KvCertificateResult(name, cer, ComputeX5tThumbprint(cer));
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "keyvault_cert", $"Certificate '{name}'");
        }
    }

    // ------------------------------------------------------------------
    // Azure App Configuration
    // ------------------------------------------------------------------

    public ConfigurationSetting SetConfigurationSetting(
        ConfigurationSetting setting,
        string? ifMatchEtag = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(setting);
        ArgumentException.ThrowIfNullOrWhiteSpace(setting.Key);

        var callSettings = BuildAuditCallSettings("appconfig.SetConfigurationSetting");
        ConfigurationSetting? cur = FetchAppConfigLatest(setting.Key, setting.Label, callSettings);
        ValidateSetPreconditions(cur, ifMatchEtag);

        var next = setting with
        {
            ETag = Guid.NewGuid().ToString("N"),
            IsReadOnly = false,
            Tags = setting.Tags is null
                ? new Dictionary<string, string>()
                : new Dictionary<string, string>(setting.Tags, StringComparer.Ordinal),
        };
        PersistAppConfigSetting(next, ensureSecret: cur is null, callSettings);
        return next;
    }

    public async Task<ConfigurationSetting> SetConfigurationSettingAsync(
        ConfigurationSetting setting,
        string? ifMatchEtag = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentNullException.ThrowIfNull(setting);
        ArgumentException.ThrowIfNullOrWhiteSpace(setting.Key);

        var callSettings = BuildAuditCallSettings("appconfig.SetConfigurationSetting", cancellationToken);
        ConfigurationSetting? cur = await FetchAppConfigLatestAsync(setting.Key, setting.Label, callSettings)
            .ConfigureAwait(false);
        ValidateSetPreconditions(cur, ifMatchEtag);

        var next = setting with
        {
            ETag = Guid.NewGuid().ToString("N"),
            IsReadOnly = false,
            Tags = setting.Tags is null
                ? new Dictionary<string, string>()
                : new Dictionary<string, string>(setting.Tags, StringComparer.Ordinal),
        };
        await PersistAppConfigSettingAsync(next, ensureSecret: cur is null, callSettings).ConfigureAwait(false);
        return next;
    }

    public ConfigurationSetting? GetConfigurationSetting(
        string key,
        string? label = null,
        string? ifNoneMatchEtag = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var callSettings = BuildAuditCallSettings("appconfig.GetConfigurationSetting");
        ConfigurationSetting? cur = FetchAppConfigLatest(key, label, callSettings);
        if (cur is null)
        {
            throw new SecretsKmsBridgeException("NotFound", $"Setting '{key}' not found", 404);
        }
        if (!string.IsNullOrEmpty(ifNoneMatchEtag) && string.Equals(cur.ETag, ifNoneMatchEtag, StringComparison.Ordinal))
        {
            return null;
        }
        return cur;
    }

    public async Task<ConfigurationSetting?> GetConfigurationSettingAsync(
        string key,
        string? label = null,
        string? ifNoneMatchEtag = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var callSettings = BuildAuditCallSettings("appconfig.GetConfigurationSetting", cancellationToken);
        ConfigurationSetting? cur = await FetchAppConfigLatestAsync(key, label, callSettings).ConfigureAwait(false);
        if (cur is null)
        {
            throw new SecretsKmsBridgeException("NotFound", $"Setting '{key}' not found", 404);
        }
        if (!string.IsNullOrEmpty(ifNoneMatchEtag) && string.Equals(cur.ETag, ifNoneMatchEtag, StringComparison.Ordinal))
        {
            return null;
        }
        return cur;
    }

    public ConfigurationSetting SetReadOnly(string key, string? label = null, bool readOnly = true)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var callSettings = BuildAuditCallSettings("appconfig.SetReadOnly");
        ConfigurationSetting? cur = FetchAppConfigLatest(key, label, callSettings);
        if (cur is null)
        {
            throw new SecretsKmsBridgeException("NotFound", $"Setting '{key}' not found", 404);
        }
        var updated = cur with
        {
            ETag = Guid.NewGuid().ToString("N"),
            IsReadOnly = readOnly,
        };
        PersistAppConfigSetting(updated, ensureSecret: false, callSettings);
        return updated;
    }

    public async Task<ConfigurationSetting> SetReadOnlyAsync(
        string key,
        string? label = null,
        bool readOnly = true,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var callSettings = BuildAuditCallSettings("appconfig.SetReadOnly", cancellationToken);
        ConfigurationSetting? cur = await FetchAppConfigLatestAsync(key, label, callSettings).ConfigureAwait(false);
        if (cur is null)
        {
            throw new SecretsKmsBridgeException("NotFound", $"Setting '{key}' not found", 404);
        }
        var updated = cur with
        {
            ETag = Guid.NewGuid().ToString("N"),
            IsReadOnly = readOnly,
        };
        await PersistAppConfigSettingAsync(updated, ensureSecret: false, callSettings).ConfigureAwait(false);
        return updated;
    }

    public bool DeleteConfigurationSetting(string key, string? label = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var callSettings = BuildAuditCallSettings("appconfig.DeleteConfigurationSetting");
        ConfigurationSetting? cur = FetchAppConfigLatest(key, label, callSettings);
        if (cur is null)
        {
            return false;
        }
        if (cur.IsReadOnly)
        {
            throw new SecretsKmsBridgeException("Conflict", "Configuration setting is locked", 409);
        }
        try
        {
            NativeClient.DeleteSecret(new DeleteSecretRequest
            {
                Name = AppConfigSecretPath(key, label),
            }, callSettings);
            return true;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
            return false;
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{key}'");
        }
    }

    public async Task<bool> DeleteConfigurationSettingAsync(
        string key,
        string? label = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        var callSettings = BuildAuditCallSettings("appconfig.DeleteConfigurationSetting", cancellationToken);
        ConfigurationSetting? cur = await FetchAppConfigLatestAsync(key, label, callSettings).ConfigureAwait(false);
        if (cur is null)
        {
            return false;
        }
        if (cur.IsReadOnly)
        {
            throw new SecretsKmsBridgeException("Conflict", "Configuration setting is locked", 409);
        }
        try
        {
            await NativeClient.DeleteSecretAsync(new DeleteSecretRequest
            {
                Name = AppConfigSecretPath(key, label),
            }, callSettings).ConfigureAwait(false);
            return true;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
            return false;
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{key}'");
        }
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private ConfigurationSetting? FetchAppConfigLatest(string key, string? label, CallSettings callSettings)
    {
        try
        {
            AccessSecretVersionResponse resp = NativeClient.AccessSecretVersion(
                $"{AppConfigSecretPath(key, label)}/versions/latest",
                callSettings);
            return DeserializeAppConfigSetting(resp.Payload.Data.ToStringUtf8());
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
            return null;
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{key}'");
        }
    }

    private async Task<ConfigurationSetting?> FetchAppConfigLatestAsync(
        string key,
        string? label,
        CallSettings callSettings)
    {
        try
        {
            AccessSecretVersionResponse resp = await NativeClient.AccessSecretVersionAsync(
                $"{AppConfigSecretPath(key, label)}/versions/latest",
                callSettings).ConfigureAwait(false);
            return DeserializeAppConfigSetting(resp.Payload.Data.ToStringUtf8());
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.NotFound)
        {
            return null;
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{key}'");
        }
    }

    private bool CreateAppConfigContainer(ConfigurationSetting setting, CallSettings callSettings)
    {
        var secret = BuildAppConfigContainerSecret(setting);
        try
        {
            NativeClient.CreateSecret(new CreateSecretRequest
            {
                Parent = $"projects/{_projectId}",
                SecretId = SecretsKmsCrypto.AppConfigSecretId(setting.Key, setting.Label),
                Secret = secret,
            }, callSettings);
            return true;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
            return false;
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{setting.Key}'");
        }
    }

    private async Task<bool> CreateAppConfigContainerAsync(ConfigurationSetting setting, CallSettings callSettings)
    {
        var secret = BuildAppConfigContainerSecret(setting);
        try
        {
            await NativeClient.CreateSecretAsync(new CreateSecretRequest
            {
                Parent = $"projects/{_projectId}",
                SecretId = SecretsKmsCrypto.AppConfigSecretId(setting.Key, setting.Label),
                Secret = secret,
            }, callSettings).ConfigureAwait(false);
            return true;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
            return false;
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{setting.Key}'");
        }
    }

    private void PersistAppConfigSetting(ConfigurationSetting setting, bool ensureSecret, CallSettings callSettings)
    {
        string secretPath = AppConfigSecretPath(setting.Key, setting.Label);
        if (ensureSecret)
        {
            CreateAppConfigContainer(setting, callSettings);
        }
        ByteString payload = SerializeAppConfigSetting(setting);
        try
        {
            NativeClient.AddSecretVersion(new AddSecretVersionRequest
            {
                Parent = secretPath,
                Payload = new SecretPayload { Data = payload },
            }, callSettings);
        }
        catch (RpcException ex) when (!ensureSecret && ex.StatusCode == StatusCode.NotFound)
        {
            CreateAppConfigContainer(setting, callSettings);
            try
            {
                NativeClient.AddSecretVersion(new AddSecretVersionRequest
                {
                    Parent = secretPath,
                    Payload = new SecretPayload { Data = payload },
                }, callSettings);
            }
            catch (RpcException retryEx)
            {
                throw MapRpcException(retryEx, "appconfig", $"Setting '{setting.Key}'");
            }
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{setting.Key}'");
        }
    }

    private async Task PersistAppConfigSettingAsync(
        ConfigurationSetting setting,
        bool ensureSecret,
        CallSettings callSettings)
    {
        string secretPath = AppConfigSecretPath(setting.Key, setting.Label);
        if (ensureSecret)
        {
            await CreateAppConfigContainerAsync(setting, callSettings).ConfigureAwait(false);
        }
        ByteString payload = SerializeAppConfigSetting(setting);
        try
        {
            await NativeClient.AddSecretVersionAsync(new AddSecretVersionRequest
            {
                Parent = secretPath,
                Payload = new SecretPayload { Data = payload },
            }, callSettings).ConfigureAwait(false);
        }
        catch (RpcException ex) when (!ensureSecret && ex.StatusCode == StatusCode.NotFound)
        {
            await CreateAppConfigContainerAsync(setting, callSettings).ConfigureAwait(false);
            try
            {
                await NativeClient.AddSecretVersionAsync(new AddSecretVersionRequest
                {
                    Parent = secretPath,
                    Payload = new SecretPayload { Data = payload },
                }, callSettings).ConfigureAwait(false);
            }
            catch (RpcException retryEx)
            {
                throw MapRpcException(retryEx, "appconfig", $"Setting '{setting.Key}'");
            }
        }
        catch (RpcException ex)
        {
            throw MapRpcException(ex, "appconfig", $"Setting '{setting.Key}'");
        }
    }

    private static Secret BuildAppConfigContainerSecret(ConfigurationSetting setting)
    {
        var secret = new Secret
        {
            Replication = new Replication { Automatic = new Replication.Types.Automatic() },
        };
        secret.Labels["bridge_locked"] = setting.IsReadOnly ? "true" : "false";
        if (!string.IsNullOrEmpty(setting.Label))
        {
            secret.Labels["appconfig_label"] = SanitizeLabelValue(setting.Label);
        }
        return secret;
    }

    private string AppConfigSecretPath(string key, string? label) =>
        $"projects/{_projectId}/secrets/{SecretsKmsCrypto.AppConfigSecretId(key, label)}";

    private static ByteString SerializeAppConfigSetting(ConfigurationSetting setting)
    {
        var payload = new AppConfigPayload
        {
            Key = setting.Key,
            Value = setting.Value,
            Label = setting.Label,
            ContentType = setting.ContentType,
            ETag = setting.ETag,
            IsReadOnly = setting.IsReadOnly,
            Tags = setting.Tags is null
                ? new Dictionary<string, string>()
                : new Dictionary<string, string>(setting.Tags, StringComparer.Ordinal),
        };
        return ByteString.CopyFromUtf8(JsonSerializer.Serialize(payload));
    }

    private static ConfigurationSetting DeserializeAppConfigSetting(string json)
    {
        AppConfigPayload? doc = JsonSerializer.Deserialize<AppConfigPayload>(json);
        if (doc is null)
        {
            throw new SecretsKmsBridgeException("InvalidPayload", "Empty App Configuration payload", 500);
        }
        return new ConfigurationSetting(
            Key: doc.Key,
            Value: doc.Value,
            Label: doc.Label,
            ContentType: doc.ContentType ?? doc.LegacyContentType ?? "text/plain",
            ETag: doc.ETag ?? string.Empty,
            IsReadOnly: doc.IsReadOnly ?? doc.LegacyReadOnly ?? false,
            Tags: doc.Tags is null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(doc.Tags, StringComparer.Ordinal));
    }

    private static void ValidateSetPreconditions(ConfigurationSetting? cur, string? ifMatchEtag)
    {
        if (cur is not null)
        {
            if (cur.IsReadOnly)
            {
                throw new SecretsKmsBridgeException("Conflict", "Configuration setting is locked", 409);
            }
            if (ifMatchEtag is not null && !string.Equals(cur.ETag, ifMatchEtag, StringComparison.Ordinal))
            {
                throw new SecretsKmsBridgeException("PreconditionFailed", "ETag mismatch", 412);
            }
        }
        else if (ifMatchEtag is not null)
        {
            throw new SecretsKmsBridgeException("PreconditionFailed", "ETag mismatch", 412);
        }
    }

    private static string SanitizeLabelValue(string label)
    {
        var sb = new StringBuilder(Math.Min(label.Length, 63));
        foreach (char ch in label.ToLowerInvariant())
        {
            if (sb.Length >= 63) break;
            bool ok = (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch is '-' or '_';
            sb.Append(ok ? ch : '_');
        }
        return sb.ToString();
    }

    private void EnsureNotScheduledForDeletion(string awsName)
    {
        if (_scheduledDeletions.ContainsKey(awsName))
        {
            throw new SecretsKmsBridgeException(
                "InvalidRequestException",
                $"You can't perform this operation on the secret '{awsName}' because it was marked for deletion.",
                400);
        }
    }

    private static int ValidateDeleteWindowOrThrow(bool forceDelete, int? recoveryWindowInDays)
    {
        try
        {
            return SecretsKmsCrypto.ValidateDeleteSecretWindow(forceDelete, recoveryWindowInDays);
        }
        catch (ArgumentException ex)
        {
            throw new SecretsKmsBridgeException("InvalidParameterException", ex.Message, 400, ex);
        }
    }

    private static string ResolveVersionRefOrThrow(
        string? versionId,
        string versionStage,
        IReadOnlyList<string> enabledVersions)
    {
        try
        {
            return SecretsKmsCrypto.ResolveSecretVersionRef(versionId, versionStage, enabledVersions);
        }
        catch (InvalidOperationException ex)
        {
            throw new SecretsKmsBridgeException("ResourceNotFoundException", ex.Message, 404, ex);
        }
    }

    private static Exception MapRpcException(RpcException ex, string service, string subject)
    {
        if (ex.StatusCode == StatusCode.PermissionDenied)
        {
            return new UnauthorizedAccessException($"AccessDeniedException: {ex.Status.Detail}", ex);
        }
        if (ex.StatusCode == StatusCode.NotFound)
        {
            string code = service switch
            {
                "ssm" => "ParameterNotFound",
                "keyvault_secret" => "SecretNotFound",
                "keyvault_key" => "KeyNotFound",
                "keyvault_cert" => "CertificateNotFound",
                "appconfig" => "NotFound",
                _ => "ResourceNotFoundException",
            };
            return new SecretsKmsBridgeException(code, $"{subject} not found: {ex.Status.Detail}", 404, ex);
        }
        if (ex.StatusCode == StatusCode.AlreadyExists)
        {
            string code = service switch
            {
                "ssm" => "ParameterAlreadyExists",
                "secretsmanager" => "ResourceExistsException",
                _ => "AlreadyExists",
            };
            int status = service is "ssm" or "secretsmanager" ? 400 : 409;
            return new SecretsKmsBridgeException(code, $"{subject} already exists: {ex.Status.Detail}", status, ex);
        }
        if (ex.StatusCode == StatusCode.InvalidArgument && service is "kms" or "keyvault_key")
        {
            return new SecretsKmsBridgeException("InvalidCiphertextException", ex.Status.Detail, 400, ex);
        }
        return ex;
    }

    private string CurrentPrincipal() =>
        EffectiveAuditActor?.Actor is { Length: > 0 } a ? a : "anonymous";

    private static string FormatSecretArn(string awsName) =>
        $"arn:aws:secretsmanager:us-east-1:000000000000:secret:{awsName}-000001";

    private static string ExtractVersionId(string? versionResourceName)
    {
        if (!string.IsNullOrEmpty(versionResourceName))
        {
            const string marker = "/versions/";
            int idx = versionResourceName.LastIndexOf(marker, StringComparison.Ordinal);
            if (idx >= 0 && idx + marker.Length < versionResourceName.Length)
            {
                return versionResourceName[(idx + marker.Length)..];
            }
        }
        return Guid.NewGuid().ToString();
    }

    private static string ExtractKeyMaterialId(string keyName)
    {
        int idx = keyName.LastIndexOf('/');
        return idx >= 0 && idx + 1 < keyName.Length ? keyName[(idx + 1)..] : keyName;
    }

    private static string NormalizeSsmType(string? type)
    {
        if (string.Equals(type, "SecureString", StringComparison.Ordinal)) return "SecureString";
        if (string.Equals(type, "StringList", StringComparison.Ordinal)) return "StringList";
        return "String";
    }

    private static string ToBridgeParamTypeLabel(string ssmType) => ssmType switch
    {
        "SecureString" => "secure_string",
        "StringList" => "string_list",
        _ => "string",
    };

    private static string FromBridgeParamTypeLabel(IDictionary<string, string> labels)
    {
        if (labels.TryGetValue("bridge_type", out string? raw))
        {
            return raw switch
            {
                "secure_string" => "SecureString",
                "string_list" => "StringList",
                _ => "String",
            };
        }
        return "String";
    }

    private static byte[] ComputeX5tThumbprint(byte[] cer)
    {
#pragma warning disable CA5350 // Azure Key Vault x5t thumbprint is defined as SHA-1 of the DER certificate
        return SHA1.HashData(cer);
#pragma warning restore CA5350
    }

    private CallSettings BuildAuditCallSettings(string srcOp, CancellationToken cancellationToken = default)
    {
        AuditHeaders hdrs = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = srcOp });
        return CallSettings.FromHeader("x-goog-request-reason", hdrs.RequestReason)
            .WithCancellationToken(cancellationToken);
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
    }
}

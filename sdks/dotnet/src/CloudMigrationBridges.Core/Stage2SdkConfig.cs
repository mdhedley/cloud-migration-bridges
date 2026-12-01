#nullable enable

using System.Text.Json;
using System.Text.Json.Serialization;

namespace CloudMigrationBridges.Core;

public sealed record Stage2SdkConfig
{
    [JsonPropertyName("bridge_slug")]
    public string BridgeSlug { get; init; } = "";

    [JsonPropertyName("project_id")]
    public string ProjectId { get; init; } = "";

    [JsonPropertyName("region")]
    public string Region { get; init; } = "us-central1";

    [JsonPropertyName("name_prefix")]
    public string NamePrefix { get; init; } = "";

    [JsonPropertyName("backend_profile")]
    public string BackendProfile { get; init; } = "";

    [JsonPropertyName("schema_mode")]
    public string SchemaMode { get; init; } = "BILINGUAL_NATIVE";

    [JsonPropertyName("auth_mode")]
    public string AuthMode { get; init; } = "FEDERATED_PRINCIPAL";

    [JsonPropertyName("audit_profile")]
    public string AuditProfile { get; init; } = "mutations_and_denials";

    [JsonPropertyName("audit_schema_version")]
    public string AuditSchemaVersion { get; init; } = "bridge.audit.v1";

    [JsonPropertyName("audit_log_raw_keys")]
    public bool AuditLogRawKeys { get; init; }

    [JsonPropertyName("auto_provision_dev")]
    public bool AutoProvisionDev { get; init; }

    [JsonPropertyName("immutable_audit_retention_days")]
    public int ImmutableAuditRetentionDays { get; init; } = 365;

    [JsonPropertyName("workload_sa_email")]
    public string WorkloadSaEmail { get; init; } = "";

    [JsonPropertyName("workforce_identity_pool_id")]
    public string WorkforceIdentityPoolId { get; init; } = "";

    [JsonPropertyName("workload_identity_pool_id")]
    public string WorkloadIdentityPoolId { get; init; } = "";

    [JsonPropertyName("workforce_principal_set")]
    public string WorkforcePrincipalSet { get; init; } = "";

    [JsonPropertyName("oidc_jwks_uri")]
    public string OidcJwksUri { get; init; } = "";

    [JsonPropertyName("oidc_issuer")]
    public string OidcIssuer { get; init; } = "";

    [JsonPropertyName("sts_session_kms_key_id")]
    public string StsSessionKmsKeyId { get; init; } = "";

    [JsonPropertyName("direct_path_enabled")]
    public bool DirectPathEnabled { get; init; }

    [JsonPropertyName("gcp_resource_ids")]
    public Dictionary<string, string> GcpResourceIds { get; init; } = new();

    [JsonPropertyName("labels")]
    public Dictionary<string, string> Labels { get; init; } = new();

    [JsonPropertyName("extra")]
    public Dictionary<string, JsonElement> Extra { get; init; } = new();

    public static Stage2SdkConfig FromJson(string json)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(json);
        return JsonSerializer.Deserialize<Stage2SdkConfig>(json)
            ?? throw new InvalidOperationException("Failed to deserialize Stage2SdkConfig JSON.");
    }

    public static Stage2SdkConfig FromJsonFile(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        return FromJson(File.ReadAllText(path));
    }

    public static Stage2SdkConfig FromEnv(IReadOnlyDictionary<string, string?>? env = null)
    {
        var rawJson = GetEnv(env, "STAGE2_SDK_CONFIG_JSON");
        if (!string.IsNullOrWhiteSpace(rawJson))
        {
            return FromJson(rawJson);
        }

        return new Stage2SdkConfig
        {
            BridgeSlug = GetEnv(env, "BRIDGE_SLUG") ?? "",
            ProjectId = GetEnv(env, "GCP_PROJECT_ID") ?? "",
            Region = GetEnv(env, "GCP_REGION") ?? "us-central1",
            NamePrefix = GetEnv(env, "NAME_PREFIX") ?? "",
            BackendProfile = GetEnv(env, "BACKEND_PROFILE") ?? "",
            SchemaMode = GetEnv(env, "SCHEMA_MODE") ?? "BILINGUAL_NATIVE",
            AuthMode = GetEnv(env, "AUTH_MODE") ?? "FEDERATED_PRINCIPAL",
            AuditProfile = GetEnv(env, "AUDIT_PROFILE") ?? "mutations_and_denials",
            AuditSchemaVersion = GetEnv(env, "AUDIT_SCHEMA_VERSION") ?? "bridge.audit.v1",
            AuditLogRawKeys = ParseBool(GetEnv(env, "AUDIT_LOG_RAW_KEYS")),
            AutoProvisionDev = ParseBool(GetEnv(env, "AUTO_PROVISION_DEV")),
            ImmutableAuditRetentionDays = ParseInt(GetEnv(env, "IMMUTABLE_AUDIT_RETENTION_DAYS"), 365),
            WorkloadSaEmail = GetEnv(env, "WORKLOAD_SA_EMAIL") ?? "",
            WorkforceIdentityPoolId = GetEnv(env, "WORKFORCE_IDENTITY_POOL_ID") ?? "",
            WorkloadIdentityPoolId = GetEnv(env, "WORKLOAD_IDENTITY_POOL_ID") ?? "",
            WorkforcePrincipalSet = GetEnv(env, "WORKFORCE_PRINCIPAL_SET") ?? "",
            OidcJwksUri = GetEnv(env, "OIDC_JWKS_URI") ?? "",
            OidcIssuer = GetEnv(env, "OIDC_ISSUER") ?? "",
            StsSessionKmsKeyId = GetEnv(env, "STS_SESSION_KMS_KEY_ID") ?? "",
            DirectPathEnabled = ParseBool(GetEnv(env, "DIRECT_PATH_ENABLED")),
        };
    }

    private static string? GetEnv(IReadOnlyDictionary<string, string?>? env, string key)
    {
        if (env is not null)
        {
            return env.TryGetValue(key, out var val) ? val : null;
        }
        return Environment.GetEnvironmentVariable(key);
    }

    private static bool ParseBool(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return false;
        }
        var norm = raw.Trim().ToLowerInvariant();
        return norm is "1" or "true" or "yes" or "on";
    }

    private static int ParseInt(string? raw, int fallback)
    {
        return int.TryParse(raw, out var parsed) ? parsed : fallback;
    }
}

public sealed class Stage2Envelope<TNative> : BridgeClient<TNative> where TNative : class
{
    public Stage2SdkConfig Config { get; }

    public Stage2Envelope(
        TNative nativeClient,
        Stage2SdkConfig? config = null,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
        : base(
            nativeClient,
            schemaMode ?? SchemaModeExtensions.ParseSchemaMode((config ?? new Stage2SdkConfig()).SchemaMode),
            boundAuditActor)
    {
        Config = config ?? new Stage2SdkConfig();
    }

    public new Stage2Envelope<TNative> ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new Stage2Envelope<TNative>(NativeClient, Config, SchemaMode, actor);
    }

    public TResult Invoke<TResult>(
        string operation,
        Func<TNative, AuditHeaders, TResult> handler,
        string traceId = "")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(operation);
        ArgumentNullException.ThrowIfNull(handler);

        var headers = BuildAuditHeaders(new AuditHeaderOptions
        {
            SrcOp = operation,
            TraceId = traceId,
        });
        return handler(NativeClient, headers);
    }
}

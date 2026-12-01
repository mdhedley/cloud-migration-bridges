using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace CloudMigrationBridges.Core;

public sealed record DelegationHop
{
    [JsonPropertyName("principalSubject")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? PrincipalSubject { get; init; }

    [JsonPropertyName("serviceAccountEmail")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ServiceAccountEmail { get; init; }
}

public sealed record SourcePrincipal
{
    [JsonPropertyName("cloud")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Cloud { get; init; }

    [JsonPropertyName("arn")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Arn { get; init; }

    [JsonPropertyName("accessKeyId")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? AccessKeyId { get; init; }

    [JsonPropertyName("oid")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Oid { get; init; }

    [JsonPropertyName("federatedSubject")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? FederatedSubject { get; init; }

    [JsonPropertyName("tenantId")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TenantId { get; init; }
}

public sealed record GCPIdentity
{
    [JsonPropertyName("type")]
    public string Type { get; init; } = GCPIdentityType.None.ToWireValue();

    [JsonPropertyName("principal")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Principal { get; init; }

    [JsonPropertyName("delegationInfo")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public IReadOnlyList<DelegationHop>? DelegationInfo { get; init; }
}

public sealed record SourceOperation
{
    [JsonPropertyName("service")]
    public required string Service { get; init; }

    [JsonPropertyName("action")]
    public required string Action { get; init; }

    [JsonPropertyName("resource")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Resource { get; init; }

    [JsonPropertyName("keyHash")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? KeyHash { get; init; }

    [JsonPropertyName("rawKey")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? RawKey { get; init; }
}

public sealed record GCPTarget
{
    [JsonPropertyName("service")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Service { get; init; }

    [JsonPropertyName("resource")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Resource { get; init; }

    [JsonIgnore]
    public bool IsEmpty => string.IsNullOrEmpty(Service) && string.IsNullOrEmpty(Resource);
}

public sealed record AuditRecord
{
    public const string SchemaVersionV1 = "bridge.audit.v1";

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    };

    [JsonPropertyName("schemaVersion")]
    public string SchemaVersion { get; init; } = SchemaVersionV1;

    [JsonPropertyName("timestamp")]
    public string Timestamp { get; init; } = "";

    [JsonPropertyName("severity")]
    public string Severity { get; init; } = "NOTICE";

    [JsonPropertyName("decision")]
    public string Decision { get; init; } = AuditDecision.Allow.ToWireValue();

    [JsonPropertyName("category")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Category { get; init; }

    [JsonPropertyName("authMode")]
    public string AuthMode { get; init; } = Core.AuthMode.FederatedPrincipal.ToWireValue();

    [JsonPropertyName("actorVerified")]
    public bool ActorVerified { get; init; }

    [JsonPropertyName("sourcePrincipal")]
    public SourcePrincipal SourcePrincipal { get; init; } = new();

    [JsonPropertyName("gcpIdentity")]
    public GCPIdentity GcpIdentity { get; init; } = new();

    [JsonPropertyName("sourceOperation")]
    public required SourceOperation SourceOperation { get; init; }

    [JsonPropertyName("gcpTarget")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public GCPTarget? GcpTarget { get; init; }

    [JsonPropertyName("traceId")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? TraceId { get; init; }

    [JsonPropertyName("reason")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? Reason { get; init; }

    [JsonPropertyName("errorCode")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public string? ErrorCode { get; init; }

    [JsonPropertyName("cacheHit")]
    [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public bool? CacheHit { get; init; }

    public string ToJson() => JsonSerializer.Serialize(this, JsonOptions);

    public static AuditRecord Build(
        SourceOperation sourceOperation,
        AuditDecision decision = AuditDecision.Allow,
        OperationCategory? category = null,
        AuthMode authMode = Core.AuthMode.FederatedPrincipal,
        bool actorVerified = false,
        SourcePrincipal? sourcePrincipal = null,
        GCPIdentity? gcpIdentity = null,
        GCPTarget? gcpTarget = null,
        string? traceId = null,
        string? reason = null,
        string? errorCode = null,
        bool cacheHit = false,
        string? severity = null,
        string? timestamp = null,
        byte[]? salt = null,
        bool logRawKeys = false)
    {
        ArgumentNullException.ThrowIfNull(sourceOperation);
        var ts = string.IsNullOrEmpty(timestamp) ? DateTimeOffset.UtcNow.ToString("O") : timestamp;
        var resolvedCategory = category;
        string resolvedSeverity;
        if (decision == AuditDecision.Deny)
        {
            resolvedSeverity = "WARNING";
            resolvedCategory ??= OperationCategory.Deny;
        }
        else
        {
            resolvedSeverity = string.IsNullOrEmpty(severity) ? "NOTICE" : severity;
        }

        var op = NormalizeSourceOperation(sourceOperation, salt, logRawKeys);
        var normalizedPrincipal = NormalizeSourcePrincipal(sourcePrincipal);
        var normalizedIdentity = NormalizeGcpIdentity(gcpIdentity);
        var normalizedTarget = NormalizeGcpTarget(gcpTarget);

        return new AuditRecord
        {
            SchemaVersion = SchemaVersionV1,
            Timestamp = ts,
            Severity = resolvedSeverity,
            Decision = decision.ToWireValue(),
            Category = resolvedCategory?.ToWireValue(),
            AuthMode = authMode.ToWireValue(),
            ActorVerified = actorVerified,
            SourcePrincipal = normalizedPrincipal,
            GcpIdentity = normalizedIdentity,
            SourceOperation = op,
            GcpTarget = normalizedTarget,
            TraceId = NullIfEmpty(traceId),
            Reason = NullIfEmpty(reason),
            ErrorCode = NullIfEmpty(errorCode),
            CacheHit = cacheHit ? true : null,
        };
    }

    public static AuditRecord Build(
        SourceOperation sourceOperation,
        string? salt,
        AuditDecision decision = AuditDecision.Allow,
        OperationCategory? category = null,
        AuthMode authMode = Core.AuthMode.FederatedPrincipal,
        bool actorVerified = false,
        SourcePrincipal? sourcePrincipal = null,
        GCPIdentity? gcpIdentity = null,
        GCPTarget? gcpTarget = null,
        string? traceId = null,
        string? reason = null,
        string? errorCode = null,
        bool cacheHit = false,
        string? severity = null,
        string? timestamp = null,
        bool logRawKeys = false) =>
        Build(
            sourceOperation: sourceOperation,
            decision: decision,
            category: category,
            authMode: authMode,
            actorVerified: actorVerified,
            sourcePrincipal: sourcePrincipal,
            gcpIdentity: gcpIdentity,
            gcpTarget: gcpTarget,
            traceId: traceId,
            reason: reason,
            errorCode: errorCode,
            cacheHit: cacheHit,
            severity: severity,
            timestamp: timestamp,
            salt: salt is null ? null : Encoding.UTF8.GetBytes(salt),
            logRawKeys: logRawKeys);

    private static string? NullIfEmpty(string? s) => string.IsNullOrEmpty(s) ? null : s;

    private static SourcePrincipal NormalizeSourcePrincipal(SourcePrincipal? sp) => sp is null
        ? new SourcePrincipal()
        : new SourcePrincipal
        {
            Cloud = NullIfEmpty(sp.Cloud),
            Arn = NullIfEmpty(sp.Arn),
            AccessKeyId = NullIfEmpty(sp.AccessKeyId),
            Oid = NullIfEmpty(sp.Oid),
            FederatedSubject = NullIfEmpty(sp.FederatedSubject),
            TenantId = NullIfEmpty(sp.TenantId),
        };

    private static GCPIdentity NormalizeGcpIdentity(GCPIdentity? id)
    {
        if (id is null) return new GCPIdentity();
        var hops = id.DelegationInfo is { Count: > 0 }
            ? id.DelegationInfo.Select(h => new DelegationHop
            {
                PrincipalSubject = NullIfEmpty(h.PrincipalSubject),
                ServiceAccountEmail = NullIfEmpty(h.ServiceAccountEmail),
            }).ToArray()
            : null;
        return new GCPIdentity
        {
            Type = string.IsNullOrEmpty(id.Type) ? GCPIdentityType.None.ToWireValue() : id.Type,
            Principal = NullIfEmpty(id.Principal),
            DelegationInfo = hops,
        };
    }

    private static SourceOperation NormalizeSourceOperation(
        SourceOperation op,
        byte[]? salt,
        bool logRawKeys)
    {
        var keyHash = NullIfEmpty(op.KeyHash);
        var rawKey = NullIfEmpty(op.RawKey);
        if (rawKey is not null)
        {
            keyHash ??= AuditSanitizer.ComputeKeyHash(rawKey, salt);
            if (!logRawKeys)
            {
                rawKey = null;
            }
        }
        return new SourceOperation
        {
            Service = op.Service,
            Action = op.Action,
            Resource = NullIfEmpty(op.Resource),
            KeyHash = keyHash,
            RawKey = rawKey,
        };
    }

    private static GCPTarget? NormalizeGcpTarget(GCPTarget? target)
    {
        if (target is null || target.IsEmpty) return null;
        return new GCPTarget
        {
            Service = NullIfEmpty(target.Service),
            Resource = NullIfEmpty(target.Resource),
        };
    }
}

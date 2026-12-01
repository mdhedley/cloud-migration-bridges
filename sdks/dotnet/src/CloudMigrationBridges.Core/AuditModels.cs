using System.Text;
using System.Text.Json.Serialization;

namespace CloudMigrationBridges.Core;

public enum AuthMode
{
    FederatedPrincipal,
    VerifiedHmacMapping,
    WorkloadPassthrough,
}

public enum AuditProfile
{
    MutationsAndDenials,
    ComplianceStrict,
    Minimal,
}

public enum AuditDecision
{
    Allow,
    Deny,
}

public enum OperationCategory
{
    DataRead,
    DataWrite,
    AdminRead,
    AdminWrite,
    Auth,
    Deny,
}

public enum GCPIdentityType
{
    WorkforceFederation,
    WorkloadFederation,
    SAImpersonation,
    WorkloadAdc,
    None,
}

public static class AuditEnumExtensions
{
    public static string ToWireValue(this AuthMode mode) => mode switch
    {
        AuthMode.FederatedPrincipal => "FEDERATED_PRINCIPAL",
        AuthMode.VerifiedHmacMapping => "VERIFIED_HMAC_MAPPING",
        AuthMode.WorkloadPassthrough => "WORKLOAD_PASSTHROUGH",
        _ => throw new ArgumentOutOfRangeException(nameof(mode)),
    };

    public static string ToWireValue(this AuditProfile profile) => profile switch
    {
        AuditProfile.MutationsAndDenials => "mutations_and_denials",
        AuditProfile.ComplianceStrict => "compliance_strict",
        AuditProfile.Minimal => "minimal",
        _ => throw new ArgumentOutOfRangeException(nameof(profile)),
    };

    public static AuditProfile ParseAuditProfile(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return AuditProfile.MutationsAndDenials;
        }
        return raw.Trim().ToLowerInvariant() switch
        {
            "mutations_and_denials" => AuditProfile.MutationsAndDenials,
            "compliance_strict" => AuditProfile.ComplianceStrict,
            "minimal" => AuditProfile.Minimal,
            _ => throw new ArgumentException($"invalid AUDIT_PROFILE \"{raw}\"", nameof(raw)),
        };
    }

    public static string ToWireValue(this AuditDecision decision) => decision switch
    {
        AuditDecision.Allow => "ALLOW",
        AuditDecision.Deny => "DENY",
        _ => throw new ArgumentOutOfRangeException(nameof(decision)),
    };

    public static AuditDecision ParseAuditDecision(string raw) => raw.Trim().ToUpperInvariant() switch
    {
        "ALLOW" => AuditDecision.Allow,
        "DENY" => AuditDecision.Deny,
        _ => throw new ArgumentException($"invalid AuditDecision \"{raw}\"", nameof(raw)),
    };

    public static string ToWireValue(this OperationCategory category) => category switch
    {
        OperationCategory.DataRead => "DATA_READ",
        OperationCategory.DataWrite => "DATA_WRITE",
        OperationCategory.AdminRead => "ADMIN_READ",
        OperationCategory.AdminWrite => "ADMIN_WRITE",
        OperationCategory.Auth => "AUTH",
        OperationCategory.Deny => "DENY",
        _ => throw new ArgumentOutOfRangeException(nameof(category)),
    };

    public static OperationCategory ParseOperationCategory(string raw) => raw.Trim().ToUpperInvariant() switch
    {
        "DATA_READ" => OperationCategory.DataRead,
        "DATA_WRITE" => OperationCategory.DataWrite,
        "ADMIN_READ" => OperationCategory.AdminRead,
        "ADMIN_WRITE" => OperationCategory.AdminWrite,
        "AUTH" => OperationCategory.Auth,
        "DENY" => OperationCategory.Deny,
        _ => throw new ArgumentException($"invalid OperationCategory \"{raw}\"", nameof(raw)),
    };

    public static string ToWireValue(this GCPIdentityType type) => type switch
    {
        GCPIdentityType.WorkforceFederation => "WORKFORCE_FEDERATION",
        GCPIdentityType.WorkloadFederation => "WORKLOAD_FEDERATION",
        GCPIdentityType.SAImpersonation => "SA_IMPERSONATION",
        GCPIdentityType.WorkloadAdc => "WORKLOAD_ADC",
        GCPIdentityType.None => "NONE",
        _ => throw new ArgumentOutOfRangeException(nameof(type)),
    };
}

/// <summary>
/// Immutable per-request caller identity.
/// <see cref="OidcToken"/> is strictly secret: ignored in JSON and redacted in ToString().
/// </summary>
public sealed record AuditActor
{
    public string Actor { get; init; } = "";
    public string Oid { get; init; } = "";
    public string Reason { get; init; } = "";

    [JsonIgnore]
    public string OidcToken { get; init; } = "";

    public string Tenant { get; init; } = "";
    public string SrcOp { get; init; } = "";
    public string TraceId { get; init; } = "";
    public AuthMode AuthMode { get; init; } = AuthMode.FederatedPrincipal;
    public bool ActorVerified { get; init; }
    public string Cloud { get; init; } = "";
    public string Arn { get; init; } = "";
    public string AccessKeyId { get; init; } = "";

    private bool PrintMembers(StringBuilder builder)
    {
        var redacted = string.IsNullOrEmpty(OidcToken) ? "" : "[REDACTED]";
        builder.Append($"Actor = {Actor}, Oid = {Oid}, Reason = {Reason}, OidcToken = {redacted}, ");
        builder.Append($"Tenant = {Tenant}, SrcOp = {SrcOp}, TraceId = {TraceId}, AuthMode = {AuthMode}, ");
        builder.Append($"ActorVerified = {ActorVerified}, Cloud = {Cloud}, Arn = {Arn}, AccessKeyId = {AccessKeyId}");
        return true;
    }
}

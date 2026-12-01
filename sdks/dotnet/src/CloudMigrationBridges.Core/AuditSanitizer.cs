using System.Security.Cryptography;
using System.Text;

namespace CloudMigrationBridges.Core;

public sealed record GCSAuditInfo(
    string Actor = "",
    string Oid = "",
    string SrcOp = "",
    string Tenant = "");

public sealed record SpannerTagInfo(
    string Actor = "",
    string Operation = "",
    string TraceId = "",
    string Table = "",
    string Collection = "");

public sealed record AuditHeaderOptions
{
    public AuditActor? Actor { get; init; }
    public string SrcOp { get; init; } = "";
    public string GcsSrcOp { get; init; } = "";
    public string TraceId { get; init; } = "";
    public string Table { get; init; } = "";
    public string Collection { get; init; } = "";
    public int MaxReasonLen { get; init; } = AuditSanitizer.DefaultMaxRequestReasonLen;
}

public sealed record AuditHeaders(
    string RequestReason,
    IReadOnlyDictionary<string, string> GcsHeaders,
    string SpannerRequestTag,
    IReadOnlyDictionary<string, string> PubSubAttributes,
    string TraceId)
{
    public Dictionary<string, string> ToHttpHeaders(bool includeGcs = false)
    {
        var output = new Dictionary<string, string>(StringComparer.Ordinal);
        if (!string.IsNullOrEmpty(RequestReason))
        {
            output[AuditSanitizer.HeaderRequestReason] = RequestReason;
        }
        if (includeGcs)
        {
            foreach (var (k, v) in GcsHeaders)
            {
                output[k] = v;
            }
        }
        return output;
    }

    public Dictionary<string, string> ToGrpcMetadata(bool includeGcs = false)
    {
        var output = new Dictionary<string, string>(StringComparer.Ordinal);
        if (!string.IsNullOrEmpty(RequestReason))
        {
            output[AuditSanitizer.MetadataRequestReason] = RequestReason;
        }
        if (includeGcs)
        {
            foreach (var (k, v) in GcsHeaders)
            {
                output[k] = v;
            }
        }
        return output;
    }
}

public static class AuditSanitizer
{
    public const int DefaultMaxRequestReasonLen = 256;
    public const int HardMaxRequestReasonLen = 512;
    public const int MaxGcsCustomAuditValueLen = 256;
    public const int MaxSpannerRequestTagLen = 256;
    public const int MaxPubSubAuditAttrLen = 256;

    public const string HeaderRequestReason = "X-Goog-Request-Reason";
    public const string MetadataRequestReason = "x-goog-request-reason";

    public const string HeaderGcsAuditActor = "x-goog-custom-audit-actor";
    public const string HeaderGcsAuditOid = "x-goog-custom-audit-oid";
    public const string HeaderGcsAuditSrcOp = "x-goog-custom-audit-src-op";
    public const string HeaderGcsAuditTenant = "x-goog-custom-audit-tenant";

    public const string AttrCeActorSubject = "ce-actorsubject";
    public const string AttrBridgeAuditActor = SchemaModeExtensions.MetaHeaderAuditActor;

    public static string SanitizeHeaderValue(string? s, int maxLen = 0)
    {
        if (string.IsNullOrEmpty(s))
        {
            return "";
        }
        var sb = new StringBuilder(s.Length);
        foreach (var c in s)
        {
            if (c >= 0x20 && c <= 0x7E)
            {
                sb.Append(c);
            }
        }
        var output = sb.ToString().Trim(' ');
        if (maxLen > 0 && output.Length > maxLen)
        {
            output = output[..maxLen].TrimEnd(' ');
        }
        return output;
    }

    public static string SanitizeKVValue(string? s, int maxLen = 0)
    {
        if (string.IsNullOrEmpty(s))
        {
            return "";
        }
        var sb = new StringBuilder(s.Length);
        foreach (var c in s)
        {
            if (c < 0x20 || c >= 0x7F)
            {
                continue;
            }
            sb.Append(c is ';' or '=' or ' ' ? '_' : c);
        }
        var output = sb.ToString();
        if (maxLen > 0 && output.Length > maxLen)
        {
            output = output[..maxLen];
        }
        return output;
    }

    public static string FormatWorkforcePrincipal(string? workforcePoolId, string? subject)
    {
        var pool = (workforcePoolId ?? "").Trim().Trim('/');
        var sub = SanitizeHeaderValue(subject, 256);
        if (pool.Length == 0 || sub.Length == 0) return "";
        if (pool.StartsWith("principal://", StringComparison.Ordinal))
        {
            return pool.Contains("/subject/", StringComparison.Ordinal) ? pool : $"{pool}/subject/{sub}";
        }
        if (pool.StartsWith("iam.googleapis.com/", StringComparison.Ordinal))
        {
            return $"principal://{pool}/subject/{sub}";
        }
        if (pool.Contains("workforcePools/", StringComparison.Ordinal))
        {
            return $"principal://iam.googleapis.com/{pool}/subject/{sub}";
        }
        return $"principal://iam.googleapis.com/locations/global/workforcePools/{pool}/subject/{sub}";
    }

    public static string FormatWorkloadPrincipal(string? workloadPoolId, string? subject)
    {
        var pool = (workloadPoolId ?? "").Trim().Trim('/');
        var sub = SanitizeHeaderValue(subject, 256);
        if (pool.Length == 0 || sub.Length == 0) return "";
        if (pool.StartsWith("principal://", StringComparison.Ordinal))
        {
            return pool.Contains("/subject/", StringComparison.Ordinal) ? pool : $"{pool}/subject/{sub}";
        }
        if (pool.StartsWith("iam.googleapis.com/", StringComparison.Ordinal))
        {
            return $"principal://{pool}/subject/{sub}";
        }
        return $"principal://iam.googleapis.com/{pool}/subject/{sub}";
    }

    public static string FormatRequestReason(
        string? actor,
        string? srcOp,
        string? traceId,
        int maxLen = DefaultMaxRequestReasonLen)
    {
        var limit = ClampRequestReasonMax(maxLen);
        var cleanActor = SanitizeKVValue(actor, 0);
        var cleanSrc = SanitizeKVValue(srcOp, 0);
        var cleanTrace = SanitizeKVValue(traceId, 0);

        var tracePart = cleanTrace.Length > 0 ? $"trace={cleanTrace}" : "";
        var srcPart = cleanSrc.Length > 0 ? $"src={cleanSrc}" : "";
        var actorPart = cleanActor.Length > 0 ? $"actor={cleanActor}" : "";

        var full = JoinNonEmpty(";", actorPart, srcPart, tracePart);
        if (full.Length <= limit)
        {
            return full;
        }

        if (tracePart.Length > limit)
        {
            return tracePart[..limit];
        }

        var tail = tracePart;
        if (srcPart.Length > 0)
        {
            var candidate = JoinNonEmpty(";", srcPart, tracePart);
            if (candidate.Length <= limit)
            {
                tail = candidate;
            }
            else
            {
                var sepLen = tracePart.Length > 0 ? 1 : 0;
                var availSrc = limit - tracePart.Length - sepLen;
                if (availSrc > "src=".Length)
                {
                    tail = JoinNonEmpty(";", srcPart[..availSrc], tracePart);
                }
            }
        }

        if (actorPart.Length == 0)
        {
            return tail;
        }

        var tailSepLen = tail.Length > 0 ? 1 : 0;
        var availActor = limit - tail.Length - tailSepLen;
        if (availActor <= "actor=".Length)
        {
            return tail;
        }
        return JoinNonEmpty(";", actorPart[..availActor], tail);
    }

    public static Dictionary<string, string> GcsCustomAuditHeaders(GCSAuditInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        var output = new Dictionary<string, string>(4, StringComparer.Ordinal);
        var actor = SanitizeHeaderValue(info.Actor, MaxGcsCustomAuditValueLen);
        if (actor.Length > 0) output[HeaderGcsAuditActor] = actor;
        var oid = SanitizeHeaderValue(info.Oid, MaxGcsCustomAuditValueLen);
        if (oid.Length > 0) output[HeaderGcsAuditOid] = oid;
        var srcOp = SanitizeHeaderValue(info.SrcOp, MaxGcsCustomAuditValueLen);
        if (srcOp.Length > 0) output[HeaderGcsAuditSrcOp] = srcOp;
        var tenant = SanitizeHeaderValue(info.Tenant, MaxGcsCustomAuditValueLen);
        if (tenant.Length > 0) output[HeaderGcsAuditTenant] = tenant;
        return output;
    }

    public static string FormatSpannerRequestTag(
        SpannerTagInfo info,
        int maxLen = MaxSpannerRequestTagLen)
    {
        ArgumentNullException.ThrowIfNull(info);
        var limit = maxLen <= 0 ? MaxSpannerRequestTagLen : maxLen;
        var parts = new List<string>(5);
        var actor = SanitizeKVValue(info.Actor, 0);
        if (actor.Length > 0) parts.Add($"actor={actor}");
        var op = SanitizeKVValue(info.Operation, 0);
        if (op.Length > 0) parts.Add($"op={op}");
        var trace = SanitizeKVValue(info.TraceId, 0);
        if (trace.Length > 0) parts.Add($"trace={trace}");
        var table = SanitizeKVValue(info.Table, 0);
        if (table.Length > 0) parts.Add($"table={table}");
        var coll = SanitizeKVValue(info.Collection, 0);
        if (coll.Length > 0) parts.Add($"coll={coll}");
        var tag = string.Join(';', parts);
        return tag.Length > limit ? tag[..limit] : tag;
    }

    public static Dictionary<string, string> PubSubAuditAttributes(string? actor)
    {
        var clean = SanitizeHeaderValue(actor, MaxPubSubAuditAttrLen);
        if (clean.Length == 0)
        {
            return new Dictionary<string, string>(StringComparer.Ordinal);
        }
        return new Dictionary<string, string>(2, StringComparer.Ordinal)
        {
            [AttrCeActorSubject] = clean,
            [AttrBridgeAuditActor] = clean,
        };
    }

    public static Dictionary<string, string> InjectPubSubAuditAttributes(
        IReadOnlyDictionary<string, string>? attrs,
        string? actor)
    {
        var output = new Dictionary<string, string>(StringComparer.Ordinal);
        if (attrs is not null)
        {
            foreach (var (k, v) in attrs)
            {
                output[k] = v;
            }
        }
        foreach (var (k, v) in PubSubAuditAttributes(actor))
        {
            output[k] = v;
        }
        return output;
    }

    public static string ExtractPubSubActorSubject(IReadOnlyDictionary<string, string>? attrs)
    {
        if (attrs is null || attrs.Count == 0)
        {
            return "";
        }
        if (attrs.TryGetValue(AttrCeActorSubject, out var ce) && !string.IsNullOrWhiteSpace(ce))
        {
            return ce.Trim();
        }
        if (attrs.TryGetValue(AttrBridgeAuditActor, out var br) && !string.IsNullOrWhiteSpace(br))
        {
            return br.Trim();
        }
        return "";
    }

    public static string ComputeKeyHash(string? rawKey, byte[]? salt)
    {
        if (string.IsNullOrEmpty(rawKey))
        {
            return "";
        }
        if (salt is null || salt.Length == 0)
        {
            throw new ArgumentException("keyHash salt must be non-empty", nameof(salt));
        }
        var digest = HMACSHA256.HashData(salt, Encoding.UTF8.GetBytes(rawKey));
        return "sha256:" + Convert.ToHexString(digest).ToLowerInvariant();
    }

    public static string ComputeKeyHash(string? rawKey, string? salt) =>
        ComputeKeyHash(rawKey, salt is null ? null : Encoding.UTF8.GetBytes(salt));

    public static bool ShouldEmitAuditRecord(
        AuditProfile profile,
        AuditDecision decision,
        OperationCategory? category = null,
        bool forceEmit = false,
        double dataReadSampleRate = 0.0,
        Func<double>? randDouble = null)
    {
        if (decision == AuditDecision.Deny) return true;
        if (forceEmit) return true;
        if (profile == AuditProfile.ComplianceStrict) return true;
        if (profile == AuditProfile.Minimal)
        {
            return category is OperationCategory.AdminRead or OperationCategory.AdminWrite;
        }
        if (category == OperationCategory.DataRead)
        {
            if (dataReadSampleRate <= 0.0) return false;
            if (dataReadSampleRate >= 1.0) return true;
            return randDouble is not null && randDouble() < dataReadSampleRate;
        }
        return true;
    }

    public static AuditHeaders BuildAuditHeaders(AuditHeaderOptions? options = null)
    {
        var opts = options ?? new AuditHeaderOptions();
        var eff = opts.Actor ?? new AuditActor();
        var srcOp = !string.IsNullOrEmpty(opts.SrcOp) ? opts.SrcOp : eff.SrcOp;
        var gcsSrcOp = !string.IsNullOrEmpty(opts.GcsSrcOp) ? opts.GcsSrcOp : srcOp;
        var rawTrace = !string.IsNullOrEmpty(opts.TraceId) ? opts.TraceId : eff.TraceId;
        var traceId = TraceContext.NormalizeTraceId(rawTrace);
        if (traceId.Length == 0)
        {
            traceId = SanitizeKVValue(rawTrace, 64);
        }

        return new AuditHeaders(
            RequestReason: FormatRequestReason(eff.Actor, srcOp, traceId, opts.MaxReasonLen),
            GcsHeaders: GcsCustomAuditHeaders(new GCSAuditInfo(eff.Actor, eff.Oid, gcsSrcOp, eff.Tenant)),
            SpannerRequestTag: FormatSpannerRequestTag(
                new SpannerTagInfo(eff.Actor, srcOp, traceId, opts.Table, opts.Collection)),
            PubSubAttributes: PubSubAuditAttributes(eff.Actor),
            TraceId: traceId);
    }

    private static int ClampRequestReasonMax(int maxLen)
    {
        if (maxLen <= 0) return DefaultMaxRequestReasonLen;
        if (maxLen > HardMaxRequestReasonLen) return HardMaxRequestReasonLen;
        return maxLen;
    }

    private static string JoinNonEmpty(string sep, params string[] parts)
    {
        var kept = new List<string>(parts.Length);
        foreach (var p in parts)
        {
            if (!string.IsNullOrEmpty(p)) kept.Add(p);
        }
        return string.Join(sep, kept);
    }
}

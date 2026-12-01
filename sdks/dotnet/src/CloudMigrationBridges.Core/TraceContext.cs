using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace CloudMigrationBridges.Core;

public sealed record TraceContext(string TraceId, string SpanId, byte TraceFlags = 0)
{
    public const string HeaderW3CTraceparent = "traceparent";
    public const string HeaderW3CTracestate = "tracestate";
    public const string HeaderAwsXRayTraceId = "X-Amzn-Trace-Id";
    public const string HeaderAzureDiagnosticId = "Diagnostic-Id";
    public const string HeaderAzureRequestId = "Request-Id";
    public const string HeaderGcpCloudTraceContext = "X-Cloud-Trace-Context";

    private const string ZeroTraceId = "00000000000000000000000000000000";
    private const string ZeroSpanId = "0000000000000000";

    public bool IsValid =>
        TraceId is { Length: 32 } && IsLowerHex(TraceId) && TraceId != ZeroTraceId &&
        SpanId is { Length: 16 } && IsLowerHex(SpanId) && SpanId != ZeroSpanId;

    public bool IsSampled => (TraceFlags & 0x01) != 0;

    public static TraceContext ParseW3CTraceparent(string? raw)
    {
        var s = (raw ?? string.Empty).Trim();
        var parts = s.Split('-');
        if (parts.Length != 4)
        {
            throw new FormatException("traceparent must have 4 dash-separated segments");
        }
        var (ver, tid, sid, flagsHex) = (parts[0], parts[1], parts[2], parts[3]);
        if (ver.Length != 2 || !IsLowerHex(ver) || ver == "ff")
        {
            throw new FormatException($"invalid traceparent version \"{ver}\"");
        }
        if (tid.Length != 32 || !IsLowerHex(tid) || tid == ZeroTraceId)
        {
            throw new FormatException("invalid traceparent trace-id");
        }
        if (sid.Length != 16 || !IsLowerHex(sid) || sid == ZeroSpanId)
        {
            throw new FormatException("invalid traceparent parent-id");
        }
        if (flagsHex.Length != 2 || !IsLowerHex(flagsHex))
        {
            throw new FormatException("invalid traceparent flags");
        }
        var flags = byte.Parse(flagsHex, NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture);
        return new TraceContext(tid, sid, flags);
    }

    public string ToW3CTraceparent()
    {
        EnsureValid();
        return $"00-{TraceId}-{SpanId}-{TraceFlags:x2}";
    }

    public static TraceContext ParseXRayTraceId(string? raw)
    {
        var s = (raw ?? string.Empty).Trim();
        if (s.Length == 0)
        {
            throw new FormatException("empty X-Amzn-Trace-Id");
        }

        var rootVal = "";
        var parentVal = "";
        var sampledVal = "";
        var hasSampled = false;

        foreach (var rawSeg in s.Split(';'))
        {
            var seg = rawSeg.Trim();
            if (seg.Length == 0) continue;
            var eq = seg.IndexOf('=');
            if (eq < 0) continue;
            var k = seg[..eq].Trim();
            var v = seg[(eq + 1)..].Trim();
            if (k.Equals("Root", StringComparison.OrdinalIgnoreCase))
            {
                rootVal = v;
            }
            else if (k.Equals("Parent", StringComparison.OrdinalIgnoreCase))
            {
                parentVal = v;
            }
            else if (k.Equals("Sampled", StringComparison.OrdinalIgnoreCase))
            {
                sampledVal = v;
                hasSampled = true;
            }
        }

        if (rootVal.Length == 0)
        {
            throw new FormatException("X-Amzn-Trace-Id missing Root");
        }
        var rootParts = rootVal.Split('-');
        if (rootParts.Length != 3 || rootParts[0] != "1" || rootParts[1].Length != 8 || rootParts[2].Length != 24)
        {
            throw new FormatException($"invalid X-Ray Root \"{rootVal}\"");
        }
        var tid = (rootParts[1] + rootParts[2]).ToLowerInvariant();
        if (!IsLowerHex(tid) || tid == ZeroTraceId)
        {
            throw new FormatException("invalid or zero X-Ray TraceID");
        }

        string sid;
        if (parentVal.Length > 0)
        {
            var pHex = parentVal.ToLowerInvariant();
            if (pHex.Length != 16 || !IsLowerHex(pHex) || pHex == ZeroSpanId)
            {
                throw new FormatException($"invalid X-Ray Parent \"{parentVal}\"");
            }
            sid = pHex;
        }
        else
        {
            sid = DeriveFallbackSpanId(tid);
        }

        byte flags = 0x00;
        if (hasSampled)
        {
            flags = sampledVal switch
            {
                "1" => 0x01,
                "0" or "?" or "" => 0x00,
                _ => throw new FormatException($"invalid X-Ray Sampled=\"{sampledVal}\""),
            };
        }

        return new TraceContext(tid, sid, flags);
    }

    public string ToXRayTraceId()
    {
        EnsureValid();
        var sampled = IsSampled ? 1 : 0;
        return $"Root=1-{TraceId[..8]}-{TraceId[8..32]};Parent={SpanId};Sampled={sampled}";
    }

    public static TraceContext ParseAzureDiagnosticId(string? raw)
    {
        var s = (raw ?? string.Empty).Trim();
        if (s.Length == 0)
        {
            throw new FormatException("empty Azure Diagnostic-Id");
        }
        if (!s.StartsWith('|'))
        {
            return ParseW3CTraceparent(s);
        }

        var trimmed = s[1..].TrimEnd('.', '_');
        if (trimmed.Length == 0)
        {
            throw new FormatException("empty hierarchical Azure Request-Id");
        }

        var segs = trimmed.Split('.');
        var root = segs[0];
        if (root.Length == 0)
        {
            throw new FormatException("empty root in Azure Request-Id");
        }

        var lowerRoot = root.ToLowerInvariant();
        var tid = lowerRoot.Length == 32 && IsLowerHex(lowerRoot) && lowerRoot != ZeroTraceId
            ? lowerRoot
            : Sha256PrefixNonZeroHex(root, 16);

        var sid = "";
        if (segs.Length >= 2)
        {
            var lowerLast = segs[^1].ToLowerInvariant();
            if (lowerLast.Length == 16 && IsLowerHex(lowerLast) && lowerLast != ZeroSpanId)
            {
                sid = lowerLast;
            }
        }
        if (sid.Length == 0)
        {
            sid = Sha256PrefixNonZeroHex(s, 8);
        }

        return new TraceContext(tid, sid, 0x01);
    }

    public string ToAzureDiagnosticId() => ToW3CTraceparent();

    public string ToAzureLegacyRequestId()
    {
        EnsureValid();
        return $"|{TraceId}.{SpanId}.";
    }

    public static TraceContext ParseCloudTraceContext(string? raw)
    {
        var s = (raw ?? string.Empty).Trim();
        if (s.Length == 0)
        {
            throw new FormatException("empty X-Cloud-Trace-Context");
        }

        var semi = s.IndexOf(';');
        var traceAndSpan = semi >= 0 ? s[..semi] : s;
        var opts = semi >= 0 ? s[(semi + 1)..] : "";
        var hasOpts = semi >= 0;

        var slash = traceAndSpan.IndexOf('/');
        if (slash < 0)
        {
            throw new FormatException("X-Cloud-Trace-Context missing '/'");
        }

        var tid = traceAndSpan[..slash].Trim().ToLowerInvariant();
        if (tid.Length != 32 || !IsLowerHex(tid) || tid == ZeroTraceId)
        {
            throw new FormatException("invalid Cloud Trace trace-id");
        }

        var spanDec = traceAndSpan[(slash + 1)..].Trim();
        if (!ulong.TryParse(spanDec, NumberStyles.None, CultureInfo.InvariantCulture, out var spanU64))
        {
            throw new FormatException($"invalid Cloud Trace span-id \"{spanDec}\"");
        }

        var sid = spanU64 == 0UL
            ? DeriveFallbackSpanId(tid)
            : spanU64.ToString("x16", CultureInfo.InvariantCulture);

        byte flags = 0x00;
        if (hasOpts)
        {
            foreach (var rawTok in opts.Split(';'))
            {
                var tok = rawTok.Trim();
                if (tok.StartsWith("o=", StringComparison.Ordinal))
                {
                    var val = tok[2..];
                    flags = val switch
                    {
                        "1" => 0x01,
                        "0" => 0x00,
                        _ => throw new FormatException($"invalid Cloud Trace option \"{tok}\""),
                    };
                }
            }
        }

        return new TraceContext(tid, sid, flags);
    }

    public string ToCloudTraceContext()
    {
        EnsureValid();
        var spanU64 = ulong.Parse(SpanId, NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture);
        var sampled = IsSampled ? 1 : 0;
        return $"{TraceId}/{spanU64.ToString(CultureInfo.InvariantCulture)};o={sampled}";
    }

    public static TraceContext? Extract(IReadOnlyDictionary<string, string>? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }
        (string Key, Func<string, TraceContext> Parser)[] candidates =
        [
            (HeaderW3CTraceparent, ParseW3CTraceparent),
            (HeaderAwsXRayTraceId, ParseXRayTraceId),
            (HeaderAzureDiagnosticId, ParseAzureDiagnosticId),
            (HeaderAzureRequestId, ParseAzureDiagnosticId),
            (HeaderGcpCloudTraceContext, ParseCloudTraceContext),
        ];
        foreach (var (key, parser) in candidates)
        {
            var raw = GetHeaderFold(headers, key);
            if (raw.Length > 0)
            {
                try
                {
                    return parser(raw);
                }
                catch (FormatException)
                {
                    // Fall through to lower-precedence header.
                }
            }
        }
        return null;
    }

    public static string NormalizeTraceId(string? raw)
    {
        var s = (raw ?? string.Empty).Trim();
        if (s.Length == 0) return "";
        var lower = s.ToLowerInvariant();
        if (lower.Length == 32 && IsLowerHex(lower) && lower != ZeroTraceId)
        {
            return lower;
        }
        Func<string, TraceContext>[] parsers =
        [
            ParseW3CTraceparent,
            ParseXRayTraceId,
            ParseAzureDiagnosticId,
            ParseCloudTraceContext,
        ];
        foreach (var parser in parsers)
        {
            try
            {
                return parser(s).TraceId;
            }
            catch (FormatException)
            {
            }
        }
        return "";
    }

    private void EnsureValid()
    {
        if (!IsValid)
        {
            throw new FormatException("invalid trace context");
        }
    }

    private static string GetHeaderFold(IReadOnlyDictionary<string, string> headers, string target)
    {
        if (headers.TryGetValue(target, out var v) && !string.IsNullOrEmpty(v)) return v;
        var lower = target.ToLowerInvariant();
        if (headers.TryGetValue(lower, out v) && !string.IsNullOrEmpty(v)) return v;
        foreach (var kvp in headers)
        {
            if (kvp.Key.Equals(target, StringComparison.OrdinalIgnoreCase) && !string.IsNullOrEmpty(kvp.Value))
            {
                return kvp.Value;
            }
        }
        return "";
    }

    private static string DeriveFallbackSpanId(string tid)
    {
        var sid = tid[16..32];
        return sid == ZeroSpanId ? "0000000000000001" : sid;
    }

    private static string Sha256PrefixNonZeroHex(string input, int byteLen)
    {
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(input));
        var slice = hash[..byteLen];
        var allZero = true;
        foreach (var b in slice)
        {
            if (b != 0)
            {
                allZero = false;
                break;
            }
        }
        if (allZero)
        {
            slice[byteLen - 1] = 1;
        }
        return Convert.ToHexString(slice).ToLowerInvariant();
    }

    private static bool IsLowerHex(string s)
    {
        foreach (var c in s)
        {
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')))
            {
                return false;
            }
        }
        return true;
    }
}

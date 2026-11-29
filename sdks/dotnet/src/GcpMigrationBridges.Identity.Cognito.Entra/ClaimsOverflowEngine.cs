using System.Collections;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace GcpMigrationBridges.Identity.Cognito.Entra;

public sealed record ClaimsBudgetResult(
    Dictionary<string, object?> TrimmedClaims,
    Dictionary<string, object?> FullClaims,
    bool Overflow,
    string? ClaimsRef);

public static class ClaimsOverflowEngine
{
    public const int ClaimsOverflowMaxBytes = 950;
    public const int HardClaimsCeilingBytes = 1000;
    public const string ClaimsOverflowCollection = "_bridge_idp_claims";

    private static readonly HashSet<string> ReservedKeys = new(StringComparer.Ordinal)
    {
        "claims_overflow",
        "claims_ref",
        "oid",
        "tid",
        "sub",
        "cognito:username",
    };

    private static readonly string[] PriorityArrayKeys = ["cognito:groups", "roles", "scp"];

    public static int CompactJsonByteLength(IDictionary<string, object?> claims) =>
        CompactValueByteLength(claims);

    private static int CompactValueByteLength(object? value)
    {
        var sb = new StringBuilder();
        AppendJsonValue(sb, value);
        return Encoding.UTF8.GetByteCount(sb.ToString());
    }

    private static void AppendJsonValue(StringBuilder sb, object? value)
    {
        if (value is JsonElement je)
        {
            value = ConvertJsonElement(je);
        }
        if (value is null)
        {
            sb.Append("null");
            return;
        }
        if (value is bool b)
        {
            sb.Append(b ? "true" : "false");
            return;
        }
        if (value is string s)
        {
            AppendJsonString(sb, s);
            return;
        }
        if (value is char ch)
        {
            AppendJsonString(sb, ch.ToString());
            return;
        }
        if (value is double d)
        {
            if (double.IsNaN(d) || double.IsInfinity(d))
            {
                throw new ValidationException("Failed to serialize claims: non-finite double");
            }
            sb.Append(d.ToString(CultureInfo.InvariantCulture));
            return;
        }
        if (value is float f)
        {
            if (float.IsNaN(f) || float.IsInfinity(f))
            {
                throw new ValidationException("Failed to serialize claims: non-finite float");
            }
            sb.Append(f.ToString(CultureInfo.InvariantCulture));
            return;
        }
        if (value is byte or sbyte or short or ushort or int or uint or long or ulong or decimal)
        {
            sb.Append(Convert.ToString(value, CultureInfo.InvariantCulture));
            return;
        }
        if (value is IDictionary dict)
        {
            sb.Append('{');
            var first = true;
            foreach (DictionaryEntry entry in dict)
            {
                if (!first)
                {
                    sb.Append(',');
                }
                first = false;
                AppendJsonString(sb, Convert.ToString(entry.Key, CultureInfo.InvariantCulture) ?? string.Empty);
                sb.Append(':');
                AppendJsonValue(sb, entry.Value);
            }
            sb.Append('}');
            return;
        }
        if (value is IReadOnlyDictionary<string, object?> roDict)
        {
            sb.Append('{');
            var first = true;
            foreach (var kv in roDict)
            {
                if (!first)
                {
                    sb.Append(',');
                }
                first = false;
                AppendJsonString(sb, kv.Key);
                sb.Append(':');
                AppendJsonValue(sb, kv.Value);
            }
            sb.Append('}');
            return;
        }
        if (value is IEnumerable enumerable)
        {
            sb.Append('[');
            var first = true;
            foreach (var item in enumerable)
            {
                if (!first)
                {
                    sb.Append(',');
                }
                first = false;
                AppendJsonValue(sb, item);
            }
            sb.Append(']');
            return;
        }
        var element = JsonSerializer.SerializeToElement(value);
        AppendJsonValue(sb, ConvertJsonElement(element));
    }

    private static void AppendJsonString(StringBuilder sb, string s)
    {
        sb.Append('"');
        for (var i = 0; i < s.Length; i++)
        {
            var c = s[i];
            switch (c)
            {
                case '"':
                    sb.Append("\\\"");
                    break;
                case '\\':
                    sb.Append("\\\\");
                    break;
                case '\b':
                    sb.Append("\\b");
                    break;
                case '\f':
                    sb.Append("\\f");
                    break;
                case '\n':
                    sb.Append("\\n");
                    break;
                case '\r':
                    sb.Append("\\r");
                    break;
                case '\t':
                    sb.Append("\\t");
                    break;
                default:
                    if (c < 0x20)
                    {
                        sb.Append($"\\u{(int)c:x4}");
                    }
                    else if (char.IsHighSurrogate(c) && i + 1 < s.Length && char.IsLowSurrogate(s[i + 1]))
                    {
                        sb.Append(c);
                        sb.Append(s[i + 1]);
                        i++;
                    }
                    else if (char.IsSurrogate(c))
                    {
                        sb.Append($"\\u{(int)c:x4}");
                    }
                    else
                    {
                        sb.Append(c);
                    }
                    break;
            }
        }
        sb.Append('"');
    }

    public static Dictionary<string, object?> DeepCopyMap(IReadOnlyDictionary<string, object?>? src)
    {
        var outMap = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (src is null)
        {
            return outMap;
        }
        foreach (var kv in src)
        {
            outMap[kv.Key] = DeepCopyValue(kv.Value);
        }
        return outMap;
    }

    private static object? DeepCopyValue(object? val)
    {
        if (val is IReadOnlyDictionary<string, object?> roDict)
        {
            return DeepCopyMap(roDict);
        }
        if (val is IDictionary<string, object?> dict)
        {
            var copy = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var kv in dict)
            {
                copy[kv.Key] = DeepCopyValue(kv.Value);
            }
            return copy;
        }
        if (val is JsonElement je)
        {
            return ConvertJsonElement(je);
        }
        if (val is IEnumerable enumerable && val is not string)
        {
            var list = new List<object?>();
            foreach (var item in enumerable)
            {
                list.Add(DeepCopyValue(item));
            }
            return list;
        }
        return val;
    }

    internal static object? ConvertJsonElement(JsonElement el) =>
        el.ValueKind switch
        {
            JsonValueKind.Object => el.EnumerateObject()
                .ToDictionary(p => p.Name, p => ConvertJsonElement(p.Value), StringComparer.Ordinal),
            JsonValueKind.Array => el.EnumerateArray().Select(ConvertJsonElement).ToList(),
            JsonValueKind.String => el.GetString(),
            JsonValueKind.Number => el.TryGetInt64(out var l) ? l : el.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            _ => null,
        };

    private static (string Key, List<object?> Arr)? PickLargestArray(Dictionary<string, object?> claims)
    {
        string? bestKey = null;
        List<object?>? bestArr = null;
        var bestBytes = -1;

        var keys = new List<string>(PriorityArrayKeys);
        keys.AddRange(claims.Keys.Where(k => !PriorityArrayKeys.Contains(k, StringComparer.Ordinal)).OrderBy(k => k, StringComparer.Ordinal));

        foreach (var k in keys)
        {
            if (!claims.TryGetValue(k, out var val) || val is not List<object?> list || list.Count == 0)
            {
                continue;
            }
            var bytes = CompactValueByteLength(list);
            if (bytes > bestBytes)
            {
                bestBytes = bytes;
                bestKey = k;
                bestArr = list;
            }
        }

        return bestKey is not null && bestArr is not null ? (bestKey, bestArr) : null;
    }

    public static ClaimsBudgetResult EnforceClaimsBudget(
        string uid,
        IReadOnlyDictionary<string, object?>? claims,
        int maxBytes = ClaimsOverflowMaxBytes)
    {
        if (maxBytes <= 0 || maxBytes > HardClaimsCeilingBytes)
        {
            throw new InvalidParameterException("claimsOverflowMaxBytes must be in [1, 1000]");
        }

        var normalized = DeepCopyMap(claims);
        var cleanUid = (uid ?? string.Empty).Trim();
        if (!string.IsNullOrEmpty(cleanUid) && !normalized.ContainsKey("oid"))
        {
            normalized["oid"] = cleanUid;
        }

        if (CompactJsonByteLength(normalized) <= maxBytes)
        {
            return new ClaimsBudgetResult(normalized, DeepCopyMap(normalized), false, null);
        }

        var fullClaims = DeepCopyMap(normalized);
        var trimmed = DeepCopyMap(normalized);
        var cleanSub = trimmed.TryGetValue("sub", out var subVal) && subVal is string subStr ? subStr.Trim() : string.Empty;
        var cleanOid = trimmed.TryGetValue("oid", out var oidVal) && oidVal is string oidStr ? oidStr.Trim() : string.Empty;
        var claimsRef = !string.IsNullOrEmpty(cleanUid)
            ? cleanUid
            : (!string.IsNullOrEmpty(cleanSub)
                ? cleanSub
                : (!string.IsNullOrEmpty(cleanOid) ? cleanOid : "unknown"));
        trimmed["claims_overflow"] = true;
        trimmed["claims_ref"] = claimsRef;

        while (CompactJsonByteLength(trimmed) > maxBytes)
        {
            var largest = PickLargestArray(trimmed);
            if (largest is { } found)
            {
                var (arrKey, arr) = found;
                var lo = 0;
                var hi = arr.Count - 1;
                var best = -1;
                while (lo <= hi)
                {
                    var mid = (lo + hi) / 2;
                    trimmed[arrKey] = arr.Take(mid).ToList();
                    if (CompactJsonByteLength(trimmed) <= maxBytes)
                    {
                        best = mid;
                        lo = mid + 1;
                    }
                    else
                    {
                        hi = mid - 1;
                    }
                }
                if (best > 0)
                {
                    trimmed[arrKey] = arr.Take(best).ToList();
                    break;
                }
                if (ReservedKeys.Contains(arrKey))
                {
                    trimmed[arrKey] = new List<object?>();
                }
                else
                {
                    trimmed.Remove(arrKey);
                }
                continue;
            }

            var nonReserved = trimmed.Keys
                .Where(k => !ReservedKeys.Contains(k))
                .OrderBy(k => k, StringComparer.Ordinal)
                .ToList();
            var emptyArrKey = nonReserved.FirstOrDefault(k => trimmed[k] is List<object?> list && list.Count == 0);
            if (emptyArrKey is not null)
            {
                trimmed.Remove(emptyArrKey);
                continue;
            }
            if (nonReserved.Count > 0)
            {
                trimmed.Remove(nonReserved[0]);
                continue;
            }
            break;
        }

        var finalLen = CompactJsonByteLength(trimmed);
        if (finalLen > HardClaimsCeilingBytes || finalLen > maxBytes)
        {
            throw new ValidationException("Reserved claims alone exceed custom claims byte ceiling");
        }

        return new ClaimsBudgetResult(trimmed, fullClaims, true, claimsRef);
    }
}

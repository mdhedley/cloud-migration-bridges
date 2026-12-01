using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;

namespace CloudMigrationBridges.Aws.SqsSns;

public static class SnsFilterPolicy
{
    private const int MaxPubSubFilterBytes = 256;

    private static readonly HashSet<string> OpKeys = new(StringComparer.Ordinal)
    {
        "exists", "prefix", "suffix", "anything-but", "numeric", "cidr", "equals-ignore-case", "wildcard",
    };

    public static bool MatchesFilterPolicy(
        string? policyJson,
        IReadOnlyDictionary<string, SqsMessageAttributeValue>? attributes = null,
        string body = "",
        string scope = "MessageAttributes")
    {
        if (string.IsNullOrWhiteSpace(policyJson))
        {
            return true;
        }
        try
        {
            using var doc = JsonDocument.Parse(policyJson);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                return false;
            }
            var isBody = string.Equals(scope, "MessageBody", StringComparison.Ordinal);
            if (isBody)
            {
                if (string.IsNullOrWhiteSpace(body))
                {
                    return false;
                }
                using var bodyDoc = JsonDocument.Parse(body);
                if (bodyDoc.RootElement.ValueKind != JsonValueKind.Object)
                {
                    return false;
                }
                return EvalPolicy(doc.RootElement, bodyDoc.RootElement, null, true);
            }
            return EvalPolicy(doc.RootElement, default, attributes ?? new Dictionary<string, SqsMessageAttributeValue>(), false);
        }
        catch (JsonException)
        {
            return false;
        }
    }

    public static string CompilePubSubFilter(string? policyJson, string scope = "MessageAttributes")
    {
        if (string.IsNullOrWhiteSpace(policyJson) || string.Equals(scope, "MessageBody", StringComparison.Ordinal))
        {
            return "";
        }
        try
        {
            using var doc = JsonDocument.Parse(policyJson);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                return "";
            }
            var props = doc.RootElement.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal).ToList();
            if (props.Count == 0)
            {
                return "";
            }
            var clauses = new List<string>(props.Count);
            foreach (var prop in props)
            {
                if (prop.Name == "$or"
                    || SqsMd5.IsInternalSqsAttribute(prop.Name)
                    || prop.Value.ValueKind != JsonValueKind.Array
                    || prop.Value.GetArrayLength() == 0)
                {
                    return "";
                }
                if (!TryFormatPubSubAttrRefs(prop.Name, out var attrRef, out var hasAttrRef))
                {
                    return "";
                }
                var subClauses = new List<string>();
                var needsStringArrayFallback = false;
                foreach (var clause in prop.Value.EnumerateArray())
                {
                    if (clause.ValueKind == JsonValueKind.String)
                    {
                        needsStringArrayFallback = true;
                        subClauses.Add($"{attrRef} = {QuotePubSubString(clause.GetString() ?? "")}");
                    }
                    else if (clause.ValueKind == JsonValueKind.Object)
                    {
                        if (clause.TryGetProperty("exists", out var exEl)
                            && exEl.ValueKind is JsonValueKind.True or JsonValueKind.False)
                        {
                            subClauses.Add(exEl.GetBoolean() ? hasAttrRef : $"NOT {hasAttrRef}");
                        }
                        else if (clause.TryGetProperty("prefix", out var prefEl)
                            && prefEl.ValueKind == JsonValueKind.String)
                        {
                            needsStringArrayFallback = true;
                            subClauses.Add($"hasPrefix({attrRef}, {QuotePubSubString(prefEl.GetString() ?? "")})");
                        }
                        else if (clause.TryGetProperty("anything-but", out var abEl)
                            && abEl.ValueKind == JsonValueKind.Array
                            && abEl.GetArrayLength() > 0)
                        {
                            needsStringArrayFallback = true;
                            var abParts = new List<string> { hasAttrRef };
                            foreach (var item in abEl.EnumerateArray())
                            {
                                if (item.ValueKind != JsonValueKind.String)
                                {
                                    return "";
                                }
                                abParts.Add($"{attrRef} != {QuotePubSubString(item.GetString() ?? "")}");
                            }
                            subClauses.Add("(" + string.Join(" AND ", abParts) + ")");
                        }
                        else
                        {
                            return "";
                        }
                    }
                    else
                    {
                        return "";
                    }
                }
                if (needsStringArrayFallback)
                {
                    subClauses.Add($"attributes.{QuotePubSubString("_t." + prop.Name)} = \"String.Array\"");
                }
                clauses.Add(subClauses.Count == 1 ? subClauses[0] : "(" + string.Join(" OR ", subClauses) + ")");
            }
            var expr = string.Join(" AND ", clauses);
            if (Encoding.UTF8.GetByteCount(expr) > MaxPubSubFilterBytes)
            {
                return "";
            }
            return expr;
        }
        catch (JsonException)
        {
            return "";
        }
    }

    private static bool TryFormatPubSubAttrRefs(string key, out string attrRef, out string hasAttrRef)
    {
        if (IsSimplePubSubIdent(key))
        {
            attrRef = $"attributes.{key}";
            hasAttrRef = $"attributes:{key}";
            return true;
        }
        if (!IsQuotablePubSubKey(key))
        {
            attrRef = "";
            hasAttrRef = "";
            return false;
        }
        var q = $"\"{key}\"";
        attrRef = $"attributes.{q}";
        hasAttrRef = $"attributes:{q}";
        return true;
    }

    private static bool IsSimplePubSubIdent(string s)
    {
        if (string.IsNullOrEmpty(s)) return false;
        char c0 = s[0];
        if (!((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_')) return false;
        for (int i = 1; i < s.Length; i++)
        {
            char c = s[i];
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'))
                return false;
        }
        return true;
    }

    private static bool IsQuotablePubSubKey(string s)
    {
        if (string.IsNullOrEmpty(s)) return false;
        foreach (char c in s)
        {
            if (c < 0x20 || c > 0x7e || c == '"' || c == '\\') return false;
        }
        return true;
    }

    private static string QuotePubSubString(string s) => JsonSerializer.Serialize(s);

    private static bool EvalPolicy(
        JsonElement policyObj,
        JsonElement bodyEl,
        IReadOnlyDictionary<string, SqsMessageAttributeValue>? attrs,
        bool isBody)
    {
        foreach (var prop in policyObj.EnumerateObject())
        {
            if (prop.Name == "$or")
            {
                if (prop.Value.ValueKind != JsonValueKind.Array || prop.Value.GetArrayLength() == 0)
                {
                    return false;
                }
                var matched = false;
                foreach (var branch in prop.Value.EnumerateArray())
                {
                    if (branch.ValueKind == JsonValueKind.Object && EvalPolicy(branch, bodyEl, attrs, isBody))
                    {
                        matched = true;
                        break;
                    }
                }
                if (!matched) return false;
                continue;
            }
            if (isBody && prop.Value.ValueKind == JsonValueKind.Object && !LooksLikeOpObject(prop.Value))
            {
                if (bodyEl.ValueKind != JsonValueKind.Object || !bodyEl.TryGetProperty(prop.Name, out var nested) || nested.ValueKind != JsonValueKind.Object)
                {
                    return false;
                }
                if (!EvalPolicy(prop.Value, nested, null, true))
                {
                    return false;
                }
                continue;
            }
            if (prop.Value.ValueKind != JsonValueKind.Array)
            {
                return false;
            }
            if (!MatchKeyRules(prop.Name, prop.Value, bodyEl, attrs, isBody))
            {
                return false;
            }
        }
        return true;
    }

    private static bool LooksLikeOpObject(JsonElement obj)
    {
        foreach (var p in obj.EnumerateObject())
        {
            if (OpKeys.Contains(p.Name)) return true;
        }
        return false;
    }

    private static bool MatchKeyRules(
        string key,
        JsonElement rules,
        JsonElement bodyEl,
        IReadOnlyDictionary<string, SqsMessageAttributeValue>? attrs,
        bool isBody)
    {
        var values = new List<string?>();
        bool present;
        if (isBody)
        {
            JsonElement valEl = default;
            present = bodyEl.ValueKind == JsonValueKind.Object && bodyEl.TryGetProperty(key, out valEl);
            if (present)
            {
                if (valEl.ValueKind == JsonValueKind.Array)
                {
                    foreach (var item in valEl.EnumerateArray()) values.Add(ElementToString(item));
                }
                else
                {
                    values.Add(ElementToString(valEl));
                }
            }
        }
        else
        {
            present = attrs is not null && attrs.TryGetValue(key, out _);
            if (present && attrs!.TryGetValue(key, out var attr))
            {
                if (string.Equals(attr.DataType, "String.Array", StringComparison.Ordinal)
                    && !string.IsNullOrEmpty(attr.StringValue))
                {
                    try
                    {
                        using var arrDoc = JsonDocument.Parse(attr.StringValue);
                        if (arrDoc.RootElement.ValueKind == JsonValueKind.Array)
                        {
                            foreach (var item in arrDoc.RootElement.EnumerateArray())
                            {
                                values.Add(ElementToString(item));
                            }
                        }
                        else
                        {
                            values.Add(attr.StringValue);
                        }
                    }
                    catch (JsonException)
                    {
                        values.Add(attr.StringValue);
                    }
                }
                else
                {
                    values.Add(attr.StringValue ?? "");
                }
            }
        }

        foreach (var clause in rules.EnumerateArray())
        {
            if (clause.ValueKind == JsonValueKind.Object && clause.TryGetProperty("exists", out var existsEl))
            {
                if (existsEl.ValueKind is JsonValueKind.True or JsonValueKind.False
                    && present == existsEl.GetBoolean())
                {
                    return true;
                }
                continue;
            }
            if (!present) continue;
            foreach (var v in values)
            {
                if (MatchSingleClause(clause, v)) return true;
            }
        }
        return false;
    }

    private static string? ElementToString(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.String => el.GetString(),
        JsonValueKind.Number => el.GetRawText(),
        JsonValueKind.True => "true",
        JsonValueKind.False => "false",
        JsonValueKind.Null => null,
        _ => el.GetRawText(),
    };

    private static bool MatchSingleClause(JsonElement clause, string? actual)
    {
        if (clause.ValueKind == JsonValueKind.String)
        {
            return string.Equals(actual, clause.GetString(), StringComparison.Ordinal);
        }
        if (clause.ValueKind == JsonValueKind.Number)
        {
            return clause.TryGetDouble(out var expected)
                && double.TryParse(actual, NumberStyles.Float, CultureInfo.InvariantCulture, out var d)
                && Math.Abs(d - expected) < 1e-12;
        }
        if (clause.ValueKind != JsonValueKind.Object) return false;
        if (clause.TryGetProperty("prefix", out var pref))
        {
            return pref.ValueKind == JsonValueKind.String
                && (actual ?? "").StartsWith(pref.GetString() ?? "", StringComparison.Ordinal);
        }
        if (clause.TryGetProperty("suffix", out var suf))
        {
            return suf.ValueKind == JsonValueKind.String
                && (actual ?? "").EndsWith(suf.GetString() ?? "", StringComparison.Ordinal);
        }
        if (clause.TryGetProperty("equals-ignore-case", out var eic))
        {
            return eic.ValueKind == JsonValueKind.String
                && string.Equals(actual, eic.GetString(), StringComparison.OrdinalIgnoreCase);
        }
        if (clause.TryGetProperty("wildcard", out var wc))
        {
            return wc.ValueKind == JsonValueKind.String
                && WildcardMatch(wc.GetString() ?? "", actual ?? "");
        }
        if (clause.TryGetProperty("anything-but", out var ab))
        {
            if (ab.ValueKind == JsonValueKind.Object)
            {
                return !MatchSingleClause(ab, actual);
            }
            if (ab.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in ab.EnumerateArray())
                {
                    if (MatchSingleClause(item, actual)) return false;
                }
                return true;
            }
            return !string.Equals(actual, ElementToString(ab), StringComparison.Ordinal);
        }
        if (clause.TryGetProperty("numeric", out var numArr) && numArr.ValueKind == JsonValueKind.Array)
        {
            if (!double.TryParse(actual, NumberStyles.Float, CultureInfo.InvariantCulture, out var num)) return false;
            var list = numArr.EnumerateArray().ToList();
            if (list.Count < 2 || list.Count % 2 != 0) return false;
            for (int i = 0; i < list.Count; i += 2)
            {
                if (list[i].ValueKind != JsonValueKind.String
                    || list[i + 1].ValueKind != JsonValueKind.Number
                    || !list[i + 1].TryGetDouble(out var bound))
                {
                    return false;
                }
                var cmp = list[i].GetString();
                var ok = cmp switch
                {
                    "=" => num == bound,
                    ">" => num > bound,
                    ">=" => num >= bound,
                    "<" => num < bound,
                    "<=" => num <= bound,
                    _ => false,
                };
                if (!ok) return false;
            }
            return true;
        }
        if (clause.TryGetProperty("cidr", out var cidrEl))
        {
            return cidrEl.ValueKind == JsonValueKind.String
                && MatchCidr(cidrEl.GetString() ?? "", actual ?? "");
        }
        return false;
    }

    private static bool WildcardMatch(string pat, string s)
    {
        int pi = 0, si = 0, starIdx = -1, matchIdx = 0;
        while (si < s.Length)
        {
            if (pi < pat.Length && pat[pi] == s[si])
            {
                pi++;
                si++;
            }
            else if (pi < pat.Length && pat[pi] == '*')
            {
                starIdx = pi;
                matchIdx = si;
                pi++;
            }
            else if (starIdx != -1)
            {
                pi = starIdx + 1;
                matchIdx++;
                si = matchIdx;
            }
            else
            {
                return false;
            }
        }
        while (pi < pat.Length && pat[pi] == '*')
        {
            pi++;
        }
        return pi == pat.Length;
    }

    private static bool MatchCidr(string cidr, string ip)
    {
        var parts = cidr.Split('/', 2);
        if (parts.Length != 2 || !int.TryParse(parts[1], out var prefix)) return false;
        if (!IPAddress.TryParse(parts[0], out var net) || !IPAddress.TryParse(ip, out var addr)) return false;
        var nb = net.GetAddressBytes();
        var ab = addr.GetAddressBytes();
        if (nb.Length != ab.Length || prefix < 0 || prefix > nb.Length * 8) return false;
        int full = prefix / 8;
        for (int i = 0; i < full; i++)
        {
            if (nb[i] != ab[i]) return false;
        }
        int rem = prefix % 8;
        if (rem > 0)
        {
            byte mask = (byte)(0xff << (8 - rem));
            return (nb[full] & mask) == (ab[full] & mask);
        }
        return true;
    }
}

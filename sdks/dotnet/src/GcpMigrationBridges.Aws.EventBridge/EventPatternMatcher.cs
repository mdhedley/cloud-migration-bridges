using System.Numerics;
using System.Text.Json;

namespace GcpMigrationBridges.Aws.EventBridge;

public static class EventPatternMatcher
{
    private static readonly HashSet<string> NumericOps = new(StringComparer.Ordinal)
    {
        "=", "!=", "<", "<=", ">", ">="
    };

    public static void Validate(string patternJson)
    {
        using var doc = ParsePatternDoc(patternJson);
        ValidateObject(doc.RootElement);
    }

    public static bool Matches(string patternJson, string eventJson)
    {
        using var patDoc = ParsePatternDoc(patternJson);
        ValidateObject(patDoc.RootElement);

        JsonDocument evDoc;
        try
        {
            evDoc = JsonDocument.Parse(eventJson);
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException)
        {
            throw new ValidationException($"invalid Event JSON: {ex.Message}");
        }

        using (evDoc)
        {
            if (evDoc.RootElement.ValueKind != JsonValueKind.Object)
            {
                throw new ValidationException("Event must be a JSON object.");
            }
            return MatchObject(patDoc.RootElement, evDoc.RootElement);
        }
    }

    private static JsonDocument ParsePatternDoc(string patternJson)
    {
        if (string.IsNullOrWhiteSpace(patternJson))
        {
            throw new InvalidEventPatternException("EventPattern must not be empty.");
        }
        try
        {
            return JsonDocument.Parse(patternJson);
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException)
        {
            throw new InvalidEventPatternException($"invalid EventPattern JSON: {ex.Message}");
        }
    }

    private static void ValidateObject(JsonElement obj)
    {
        if (obj.ValueKind != JsonValueKind.Object)
        {
            throw new InvalidEventPatternException("EventPattern must be a JSON object.");
        }
        var count = 0;
        foreach (var prop in obj.EnumerateObject())
        {
            count++;
            if (prop.Name == "$or")
            {
                if (prop.Value.ValueKind != JsonValueKind.Array || prop.Value.GetArrayLength() == 0)
                {
                    throw new InvalidEventPatternException("$or must be a non-empty array of pattern objects.");
                }
                foreach (var br in prop.Value.EnumerateArray())
                {
                    ValidateObject(br);
                }
            }
            else if (prop.Value.ValueKind == JsonValueKind.Object)
            {
                ValidateObject(prop.Value);
            }
            else if (prop.Value.ValueKind == JsonValueKind.Array)
            {
                if (prop.Value.GetArrayLength() == 0)
                {
                    throw new InvalidEventPatternException($"pattern array for '{prop.Name}' must not be empty.");
                }
                foreach (var m in prop.Value.EnumerateArray())
                {
                    ValidateMatcher(m);
                }
            }
            else
            {
                throw new InvalidEventPatternException($"pattern value for '{prop.Name}' must be an array or object.");
            }
        }
        if (count == 0)
        {
            throw new InvalidEventPatternException("EventPattern must contain at least one field.");
        }
    }

    private static void ValidateMatcher(JsonElement m)
    {
        switch (m.ValueKind)
        {
            case JsonValueKind.String:
            case JsonValueKind.Number:
            case JsonValueKind.True:
            case JsonValueKind.False:
            case JsonValueKind.Null:
                return;
            case JsonValueKind.Object:
                break;
            default:
                throw new InvalidEventPatternException("invalid pattern matcher element.");
        }

        JsonProperty? single = null;
        foreach (var prop in m.EnumerateObject())
        {
            if (single is not null)
            {
                throw new InvalidEventPatternException("operator object must have exactly one key.");
            }
            single = prop;
        }
        if (single is null)
        {
            throw new InvalidEventPatternException("operator object must not be empty.");
        }

        var op = single.Value.Name;
        var arg = single.Value.Value;
        switch (op)
        {
            case "prefix":
            case "suffix":
                if (arg.ValueKind == JsonValueKind.String) return;
                if (arg.ValueKind == JsonValueKind.Object && arg.TryGetProperty("equals-ignore-case", out var sub) && sub.ValueKind == JsonValueKind.String)
                {
                    var keyCount = 0;
                    foreach (var _ in arg.EnumerateObject()) keyCount++;
                    if (keyCount == 1) return;
                }
                throw new InvalidEventPatternException($"{op} requires a string operand.");
            case "equals-ignore-case":
            case "wildcard":
                if (arg.ValueKind != JsonValueKind.String)
                {
                    throw new InvalidEventPatternException($"{op} requires a string operand.");
                }
                return;
            case "exists":
                if (arg.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                {
                    throw new InvalidEventPatternException("exists requires a boolean operand.");
                }
                return;
            case "cidr":
                if (arg.ValueKind != JsonValueKind.String || !TryParseCidr(arg.GetString()!, out _, out _))
                {
                    throw new InvalidEventPatternException("invalid cidr operand.");
                }
                return;
            case "anything-but":
                ValidateAnythingBut(arg);
                return;
            case "numeric":
                ValidateNumeric(arg);
                return;
            default:
                throw new InvalidEventPatternException($"unknown pattern operator '{op}'.");
        }
    }

    private static void ValidateAnythingBut(JsonElement arg)
    {
        if (arg.ValueKind is JsonValueKind.String or JsonValueKind.Number) return;
        if (arg.ValueKind == JsonValueKind.Array)
        {
            if (arg.GetArrayLength() == 0)
            {
                throw new InvalidEventPatternException("anything-but list must not be empty.");
            }
            foreach (var el in arg.EnumerateArray())
            {
                if (el.ValueKind is not (JsonValueKind.String or JsonValueKind.Number))
                {
                    throw new InvalidEventPatternException("anything-but list elements must be strings or numbers.");
                }
            }
            return;
        }
        if (arg.ValueKind == JsonValueKind.Object)
        {
            var count = 0;
            foreach (var p in arg.EnumerateObject())
            {
                count++;
                if (p.Name is not ("prefix" or "suffix" or "equals-ignore-case" or "wildcard") || p.Value.ValueKind != JsonValueKind.String)
                {
                    throw new InvalidEventPatternException("invalid anything-but nested operator.");
                }
            }
            if (count == 1) return;
        }
        throw new InvalidEventPatternException("invalid anything-but operand.");
    }

    private static void ValidateNumeric(JsonElement arg)
    {
        if (arg.ValueKind != JsonValueKind.Array)
        {
            throw new InvalidEventPatternException("numeric requires an array.");
        }
        var len = arg.GetArrayLength();
        if (len == 2)
        {
            var op = arg[0];
            var num = arg[1];
            if (op.ValueKind != JsonValueKind.String || !NumericOps.Contains(op.GetString()!) || num.ValueKind != JsonValueKind.Number)
            {
                throw new InvalidEventPatternException("invalid numeric clause.");
            }
            if (!double.IsFinite(num.GetDouble()))
            {
                throw new InvalidEventPatternException("numeric bound must be finite.");
            }
            return;
        }
        if (len == 4)
        {
            var op1 = arg[0];
            var n1 = arg[1];
            var op2 = arg[2];
            var n2 = arg[3];
            if (op1.ValueKind != JsonValueKind.String || op2.ValueKind != JsonValueKind.String ||
                n1.ValueKind != JsonValueKind.Number || n2.ValueKind != JsonValueKind.Number)
            {
                throw new InvalidEventPatternException("invalid numeric range.");
            }
            var s1 = op1.GetString()!;
            var s2 = op2.GetString()!;
            if ((s1 is not (">" or ">=")) || (s2 is not ("<" or "<=")))
            {
                throw new InvalidEventPatternException("invalid numeric range operators.");
            }
            var d1 = n1.GetDouble();
            var d2 = n2.GetDouble();
            if (!double.IsFinite(d1) || !double.IsFinite(d2))
            {
                throw new InvalidEventPatternException("numeric bounds must be finite.");
            }
            if (d1 > d2 || (d1 == d2 && (s1 != ">=" || s2 != "<=")))
            {
                throw new InvalidEventPatternException("numeric lower bound exceeds upper bound.");
            }
            return;
        }
        throw new InvalidEventPatternException("numeric array must have 2 or 4 elements.");
    }

    private static bool MatchObject(JsonElement patObj, JsonElement evObj)
    {
        foreach (var prop in patObj.EnumerateObject())
        {
            if (prop.Name == "$or")
            {
                var any = false;
                foreach (var br in prop.Value.EnumerateArray())
                {
                    if (MatchObject(br, evObj))
                    {
                        any = true;
                        break;
                    }
                }
                if (!any) return false;
                continue;
            }

            JsonElement evVal = default;
            var present = evObj.ValueKind == JsonValueKind.Object && evObj.TryGetProperty(prop.Name, out evVal);
            if (prop.Value.ValueKind == JsonValueKind.Object)
            {
                if (!present)
                {
                    using var emptyDoc = JsonDocument.Parse("{}");
                    if (!MatchObject(prop.Value, emptyDoc.RootElement)) return false;
                    continue;
                }
                if (evVal.ValueKind != JsonValueKind.Object || !MatchObject(prop.Value, evVal))
                {
                    return false;
                }
            }
            else if (prop.Value.ValueKind == JsonValueKind.Array)
            {
                var any = false;
                foreach (var m in prop.Value.EnumerateArray())
                {
                    if (MatchSingle(m, evVal, present))
                    {
                        any = true;
                        break;
                    }
                }
                if (!any) return false;
            }
            else
            {
                return false;
            }
        }
        return true;
    }

    private static bool MatchSingle(JsonElement matcher, JsonElement evVal, bool present)
    {
        if (matcher.ValueKind == JsonValueKind.Object)
        {
            if (matcher.TryGetProperty("exists", out var ex))
            {
                return present == ex.GetBoolean();
            }
            if (!present) return false;
            if (evVal.ValueKind == JsonValueKind.Array)
            {
                if (matcher.TryGetProperty("anything-but", out _))
                {
                    if (evVal.GetArrayLength() == 0) return false;
                    foreach (var el in evVal.EnumerateArray())
                    {
                        if (!MatchOperator(matcher, el)) return false;
                    }
                    return true;
                }
                foreach (var el in evVal.EnumerateArray())
                {
                    if (MatchOperator(matcher, el)) return true;
                }
                return false;
            }
            return MatchOperator(matcher, evVal);
        }
        if (!present) return false;
        if (evVal.ValueKind == JsonValueKind.Array)
        {
            foreach (var el in evVal.EnumerateArray())
            {
                if (MatchLiteral(matcher, el)) return true;
            }
            return false;
        }
        return MatchLiteral(matcher, evVal);
    }

    private static bool MatchLiteral(JsonElement matcher, JsonElement evVal) => matcher.ValueKind switch
    {
        JsonValueKind.Null => evVal.ValueKind == JsonValueKind.Null,
        JsonValueKind.True => evVal.ValueKind == JsonValueKind.True,
        JsonValueKind.False => evVal.ValueKind == JsonValueKind.False,
        JsonValueKind.String => evVal.ValueKind == JsonValueKind.String && matcher.GetString() == evVal.GetString(),
        JsonValueKind.Number => evVal.ValueKind == JsonValueKind.Number && matcher.GetDouble() == evVal.GetDouble(),
        _ => false,
    };

    private static bool MatchOperator(JsonElement opMap, JsonElement evVal)
    {
        foreach (var prop in opMap.EnumerateObject())
        {
            var arg = prop.Value;
            switch (prop.Name)
            {
                case "prefix":
                    if (evVal.ValueKind != JsonValueKind.String) return false;
                    var s = evVal.GetString()!;
                    if (arg.ValueKind == JsonValueKind.String) return s.StartsWith(arg.GetString()!, StringComparison.Ordinal);
                    return s.StartsWith(arg.GetProperty("equals-ignore-case").GetString()!, StringComparison.InvariantCultureIgnoreCase);
                case "suffix":
                    if (evVal.ValueKind != JsonValueKind.String) return false;
                    var ss = evVal.GetString()!;
                    if (arg.ValueKind == JsonValueKind.String) return ss.EndsWith(arg.GetString()!, StringComparison.Ordinal);
                    return ss.EndsWith(arg.GetProperty("equals-ignore-case").GetString()!, StringComparison.InvariantCultureIgnoreCase);
                case "equals-ignore-case":
                    return evVal.ValueKind == JsonValueKind.String &&
                           string.Equals(evVal.GetString(), arg.GetString(), StringComparison.InvariantCultureIgnoreCase);
                case "wildcard":
                    return evVal.ValueKind == JsonValueKind.String &&
                           WildcardMatch(arg.GetString()!, evVal.GetString()!);
                case "cidr":
                    return evVal.ValueKind == JsonValueKind.String &&
                           CidrContains(arg.GetString()!, evVal.GetString()!);
                case "numeric":
                    if (evVal.ValueKind != JsonValueKind.Number) return false;
                    var v = evVal.GetDouble();
                    if (arg.GetArrayLength() == 2)
                    {
                        return EvalNumCmp(v, arg[0].GetString()!, arg[1].GetDouble());
                    }
                    return EvalNumCmp(v, arg[0].GetString()!, arg[1].GetDouble()) &&
                           EvalNumCmp(v, arg[2].GetString()!, arg[3].GetDouble());
                case "anything-but":
                    return EvalAnythingBut(arg, evVal);
            }
        }
        return false;
    }

    private static bool EvalAnythingBut(JsonElement arg, JsonElement evVal)
    {
        if (evVal.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined) return false;
        if (arg.ValueKind == JsonValueKind.String)
        {
            return evVal.ValueKind == JsonValueKind.String && evVal.GetString() != arg.GetString();
        }
        if (arg.ValueKind == JsonValueKind.Number)
        {
            return evVal.ValueKind == JsonValueKind.Number && evVal.GetDouble() != arg.GetDouble();
        }
        if (arg.ValueKind == JsonValueKind.Array)
        {
            foreach (var el in arg.EnumerateArray())
            {
                if (MatchLiteral(el, evVal)) return false;
            }
            return true;
        }
        if (arg.ValueKind == JsonValueKind.Object && evVal.ValueKind == JsonValueKind.String)
        {
            var s = evVal.GetString()!;
            foreach (var sub in arg.EnumerateObject())
            {
                var p = sub.Value.GetString()!;
                return sub.Name switch
                {
                    "prefix" => !s.StartsWith(p, StringComparison.Ordinal),
                    "suffix" => !s.EndsWith(p, StringComparison.Ordinal),
                    "equals-ignore-case" => !string.Equals(s, p, StringComparison.InvariantCultureIgnoreCase),
                    "wildcard" => !WildcardMatch(p, s),
                    _ => false,
                };
            }
        }
        return false;
    }

    private static bool EvalNumCmp(double v, string op, double bound) => op switch
    {
        "=" => v == bound,
        "!=" => v != bound,
        "<" => v < bound,
        "<=" => v <= bound,
        ">" => v > bound,
        ">=" => v >= bound,
        _ => false,
    };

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
        while (pi < pat.Length && pat[pi] == '*') pi++;
        return pi == pat.Length;
    }

    private static bool TryParseCidr(string cidr, out byte[] netBytes, out int prefixLen)
    {
        netBytes = [];
        prefixLen = 0;
        if (string.IsNullOrEmpty(cidr)) return false;
        var slash = cidr.IndexOf('/');
        if (slash <= 0 || slash >= cidr.Length - 1) return false;

        var ipStr = cidr[..slash];
        var prefixStr = cidr[(slash + 1)..];
        if (prefixStr.Length > 3 || (prefixStr.Length > 1 && prefixStr[0] == '0'))
        {
            return false;
        }
        var parsedPrefix = 0;
        for (var i = 0; i < prefixStr.Length; i++)
        {
            var c = prefixStr[i];
            if (c is < '0' or > '9') return false;
            parsedPrefix = parsedPrefix * 10 + (c - '0');
        }

        if (!TryParseIpLiteral(ipStr, out netBytes)) return false;
        var maxBits = netBytes.Length * 8;
        if (parsedPrefix < 0 || parsedPrefix > maxBits) return false;
        prefixLen = parsedPrefix;
        return true;
    }

    private static bool CidrContains(string cidr, string ipStr)
    {
        if (!TryParseCidr(cidr, out var netBytes, out var prefixLen)) return false;
        if (!TryParseIpLiteral(ipStr, out var candBytes)) return false;
        if (candBytes.Length != netBytes.Length) return false;
        var shift = candBytes.Length * 8 - prefixLen;
        var net = new BigInteger(netBytes, isUnsigned: true, isBigEndian: true) >> shift;
        var cand = new BigInteger(candBytes, isUnsigned: true, isBigEndian: true) >> shift;
        return net == cand;
    }

    private static bool TryParseIpLiteral(string? ip, out byte[] bytes)
    {
        bytes = [];
        if (string.IsNullOrEmpty(ip) || ip.IndexOf('%') >= 0) return false;
        return ip.IndexOf(':') >= 0
            ? TryParseIpv6Literal(ip, out bytes)
            : TryParseIpv4Literal(ip, out bytes);
    }

    private static bool TryParseIpv4Literal(string ip, out byte[] bytes)
    {
        bytes = [];
        var parts = ip.Split('.');
        if (parts.Length != 4) return false;
        var result = new byte[4];
        for (var i = 0; i < 4; i++)
        {
            var p = parts[i];
            if (p.Length is 0 or > 3) return false;
            if (p.Length > 1 && p[0] == '0') return false;
            var val = 0;
            for (var j = 0; j < p.Length; j++)
            {
                var c = p[j];
                if (c is < '0' or > '9') return false;
                val = val * 10 + (c - '0');
            }
            if (val > 255) return false;
            result[i] = (byte)val;
        }
        bytes = result;
        return true;
    }

    private static bool TryParseIpv6Literal(string ip, out byte[] bytes)
    {
        bytes = [];
        var doubleColon = ip.IndexOf("::", StringComparison.Ordinal);
        if (doubleColon >= 0 && ip.IndexOf("::", doubleColon + 2, StringComparison.Ordinal) >= 0)
        {
            return false;
        }

        string[] leftGroups;
        string[] rightGroups;
        if (doubleColon >= 0)
        {
            var leftPart = ip[..doubleColon];
            var rightPart = ip[(doubleColon + 2)..];
            leftGroups = leftPart.Length == 0 ? [] : leftPart.Split(':');
            rightGroups = rightPart.Length == 0 ? [] : rightPart.Split(':');
        }
        else
        {
            leftGroups = ip.Split(':');
            rightGroups = [];
        }

        byte[]? trailingV4 = null;
        var leftLen = leftGroups.Length;
        var rightLen = rightGroups.Length;

        for (var i = 0; i < leftLen; i++)
        {
            if (leftGroups[i].Length == 0) return false;
            if (leftGroups[i].IndexOf('.') >= 0)
            {
                if (doubleColon >= 0 || i != leftLen - 1) return false;
                if (!TryParseIpv4Literal(leftGroups[i], out trailingV4)) return false;
                leftLen--;
            }
        }

        for (var i = 0; i < rightLen; i++)
        {
            if (rightGroups[i].Length == 0) return false;
            if (rightGroups[i].IndexOf('.') >= 0)
            {
                if (i != rightLen - 1) return false;
                if (!TryParseIpv4Literal(rightGroups[i], out trailingV4)) return false;
                rightLen--;
            }
        }

        var explicitHextets = leftLen + rightLen + (trailingV4 is not null ? 2 : 0);
        if (doubleColon < 0)
        {
            if (explicitHextets != 8) return false;
        }
        else if (explicitHextets >= 8)
        {
            return false;
        }

        var result = new byte[16];
        var pos = 0;
        for (var i = 0; i < leftLen; i++)
        {
            if (!TryParseHextet(leftGroups[i], out var h)) return false;
            result[pos++] = (byte)(h >> 8);
            result[pos++] = (byte)(h & 0xff);
        }
        pos += (8 - explicitHextets) * 2;
        for (var i = 0; i < rightLen; i++)
        {
            if (!TryParseHextet(rightGroups[i], out var h)) return false;
            result[pos++] = (byte)(h >> 8);
            result[pos++] = (byte)(h & 0xff);
        }
        if (trailingV4 is not null)
        {
            Buffer.BlockCopy(trailingV4, 0, result, pos, 4);
        }
        bytes = result;
        return true;
    }

    private static bool TryParseHextet(string s, out int value)
    {
        value = 0;
        if (s.Length is 0 or > 4) return false;
        var acc = 0;
        for (var i = 0; i < s.Length; i++)
        {
            var c = s[i];
            int d;
            if (c is >= '0' and <= '9') d = c - '0';
            else if (c is >= 'a' and <= 'f') d = 10 + (c - 'a');
            else if (c is >= 'A' and <= 'F') d = 10 + (c - 'A');
            else return false;
            acc = (acc << 4) | d;
        }
        value = acc;
        return true;
    }
}

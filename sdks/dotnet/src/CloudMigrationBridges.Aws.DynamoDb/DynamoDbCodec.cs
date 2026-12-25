using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;

namespace CloudMigrationBridges.Aws.DynamoDb;

public static partial class DynamoDbCodec
{
    public const int MaxDynamoDbItemBytes = 400 * 1024;
    public const string StrictRawField = "_ddb_raw";
    public const string StrictVerField = "_ddb_schema_v";
    public const string DdbMetaField = "_ddb_meta";

    private const int ElenExpOffset = 500;
    private const int ElenPrecision = 38;
    private const int MinDynamoDbExp = -130;
    private const int MaxDynamoDbExp = 126;

    [GeneratedRegex(@"^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$")]
    private static partial Regex NumRegex();

    public static bool IsPlainSafeKey(string? input)
    {
        if (string.IsNullOrEmpty(input)) return false;
        var bytes = Encoding.UTF8.GetBytes(input);
        if (bytes.Length == 0 || bytes.Length > 256) return false;
        if (input is "." or ".." || (input.StartsWith("__", StringComparison.Ordinal) && input.EndsWith("__", StringComparison.Ordinal)))
        {
            return false;
        }
        foreach (var b in bytes)
        {
            var isAlnum = (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9');
            if (isAlnum || b is (byte)'_' or (byte)'-' or (byte)'#' or (byte)':' or (byte)'@' or (byte)'.')
            {
                continue;
            }
            return false;
        }
        return true;
    }

    public static string EncodeDocKeyComponent(string input)
    {
        if (IsPlainSafeKey(input)) return input;
        var b64 = Convert.ToBase64String(Encoding.UTF8.GetBytes(input))
            .Replace('+', '-')
            .Replace('/', '_')
            .TrimEnd('=');
        return $"~b64u~{b64}";
    }

    public static string EncodeOrderedStringKey(string input)
    {
        if (IsPlainSafeKey(input)) return input;
        return $"~x~{Convert.ToHexString(Encoding.UTF8.GetBytes(input)).ToLowerInvariant()}";
    }

    public static string EncodeElen(string rawNum)
    {
        var s = (rawNum ?? "").Trim();
        if (string.IsNullOrEmpty(s) || !NumRegex().IsMatch(s))
        {
            throw new ValidationException($"Invalid DynamoDB number: {rawNum}");
        }
        var neg = s.StartsWith('-');
        if (s.StartsWith('-') || s.StartsWith('+')) s = s[1..];

        var expAdjust = 0;
        var eIdx = s.IndexOfAny(['e', 'E']);
        if (eIdx >= 0)
        {
            var expStr = s[(eIdx + 1)..];
            if (!int.TryParse(expStr, NumberStyles.Integer, CultureInfo.InvariantCulture, out expAdjust)
                || expAdjust < -10000
                || expAdjust > 10000)
            {
                throw new ValidationException($"Exponent {expStr} out of ELEN range");
            }
            s = s[..eIdx];
        }
        var dotIdx = s.IndexOf('.');
        var combined = dotIdx >= 0 ? s[..dotIdx] + s[(dotIdx + 1)..] : s;
        var intLen = dotIdx >= 0 ? dotIdx : s.Length;

        var lead = 0;
        while (lead < combined.Length && combined[lead] == '0') lead++;
        if (lead == combined.Length) return "1";

        combined = combined[lead..];
        var sigDigits = combined.TrimEnd('0');
        if (sigDigits.Length > ElenPrecision)
        {
            throw new ValidationException($"Number exceeds {ElenPrecision} significant digits: {rawNum}");
        }
        var exp = intLen - lead + expAdjust;
        if (exp is < MinDynamoDbExp or > MaxDynamoDbExp + 1)
        {
            throw new ValidationException($"Exponent {exp} out of DynamoDB range");
        }
        var shiftedExp = exp + ElenExpOffset;
        if (shiftedExp is < 0 or > 999)
        {
            throw new ValidationException($"Exponent {exp} out of ELEN range");
        }
        if (!neg)
        {
            return $"2{shiftedExp:D3}{sigDigits}";
        }
        var comp = new string(sigDigits.Select(c => (char)('0' + ('9' - c))).ToArray());
        return $"0{999 - shiftedExp:D3}{comp}~";
    }

    public static bool IsReservedAttributeName(string? name) =>
        name is not null && (name is DdbMetaField or StrictRawField or StrictVerField
            || name.StartsWith("_bridge_", StringComparison.Ordinal));

    public static int ValidateItemSize(IReadOnlyDictionary<string, DynamoAttributeValue> item, bool strictItemLimit = true)
    {
        var total = 0;
        foreach (var (k, v) in item)
        {
            if (string.IsNullOrEmpty(k)) throw new ValidationException("Attribute name cannot be empty");
            if (IsReservedAttributeName(k))
            {
                throw new ValidationException($"Attribute name '{k}' is reserved for internal bridge metadata");
            }
            total += Encoding.UTF8.GetByteCount(k) + AvByteSize(v);
        }
        if (strictItemLimit && total > MaxDynamoDbItemBytes)
        {
            throw new ValidationException($"Item size {total} exceeds maximum allowed {MaxDynamoDbItemBytes} bytes");
        }
        return total;
    }

    private static int AvByteSize(DynamoAttributeValue av) => av.Type switch
    {
        DynamoAttributeType.S => Encoding.UTF8.GetByteCount(av.S ?? ""),
        DynamoAttributeType.N => Encoding.UTF8.GetByteCount(av.N ?? ""),
        DynamoAttributeType.B => av.B?.Length ?? 0,
        DynamoAttributeType.Bool or DynamoAttributeType.Null => 1,
        DynamoAttributeType.L => 3 + av.L!.Sum(el => 1 + AvByteSize(el)),
        DynamoAttributeType.M => 3 + av.M!.Sum(kv => Encoding.UTF8.GetByteCount(kv.Key) + AvByteSize(kv.Value)),
        DynamoAttributeType.Ss => av.Ss!.Sum(Encoding.UTF8.GetByteCount),
        DynamoAttributeType.Ns => av.Ns!.Sum(Encoding.UTF8.GetByteCount),
        DynamoAttributeType.Bs => av.Bs!.Sum(b => b.Length),
        _ => 0,
    };

    private sealed class MetaCollector
    {
        public Dictionary<string, string> Sets { get; } = new();
        public Dictionary<string, string> BigNums { get; } = new();
        public Dictionary<string, List<string>> NsExact { get; } = new();
    }

    private sealed class MetaReader
    {
        public Dictionary<string, string> Sets { get; } = new();
        public Dictionary<string, string> BigNums { get; } = new();
        public Dictionary<string, List<string>> NsExact { get; } = new();
    }

    public static string EscapeMetaPathSegment(string seg)
    {
        if (string.IsNullOrEmpty(seg)) return "";
        if (seg.IndexOfAny(['~', '.', '[', ']']) < 0) return seg;
        return seg
            .Replace("~", "~0", StringComparison.Ordinal)
            .Replace(".", "~1", StringComparison.Ordinal)
            .Replace("[", "~2", StringComparison.Ordinal)
            .Replace("]", "~3", StringComparison.Ordinal);
    }

    public static Dictionary<string, object?> ItemToDocumentFields(
        IReadOnlyDictionary<string, DynamoAttributeValue> item,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        bool strictItemLimit = true)
    {
        ValidateItemSize(item, strictItemLimit);
        if (schemaMode == SchemaMode.StrictEnvelope)
        {
            var sortedWire = item.OrderBy(kv => kv.Key, StringComparer.Ordinal)
                .ToDictionary(kv => kv.Key, kv => kv.Value.ToWireMap());
            var fields = new Dictionary<string, object?>
            {
                [StrictRawField] = JsonSerializer.Serialize(sortedWire),
                [StrictVerField] = 1L,
            };
            foreach (var k in new[] { "PK", "SK" })
            {
                if (item.TryGetValue(k, out var keyAv))
                {
                    if (keyAv.Type == DynamoAttributeType.S) fields[k] = keyAv.S;
                    else if (keyAv.Type == DynamoAttributeType.N) fields[k] = keyAv.N;
                }
            }
            return fields;
        }

        var nativeFields = new Dictionary<string, object?>();
        var meta = new MetaCollector();
        foreach (var (k, v) in item)
        {
            nativeFields[k] = ToNative(EscapeMetaPathSegment(k), v, meta);
        }
        var metaObj = new Dictionary<string, object>();
        if (meta.Sets.Count > 0) metaObj["sets"] = meta.Sets;
        if (meta.BigNums.Count > 0) metaObj["big_nums"] = meta.BigNums;
        if (meta.NsExact.Count > 0) metaObj["ns_exact"] = meta.NsExact;
        if (metaObj.Count > 0)
        {
            nativeFields[DdbMetaField] = metaObj;
        }
        return nativeFields;
    }

    public static Dictionary<string, DynamoAttributeValue> DocumentFieldsToItem(IReadOnlyDictionary<string, object?> fields)
    {
        if (fields.TryGetValue(StrictRawField, out var rawObj) && rawObj is string rawJson)
        {
            using var doc = JsonDocument.Parse(rawJson);
            var outMap = new Dictionary<string, DynamoAttributeValue>();
            foreach (var prop in doc.RootElement.EnumerateObject())
            {
                outMap[prop.Name] = FromJsonElement(prop.Value);
            }
            return outMap;
        }

        var meta = new MetaReader();
        if (fields.TryGetValue(DdbMetaField, out var metaObj) && metaObj is System.Collections.IDictionary metaDict)
        {
            if (metaDict.Contains("sets") && metaDict["sets"] is System.Collections.IDictionary rawSets)
            {
                foreach (System.Collections.DictionaryEntry entry in rawSets)
                {
                    if (entry.Key is not null && entry.Value is not null)
                    {
                        meta.Sets[entry.Key.ToString()!] = entry.Value.ToString()!;
                    }
                }
            }
            if (metaDict.Contains("big_nums") && metaDict["big_nums"] is System.Collections.IDictionary rawBig)
            {
                foreach (System.Collections.DictionaryEntry entry in rawBig)
                {
                    if (entry.Key is not null && entry.Value is not null)
                    {
                        meta.BigNums[entry.Key.ToString()!] = entry.Value.ToString()!;
                    }
                }
            }
            if (metaDict.Contains("ns_exact") && metaDict["ns_exact"] is System.Collections.IDictionary rawNs)
            {
                foreach (System.Collections.DictionaryEntry entry in rawNs)
                {
                    if (entry.Key is not null && entry.Value is System.Collections.IEnumerable arr && entry.Value is not string)
                    {
                        var list = new List<string>();
                        foreach (var item in arr)
                        {
                            list.Add(item?.ToString() ?? "");
                        }
                        meta.NsExact[entry.Key.ToString()!] = list;
                    }
                }
            }
        }

        var result = new Dictionary<string, DynamoAttributeValue>();
        foreach (var (k, v) in fields)
        {
            if (k is DdbMetaField or StrictRawField or StrictVerField || k.StartsWith("_bridge_", StringComparison.Ordinal))
            {
                continue;
            }
            result[k] = FromNative(EscapeMetaPathSegment(k), v, meta);
        }
        return result;
    }

    private static DynamoAttributeValue FromJsonElement(JsonElement el)
    {
        if (el.TryGetProperty("S", out var s)) return DynamoAttributeValue.FromS(s.GetString() ?? "");
        if (el.TryGetProperty("N", out var n)) return DynamoAttributeValue.FromN(n.GetString() ?? "");
        if (el.TryGetProperty("B", out var b)) return DynamoAttributeValue.FromB(Convert.FromBase64String(b.GetString() ?? ""));
        if (el.TryGetProperty("BOOL", out var bo)) return DynamoAttributeValue.FromBool(bo.GetBoolean());
        if (el.TryGetProperty("NULL", out var nu)) return DynamoAttributeValue.FromNull(nu.GetBoolean());
        if (el.TryGetProperty("L", out var l)) return DynamoAttributeValue.FromL(l.EnumerateArray().Select(FromJsonElement));
        if (el.TryGetProperty("M", out var m))
        {
            var dict = m.EnumerateObject().ToDictionary(p => p.Name, p => FromJsonElement(p.Value));
            return DynamoAttributeValue.FromM(dict);
        }
        if (el.TryGetProperty("SS", out var ss)) return DynamoAttributeValue.FromSs(ss.EnumerateArray().Select(x => x.GetString() ?? ""));
        if (el.TryGetProperty("NS", out var ns)) return DynamoAttributeValue.FromNs(ns.EnumerateArray().Select(x => x.GetString() ?? ""));
        if (el.TryGetProperty("BS", out var bs)) return DynamoAttributeValue.FromBs(bs.EnumerateArray().Select(x => Convert.FromBase64String(x.GetString() ?? "")));
        throw new ValidationException("Unsupported strict AttributeValue JSON");
    }

    public static string FormatFloatGoG(double d)
    {
        if (double.IsNaN(d)) return "NaN";
        if (double.IsInfinity(d)) return d > 0 ? "+Inf" : "-Inf";
        if (d == 0.0d) return "0";

        bool neg = d < 0.0d;
        string s = Math.Abs(d).ToString("G", CultureInfo.InvariantCulture);
        int expAdjust = 0;
        int eIdx = s.IndexOfAny(['e', 'E']);
        string mantissa;
        if (eIdx >= 0)
        {
            expAdjust = int.Parse(s[(eIdx + 1)..], CultureInfo.InvariantCulture);
            mantissa = s[..eIdx];
        }
        else
        {
            mantissa = s;
        }
        int dotIdx = mantissa.IndexOf('.');
        int intLen = dotIdx >= 0 ? dotIdx : mantissa.Length;
        string combined = dotIdx >= 0 ? mantissa[..dotIdx] + mantissa[(dotIdx + 1)..] : mantissa;
        int lead = 0;
        while (lead < combined.Length && combined[lead] == '0') lead++;
        int exp = expAdjust + intLen - lead - 1;
        string digits = combined[lead..].TrimEnd('0');
        string sign = neg ? "-" : "";

        if (exp < -4 || exp >= 6)
        {
            string mant = digits.Length == 1 ? digits : $"{digits[0]}.{digits[1..]}";
            string expSign = exp >= 0 ? "+" : "-";
            return $"{sign}{mant}e{expSign}{Math.Abs(exp):D2}";
        }
        if (exp < 0)
        {
            return $"{sign}0.{new string('0', -exp - 1)}{digits}";
        }
        if (exp + 1 >= digits.Length)
        {
            return $"{sign}{digits}{new string('0', exp + 1 - digits.Length)}";
        }
        return $"{sign}{digits[..(exp + 1)]}.{digits[(exp + 1)..]}";
    }

    private static List<string> DedupNumericStrings(IEnumerable<string> values)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var outList = new List<string>();
        foreach (var raw in values)
        {
            string key;
            try
            {
                key = EncodeElen(raw);
            }
            catch (ValidationException)
            {
                key = raw;
            }
            if (seen.Add(key))
            {
                outList.Add(raw);
            }
        }
        return outList;
    }

    private static List<byte[]> DedupByteArrays(IEnumerable<byte[]> values)
    {
        var outList = new List<byte[]>();
        foreach (var b in values)
        {
            bool found = false;
            foreach (var existing in outList)
            {
                if (existing.AsSpan().SequenceEqual(b))
                {
                    found = true;
                    break;
                }
            }
            if (!found)
            {
                outList.Add(b.ToArray());
            }
        }
        return outList;
    }

    private static bool NsExactMatchesLive(IReadOnlyList<string> exact, IReadOnlyList<string> liveNums, IReadOnlyList<bool> liveIsStr)
    {
        if (exact.Count == 0 || exact.Count != liveNums.Count) return false;
        for (int i = 0; i < exact.Count; i++)
        {
            if (liveIsStr[i])
            {
                if (!string.Equals(liveNums[i], exact[i], StringComparison.Ordinal)) return false;
                continue;
            }
            try
            {
                if (!string.Equals(EncodeElen(exact[i]), EncodeElen(liveNums[i]), StringComparison.Ordinal))
                    return false;
            }
            catch (ValidationException)
            {
                return false;
            }
        }
        return true;
    }

    private static object? EncodeNativeNumber(string raw)
    {
        if (!raw.Contains('.') && !raw.Contains('e') && !raw.Contains('E')
            && long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            && parsed.ToString(CultureInfo.InvariantCulture) == raw)
        {
            return parsed;
        }
        if ((raw.Contains('.') || raw.Contains('e') || raw.Contains('E'))
            && double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var d)
            && double.IsFinite(d)
            && FormatFloatGoG(d) == raw)
        {
            return d;
        }
        return null;
    }

    private static object? ToNative(string path, DynamoAttributeValue av, MetaCollector meta)
    {
        switch (av.Type)
        {
            case DynamoAttributeType.S:
                return av.S;
            case DynamoAttributeType.N:
            {
                var raw = av.N ?? "0";
                var native = EncodeNativeNumber(raw);
                if (native is not null) return native;
                meta.BigNums[path] = raw;
                return raw;
            }
            case DynamoAttributeType.B:
                return Blob.CopyFrom(av.B ?? []);
            case DynamoAttributeType.Bool:
                return av.Bool ?? false;
            case DynamoAttributeType.Null:
                return null;
            case DynamoAttributeType.L:
            {
                var list = new List<object?>(av.L!.Count);
                for (var i = 0; i < av.L.Count; i++)
                {
                    list.Add(ToNative($"{path}[{i}]", av.L[i], meta));
                }
                return list;
            }
            case DynamoAttributeType.M:
            {
                var map = new Dictionary<string, object?>();
                foreach (var (k, v) in av.M!)
                {
                    map[k] = ToNative($"{path}.{EscapeMetaPathSegment(k)}", v, meta);
                }
                return map;
            }
            case DynamoAttributeType.Ss:
                meta.Sets[path] = "SS";
                return av.Ss!.Distinct(StringComparer.Ordinal).OrderBy(x => x, StringComparer.Ordinal).ToList();
            case DynamoAttributeType.Ns:
            {
                meta.Sets[path] = "NS";
                var dedup = DedupNumericStrings(av.Ns!);
                meta.NsExact[path] = dedup;
                return dedup.Select(r => EncodeNativeNumber(r) ?? r).ToList();
            }
            case DynamoAttributeType.Bs:
                meta.Sets[path] = "BS";
                return DedupByteArrays(av.Bs!).Select(Blob.CopyFrom).ToList();
            default:
                return null;
        }
    }

    private static DynamoAttributeValue FromNative(string path, object? val, MetaReader meta)
    {
        if (meta.Sets.TryGetValue(path, out var setType))
        {
            if (setType == "SS" && val is System.Collections.IEnumerable ssEnum && val is not string && val is not byte[] && val is not System.Collections.IDictionary)
            {
                var ss = new List<string>();
                bool allStrings = true;
                foreach (var el in ssEnum)
                {
                    if (el is not string s)
                    {
                        allStrings = false;
                        break;
                    }
                    ss.Add(s);
                }
                if (allStrings && ss.Count > 0)
                {
                    return DynamoAttributeValue.FromSs(ss.Distinct(StringComparer.Ordinal).OrderBy(x => x, StringComparer.Ordinal));
                }
            }
            if (setType == "NS" && val is System.Collections.IEnumerable nsEnum && val is not string && val is not byte[] && val is not System.Collections.IDictionary)
            {
                var liveNums = new List<string>();
                var liveIsStr = new List<bool>();
                bool allNums = true;
                foreach (var el in nsEnum)
                {
                    switch (el)
                    {
                        case long l:
                            liveNums.Add(l.ToString(CultureInfo.InvariantCulture));
                            liveIsStr.Add(false);
                            break;
                        case int i:
                            liveNums.Add(i.ToString(CultureInfo.InvariantCulture));
                            liveIsStr.Add(false);
                            break;
                        case double d when double.IsFinite(d):
                            liveNums.Add(FormatFloatGoG(d));
                            liveIsStr.Add(false);
                            break;
                        case float f when float.IsFinite(f):
                            liveNums.Add(FormatFloatGoG(f));
                            liveIsStr.Add(false);
                            break;
                        case decimal dec:
                            liveNums.Add(dec.ToString(CultureInfo.InvariantCulture));
                            liveIsStr.Add(false);
                            break;
                        case string s when NumRegex().IsMatch(s.Trim()):
                            liveNums.Add(s);
                            liveIsStr.Add(true);
                            break;
                        default:
                            allNums = false;
                            break;
                    }
                    if (!allNums) break;
                }
                if (allNums && liveNums.Count > 0)
                {
                    if (meta.NsExact.TryGetValue(path, out var exact) && NsExactMatchesLive(exact, liveNums, liveIsStr))
                    {
                        return DynamoAttributeValue.FromNs(DedupNumericStrings(exact));
                    }
                    return DynamoAttributeValue.FromNs(DedupNumericStrings(liveNums));
                }
            }
            if (setType == "BS" && val is System.Collections.IEnumerable bsList && val is not string && val is not byte[] && val is not System.Collections.IDictionary)
            {
                var bytesList = new List<byte[]>();
                bool allBytes = true;
                foreach (var el in bsList)
                {
                    if (el is Blob blob) bytesList.Add(blob.ByteString.ToByteArray());
                    else if (el is byte[] raw) bytesList.Add(raw);
                    else
                    {
                        allBytes = false;
                        break;
                    }
                }
                if (allBytes && bytesList.Count > 0)
                {
                    return DynamoAttributeValue.FromBs(DedupByteArrays(bytesList));
                }
            }
        }
        if (meta.BigNums.TryGetValue(path, out var bigNum) && val is string bigStr && bigStr == bigNum)
        {
            return DynamoAttributeValue.FromN(bigNum);
        }

        return val switch
        {
            null => DynamoAttributeValue.FromNull(true),
            bool b => DynamoAttributeValue.FromBool(b),
            long l => DynamoAttributeValue.FromN(l.ToString(CultureInfo.InvariantCulture)),
            int i => DynamoAttributeValue.FromN(i.ToString(CultureInfo.InvariantCulture)),
            double d => DynamoAttributeValue.FromN(FormatFloatGoG(d)),
            float f => DynamoAttributeValue.FromN(FormatFloatGoG(f)),
            decimal dec => DynamoAttributeValue.FromN(dec.ToString(CultureInfo.InvariantCulture)),
            Blob blob => DynamoAttributeValue.FromB(blob.ByteString.ToByteArray()),
            byte[] bytes => DynamoAttributeValue.FromB(bytes),
            string s => DynamoAttributeValue.FromS(s),
            IList<object?> list => DynamoAttributeValue.FromL(list.Select((item, idx) => FromNative($"{path}[{idx}]", item, meta))),
            IDictionary<string, object?> dict => DynamoAttributeValue.FromM(dict.ToDictionary(
                kv => kv.Key,
                kv => FromNative($"{path}.{EscapeMetaPathSegment(kv.Key)}", kv.Value, meta))),
            _ => DynamoAttributeValue.FromS(val.ToString() ?? ""),
        };
    }
}

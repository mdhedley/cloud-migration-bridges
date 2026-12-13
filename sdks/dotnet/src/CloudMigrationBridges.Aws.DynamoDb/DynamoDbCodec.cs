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
            expAdjust = int.Parse(s[(eIdx + 1)..], CultureInfo.InvariantCulture);
            if (Math.Abs(expAdjust) > 10000)
            {
                throw new ValidationException($"Exponent {expAdjust} out of ELEN range");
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
            nativeFields[k] = ToNative(k, v, meta);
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
            result[k] = FromNative(k, v, meta);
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

    private static string DoubleToFixedPlain(double d)
    {
        var s = d.ToString("G", CultureInfo.InvariantCulture);
        var eIdx = s.IndexOfAny(['e', 'E']);
        if (eIdx < 0) return s;

        var neg = s.StartsWith('-');
        var body = neg ? s[1..eIdx] : s[..eIdx];
        var dot = body.IndexOf('.');
        var mant = dot >= 0 ? body[..dot] + body[(dot + 1)..] : body;
        var intDigits = dot >= 0 ? dot : body.Length;
        var exp = int.Parse(s[(eIdx + 1)..], CultureInfo.InvariantCulture) + intDigits;
        string plain;
        if (exp <= 0)
        {
            plain = $"0.{new string('0', -exp)}{mant}";
        }
        else if (exp >= mant.Length)
        {
            plain = $"{mant}{new string('0', exp - mant.Length)}";
        }
        else
        {
            plain = $"{mant[..exp]}.{mant[exp..]}";
        }
        return neg ? $"-{plain}" : plain;
    }

    private static object? EncodeNativeNumber(string raw)
    {
        if (!raw.Contains('.') && !raw.Contains('e') && !raw.Contains('E')
            && long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            && parsed.ToString(CultureInfo.InvariantCulture) == raw)
        {
            return parsed;
        }
        if (raw.Contains('.') && !raw.Contains('e') && !raw.Contains('E') && raw.Length <= 15
            && double.TryParse(raw, NumberStyles.Float, CultureInfo.InvariantCulture, out var d)
            && double.IsFinite(d)
            && DoubleToFixedPlain(d) == raw)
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
                    map[k] = ToNative($"{path}.{k}", v, meta);
                }
                return map;
            }
            case DynamoAttributeType.Ss:
                meta.Sets[path] = "SS";
                return av.Ss!.Distinct(StringComparer.Ordinal).OrderBy(x => x, StringComparer.Ordinal).ToList();
            case DynamoAttributeType.Ns:
            {
                meta.Sets[path] = "NS";
                var dedup = av.Ns!.Distinct(StringComparer.Ordinal).ToList();
                meta.NsExact[path] = dedup;
                return dedup.Select(r => EncodeNativeNumber(r) ?? r).ToList();
            }
            case DynamoAttributeType.Bs:
                meta.Sets[path] = "BS";
                return av.Bs!.Select(Blob.CopyFrom).ToList();
            default:
                return null;
        }
    }

    private static DynamoAttributeValue FromNative(string path, object? val, MetaReader meta)
    {
        if (meta.Sets.TryGetValue(path, out var setType))
        {
            if (setType == "SS" && val is IEnumerable<object?> ssList)
            {
                return DynamoAttributeValue.FromSs(ssList.Select(x => x?.ToString() ?? "").OrderBy(x => x, StringComparer.Ordinal));
            }
            if (setType == "NS")
            {
                if (meta.NsExact.TryGetValue(path, out var exact) && exact.Count > 0)
                {
                    return DynamoAttributeValue.FromNs(exact);
                }
                if (val is IEnumerable<object?> nsList)
                {
                    return DynamoAttributeValue.FromNs(nsList.Select(FormatNumber));
                }
            }
            if (setType == "BS" && val is System.Collections.IEnumerable bsList && val is not string && val is not byte[])
            {
                var bytesList = new List<byte[]>();
                foreach (var el in bsList)
                {
                    bytesList.Add(ExtractBytes(el));
                }
                return DynamoAttributeValue.FromBs(bytesList);
            }
        }
        if (meta.BigNums.TryGetValue(path, out var bigNum))
        {
            return DynamoAttributeValue.FromN(bigNum);
        }

        return val switch
        {
            null => DynamoAttributeValue.FromNull(true),
            bool b => DynamoAttributeValue.FromBool(b),
            long l => DynamoAttributeValue.FromN(l.ToString(CultureInfo.InvariantCulture)),
            int i => DynamoAttributeValue.FromN(i.ToString(CultureInfo.InvariantCulture)),
            double d => DynamoAttributeValue.FromN(FormatNumber(d)),
            decimal dec => DynamoAttributeValue.FromN(dec.ToString(CultureInfo.InvariantCulture)),
            Blob blob => DynamoAttributeValue.FromB(blob.ByteString.ToByteArray()),
            byte[] bytes => DynamoAttributeValue.FromB(bytes),
            string s => DynamoAttributeValue.FromS(s),
            IList<object?> list => DynamoAttributeValue.FromL(list.Select((item, idx) => FromNative($"{path}[{idx}]", item, meta))),
            IDictionary<string, object?> dict => DynamoAttributeValue.FromM(dict.ToDictionary(
                kv => kv.Key,
                kv => FromNative($"{path}.{kv.Key}", kv.Value, meta))),
            _ => DynamoAttributeValue.FromS(val.ToString() ?? ""),
        };
    }

    private static string FormatNumber(object? n)
    {
        if (n is double d)
        {
            return d.ToString("G", CultureInfo.InvariantCulture);
        }
        return Convert.ToString(n, CultureInfo.InvariantCulture) ?? "0";
    }

    private static byte[] ExtractBytes(object? o) => o switch
    {
        Blob blob => blob.ByteString.ToByteArray(),
        byte[] raw => raw,
        _ => [],
    };
}

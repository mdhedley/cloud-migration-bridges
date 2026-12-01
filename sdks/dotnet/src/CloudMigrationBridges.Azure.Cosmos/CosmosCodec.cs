using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using CloudMigrationBridges.Core;
using Google.Cloud.Firestore;

namespace CloudMigrationBridges.Azure.Cosmos;

public enum LargeItemOverflowMode
{
    AutoChunk,
    Reject413,
}

public sealed record PatchOperation(string Op, string Path, object? Value = null, string? From = null);

public sealed record CosmosOverflowChunk(string Id, Dictionary<string, object?> Fields);

public sealed record CosmosEncodedDocument(
    Dictionary<string, object?> Fields,
    IReadOnlyList<CosmosOverflowChunk> OverflowChunks);

public static partial class CosmosCodec
{
    public const int MaxCosmosItemBytes = 2 * 1024 * 1024;
    public const int FirestoreNativeLimitBytes = 1048576;
    public const string OverflowCollection = "_cosmos_overflow";
    public const int OverflowChunkSize = 700 * 1024;
    public const string OverflowCountField = "_cosmos_overflow_chunks";
    public const string OverflowSizeField = "_cosmos_overflow_bytes";
    public const int MaxPatchOps = 10;
    public const string StrictRawField = "_cosmos_raw";
    public const string StrictPkField = "_cosmos_pk";
    public const string StrictVerField = "_cosmos_schema_v";
    public const string ExpireAtField = "_bridge_expire_at";

    private static readonly HashSet<string> SystemFields = ["_rid", "_self", "_etag", "_ts", "_attachments"];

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

    public static string EncodeDocKeyComponent(string value)
    {
        if (IsPlainSafeKey(value)) return value;
        var b64 = Convert.ToBase64String(Encoding.UTF8.GetBytes(value))
            .Replace('+', '-')
            .Replace('/', '_')
            .TrimEnd('=');
        return $"~b64u~{b64}";
    }

    public static string EncodeOrderedStringKey(string value)
    {
        if (IsPlainSafeKey(value)) return value;
        return $"~x~{Convert.ToHexString(Encoding.UTF8.GetBytes(value)).ToLowerInvariant()}";
    }

    public static string CosmosDocId(object? partitionKey, string itemId)
    {
        string pk = partitionKey is null ? "__undefined__" : Convert.ToString(partitionKey, CultureInfo.InvariantCulture) ?? "__undefined__";
        return $"{EncodeDocKeyComponent(pk)}#~#{EncodeDocKeyComponent(itemId)}";
    }

    public static string TableDocId(string partitionKey, string rowKey) =>
        $"{EncodeDocKeyComponent(partitionKey)}#~#{EncodeOrderedStringKey(rowKey)}";

    public static string OverflowChunkId(string containerId, string docId, int index) =>
        $"{containerId}__{docId}__{index:D4}";

    public static string FormatCosmosEtag(long updateTimeNs) => $"\"{updateTimeNs:D20}\"";

    public static long ParseCosmosEtag(string etag)
    {
        var trimmed = etag.Trim();
        if (trimmed.StartsWith("W/", StringComparison.Ordinal))
            trimmed = trimmed[2..].Trim();
        trimmed = trimmed.Trim('"');
        if (long.TryParse(trimmed, NumberStyles.Integer, CultureInfo.InvariantCulture, out long val) && val > 0)
            return val;
        throw new CosmosPreconditionFailedException($"Invalid ETag: {etag}");
    }

    public static string FormatAzureTableEtag(long updateTimeNs) => $"\"0x{updateTimeNs:X16}\"";

    public static Dictionary<string, object?> StripSystemFields(IReadOnlyDictionary<string, object?> item)
    {
        var outMap = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var (k, v) in item)
        {
            if (!SystemFields.Contains(k))
            {
                outMap[k] = DeepClone(v);
            }
        }
        return outMap;
    }

    public static bool IsDocExpired(IReadOnlyDictionary<string, object?>? fields)
    {
        if (fields is null || !fields.TryGetValue(ExpireAtField, out var raw) || raw is null)
        {
            return false;
        }
        var now = DateTimeOffset.UtcNow;
        if (raw is Timestamp ts) return ts.ToDateTimeOffset() <= now;
        if (raw is DateTime dt) return new DateTimeOffset(DateTime.SpecifyKind(dt, DateTimeKind.Utc)) <= now;
        if (raw is DateTimeOffset dto) return dto <= now;
        return false;
    }

    public static object? DeepClone(object? val)
    {
        if (val is null) return null;
        if (val is IReadOnlyDictionary<string, object?> roDict)
        {
            var copy = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var (k, v) in roDict) copy[k] = DeepClone(v);
            return copy;
        }
        if (val is IDictionary<string, object?> dict)
        {
            var copy = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var (k, v) in dict) copy[k] = DeepClone(v);
            return copy;
        }
        if (val is IEnumerable<object?> list && val is not string && val is not byte[])
        {
            return list.Select(DeepClone).ToList();
        }
        if (val is JsonElement je) return NormalizeJsonElement(je);
        return val;
    }

    internal static object? NormalizeJsonElement(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.Number => el.TryGetInt64(out long l) ? (object)l : el.GetDouble(),
        JsonValueKind.String => el.GetString(),
        JsonValueKind.Array => el.EnumerateArray().Select(NormalizeJsonElement).ToList(),
        JsonValueKind.Object => el.EnumerateObject().ToDictionary(p => p.Name, p => NormalizeJsonElement(p.Value), StringComparer.Ordinal),
        _ => el.ToString(),
    };

    private static long ParseValidTtl(object ttlObj)
    {
        if (ttlObj is JsonElement je)
        {
            ttlObj = NormalizeJsonElement(je) ?? throw new CosmosBadRequestException("Document 'ttl' field must be an integer");
        }
        switch (ttlObj)
        {
            case sbyte v: return v;
            case byte v: return v;
            case short v: return v;
            case ushort v: return v;
            case int v: return v;
            case uint v: return v;
            case long v: return v;
            case ulong v when v <= long.MaxValue: return (long)v;
            case float f:
                if (!float.IsFinite(f) || Math.Truncate(f) != f)
                    throw new CosmosBadRequestException("Document 'ttl' field must be an integer");
                return (long)f;
            case double d:
                if (!double.IsFinite(d) || Math.Truncate(d) != d)
                    throw new CosmosBadRequestException("Document 'ttl' field must be an integer");
                return (long)d;
            case decimal dec:
                if (decimal.Truncate(dec) != dec)
                    throw new CosmosBadRequestException("Document 'ttl' field must be an integer");
                return (long)dec;
            default:
                throw new CosmosBadRequestException("Document 'ttl' field must be an integer");
        }
    }

    public static CosmosEncodedDocument EncodeCosmosDocumentWithOverflow(
        IReadOnlyDictionary<string, object?> item,
        object? partitionKey,
        string containerId,
        string docId,
        SchemaMode schemaMode,
        LargeItemOverflowMode overflowMode = LargeItemOverflowMode.AutoChunk,
        bool strictItemLimit = true)
    {
        if (!item.TryGetValue("id", out var rawId) || rawId is not string itemId || string.IsNullOrWhiteSpace(itemId))
        {
            throw new CosmosBadRequestException("Document must contain a non-empty string 'id'");
        }

        var clean = StripSystemFields(item);
        byte[] rawBytes = JsonSerializer.SerializeToUtf8Bytes(clean);
        if (strictItemLimit && rawBytes.Length > MaxCosmosItemBytes)
        {
            throw new CosmosPayloadTooLargeException("Request size is too large (exceeds 2 MiB Cosmos item limit)");
        }

        DateTime? expireAt = null;
        if (clean.TryGetValue("ttl", out var ttlObj) && ttlObj is not null)
        {
            long ttlSec = ParseValidTtl(ttlObj);
            if (ttlSec == -1)
            {
                expireAt = null;
            }
            else if (ttlSec <= 0)
            {
                throw new CosmosBadRequestException("Document 'ttl' must be -1 or a positive integer");
            }
            else
            {
                expireAt = DateTimeOffset.UtcNow.AddSeconds(ttlSec).UtcDateTime;
            }
        }

        string pkStr = partitionKey is null
            ? "__undefined__"
            : Convert.ToString(partitionKey, CultureInfo.InvariantCulture) ?? "__undefined__";

        var overflowChunks = new List<CosmosOverflowChunk>();
        Dictionary<string, object?> fields;

        if (rawBytes.Length > FirestoreNativeLimitBytes)
        {
            if (overflowMode == LargeItemOverflowMode.Reject413)
            {
                throw new CosmosPayloadTooLargeException("Item exceeds 1 MiB Firestore limit in REJECT_413 mode");
            }
            int numChunks = (rawBytes.Length + OverflowChunkSize - 1) / OverflowChunkSize;
            fields = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["id"] = itemId,
                [OverflowCountField] = (long)numChunks,
                [OverflowSizeField] = (long)rawBytes.Length,
                [StrictPkField] = pkStr,
            };
            if (clean.TryGetValue("ttl", out var ttlVal))
            {
                fields["ttl"] = ttlVal;
            }
            for (int i = 0; i < numChunks; i++)
            {
                int start = i * OverflowChunkSize;
                int len = Math.Min(OverflowChunkSize, rawBytes.Length - start);
                var cfields = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["chunk"] = Convert.ToBase64String(rawBytes, start, len),
                };
                if (expireAt.HasValue)
                {
                    cfields[ExpireAtField] = expireAt.Value;
                }
                overflowChunks.Add(new CosmosOverflowChunk(OverflowChunkId(containerId, docId, i), cfields));
            }
        }
        else if (schemaMode == SchemaMode.StrictEnvelope)
        {
            fields = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["id"] = itemId,
                [StrictRawField] = Encoding.UTF8.GetString(rawBytes),
                [StrictPkField] = pkStr,
                [StrictVerField] = 1L,
            };
            if (clean.TryGetValue("ttl", out var ttlVal))
            {
                fields["ttl"] = ttlVal;
            }
        }
        else
        {
            fields = (Dictionary<string, object?>)DeepClone(clean)!;
        }

        if (expireAt.HasValue)
        {
            fields[ExpireAtField] = expireAt.Value;
        }
        else
        {
            fields.Remove(ExpireAtField);
        }

        return new CosmosEncodedDocument(fields, overflowChunks);
    }

    public static Dictionary<string, object?> ItemToDocumentFields(
        IReadOnlyDictionary<string, object?> item,
        object? partitionKey,
        SchemaMode schemaMode,
        LargeItemOverflowMode overflowMode = LargeItemOverflowMode.AutoChunk,
        bool strictItemLimit = true) =>
        EncodeCosmosDocumentWithOverflow(item, partitionKey, "", "", schemaMode, overflowMode, strictItemLimit).Fields;

    public static Dictionary<string, object?> DocumentFieldsToCosmosItem(
        IReadOnlyDictionary<string, object?> fields,
        string dbId,
        string containerId,
        string docId,
        long updateTimeNs,
        Func<string, IReadOnlyDictionary<string, object?>?>? fetchChunk = null)
    {
        Dictionary<string, object?> outMap;
        if (fields.TryGetValue(OverflowCountField, out var cntObj)
            && cntObj is not null
            && Convert.ToInt64(cntObj, CultureInfo.InvariantCulture) is long nChunks
            && nChunks > 0)
        {
            if (fetchChunk is null)
            {
                throw new CosmosBadRequestException("Overflow document requires chunk fetcher for reassembly");
            }
            using var ms = new MemoryStream();
            for (int i = 0; i < (int)nChunks; i++)
            {
                string cid = OverflowChunkId(containerId, docId, i);
                var cdoc = fetchChunk(cid);
                if (cdoc is null || !cdoc.TryGetValue("chunk", out var b64Obj) || b64Obj is not string b64)
                {
                    throw new CosmosNotFoundException($"Missing overflow chunk: {cid}");
                }
                byte[] part = Convert.FromBase64String(b64);
                ms.Write(part, 0, part.Length);
            }
            using var doc = JsonDocument.Parse(ms.ToArray());
            outMap = (Dictionary<string, object?>)NormalizeJsonElement(doc.RootElement)!;
        }
        else if (fields.TryGetValue(StrictRawField, out var rawObj) && rawObj is string rawJson)
        {
            using var doc = JsonDocument.Parse(rawJson);
            outMap = (Dictionary<string, object?>)NormalizeJsonElement(doc.RootElement)!;
        }
        else
        {
            outMap = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var (k, v) in fields)
            {
                if (k == ExpireAtField) continue;
                outMap[k] = DeepClone(v);
            }
        }
        string itemId = outMap.TryGetValue("id", out var idObj) && idObj is not null
            ? idObj.ToString()!
            : (fields.TryGetValue("id", out var fid) && fid is not null ? fid.ToString()! : docId);
        outMap["id"] = itemId;
        outMap["_rid"] = DeterministicRid("doc", dbId, containerId, docId);
        outMap["_self"] = $"dbs/{Uri.EscapeDataString(dbId)}/colls/{Uri.EscapeDataString(containerId)}/docs/{Uri.EscapeDataString(itemId)}/";
        outMap["_etag"] = FormatCosmosEtag(updateTimeNs);
        outMap["_attachments"] = "attachments/";
        outMap["_ts"] = updateTimeNs / 1_000_000_000L;
        return outMap;
    }

    private static string DeterministicRid(params string[] parts)
    {
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\0', parts)));
        return Convert.ToBase64String(hash, 0, 9).Replace('+', '-').Replace('/', '_').TrimEnd('=');
    }

    [GeneratedRegex(@"^\s*from\s+(\w+)\s+where\s+(.+)$", RegexOptions.IgnoreCase)]
    private static partial Regex CondRegex();

    public static Dictionary<string, object?> ApplyPatch(
        IReadOnlyDictionary<string, object?> existing,
        IReadOnlyList<PatchOperation> operations,
        string? condition = null)
    {
        if (operations.Count == 0 || operations.Count > MaxPatchOps)
            throw new CosmosBadRequestException($"Patch requires 1..{MaxPatchOps} operations");
        var doc = (Dictionary<string, object?>)DeepClone(existing)!;
        if (!string.IsNullOrWhiteSpace(condition) && !EvaluatePatchCondition(doc, condition))
            throw new CosmosPreconditionFailedException($"Patch condition not satisfied: {condition}");

        foreach (var op in operations)
        {
            if (string.IsNullOrEmpty(op.Path) || !op.Path.StartsWith('/') || op.Path == "/")
                throw new CosmosBadRequestException($"Invalid patch path: {op.Path}");
            string kind = op.Op.ToLowerInvariant();
            string[] segs = op.Path[1..].Split('/').Select(s => s.Replace("~1", "/").Replace("~0", "~")).ToArray();
            switch (kind)
            {
                case "add":
                case "set":
                case "replace":
                    ApplySet(doc, segs, DeepClone(op.Value), mustExist: kind == "replace", allowAppend: kind == "add");
                    break;
                case "remove":
                    ApplyRemove(doc, segs);
                    break;
                case "incr":
                    ApplyIncr(doc, segs, op.Value ?? 0);
                    break;
                case "move":
                    if (string.IsNullOrEmpty(op.From) || !op.From.StartsWith('/') || op.From == "/")
                        throw new CosmosBadRequestException("move requires valid from path");
                    string[] fromSegs = op.From[1..].Split('/').Select(s => s.Replace("~1", "/").Replace("~0", "~")).ToArray();
                    object? moved = RemoveAndReturn(doc, fromSegs);
                    ApplySet(doc, segs, moved, mustExist: false, allowAppend: true);
                    break;
                default:
                    throw new CosmosBadRequestException($"Unsupported patch op: {op.Op}");
            }
        }
        return doc;
    }

    private static void ApplySet(object? target, string[] segs, object? val, bool mustExist, bool allowAppend)
    {
        if (allowAppend && segs.Length >= 2 && segs[^1] == "-")
        {
            object? arrParent = target;
            for (int i = 0; i < segs.Length - 2; i++)
            {
                if (arrParent is IDictionary<string, object?> pd)
                {
                    if (!pd.TryGetValue(segs[i], out var nxt) || nxt is null)
                    {
                        nxt = new Dictionary<string, object?>(StringComparer.Ordinal);
                        pd[segs[i]] = nxt;
                    }
                    arrParent = nxt;
                }
            }
            if (arrParent is IDictionary<string, object?> pm)
            {
                string arrField = segs[^2];
                if (!pm.TryGetValue(arrField, out var existingArr) || existingArr is null)
                {
                    pm[arrField] = new List<object?> { val };
                    return;
                }
                if (existingArr is IList<object?> arrList)
                {
                    arrList.Add(val);
                    return;
                }
                throw new CosmosBadRequestException($"Field {arrField} is not an array");
            }
        }

        object? cur = target;
        for (int i = 0; i < segs.Length - 1; i++)
        {
            string seg = segs[i];
            if (cur is IDictionary<string, object?> d)
            {
                if (!d.TryGetValue(seg, out var next) || next is null)
                {
                    if (mustExist) throw new CosmosBadRequestException($"Path segment missing: {seg}");
                    next = new Dictionary<string, object?>(StringComparer.Ordinal);
                    d[seg] = next;
                }
                cur = next;
            }
            else if (cur is IList<object?> list && int.TryParse(seg, out int idx) && idx >= 0 && idx < list.Count)
            {
                cur = list[idx];
            }
            else
            {
                throw new CosmosBadRequestException($"Invalid patch path at {seg}");
            }
        }
        string last = segs[^1];
        if (cur is IDictionary<string, object?> dm)
        {
            if (mustExist && !dm.ContainsKey(last))
                throw new CosmosBadRequestException($"Target path does not exist: {last}");
            dm[last] = val;
        }
        else if (cur is IList<object?> lm)
        {
            if (last == "-" && allowAppend) { lm.Add(val); return; }
            int idx = int.Parse(last, CultureInfo.InvariantCulture);
            if (allowAppend && idx >= 0 && idx <= lm.Count) { lm.Insert(idx, val); return; }
            if (idx < 0 || idx >= lm.Count) throw new CosmosBadRequestException($"Index out of range: {idx}");
            lm[idx] = val;
        }
    }

    private static object? RemoveAndReturn(object? target, string[] segs)
    {
        object? cur = target;
        for (int i = 0; i < segs.Length - 1; i++)
        {
            cur = cur is IDictionary<string, object?> d && d.TryGetValue(segs[i], out var next) ? next : null;
        }
        string last = segs[^1];
        if (cur is IDictionary<string, object?> dm && dm.Remove(last, out var removed))
            return removed;
        if (cur is IList<object?> lm && int.TryParse(last, out int idx) && idx >= 0 && idx < lm.Count)
        {
            var r = lm[idx];
            lm.RemoveAt(idx);
            return r;
        }
        throw new CosmosBadRequestException($"Target path missing for remove/move: {last}");
    }

    private static void ApplyRemove(object? target, string[] segs) => _ = RemoveAndReturn(target, segs);

    private static void ApplyIncr(object? target, string[] segs, object deltaObj)
    {
        object? cur = target;
        for (int i = 0; i < segs.Length - 1; i++)
        {
            cur = cur is IDictionary<string, object?> d && d.TryGetValue(segs[i], out var next) ? next : null;
        }
        if (cur is not IDictionary<string, object?> dm)
            throw new CosmosBadRequestException("incr target must be an object property");
        string last = segs[^1];
        double baseVal = dm.TryGetValue(last, out var curVal) && curVal is not null
            ? Convert.ToDouble(curVal, CultureInfo.InvariantCulture)
            : 0d;
        double delta = Convert.ToDouble(deltaObj, CultureInfo.InvariantCulture);
        double res = baseVal + delta;
        dm[last] = Math.Abs(res % 1) < 1e-12 ? (object)(long)res : res;
    }

    private static bool EvaluatePatchCondition(IReadOnlyDictionary<string, object?> doc, string cond)
    {
        var m = CondRegex().Match(cond);
        string alias = m.Success ? m.Groups[1].Value : "c";
        string expr = m.Success ? m.Groups[2].Value.Trim() : cond.Trim();
        return CosmosSqlEngine.EvalPredicate(expr, new Dictionary<string, object?>(StringComparer.Ordinal) { [alias] = doc }, null);
    }
}

using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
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

    private static string EncodeRidBytes(byte[] raw) =>
        Convert.ToBase64String(raw).Replace('/', '-');

    private static byte[] RidDbBytes(string db)
    {
        byte[] h = SHA256.HashData(Encoding.UTF8.GetBytes($"db\0{db}"));
        byte[] b = new byte[4];
        Buffer.BlockCopy(h, 0, b, 0, 4);
        b[0] |= 1;
        b[3] &= 0x7f;
        return b;
    }

    private static byte[] RidCollBytes(string db, string coll)
    {
        byte[] h = SHA256.HashData(Encoding.UTF8.GetBytes($"coll\0{db}\0{coll}"));
        byte[] b = new byte[4];
        Buffer.BlockCopy(h, 0, b, 0, 4);
        b[0] |= 0x81;
        return b;
    }

    private static byte[] RidDocBytes(string db, string coll, string docId)
    {
        byte[] h = SHA256.HashData(Encoding.UTF8.GetBytes($"doc\0{db}\0{coll}\0{docId}"));
        byte[] b = new byte[8];
        Buffer.BlockCopy(h, 0, b, 0, 8);
        b[0] |= 1;
        b[7] &= 0x0f;
        return b;
    }

    public static string DeterministicRid(params string[] parts)
    {
        if (parts.Length >= 2 && parts[0] == "db")
        {
            return EncodeRidBytes(RidDbBytes(parts[1]));
        }
        if (parts.Length >= 3 && parts[0] == "coll")
        {
            byte[] raw = new byte[8];
            Buffer.BlockCopy(RidDbBytes(parts[1]), 0, raw, 0, 4);
            Buffer.BlockCopy(RidCollBytes(parts[1], parts[2]), 0, raw, 4, 4);
            return EncodeRidBytes(raw);
        }
        if (parts.Length >= 4 && parts[0] == "doc")
        {
            byte[] raw = new byte[16];
            Buffer.BlockCopy(RidDbBytes(parts[1]), 0, raw, 0, 4);
            Buffer.BlockCopy(RidCollBytes(parts[1], parts[2]), 0, raw, 4, 4);
            Buffer.BlockCopy(RidDocBytes(parts[1], parts[2], parts[3]), 0, raw, 8, 8);
            return EncodeRidBytes(raw);
        }
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(string.Join('\0', parts)));
        byte[] fallback = new byte[16];
        Buffer.BlockCopy(hash, 0, fallback, 0, 16);
        fallback[0] |= 1;
        fallback[3] &= 0x7f;
        fallback[4] |= 0x81;
        fallback[8] |= 1;
        fallback[15] &= 0x0f;
        return EncodeRidBytes(fallback);
    }

    internal static BatchValue ToKernelBatchValue(object? val) => val switch
    {
        null => BatchValue.Null,
        BatchValue bv => bv,
        Timestamp ts => BatchValue.FromString(ts.ToDateTimeOffset().ToString("O", CultureInfo.InvariantCulture)),
        Blob blob => BatchValue.FromBytes(blob.ByteString.ToByteArray()),
        IReadOnlyDictionary<string, object?> dict => ConvertDictToBatchValue(dict),
        System.Collections.IDictionary rawDict => ConvertNonGenericDictToBatchValue(rawDict),
        System.Collections.IEnumerable list when val is not string && val is not byte[] => ConvertListToBatchValue(list),
        _ => BatchValue.FromClrObject(val),
    };

    private static BatchValue ConvertDictToBatchValue(IReadOnlyDictionary<string, object?> dict)
    {
        var fields = new List<BatchField>(dict.Count);
        foreach (var (k, v) in dict)
        {
            fields.Add(new BatchField(k, ToKernelBatchValue(v)));
        }
        return BatchValue.FromObject(fields);
    }

    private static BatchValue ConvertNonGenericDictToBatchValue(System.Collections.IDictionary dict)
    {
        var fields = new List<BatchField>(dict.Count);
        foreach (System.Collections.DictionaryEntry entry in dict)
        {
            string k = Convert.ToString(entry.Key, CultureInfo.InvariantCulture) ?? string.Empty;
            fields.Add(new BatchField(k, ToKernelBatchValue(entry.Value)));
        }
        return BatchValue.FromObject(fields);
    }

    private static BatchValue ConvertListToBatchValue(System.Collections.IEnumerable list)
    {
        var items = new List<BatchValue>();
        foreach (var el in list)
        {
            items.Add(ToKernelBatchValue(el));
        }
        return BatchValue.FromArray(items);
    }

    internal static CosmosBridgeException MapKernelException(BridgeQueryException ex) => ex.HttpStatus switch
    {
        404 => new CosmosNotFoundException(ex.DiagnosticMessage, ex.SubStatus, ex.ErrorOrigin),
        409 => new CosmosConflictException(ex.DiagnosticMessage),
        412 => new CosmosPreconditionFailedException(ex.DiagnosticMessage, ex.ErrorOrigin),
        413 => new CosmosPayloadTooLargeException(ex.DiagnosticMessage),
        _ => new CosmosBadRequestException(ex.DiagnosticMessage, ex.SubStatus, ex.ErrorOrigin),
    };

    public static Dictionary<string, object?> ApplyPatch(
        IReadOnlyDictionary<string, object?> existing,
        IReadOnlyList<PatchOperation> operations,
        string? condition = null)
    {
        if (operations.Count == 0 || operations.Count > MaxPatchOps)
        {
            throw new CosmosBadRequestException($"Patch requires 1..{MaxPatchOps} operations", 0, "bridge-validation");
        }

        var opVals = new List<BatchValue>(operations.Count);
        foreach (var op in operations)
        {
            var fields = new List<BatchField>(4)
            {
                new("op", BatchValue.FromString(op.Op)),
                new("path", BatchValue.FromString(op.Path)),
            };
            if (!string.IsNullOrEmpty(op.From))
            {
                fields.Add(new BatchField("from", BatchValue.FromString(op.From)));
            }
            if (op.Value is not null)
            {
                fields.Add(new BatchField("value", ToKernelBatchValue(op.Value)));
            }
            else if (!string.Equals(op.Op, "remove", StringComparison.OrdinalIgnoreCase)
                     && !string.Equals(op.Op, "move", StringComparison.OrdinalIgnoreCase))
            {
                fields.Add(new BatchField("value", BatchValue.Null));
            }
            opVals.Add(BatchValue.FromObject(fields));
        }

        var reqFields = new List<BatchField>(3)
        {
            new("doc", ToKernelBatchValue(existing)),
            new("operations", BatchValue.FromArray(opVals)),
        };
        if (!string.IsNullOrWhiteSpace(condition))
        {
            reqFields.Add(new BatchField("condition", BatchValue.FromString(condition)));
        }

        try
        {
            var patched = BridgeQueryKernel.Shared.EvalCosmosPatch(BatchValue.FromObject(reqFields));
            return patched.ToClrObject() as Dictionary<string, object?>
                ?? throw new CosmosBadRequestException("Patch returned non-object document");
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
    }

    public static QueryCompileResult CompileCosmosSql(
        string queryText,
        IReadOnlyDictionary<string, object?>? parameters = null,
        string? partitionKey = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        string? containerId = null,
        long maxScanDocs = 0)
    {
        string effectiveSql = string.IsNullOrWhiteSpace(queryText) ? "SELECT * FROM c" : queryText;
        var reqFields = new List<BatchField>(8)
        {
            new("dialect", BatchValue.FromString("cosmos-sql")),
            new("query", BatchValue.FromString(effectiveSql)),
            new("schemaMode", BatchValue.FromString(schemaMode.ToWireValue())),
        };
        if (parameters is { Count: > 0 })
        {
            reqFields.Add(new BatchField("params", ToKernelBatchValue(parameters)));
        }
        if (!string.IsNullOrEmpty(containerId))
        {
            reqFields.Add(new BatchField("containerId", BatchValue.FromString(containerId)));
        }
        if (partitionKey is not null)
        {
            reqFields.Add(new BatchField("partitionKey", BatchValue.FromString(partitionKey)));
            reqFields.Add(new BatchField("hasPartitionKey", BatchValue.FromBool(true)));
        }
        if (maxScanDocs > 0)
        {
            reqFields.Add(new BatchField("maxScanDocs", BatchValue.FromInt64(maxScanDocs)));
        }
        try
        {
            return BridgeQueryKernel.Shared.CompileQuery(BatchValue.FromObject(reqFields));
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
    }

    public static IReadOnlyList<object?> ExecuteCosmosSql(
        string? queryText,
        IReadOnlyList<IReadOnlyDictionary<string, object?>> docs,
        IReadOnlyDictionary<string, object?>? parameters = null,
        string? partitionKey = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        int? maxScanDocsOverride = null)
    {
        string effectiveSql = string.IsNullOrWhiteSpace(queryText) ? "SELECT * FROM c" : queryText;
        var compiled = CompileCosmosSql(effectiveSql, parameters, partitionKey, schemaMode, maxScanDocs: maxScanDocsOverride ?? 0);

        var extraFields = new List<BatchField>(1);
        if (parameters is { Count: > 0 })
        {
            extraFields.Add(new BatchField("params", ToKernelBatchValue(parameters)));
        }

        try
        {
            bool canChunk = !BridgeQueryKernel.HasGlobalCosmosSqlClause(effectiveSql);
            var rows = BridgeQueryKernel.Shared.EvalProjectedResidualScan(
                "cosmos-sql",
                effectiveSql,
                compiled,
                docs,
                extraFields,
                ToKernelBatchValue,
                schemaMode,
                BridgeQueryKernel.DefaultResidualChunkSize,
                maxScanDocsOverride,
                canChunk);
            var outList = new List<object?>(rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                outList.Add(rows[i].ToClrObject());
            }
            return outList;
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
    }

    public static IReadOnlyList<Dictionary<string, object?>> EvaluateTableOData(
        string? filter,
        IReadOnlyList<IReadOnlyDictionary<string, object?>> entities,
        IReadOnlyList<string>? selectFields = null,
        string? tableName = null,
        int? maxScanDocsOverride = null)
    {
        string effectiveFilter = filter ?? string.Empty;
        var compileFields = new List<BatchField>(4)
        {
            new("dialect", BatchValue.FromString("table-odata")),
            new("query", BatchValue.FromString(effectiveFilter)),
        };
        if (!string.IsNullOrEmpty(tableName))
        {
            compileFields.Add(new BatchField("table", BatchValue.FromString(tableName)));
        }
        if (selectFields is { Count: > 0 })
        {
            compileFields.Add(new BatchField("selectFields", BatchValue.FromArray(selectFields.Select(BatchValue.FromString).ToArray())));
        }

        try
        {
            var compiled = BridgeQueryKernel.Shared.CompileQuery(BatchValue.FromObject(compileFields));
            var extraFields = new List<BatchField>(1);
            if (selectFields is { Count: > 0 })
            {
                extraFields.Add(new BatchField("selectFields", BatchValue.FromArray(selectFields.Select(BatchValue.FromString).ToArray())));
            }

            var matched = BridgeQueryKernel.Shared.EvalProjectedResidualScan(
                "table-odata",
                effectiveFilter,
                compiled,
                entities,
                extraFields,
                ToKernelBatchValue,
                SchemaMode.BilingualNative,
                BridgeQueryKernel.DefaultResidualChunkSize,
                maxScanDocsOverride,
                canChunk: true);

            var outList = new List<Dictionary<string, object?>>(matched.Count);
            for (int i = 0; i < matched.Count; i++)
            {
                if (matched[i].ToClrObject() is Dictionary<string, object?> dict)
                {
                    outList.Add(dict);
                }
            }
            return outList;
        }
        catch (BridgeQueryException ex)
        {
            throw MapKernelException(ex);
        }
    }
}

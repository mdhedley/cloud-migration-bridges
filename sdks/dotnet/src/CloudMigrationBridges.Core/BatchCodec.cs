using System.Buffers;
using System.Buffers.Binary;
using System.Collections;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace CloudMigrationBridges.Core;

/// <summary>
/// Wire tag for compact zero-reflection <c>batchcodec</c> values.
/// </summary>
public enum BatchValueKind : byte
{
    Null = 0x00,
    Bool = 0x01,
    Int64 = 0x02,
    Uint64 = 0x03,
    Float64 = 0x04,
    String = 0x05,
    Bytes = 0x06,
    RawJson = 0x07,
    Array = 0x08,
    Object = 0x09,
}

public readonly record struct BatchField(string Key, BatchValue Value);

/// <summary>
/// Tagged union representing a <c>batchcodec</c> value without reflection.
/// Preserves exact 64-bit signed/unsigned integers and raw UTF-8 JSON slices (&gt;2^53).
/// </summary>
public sealed class BatchValue
{
    private static readonly BatchValue NullInstance = new(BatchValueKind.Null);
    private static readonly BatchValue TrueInstance = new(BatchValueKind.Bool, boolVal: true);
    private static readonly BatchValue FalseInstance = new(BatchValueKind.Bool, boolVal: false);

    public BatchValueKind Kind { get; }
    public bool BoolVal { get; }
    public long Int64Val { get; }
    public ulong Uint64Val { get; }
    public double Float64Val { get; }
    public string? StringVal { get; }
    public byte[]? BytesVal { get; }
    public IReadOnlyList<BatchValue>? ArrayVal { get; }
    public IReadOnlyList<BatchField>? ObjectVal { get; }

    private BatchValue(
        BatchValueKind kind,
        bool boolVal = false,
        long int64Val = 0,
        ulong uint64Val = 0,
        double float64Val = 0,
        string? stringVal = null,
        byte[]? bytesVal = null,
        IReadOnlyList<BatchValue>? arrayVal = null,
        IReadOnlyList<BatchField>? objectVal = null)
    {
        Kind = kind;
        BoolVal = boolVal;
        Int64Val = int64Val;
        Uint64Val = uint64Val;
        Float64Val = float64Val;
        StringVal = stringVal;
        BytesVal = bytesVal;
        ArrayVal = arrayVal;
        ObjectVal = objectVal;
    }

    public static BatchValue Null => NullInstance;
    public static BatchValue FromBool(bool value) => value ? TrueInstance : FalseInstance;
    public static BatchValue FromInt64(long value) => new(BatchValueKind.Int64, int64Val: value);
    public static BatchValue FromUint64(ulong value) => new(BatchValueKind.Uint64, uint64Val: value);
    public static BatchValue FromFloat64(double value) => new(BatchValueKind.Float64, float64Val: value);
    public static BatchValue FromString(string value) => new(BatchValueKind.String, stringVal: value ?? string.Empty);
    public static BatchValue FromBytes(byte[] value) => new(BatchValueKind.Bytes, bytesVal: value ?? Array.Empty<byte>());
    public static BatchValue FromRawJson(byte[] utf8Json) => new(BatchValueKind.RawJson, bytesVal: utf8Json ?? Array.Empty<byte>());
    public static BatchValue FromRawJson(string json) => FromRawJson(Encoding.UTF8.GetBytes(json));
    public static BatchValue FromArray(IReadOnlyList<BatchValue> items) => new(BatchValueKind.Array, arrayVal: items);
    public static BatchValue FromObject(IReadOnlyList<BatchField> fields) => new(BatchValueKind.Object, objectVal: fields);

    public bool TryGet(string key, out BatchValue value)
    {
        if (Kind == BatchValueKind.Object && ObjectVal is not null)
        {
            for (int i = 0; i < ObjectVal.Count; i++)
            {
                if (string.Equals(ObjectVal[i].Key, key, StringComparison.Ordinal))
                {
                    value = ObjectVal[i].Value;
                    return true;
                }
            }
        }
        value = NullInstance;
        return false;
    }

    public object? ToClrObject()
    {
        switch (Kind)
        {
            case BatchValueKind.Null:
                return null;
            case BatchValueKind.Bool:
                return BoolVal;
            case BatchValueKind.Int64:
                return Int64Val;
            case BatchValueKind.Uint64:
                return Uint64Val <= long.MaxValue ? (object)(long)Uint64Val : Uint64Val;
            case BatchValueKind.Float64:
                return Float64Val;
            case BatchValueKind.String:
                return StringVal ?? string.Empty;
            case BatchValueKind.Bytes:
                if (BytesVal is null || BytesVal.Length == 0) return Array.Empty<byte>();
                var copy = new byte[BytesVal.Length];
                Buffer.BlockCopy(BytesVal, 0, copy, 0, BytesVal.Length);
                return copy;
            case BatchValueKind.RawJson:
                if (BytesVal is null || BytesVal.Length == 0) return null;
                using (var doc = JsonDocument.Parse(BytesVal))
                {
                    return ClrFromJsonElement(doc.RootElement);
                }
            case BatchValueKind.Array:
                if (ArrayVal is null) return new List<object?>();
                var list = new List<object?>(ArrayVal.Count);
                for (int i = 0; i < ArrayVal.Count; i++)
                {
                    list.Add(ArrayVal[i].ToClrObject());
                }
                return list;
            case BatchValueKind.Object:
                var dict = new Dictionary<string, object?>(ObjectVal?.Count ?? 0, StringComparer.Ordinal);
                if (ObjectVal is not null)
                {
                    for (int i = 0; i < ObjectVal.Count; i++)
                    {
                        dict[ObjectVal[i].Key] = ObjectVal[i].Value.ToClrObject();
                    }
                }
                return dict;
            default:
                return null;
        }
    }

    public static object? ClrFromJsonElement(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.Number => el.TryGetInt64(out long l)
            ? (object)l
            : (el.TryGetUInt64(out ulong u) ? (object)u : el.GetDouble()),
        JsonValueKind.String => el.GetString(),
        JsonValueKind.Array => el.EnumerateArray().Select(ClrFromJsonElement).ToList(),
        JsonValueKind.Object => el.EnumerateObject().ToDictionary(p => p.Name, p => ClrFromJsonElement(p.Value), StringComparer.Ordinal),
        _ => el.ToString(),
    };

    public static BatchValue FromClrObject(object? value) => FromClrObject(value, 0);

    private static BatchValue FromClrObject(object? value, int depth)
    {
        if (depth > BatchCodec.MaxNestingDepth)
        {
            throw new InvalidOperationException("batchcodec: maximum nesting depth exceeded");
        }
        switch (value)
        {
            case null:
                return Null;
            case BatchValue bv:
                return bv;
            case bool b:
                return FromBool(b);
            case sbyte sb:
                return FromInt64(sb);
            case byte by:
                return FromInt64(by);
            case short s:
                return FromInt64(s);
            case ushort us:
                return FromInt64(us);
            case int i:
                return FromInt64(i);
            case uint ui:
                return FromInt64(ui);
            case long l:
                return FromInt64(l);
            case ulong ul:
                return ul <= long.MaxValue ? FromInt64((long)ul) : FromUint64(ul);
            case float f:
                return FromFloat64(f);
            case double d:
                return FromFloat64(d);
            case decimal dec:
                if (decimal.Truncate(dec) == dec && dec >= long.MinValue && dec <= long.MaxValue)
                {
                    return FromInt64((long)dec);
                }
                return FromFloat64((double)dec);
            case string str:
                return FromString(str);
            case byte[] bytes:
                return FromBytes(bytes);
            case ReadOnlyMemory<byte> rom:
                return FromBytes(rom.ToArray());
            case DateTime dt:
                return FromString(dt.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
            case DateTimeOffset dto:
                return FromString(dto.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture));
            case JsonDocument jdoc:
                return FromJsonElement(jdoc.RootElement, depth);
            case JsonElement je:
                return FromJsonElement(je, depth);
            case IReadOnlyDictionary<string, BatchValue> bvMap:
            {
                var fields = new List<BatchField>(bvMap.Count);
                foreach (var (k, v) in bvMap)
                {
                    fields.Add(new BatchField(k, v));
                }
                return FromObject(fields);
            }
            case IReadOnlyDictionary<string, object?> roMap:
            {
                var fields = new List<BatchField>(roMap.Count);
                foreach (var (k, v) in roMap)
                {
                    fields.Add(new BatchField(k, FromClrObject(v, depth + 1)));
                }
                return FromObject(fields);
            }
            case IReadOnlyDictionary<string, string> strMap:
            {
                var fields = new List<BatchField>(strMap.Count);
                foreach (var (k, v) in strMap)
                {
                    fields.Add(new BatchField(k, v is null ? Null : FromString(v)));
                }
                return FromObject(fields);
            }
            case IDictionary dict:
            {
                var fields = new List<BatchField>(dict.Count);
                foreach (DictionaryEntry entry in dict)
                {
                    var key = Convert.ToString(entry.Key, CultureInfo.InvariantCulture) ?? string.Empty;
                    fields.Add(new BatchField(key, FromClrObject(entry.Value, depth + 1)));
                }
                return FromObject(fields);
            }
            case IReadOnlyList<BatchValue> bvList:
                return FromArray(bvList);
            case IEnumerable enumerable:
            {
                var arr = new List<BatchValue>();
                foreach (var item in enumerable)
                {
                    arr.Add(FromClrObject(item, depth + 1));
                }
                return FromArray(arr);
            }
            default:
                throw new NotSupportedException($"batchcodec: unsupported CLR value type {value.GetType().FullName}");
        }
    }

    private static BatchValue FromJsonElement(JsonElement el, int depth)
    {
        if (depth > BatchCodec.MaxNestingDepth)
        {
            throw new InvalidOperationException("batchcodec: maximum nesting depth exceeded");
        }
        switch (el.ValueKind)
        {
            case JsonValueKind.Null:
            case JsonValueKind.Undefined:
                return Null;
            case JsonValueKind.True:
                return TrueInstance;
            case JsonValueKind.False:
                return FalseInstance;
            case JsonValueKind.Number:
                if (el.TryGetInt64(out long l)) return FromInt64(l);
                if (el.TryGetUInt64(out ulong u)) return FromUint64(u);
                return FromRawJson(Encoding.UTF8.GetBytes(el.GetRawText()));
            case JsonValueKind.String:
                return FromString(el.GetString() ?? string.Empty);
            case JsonValueKind.Array:
            {
                var arr = new List<BatchValue>(el.GetArrayLength());
                foreach (var item in el.EnumerateArray())
                {
                    arr.Add(FromJsonElement(item, depth + 1));
                }
                return FromArray(arr);
            }
            case JsonValueKind.Object:
            {
                var fields = new List<BatchField>();
                foreach (var prop in el.EnumerateObject())
                {
                    fields.Add(new BatchField(prop.Name, FromJsonElement(prop.Value, depth + 1)));
                }
                return FromObject(fields);
            }
            default:
                return Null;
        }
    }
}

public enum QuerySelectKind : byte
{
    FullDoc = 0,
    Projected = 1,
    Scalar = 2,
    Aggregate = 3,
    Value = 4,
}

public sealed record QueryKeyRange(
    string Collection,
    string PrefixId,
    string StartAt,
    string AfterId,
    string StartAfter,
    string EndAt,
    string EndBefore,
    long Limit,
    bool Descending);

public sealed record QueryFieldFilter(string Path, string Op, object? Value);

public sealed record QuerySortClause(string Path, bool Descending);

public sealed record StructuredQueryPlan(
    string Collection,
    QueryKeyRange KeyRange,
    IReadOnlyList<QueryFieldFilter> Filters,
    IReadOnlyList<QuerySortClause> OrderBy,
    long Limit,
    long MaxScanDocs);

public sealed record QueryPushdownPlan(
    StructuredQueryPlan Query,
    QueryKeyRange? SupplementalXRange,
    bool HasResidual,
    bool CanPushLimit,
    string FallbackReason);

public sealed record QueryErrorDetail(
    int HttpStatus,
    int SubStatus,
    bool HasSubStatus,
    bool OriginStrict,
    string Code,
    string Kind,
    string Message);

public sealed record QueryCompileResult(
    QueryPushdownPlan PushdownPlan,
    bool HasResidual,
    IReadOnlyList<string> ReferencedFields,
    QuerySelectKind SelectKind,
    string AstKey,
    IReadOnlyList<string> Diagnostics,
    QueryErrorDetail? Error);

/// <summary>
/// Exact binary encoder/decoder matching Go <c>bridges/pkg/querycore/batchcodec</c>.
/// </summary>
public static class BatchCodec
{
    public const int MaxNestingDepth = 128;
    public const byte WireVersion = 0x01;
    public const byte StatusOk = 0x00;
    public const byte StatusErr = 0x01;

    [ThreadStatic]
    private static ArrayBufferWriter<byte>? t_writer;

    private static ArrayBufferWriter<byte> RentWriter(int minInitialCapacity)
    {
        var w = t_writer;
        if (w is null)
        {
            w = new ArrayBufferWriter<byte>(Math.Max(4096, minInitialCapacity));
            t_writer = w;
        }
        else
        {
            w.Clear();
        }
        return w;
    }

    public static byte[] EncodeValue(BatchValue value)
    {
        var buf = RentWriter(512);
        WriteValue(buf, value, 0);
        return buf.WrittenSpan.ToArray();
    }

    public static byte[] EncodeBatch(IReadOnlyList<BatchValue> docs)
    {
        var buf = RentWriter(Math.Max(512, docs.Count * 64));
        var header = buf.GetSpan(4);
        header[0] = (byte)'Q';
        header[1] = (byte)'B';
        header[2] = WireVersion;
        header[3] = 0x00;
        buf.Advance(4);
        WriteUvarint(buf, (ulong)docs.Count);
        for (int i = 0; i < docs.Count; i++)
        {
            WriteValue(buf, docs[i], 0);
        }
        return buf.WrittenSpan.ToArray();
    }

    public static BatchValue DecodeValue(ReadOnlySpan<byte> src)
    {
        int pos = 0;
        var val = ReadValue(src, ref pos, 0);
        if (pos != src.Length)
        {
            throw new FormatException($"batchcodec: {src.Length - pos} trailing bytes");
        }
        return val;
    }

    public static IReadOnlyList<BatchValue> DecodeBatch(ReadOnlySpan<byte> src)
    {
        if (src.Length < 5 || src[0] != (byte)'Q' || src[1] != (byte)'B' || src[2] != WireVersion)
        {
            throw new FormatException("batchcodec: corrupt or invalid QB batch header");
        }
        int pos = 4;
        int count = ReadUvarintLength(src, ref pos);
        var items = new List<BatchValue>(count);
        for (int i = 0; i < count; i++)
        {
            items.Add(ReadValue(src, ref pos, 0));
        }
        if (pos != src.Length)
        {
            throw new FormatException($"batchcodec: {src.Length - pos} trailing bytes in QB batch");
        }
        return items;
    }

    public static int[] DecodeMatchedIndices(ReadOnlySpan<byte> src)
    {
        if (src.Length < 8 || src[0] != (byte)'Q' || src[1] != (byte)'I' || src[2] != WireVersion)
        {
            throw new FormatException("batchcodec: corrupt or invalid QI matched indices header");
        }
        uint count = BinaryPrimitives.ReadUInt32LittleEndian(src.Slice(4, 4));
        ulong expected = 8UL + (ulong)count * 4UL;
        if (expected != (ulong)src.Length)
        {
            throw new FormatException("batchcodec: truncated or mismatched QI matched indices payload");
        }
        var indices = new int[count];
        int pos = 8;
        for (uint i = 0; i < count; i++)
        {
            indices[i] = BinaryPrimitives.ReadInt32LittleEndian(src.Slice(pos, 4));
            pos += 4;
        }
        return indices;
    }

    public static QueryCompileResult DecodeCompileResult(ReadOnlySpan<byte> src)
    {
        if (src.Length < 7 || src[0] != (byte)'Q' || src[1] != (byte)'C' || src[2] != WireVersion)
        {
            throw new FormatException("batchcodec: corrupt or invalid QC compile result header");
        }
        byte flags = src[4];
        bool hasResidual = (flags & (1 << 0)) != 0;
        bool planHasResidual = (flags & (1 << 1)) != 0;
        bool canPushLimit = (flags & (1 << 2)) != 0;
        bool hasSupRange = (flags & (1 << 3)) != 0;
        bool hasErr = (flags & (1 << 4)) != 0;
        var selectKind = (QuerySelectKind)src[5];

        int pos = 6;
        string astKey = ReadString(src, ref pos);

        int refCount = ReadUvarintLength(src, ref pos);
        var refFields = new string[refCount];
        for (int i = 0; i < refCount; i++)
        {
            refFields[i] = ReadString(src, ref pos);
        }

        int diagCount = ReadUvarintLength(src, ref pos);
        var diagnostics = new string[diagCount];
        for (int i = 0; i < diagCount; i++)
        {
            diagnostics[i] = ReadString(src, ref pos);
        }

        string fallbackReason = ReadString(src, ref pos);
        var structuredQuery = ReadStructuredQuery(src, ref pos);
        QueryKeyRange? supRange = hasSupRange ? ReadKeyRange(src, ref pos) : null;

        QueryErrorDetail? errDetail = null;
        if (hasErr)
        {
            if (src.Length - pos < 9)
            {
                throw new FormatException("batchcodec: truncated QC QueryError");
            }
            int httpStatus = BinaryPrimitives.ReadInt32LittleEndian(src.Slice(pos, 4));
            int subStatus = BinaryPrimitives.ReadInt32LittleEndian(src.Slice(pos + 4, 4));
            byte errFlags = src[pos + 8];
            pos += 9;
            string code = ReadString(src, ref pos);
            string kind = ReadString(src, ref pos);
            string msg = ReadString(src, ref pos);
            errDetail = new QueryErrorDetail(
                httpStatus,
                subStatus,
                (errFlags & (1 << 0)) != 0,
                (errFlags & (1 << 1)) != 0,
                code,
                kind,
                msg);
        }

        if (pos != src.Length)
        {
            throw new FormatException($"batchcodec: {src.Length - pos} trailing bytes in QC CompileResult");
        }

        return new QueryCompileResult(
            new QueryPushdownPlan(structuredQuery, supRange, planHasResidual, canPushLimit, fallbackReason),
            hasResidual,
            refFields,
            selectKind,
            astKey,
            diagnostics,
            errDetail);
    }

    public static BridgeQueryException DecodeErrorEnvelope(ReadOnlySpan<byte> payloadWithoutStatus)
    {
        if (payloadWithoutStatus.IsEmpty)
        {
            return new BridgeQueryException(500, "InternalError", 0, false, string.Empty, "internal", "Wasm kernel returned empty StatusErr payload");
        }
        var val = DecodeValue(payloadWithoutStatus);
        if (val.Kind != BatchValueKind.Object)
        {
            return new BridgeQueryException(500, "InternalError", 0, false, string.Empty, "internal", "Wasm kernel returned non-object StatusErr payload");
        }

        int httpStatus = val.TryGet("httpStatus", out var hs) && hs.Kind == BatchValueKind.Int64 ? (int)hs.Int64Val : 400;
        string code = val.TryGet("code", out var cd) && cd.Kind == BatchValueKind.String ? (cd.StringVal ?? string.Empty) : "BadRequest";
        int subStatus = val.TryGet("subStatus", out var ss) && ss.Kind == BatchValueKind.Int64 ? (int)ss.Int64Val : 0;
        bool hasSubStatus = val.TryGet("hasSubStatus", out var hss) && hss.Kind == BatchValueKind.Bool && hss.BoolVal;
        string errorOrigin = val.TryGet("errorOrigin", out var eo) && eo.Kind == BatchValueKind.String ? (eo.StringVal ?? string.Empty) : string.Empty;
        string kind = val.TryGet("kind", out var kd) && kd.Kind == BatchValueKind.String ? (kd.StringVal ?? string.Empty) : string.Empty;
        string message = val.TryGet("message", out var msg) && msg.Kind == BatchValueKind.String ? (msg.StringVal ?? string.Empty) : string.Empty;

        return new BridgeQueryException(httpStatus, code, subStatus, hasSubStatus, errorOrigin, kind, message);
    }

    private static void WriteValue(IBufferWriter<byte> writer, BatchValue value, int depth)
    {
        if (depth > MaxNestingDepth)
        {
            throw new InvalidOperationException("batchcodec: maximum nesting depth exceeded");
        }
        switch (value.Kind)
        {
            case BatchValueKind.Null:
                WriteByte(writer, (byte)BatchValueKind.Null);
                break;
            case BatchValueKind.Bool:
            {
                var span = writer.GetSpan(2);
                span[0] = (byte)BatchValueKind.Bool;
                span[1] = value.BoolVal ? (byte)1 : (byte)0;
                writer.Advance(2);
                break;
            }
            case BatchValueKind.Int64:
            {
                var span = writer.GetSpan(9);
                span[0] = (byte)BatchValueKind.Int64;
                BinaryPrimitives.WriteInt64LittleEndian(span.Slice(1, 8), value.Int64Val);
                writer.Advance(9);
                break;
            }
            case BatchValueKind.Uint64:
            {
                var span = writer.GetSpan(9);
                span[0] = (byte)BatchValueKind.Uint64;
                BinaryPrimitives.WriteUInt64LittleEndian(span.Slice(1, 8), value.Uint64Val);
                writer.Advance(9);
                break;
            }
            case BatchValueKind.Float64:
            {
                var span = writer.GetSpan(9);
                span[0] = (byte)BatchValueKind.Float64;
                BinaryPrimitives.WriteDoubleLittleEndian(span.Slice(1, 8), value.Float64Val);
                writer.Advance(9);
                break;
            }
            case BatchValueKind.String:
                WriteByte(writer, (byte)BatchValueKind.String);
                WriteString(writer, value.StringVal ?? string.Empty);
                break;
            case BatchValueKind.Bytes:
                WriteByte(writer, (byte)BatchValueKind.Bytes);
                WriteBytes(writer, value.BytesVal ?? ReadOnlySpan<byte>.Empty);
                break;
            case BatchValueKind.RawJson:
                WriteByte(writer, (byte)BatchValueKind.RawJson);
                WriteBytes(writer, value.BytesVal ?? ReadOnlySpan<byte>.Empty);
                break;
            case BatchValueKind.Array:
            {
                WriteByte(writer, (byte)BatchValueKind.Array);
                var arr = value.ArrayVal ?? Array.Empty<BatchValue>();
                WriteUvarint(writer, (ulong)arr.Count);
                for (int i = 0; i < arr.Count; i++)
                {
                    WriteValue(writer, arr[i], depth + 1);
                }
                break;
            }
            case BatchValueKind.Object:
            {
                WriteByte(writer, (byte)BatchValueKind.Object);
                var fields = value.ObjectVal ?? Array.Empty<BatchField>();
                WriteUvarint(writer, (ulong)fields.Count);
                for (int i = 0; i < fields.Count; i++)
                {
                    WriteString(writer, fields[i].Key);
                    WriteValue(writer, fields[i].Value, depth + 1);
                }
                break;
            }
            default:
                throw new NotSupportedException($"batchcodec: unknown ValueKind 0x{(byte)value.Kind:x2}");
        }
    }

    private static void WriteByte(IBufferWriter<byte> writer, byte b)
    {
        var span = writer.GetSpan(1);
        span[0] = b;
        writer.Advance(1);
    }

    private static void WriteUvarint(IBufferWriter<byte> writer, ulong value)
    {
        var span = writer.GetSpan(10);
        int i = 0;
        while (value >= 0x80)
        {
            span[i++] = (byte)(value | 0x80);
            value >>= 7;
        }
        span[i++] = (byte)value;
        writer.Advance(i);
    }

    private static void WriteString(IBufferWriter<byte> writer, string s)
    {
        int byteCount = Encoding.UTF8.GetByteCount(s);
        WriteUvarint(writer, (ulong)byteCount);
        if (byteCount > 0)
        {
            var span = writer.GetSpan(byteCount);
            Encoding.UTF8.GetBytes(s, span);
            writer.Advance(byteCount);
        }
    }

    private static void WriteBytes(IBufferWriter<byte> writer, ReadOnlySpan<byte> bytes)
    {
        WriteUvarint(writer, (ulong)bytes.Length);
        if (!bytes.IsEmpty)
        {
            var span = writer.GetSpan(bytes.Length);
            bytes.CopyTo(span);
            writer.Advance(bytes.Length);
        }
    }

    private static BatchValue ReadValue(ReadOnlySpan<byte> src, ref int pos, int depth)
    {
        if (depth > MaxNestingDepth)
        {
            throw new FormatException("batchcodec: maximum nesting depth exceeded");
        }
        if (pos >= src.Length)
        {
            throw new FormatException("batchcodec: unexpected EOF");
        }
        var kind = (BatchValueKind)src[pos++];
        switch (kind)
        {
            case BatchValueKind.Null:
                return BatchValue.Null;
            case BatchValueKind.Bool:
                if (pos >= src.Length) throw new FormatException("batchcodec: truncated bool");
                return BatchValue.FromBool(src[pos++] != 0);
            case BatchValueKind.Int64:
                if (src.Length - pos < 8) throw new FormatException("batchcodec: truncated int64");
                var i64 = BinaryPrimitives.ReadInt64LittleEndian(src.Slice(pos, 8));
                pos += 8;
                return BatchValue.FromInt64(i64);
            case BatchValueKind.Uint64:
                if (src.Length - pos < 8) throw new FormatException("batchcodec: truncated uint64");
                var u64 = BinaryPrimitives.ReadUInt64LittleEndian(src.Slice(pos, 8));
                pos += 8;
                return BatchValue.FromUint64(u64);
            case BatchValueKind.Float64:
                if (src.Length - pos < 8) throw new FormatException("batchcodec: truncated float64");
                var f64 = BinaryPrimitives.ReadDoubleLittleEndian(src.Slice(pos, 8));
                pos += 8;
                return BatchValue.FromFloat64(f64);
            case BatchValueKind.String:
                return BatchValue.FromString(ReadString(src, ref pos));
            case BatchValueKind.Bytes:
                return BatchValue.FromBytes(ReadBytes(src, ref pos));
            case BatchValueKind.RawJson:
                return BatchValue.FromRawJson(ReadBytes(src, ref pos));
            case BatchValueKind.Array:
            {
                int cnt = ReadUvarintLength(src, ref pos);
                if (cnt > src.Length - pos) throw new FormatException("batchcodec: truncated array");
                var arr = new List<BatchValue>(cnt);
                for (int i = 0; i < cnt; i++)
                {
                    arr.Add(ReadValue(src, ref pos, depth + 1));
                }
                return BatchValue.FromArray(arr);
            }
            case BatchValueKind.Object:
            {
                int cnt = ReadUvarintLength(src, ref pos);
                if (cnt * 2 > src.Length - pos) throw new FormatException("batchcodec: truncated object");
                var fields = new List<BatchField>(cnt);
                for (int i = 0; i < cnt; i++)
                {
                    string key = ReadString(src, ref pos);
                    var val = ReadValue(src, ref pos, depth + 1);
                    fields.Add(new BatchField(key, val));
                }
                return BatchValue.FromObject(fields);
            }
            default:
                throw new FormatException($"batchcodec: invalid ValueKind 0x{(byte)kind:x2}");
        }
    }

    private static int ReadUvarintLength(ReadOnlySpan<byte> src, ref int pos)
    {
        ulong result = 0;
        int shift = 0;
        while (true)
        {
            if (pos >= src.Length)
            {
                throw new FormatException("batchcodec: truncated uvarint");
            }
            byte b = src[pos++];
            if (shift >= 63 && b > 1)
            {
                throw new FormatException("batchcodec: uvarint overflow");
            }
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                break;
            }
            shift += 7;
        }
        if (result > (ulong)(src.Length - pos))
        {
            throw new FormatException("batchcodec: uvarint length exceeds remaining buffer");
        }
        return (int)result;
    }

    private static string ReadString(ReadOnlySpan<byte> src, ref int pos)
    {
        int len = ReadUvarintLength(src, ref pos);
        if (len == 0) return string.Empty;
        string s = Encoding.UTF8.GetString(src.Slice(pos, len));
        pos += len;
        return s;
    }

    private static byte[] ReadBytes(ReadOnlySpan<byte> src, ref int pos)
    {
        int len = ReadUvarintLength(src, ref pos);
        if (len == 0) return Array.Empty<byte>();
        byte[] copy = src.Slice(pos, len).ToArray();
        pos += len;
        return copy;
    }

    private static QueryKeyRange ReadKeyRange(ReadOnlySpan<byte> src, ref int pos)
    {
        string collection = ReadString(src, ref pos);
        string prefixId = ReadString(src, ref pos);
        string startAt = ReadString(src, ref pos);
        string afterId = ReadString(src, ref pos);
        string startAfter = ReadString(src, ref pos);
        string endAt = ReadString(src, ref pos);
        string endBefore = ReadString(src, ref pos);
        if (src.Length - pos < 9)
        {
            throw new FormatException("batchcodec: truncated KeyRange");
        }
        long limit = BinaryPrimitives.ReadInt64LittleEndian(src.Slice(pos, 8));
        bool desc = src[pos + 8] != 0;
        pos += 9;
        return new QueryKeyRange(collection, prefixId, startAt, afterId, startAfter, endAt, endBefore, limit, desc);
    }

    private static StructuredQueryPlan ReadStructuredQuery(ReadOnlySpan<byte> src, ref int pos)
    {
        string collection = ReadString(src, ref pos);
        var kr = ReadKeyRange(src, ref pos);

        int filterCnt = ReadUvarintLength(src, ref pos);
        var filters = new QueryFieldFilter[filterCnt];
        for (int i = 0; i < filterCnt; i++)
        {
            string path = ReadString(src, ref pos);
            string op = ReadString(src, ref pos);
            var val = ReadValue(src, ref pos, 0);
            filters[i] = new QueryFieldFilter(path, op, val.ToClrObject());
        }

        int sortCnt = ReadUvarintLength(src, ref pos);
        var orderBy = new QuerySortClause[sortCnt];
        for (int i = 0; i < sortCnt; i++)
        {
            string path = ReadString(src, ref pos);
            if (pos >= src.Length)
            {
                throw new FormatException("batchcodec: truncated SortClause");
            }
            bool desc = src[pos++] != 0;
            orderBy[i] = new QuerySortClause(path, desc);
        }

        if (src.Length - pos < 16)
        {
            throw new FormatException("batchcodec: truncated StructuredQuery limits");
        }
        long limit = BinaryPrimitives.ReadInt64LittleEndian(src.Slice(pos, 8));
        long maxScanDocs = BinaryPrimitives.ReadInt64LittleEndian(src.Slice(pos + 8, 8));
        pos += 16;

        return new StructuredQueryPlan(collection, kr, filters, orderBy, limit, maxScanDocs);
    }
}

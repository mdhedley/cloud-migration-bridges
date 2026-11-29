using System.Security.Cryptography;
using System.Text;

namespace GcpMigrationBridges.Aws.Kinesis;

public sealed record KplInnerRecord(string PartitionKey, byte[] Data, string ExplicitHashKey = "");

public static class KplCodec
{
    public static readonly byte[] Magic = [0xF3, 0x89, 0x9A, 0xC2];

    public static bool IsAggregated(ReadOnlySpan<byte> raw) =>
        raw.Length >= 4 && raw[..4].SequenceEqual(Magic);

    public static byte[] Encode(IEnumerable<(string PartitionKey, byte[] Data)> records)
    {
        var pkIndex = new Dictionary<string, int>(StringComparer.Ordinal);
        using var proto = new MemoryStream();
        var nextIdx = 0;
        var list = records.ToList();
        foreach (var (pk, _) in list)
        {
            if (!pkIndex.ContainsKey(pk))
            {
                pkIndex[pk] = nextIdx++;
                WriteLenField(proto, 1, Encoding.UTF8.GetBytes(pk));
            }
        }
        foreach (var (pk, data) in list)
        {
            using var inner = new MemoryStream();
            WriteVarint(inner, 1 << 3);
            WriteVarint(inner, (ulong)pkIndex[pk]);
            WriteLenField(inner, 3, data);
            WriteLenField(proto, 3, inner.ToArray());
        }
        var protoBytes = proto.ToArray();
        var md5 = MD5.HashData(protoBytes);
        var outBytes = new byte[4 + protoBytes.Length + 16];
        Magic.CopyTo(outBytes, 0);
        protoBytes.CopyTo(outBytes, 4);
        md5.CopyTo(outBytes, 4 + protoBytes.Length);
        return outBytes;
    }

    public static IReadOnlyList<KplInnerRecord> Deaggregate(byte[] raw)
    {
        if (!IsAggregated(raw))
        {
            throw new KinesisInvalidArgumentException("Not a KPL aggregated record.");
        }
        if (raw.Length <= 20)
        {
            throw new KinesisInvalidArgumentException("KPL aggregated record too short.");
        }
        var proto = raw.AsSpan(4, raw.Length - 20);
        var trailer = raw.AsSpan(raw.Length - 16, 16);
        var digest = MD5.HashData(proto);
        if (!CryptographicOperations.FixedTimeEquals(digest, trailer))
        {
            throw new KinesisInvalidArgumentException("KPL aggregated record MD5 checksum mismatch.");
        }

        var pkTable = new List<string>();
        var ehkTable = new List<string>();
        var rawRecs = new List<byte[]>();

        var pos = 0;
        while (pos < proto.Length)
        {
            var tag = ReadVarint(proto, ref pos);
            var fieldNum = (int)(tag >> 3);
            var wireType = (int)(tag & 0x07);
            if (fieldNum == 1)
            {
                if (wireType != 2) throw new KinesisInvalidArgumentException("KPL partition_key_table invalid wire type.");
                pkTable.Add(Encoding.UTF8.GetString(ReadLenBytes(proto, ref pos)));
            }
            else if (fieldNum == 2)
            {
                if (wireType != 2) throw new KinesisInvalidArgumentException("KPL explicit_hash_key_table invalid wire type.");
                ehkTable.Add(Encoding.UTF8.GetString(ReadLenBytes(proto, ref pos)));
            }
            else if (fieldNum == 3)
            {
                if (wireType != 2) throw new KinesisInvalidArgumentException("KPL records invalid wire type.");
                rawRecs.Add(ReadLenBytes(proto, ref pos).ToArray());
            }
            else
            {
                SkipField(proto, ref pos, wireType);
            }
        }
        if (rawRecs.Count == 0)
        {
            throw new KinesisInvalidArgumentException("KPL AggregatedRecord contains zero records.");
        }

        var outList = new List<KplInnerRecord>(rawRecs.Count);
        foreach (var recBytes in rawRecs)
        {
            ReadOnlySpan<byte> rec = recBytes;
            var rpos = 0;
            ulong? pkIdx = null;
            ulong? ehkIdx = null;
            var data = Array.Empty<byte>();
            while (rpos < rec.Length)
            {
                var rtag = ReadVarint(rec, ref rpos);
                var fnum = (int)(rtag >> 3);
                var wtype = (int)(rtag & 0x07);
                if (fnum == 1)
                {
                    if (wtype != 0) throw new KinesisInvalidArgumentException("KPL inner partition_key_index invalid wire type.");
                    pkIdx = ReadVarint(rec, ref rpos);
                }
                else if (fnum == 2)
                {
                    if (wtype != 0) throw new KinesisInvalidArgumentException("KPL inner explicit_hash_key_index invalid wire type.");
                    ehkIdx = ReadVarint(rec, ref rpos);
                }
                else if (fnum == 3)
                {
                    if (wtype != 2) throw new KinesisInvalidArgumentException("KPL inner data invalid wire type.");
                    data = ReadLenBytes(rec, ref rpos).ToArray();
                }
                else
                {
                    SkipField(rec, ref rpos, wtype);
                }
            }
            if (pkIdx is null || pkIdx >= (ulong)pkTable.Count)
            {
                throw new KinesisInvalidArgumentException("KPL partition_key_index out of range.");
            }
            var pk = pkTable[(int)pkIdx.Value];
            if (string.IsNullOrEmpty(pk))
            {
                throw new KinesisInvalidArgumentException("KPL inner PartitionKey must be non-empty.");
            }
            var ehk = string.Empty;
            if (ehkIdx is not null)
            {
                if (ehkIdx >= (ulong)ehkTable.Count)
                {
                    throw new KinesisInvalidArgumentException("KPL explicit_hash_key_index out of range.");
                }
                ehk = ehkTable[(int)ehkIdx.Value];
            }
            outList.Add(new KplInnerRecord(pk, data, ehk));
        }
        return outList;
    }

    private static ulong ReadVarint(ReadOnlySpan<byte> buf, ref int pos)
    {
        ulong result = 0;
        var shift = 0;
        while (pos < buf.Length)
        {
            var b = buf[pos++];
            result |= (ulong)(b & 0x7F) << shift;
            if ((b & 0x80) == 0)
            {
                return result;
            }
            shift += 7;
            if (shift > 63)
            {
                throw new KinesisInvalidArgumentException("KPL protobuf varint overflow.");
            }
        }
        throw new KinesisInvalidArgumentException("KPL protobuf truncated varint.");
    }

    private static ReadOnlySpan<byte> ReadLenBytes(ReadOnlySpan<byte> buf, ref int pos)
    {
        var lenLong = ReadVarint(buf, ref pos);
        if (lenLong > (ulong)(buf.Length - pos))
        {
            throw new KinesisInvalidArgumentException("KPL protobuf truncated length-delimited field.");
        }
        var len = (int)lenLong;
        var slice = buf.Slice(pos, len);
        pos += len;
        return slice;
    }

    private static void SkipField(ReadOnlySpan<byte> buf, ref int pos, int wireType)
    {
        switch (wireType)
        {
            case 0:
                ReadVarint(buf, ref pos);
                break;
            case 1:
                if (pos + 8 > buf.Length) throw new KinesisInvalidArgumentException("KPL protobuf truncated 64-bit field.");
                pos += 8;
                break;
            case 2:
                ReadLenBytes(buf, ref pos);
                break;
            case 5:
                if (pos + 4 > buf.Length) throw new KinesisInvalidArgumentException("KPL protobuf truncated 32-bit field.");
                pos += 4;
                break;
            default:
                throw new KinesisInvalidArgumentException($"KPL protobuf unsupported wire type {wireType}.");
        }
    }

    private static void WriteVarint(Stream s, ulong val)
    {
        var v = val;
        while (true)
        {
            var b = (byte)(v & 0x7F);
            v >>= 7;
            if (v != 0)
            {
                s.WriteByte((byte)(b | 0x80));
            }
            else
            {
                s.WriteByte(b);
                return;
            }
        }
    }

    private static void WriteLenField(Stream s, int fieldNum, byte[] data)
    {
        WriteVarint(s, ((ulong)fieldNum << 3) | 2UL);
        WriteVarint(s, (ulong)data.Length);
        s.Write(data, 0, data.Length);
    }
}

using System.Buffers.Binary;
using System.Text;

namespace GcpMigrationBridges.Aws.S3Advanced;

public static class S3BridgeChecksums
{
    private const ulong Crc64NvmePoly = 0x9A6C9329AC4BC9B5UL;
    private static readonly ulong[] Crc64Table = BuildCrc64Table();
    private static readonly uint[] Crc32Table = BuildCrc32Table(0xEDB88320U);
    private static readonly uint[] Crc32CTable = BuildCrc32Table(0x82F63B78U);

    private static ulong[] BuildCrc64Table()
    {
        var tbl = new ulong[256];
        for (uint i = 0; i < 256; i++)
        {
            ulong c = i;
            for (int j = 0; j < 8; j++) c = (c & 1UL) != 0 ? (c >> 1) ^ Crc64NvmePoly : c >> 1;
            tbl[i] = c;
        }
        return tbl;
    }

    private static uint[] BuildCrc32Table(uint poly)
    {
        var tbl = new uint[256];
        for (uint i = 0; i < 256; i++)
        {
            uint c = i;
            for (int j = 0; j < 8; j++) c = (c & 1U) != 0 ? (c >> 1) ^ poly : c >> 1;
            tbl[i] = c;
        }
        return tbl;
    }

    public static string Crc32Base64(ReadOnlySpan<byte> data)
    {
        uint crc = uint.MaxValue;
        foreach (byte b in data) crc = Crc32Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
        Span<byte> buf = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(buf, crc ^ uint.MaxValue);
        return Convert.ToBase64String(buf);
    }

    public static string Crc32CBase64(ReadOnlySpan<byte> data)
    {
        uint crc = uint.MaxValue;
        foreach (byte b in data) crc = Crc32CTable[(crc ^ b) & 0xFF] ^ (crc >> 8);
        Span<byte> buf = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32BigEndian(buf, crc ^ uint.MaxValue);
        return Convert.ToBase64String(buf);
    }

    public static string Crc64NvmeS3Base64(ReadOnlySpan<byte> data)
    {
        ulong crc = ulong.MaxValue;
        foreach (byte b in data) crc = Crc64Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
        Span<byte> buf = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64BigEndian(buf, crc ^ ulong.MaxValue);
        return Convert.ToBase64String(buf);
    }

    public static string StripAwsChunkedEncoding(string? headerVal)
    {
        if (string.IsNullOrWhiteSpace(headerVal)) return string.Empty;
        var kept = headerVal.Split(',')
            .Select(s => s.Trim())
            .Where(s => s.Length > 0 && !s.Equals("aws-chunked", StringComparison.OrdinalIgnoreCase));
        return string.Join(", ", kept);
    }

    public static (byte[] Body, Dictionary<string, string> Trailers) DecodeAwsChunked(ReadOnlySpan<byte> raw)
    {
        using var ms = new MemoryStream();
        var trailers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        int pos = 0;
        while (pos < raw.Length)
        {
            int crlf = IndexOfCrlf(raw, pos);
            if (crlf < 0) throw new FormatException("Malformed aws-chunked stream");
            string line = Encoding.ASCII.GetString(raw[pos..crlf]);
            pos = crlf + 2;
            string hex = line.Split(';', 2)[0].Trim();
            int len = Convert.ToInt32(hex, 16);
            if (len == 0) break;
            ms.Write(raw.Slice(pos, len));
            pos += len + 2;
        }
        while (pos < raw.Length)
        {
            int crlf = IndexOfCrlf(raw, pos);
            if (crlf < 0) break;
            string tline = Encoding.UTF8.GetString(raw[pos..crlf]);
            pos = crlf + 2;
            if (string.IsNullOrEmpty(tline)) break;
            int idx = tline.IndexOf(':');
            if (idx > 0) trailers[tline[..idx].Trim().ToLowerInvariant()] = tline[(idx + 1)..].Trim();
        }
        return (ms.ToArray(), trailers);
    }

    private static int IndexOfCrlf(ReadOnlySpan<byte> data, int from)
    {
        for (int i = from; i < data.Length - 1; i++)
        {
            if (data[i] == (byte)'\r' && data[i + 1] == (byte)'\n') return i;
        }
        return -1;
    }
}

using System.Buffers.Binary;
using System.Globalization;
using System.Text;

namespace CloudMigrationBridges.Aws.S3Advanced;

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
        bool sawTerminator = false;
        while (pos < raw.Length)
        {
            int crlf = IndexOfCrlf(raw, pos);
            if (crlf < 0) throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: missing CRLF");
            string line = Encoding.ASCII.GetString(raw[pos..crlf]);
            pos = crlf + 2;
            string hex = line.Split(';', 2)[0].Trim();
            if (hex.Length == 0 || !IsAsciiHex(hex))
            {
                throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: invalid chunk size");
            }
            if (!ulong.TryParse(hex, NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out ulong ulen) || ulen > int.MaxValue)
            {
                throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: chunk size out of range");
            }
            int len = (int)ulen;
            if (len == 0)
            {
                sawTerminator = true;
                break;
            }
            if (len > raw.Length - pos - 2)
            {
                throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: truncated chunk");
            }
            if (raw[pos + len] != (byte)'\r' || raw[pos + len + 1] != (byte)'\n')
            {
                throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: missing chunk terminator");
            }
            ms.Write(raw.Slice(pos, len));
            pos += len + 2;
        }
        if (!sawTerminator)
        {
            throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: missing terminating zero chunk");
        }
        bool sawEndCrlf = false;
        while (pos < raw.Length)
        {
            int crlf = IndexOfCrlf(raw, pos);
            if (crlf < 0) throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: missing terminating CRLF");
            string tline = Encoding.UTF8.GetString(raw[pos..crlf]);
            pos = crlf + 2;
            if (string.IsNullOrEmpty(tline))
            {
                sawEndCrlf = true;
                break;
            }
            int idx = tline.IndexOf(':');
            if (idx <= 0)
            {
                throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: invalid trailer header");
            }
            trailers[tline[..idx].Trim().ToLowerInvariant()] = tline[(idx + 1)..].Trim();
        }
        if (!sawEndCrlf)
        {
            throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: missing terminating CRLF");
        }
        if (pos != raw.Length)
        {
            throw new S3BridgeException("InvalidRequest", "Malformed aws-chunked stream: trailing bytes after terminator");
        }
        return (ms.ToArray(), trailers);
    }

    private static bool IsAsciiHex(string hex)
    {
        foreach (char c in hex)
        {
            if (!char.IsAsciiHexDigit(c)) return false;
        }
        return true;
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

using System.Buffers.Binary;
using System.Security.Cryptography;

namespace CloudMigrationBridges.Azure.BlobStorage;

public static class BlobBridgeChecksums
{
    private const ulong Crc64NvmePoly = 0x9A6C9329AC4BC9B5UL;
    private static readonly ulong[] Crc64Table = BuildTable();

    private static ulong[] BuildTable()
    {
        var tbl = new ulong[256];
        for (uint i = 0; i < 256; i++)
        {
            ulong c = i;
            for (int j = 0; j < 8; j++)
            {
                c = (c & 1UL) != 0 ? (c >> 1) ^ Crc64NvmePoly : c >> 1;
            }
            tbl[i] = c;
        }
        return tbl;
    }

    public static ulong ComputeCrc64Nvme(ReadOnlySpan<byte> data)
    {
        ulong crc = ulong.MaxValue;
        foreach (byte b in data)
        {
            crc = Crc64Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
        }
        return crc ^ ulong.MaxValue;
    }

    public static string Crc64NvmeAzureBase64(ReadOnlySpan<byte> data)
    {
        Span<byte> buf = stackalloc byte[8];
        BinaryPrimitives.WriteUInt64LittleEndian(buf, ComputeCrc64Nvme(data));
        return Convert.ToBase64String(buf);
    }

    public const long MaxRangeCrc64Bytes = 4L * 1024L * 1024L;

    public static void ValidateRangeCrc64Length(long length)
    {
        if (length <= 0 || length > MaxRangeCrc64Bytes)
        {
            throw new ArgumentOutOfRangeException(
                nameof(length),
                length,
                $"x-ms-range-get-content-crc64 requires range length in [1, {MaxRangeCrc64Bytes}].");
        }
    }

    public static string Md5Base64(ReadOnlySpan<byte> data)
    {
        Span<byte> hash = stackalloc byte[16];
        MD5.HashData(data, hash);
        return Convert.ToBase64String(hash);
    }
}

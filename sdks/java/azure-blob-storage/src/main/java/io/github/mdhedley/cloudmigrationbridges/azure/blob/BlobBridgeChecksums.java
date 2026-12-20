package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/** Rocksoft CRC-64/NVME (reflected poly 0x9A6C9329AC4BC9B5) Little-Endian helpers for Azure Storage. */
public final class BlobBridgeChecksums {
    private static final long CRC64_NVME_POLY = 0x9A6C9329AC4BC9B5L;
    private static final long[] CRC64_TABLE = new long[256];

    static {
        for (int i = 0; i < 256; i++) {
            long c = i;
            for (int j = 0; j < 8; j++) {
                c = (c & 1L) != 0L ? (c >>> 1) ^ CRC64_NVME_POLY : (c >>> 1);
            }
            CRC64_TABLE[i] = c;
        }
    }

    private BlobBridgeChecksums() {}

    public static long crc64Nvme(byte[] data) {
        long crc = -1L;
        for (byte b : data) {
            crc = CRC64_TABLE[(int) ((crc ^ (b & 0xFFL)) & 0xFFL)] ^ (crc >>> 8);
        }
        return crc ^ -1L;
    }

    public static String crc64NvmeAzureBase64(byte[] data) {
        ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        buf.putLong(crc64Nvme(data));
        return Base64.getEncoder().encodeToString(buf.array());
    }

    public static String md5Base64(byte[] data) {
        try {
            return Base64.getEncoder().encodeToString(MessageDigest.getInstance("MD5").digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static final long MAX_RANGE_CRC64_BYTES = 4L * 1024L * 1024L;

    public static void validateRangeCrc64Length(long length) {
        if (length <= 0L || length > MAX_RANGE_CRC64_BYTES) {
            throw new IllegalArgumentException(
                    "x-ms-range-get-content-crc64 requires range length in [1, "
                            + MAX_RANGE_CRC64_BYTES
                            + "], got "
                            + length);
        }
    }

    public static String safeBlockId(String blockId) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(blockId.getBytes(StandardCharsets.UTF_8));
    }
}

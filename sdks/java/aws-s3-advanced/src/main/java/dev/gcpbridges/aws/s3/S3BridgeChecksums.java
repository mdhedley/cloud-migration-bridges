package dev.gcpbridges.aws.s3;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.CRC32;
import java.util.zip.CRC32C;

/** S3 checksums (CRC32, CRC32C, CRC64NVME Big-Endian) and aws-chunked framing helpers. */
public final class S3BridgeChecksums {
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

    private S3BridgeChecksums() {}

    public static String crc32Base64(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        ByteBuffer buf = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
        buf.putInt((int) crc.getValue());
        return Base64.getEncoder().encodeToString(buf.array());
    }

    public static String crc32cBase64(byte[] data) {
        CRC32C crc = new CRC32C();
        crc.update(data);
        ByteBuffer buf = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
        buf.putInt((int) crc.getValue());
        return Base64.getEncoder().encodeToString(buf.array());
    }

    public static String crc64NvmeS3Base64(byte[] data) {
        long crc = -1L;
        for (byte b : data) {
            crc = CRC64_TABLE[(int) ((crc ^ (b & 0xFFL)) & 0xFFL)] ^ (crc >>> 8);
        }
        ByteBuffer buf = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
        buf.putLong(crc ^ -1L);
        return Base64.getEncoder().encodeToString(buf.array());
    }

    public static String stripAwsChunkedEncoding(String headerVal) {
        if (headerVal == null || headerVal.isBlank()) {
            return "";
        }
        return Arrays.stream(headerVal.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty() && !s.equalsIgnoreCase("aws-chunked"))
                .reduce((a, b) -> a + ", " + b)
                .orElse("");
    }

    public record DecodedChunked(byte[] body, Map<String, String> trailers) {}

    public static DecodedChunked decodeAwsChunked(byte[] raw) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int pos = 0;
        while (pos < raw.length) {
            int crlf = indexOfCrlf(raw, pos);
            if (crlf < 0) {
                throw new IllegalArgumentException("Malformed aws-chunked stream");
            }
            String line = new String(raw, pos, crlf - pos, StandardCharsets.US_ASCII);
            pos = crlf + 2;
            String sizeHex = line.split(";", 2)[0].trim();
            int len = Integer.parseInt(sizeHex, 16);
            if (len == 0) {
                break;
            }
            out.write(raw, pos, len);
            pos += len + 2;
        }
        Map<String, String> trailers = new LinkedHashMap<>();
        while (pos < raw.length) {
            int crlf = indexOfCrlf(raw, pos);
            if (crlf < 0) {
                break;
            }
            String tline = new String(raw, pos, crlf - pos, StandardCharsets.UTF_8);
            pos = crlf + 2;
            if (tline.isEmpty()) {
                break;
            }
            int colon = tline.indexOf(':');
            if (colon > 0) {
                trailers.put(
                        tline.substring(0, colon).trim().toLowerCase(),
                        tline.substring(colon + 1).trim());
            }
        }
        return new DecodedChunked(out.toByteArray(), trailers);
    }

    private static int indexOfCrlf(byte[] buf, int from) {
        for (int i = from; i < buf.length - 1; i++) {
            if (buf[i] == '\r' && buf[i + 1] == '\n') {
                return i;
            }
        }
        return -1;
    }
}

package io.github.mdhedley.cloudmigrationbridges.aws.s3;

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
        if (raw == null) {
            throw new IllegalArgumentException("Malformed aws-chunked stream: null payload");
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int pos = 0;
        boolean sawTerminator = false;
        while (pos < raw.length) {
            int crlf = indexOfCrlf(raw, pos);
            if (crlf < 0) {
                throw new IllegalArgumentException("Malformed aws-chunked stream: missing CRLF");
            }
            String line = new String(raw, pos, crlf - pos, StandardCharsets.US_ASCII);
            pos = crlf + 2;
            String sizeHex = line.split(";", 2)[0].trim();
            if (sizeHex.isEmpty() || !isAsciiHex(sizeHex)) {
                throw new IllegalArgumentException("Malformed aws-chunked stream: invalid chunk size");
            }
            final long ulen;
            try {
                ulen = Long.parseLong(sizeHex, 16);
            } catch (NumberFormatException ex) {
                throw new IllegalArgumentException("Malformed aws-chunked stream: chunk size out of range", ex);
            }
            if (ulen < 0 || ulen > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("Malformed aws-chunked stream: chunk size out of range");
            }
            int len = (int) ulen;
            if (len == 0) {
                sawTerminator = true;
                break;
            }
            if (len > raw.length - pos - 2) {
                throw new IllegalArgumentException("Malformed aws-chunked stream: truncated chunk");
            }
            if (raw[pos + len] != '\r' || raw[pos + len + 1] != '\n') {
                throw new IllegalArgumentException("Malformed aws-chunked stream: missing chunk terminator");
            }
            out.write(raw, pos, len);
            pos += len + 2;
        }
        if (!sawTerminator) {
            throw new IllegalArgumentException("Malformed aws-chunked stream: missing terminating zero chunk");
        }
        Map<String, String> trailers = new LinkedHashMap<>();
        boolean sawEndCrlf = false;
        while (pos < raw.length) {
            int crlf = indexOfCrlf(raw, pos);
            if (crlf < 0) {
                throw new IllegalArgumentException("Malformed aws-chunked stream: missing terminating CRLF");
            }
            String tline = new String(raw, pos, crlf - pos, StandardCharsets.UTF_8);
            pos = crlf + 2;
            if (tline.isEmpty()) {
                sawEndCrlf = true;
                break;
            }
            int colon = tline.indexOf(':');
            if (colon <= 0) {
                throw new IllegalArgumentException("Malformed aws-chunked stream: invalid trailer header");
            }
            trailers.put(
                    tline.substring(0, colon).trim().toLowerCase(),
                    tline.substring(colon + 1).trim());
        }
        if (!sawEndCrlf) {
            throw new IllegalArgumentException("Malformed aws-chunked stream: missing terminating CRLF");
        }
        if (pos != raw.length) {
            throw new IllegalArgumentException("Malformed aws-chunked stream: trailing bytes after terminator");
        }
        return new DecodedChunked(out.toByteArray(), trailers);
    }

    private static boolean isAsciiHex(String hex) {
        for (int i = 0; i < hex.length(); i++) {
            char c = hex.charAt(i);
            boolean isHex = (c >= '0' && c <= '9')
                    || (c >= 'a' && c <= 'f')
                    || (c >= 'A' && c <= 'F');
            if (!isHex) {
                return false;
            }
        }
        return true;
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

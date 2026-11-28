package dev.gcpbridges.aws.s3;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.gcpbridges.core.AuditActor;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class S3BridgeClientTest {
    @Test
    void s3ChecksumsAndAwsChunkedDecodeMatchGolden() {
        byte[] vec = "123456789".getBytes(StandardCharsets.UTF_8);
        assertEquals("rosUhgp5mIg=", S3BridgeChecksums.crc64NvmeS3Base64(vec));
        String c32c = S3BridgeChecksums.crc32cBase64(vec);
        String framed = "9\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:" + c32c + "\r\n\r\n";
        var dec = S3BridgeChecksums.decodeAwsChunked(framed.getBytes(StandardCharsets.US_ASCII));
        assertArrayEquals(vec, dec.body());
        assertEquals(c32c, dec.trailers().get("x-amz-checksum-crc32c"));
        assertEquals("gzip", S3BridgeChecksums.stripAwsChunkedEncoding("aws-chunked, gzip"));
    }

    @Test
    void zeroArgOfflineBuilderCloseEmitsZeroSevereLogs() {
        List<LogRecord> severe = new ArrayList<>();
        Logger root = Logger.getLogger("");
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record != null && record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severe.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        root.addHandler(capture);
        try (S3BridgeClient client = S3BridgeClient.builder().build()) {
            S3BridgeClient scoped = client.forAuditActor(AuditActor.builder().actor("s3@corp.com").build());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> scoped.validateMultipartParts(List.of(
                            new S3BridgeClient.CompletedPart(2, "\"e2\"", 1024),
                            new S3BridgeClient.CompletedPart(1, "\"e1\"", 1024))));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> scoped.validateMultipartParts(List.of(
                            new S3BridgeClient.CompletedPart(1, "\"e1\"", 1024),
                            new S3BridgeClient.CompletedPart(2, "\"e2\"", 1024))));
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }
}

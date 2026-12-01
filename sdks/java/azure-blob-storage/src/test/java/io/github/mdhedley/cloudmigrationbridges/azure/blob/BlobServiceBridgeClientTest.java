package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class BlobServiceBridgeClientTest {
    @Test
    void crc64NvmeAzureMatchesGoldenVector() {
        byte[] vec = "hello-gcp-bridge".getBytes(StandardCharsets.UTF_8);
        assertEquals("z+QzxxH3fnY=", BlobBridgeChecksums.crc64NvmeAzureBase64(vec));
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
        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder().build()) {
            AuditActor actor = AuditActor.builder().actor("alice@corp.com").oidcToken("secret-tok").build();
            BlobServiceBridgeClient scoped = client.forAuditActor(actor);
            assertFalse(scoped.toString().contains("secret-tok"));
            assertThrows(IllegalArgumentException.class, () -> scoped.validatePageRange(0, 100));
            scoped.validatePageRange(512, 512);
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }
}

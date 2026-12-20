package io.github.mdhedley.cloudmigrationbridges.secretskms;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class SecretsKmsBridgeClientTest {
    @Test
    void rfc8785AadGkmsAndPrincipalCacheIsolation() {
        byte[] a1 = SecretsKmsCrypto.canonicalAad(Map.of("z", "2", "a", "1"));
        byte[] a2 = SecretsKmsCrypto.canonicalAad(Map.of("a", "1", "z", "2"));
        assertArrayEquals(a1, a2);
        assertEquals("{\"a\":\"1\",\"z\":\"2\"}", new String(a1, StandardCharsets.UTF_8));

        byte[] wrapped = SecretsKmsCrypto.wrapGkms("k1", new byte[] {1, 2, 3});
        var unwrapped = SecretsKmsCrypto.unwrapGkms(wrapped);
        assertEquals("k1", unwrapped.keyName());
        assertArrayEquals(new byte[] {1, 2, 3}, unwrapped.ciphertext());
        assertThrows(IllegalArgumentException.class, () -> SecretsKmsCrypto.unwrapGkms(new byte[] {9, 9, 9}));

        var cache = new SecretsKmsCrypto.PrincipalCache<String>(new byte[32], 60_000L);
        cache.set("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "val-a", "AWSCURRENT");
        assertEquals("val-a", cache.get("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"));
        assertNull(cache.get("tenant-b@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"));
        cache.invalidateResource("secretsmanager", "e2e/tenant-a-secret");
        assertNull(cache.get("tenant-a@corp.com", "secretsmanager", "e2e/tenant-a-secret", "AWSCURRENT"));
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
        try (SecretsKmsBridgeClient client = SecretsKmsBridgeClient.builder().projectId("test-project").build()) {
            SecretsKmsBridgeClient denied = client.forAuditActor(
                    AuditActor.builder().actor("tenant-b-denied@corp.com").build());
            assertThrows(SecurityException.class, () -> denied.getSecretValue("e2e/tenant-a-secret"));
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severe.isEmpty(), "Expected 0 SEVERE logs, got " + severe.size());
    }

    @Test
    void builderRequiresProjectIdWhenNotConfigured() {
        if (System.getenv("GOOGLE_CLOUD_PROJECT") == null && System.getenv("GCP_PROJECT") == null) {
            assertThrows(IllegalArgumentException.class, () -> SecretsKmsBridgeClient.builder().build());
        }
    }
}

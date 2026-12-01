package io.github.mdhedley.cloudmigrationbridges.core;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Salted HMAC-SHA256 keyHash computation matching Stage 1 bridgecore/audit.
 */
public final class AuditKeyHasher {
    private static final HexFormat HEX = HexFormat.of();

    private AuditKeyHasher() {}

    public static String computeKeyHash(String rawKey, byte[] salt) {
        if (rawKey == null || rawKey.isEmpty()) {
            return "";
        }
        if (salt == null || salt.length == 0) {
            throw new IllegalArgumentException("keyHash salt must be non-empty");
        }
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(salt, "HmacSHA256"));
            byte[] digest = mac.doFinal(rawKey.getBytes(StandardCharsets.UTF_8));
            return "sha256:" + HEX.formatHex(digest);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    public static String computeKeyHash(String rawKey, String salt) {
        return computeKeyHash(rawKey, salt == null ? null : salt.getBytes(StandardCharsets.UTF_8));
    }
}

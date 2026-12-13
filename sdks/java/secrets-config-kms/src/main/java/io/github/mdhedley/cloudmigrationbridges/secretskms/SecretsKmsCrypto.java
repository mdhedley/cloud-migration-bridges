package io.github.mdhedley.cloudmigrationbridges.secretskms;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** RFC 8785 AAD canonicalization, GKMS envelope, secret normalization, and HMAC-partitioned PrincipalCache. */
public final class SecretsKmsCrypto {
    private static final byte[] GKMS_MAGIC = "GKMS\u0001".getBytes(StandardCharsets.ISO_8859_1);
    private static final Pattern ARN_SUFFIX = Pattern.compile("-[A-Za-z0-9]{6}$");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final ObjectMapper STRICT_MAPPER =
            new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private SecretsKmsCrypto() {}

    public record NormalizedName(String awsName, String gcpId) {}

    public static NormalizedName normalizeSecretName(String raw) {
        String s = raw == null ? "" : raw.trim();
        if (s.startsWith("arn:aws:secretsmanager:") && s.contains(":secret:")) {
            s = s.substring(s.indexOf(":secret:") + ":secret:".length());
            s = ARN_SUFFIX.matcher(s).replaceFirst("");
        }
        String gcpId = s.replaceFirst("^/+", "").replace("/", "_--_");
        return new NormalizedName(s, gcpId);
    }

    public static byte[] canonicalAad(Map<String, String> ctx) {
        if (ctx == null || ctx.isEmpty()) {
            return new byte[0];
        }
        List<Map.Entry<String, String>> entries = new ArrayList<>(ctx.entrySet());
        entries.sort(Comparator.comparing(Map.Entry::getKey));
        StringBuilder sb = new StringBuilder("{");
        try {
            for (int i = 0; i < entries.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append(MAPPER.writeValueAsString(entries.get(i).getKey()));
                sb.append(':');
                sb.append(MAPPER.writeValueAsString(entries.get(i).getValue()));
            }
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
        sb.append('}');
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    public static byte[] wrapGkms(String keyName, byte[] ciphertext) {
        byte[] hdr = (keyName + "|").getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[GKMS_MAGIC.length + hdr.length + ciphertext.length];
        System.arraycopy(GKMS_MAGIC, 0, out, 0, GKMS_MAGIC.length);
        System.arraycopy(hdr, 0, out, GKMS_MAGIC.length, hdr.length);
        System.arraycopy(ciphertext, 0, out, GKMS_MAGIC.length + hdr.length, ciphertext.length);
        return out;
    }

    public record UnwrappedGkms(String keyName, byte[] ciphertext) {}

    public static UnwrappedGkms unwrapGkms(byte[] blob) {
        if (blob == null || blob.length <= GKMS_MAGIC.length) {
            throw new IllegalArgumentException("InvalidCiphertextException: missing GKMS header");
        }
        for (int i = 0; i < GKMS_MAGIC.length; i++) {
            if (blob[i] != GKMS_MAGIC[i]) {
                throw new IllegalArgumentException("InvalidCiphertextException: bad GKMS magic");
            }
        }
        int sep = -1;
        for (int i = GKMS_MAGIC.length; i < blob.length; i++) {
            if (blob[i] == '|') {
                sep = i;
                break;
            }
        }
        if (sep <= GKMS_MAGIC.length || sep >= blob.length - 1) {
            throw new IllegalArgumentException("InvalidCiphertextException: malformed GKMS envelope");
        }
        String key = new String(blob, GKMS_MAGIC.length, sep - GKMS_MAGIC.length, StandardCharsets.UTF_8);
        byte[] ct = new byte[blob.length - sep - 1];
        System.arraycopy(blob, sep + 1, ct, 0, ct.length);
        return new UnwrappedGkms(key, ct);
    }

    public static ObjectNode parseJsonObjectPayload(String raw) {
        String trimmed = raw == null ? "" : raw.trim();
        if (trimmed.isEmpty()) {
            return STRICT_MAPPER.createObjectNode();
        }
        try {
            JsonNode node = STRICT_MAPPER.readTree(trimmed);
            if (node == null || !node.isObject()) {
                throw new IllegalArgumentException("JSON payload must be an object");
            }
            return (ObjectNode) node;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Malformed JSON payload", e);
        }
    }

    public static final class PrincipalCache<T> {
        private record CacheEntry<V>(Instant expiresAt, V value) {}

        private final byte[] bootKey;
        private final long ttlMillis;
        private final Map<String, CacheEntry<T>> entries = new ConcurrentHashMap<>();
        private final Map<String, Set<String>> byResource = new ConcurrentHashMap<>();

        public PrincipalCache(byte[] bootKey, long ttlMillis) {
            if (bootKey == null || bootKey.length < 16) {
                byte[] k = new byte[32];
                new SecureRandom().nextBytes(k);
                this.bootKey = k;
            } else {
                this.bootKey = bootKey.clone();
            }
            this.ttlMillis = ttlMillis <= 0 ? 60_000L : ttlMillis;
        }

        private String deriveKey(String principal, String namespace, String resource, String variant) {
            try {
                Mac mac = Mac.getInstance("HmacSHA256");
                mac.init(new SecretKeySpec(bootKey, "HmacSHA256"));
                byte[] digest = mac.doFinal((principal + "\0" + namespace + "\0" + resource + "\0" + variant)
                        .getBytes(StandardCharsets.UTF_8));
                return HexFormat.of().formatHex(digest);
            } catch (NoSuchAlgorithmException | InvalidKeyException e) {
                throw new IllegalStateException(e);
            }
        }

        public T get(String principal, String namespace, String resource, String variant) {
            String dk = deriveKey(principal, namespace, resource, variant);
            CacheEntry<T> entry = entries.get(dk);
            if (entry == null) {
                return null;
            }
            if (!Instant.now().isBefore(entry.expiresAt())) {
                entries.remove(dk);
                return null;
            }
            return entry.value();
        }

        public void set(String principal, String namespace, String resource, T value, String variant) {
            String dk = deriveKey(principal, namespace, resource, variant);
            entries.put(dk, new CacheEntry<>(Instant.now().plusMillis(ttlMillis), value));
            byResource.computeIfAbsent(namespace + "|" + resource, k -> ConcurrentHashMap.newKeySet()).add(dk);
        }

        public void invalidateResource(String namespace, String resource) {
            Set<String> keys = byResource.remove(namespace + "|" + resource);
            if (keys != null) {
                keys.forEach(entries::remove);
            }
        }
    }
}

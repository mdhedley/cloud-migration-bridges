package io.github.mdhedley.cloudmigrationbridges.secretskms;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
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

    public static final int MIN_RECOVERY_WINDOW_DAYS = 7;
    public static final int MAX_RECOVERY_WINDOW_DAYS = 30;
    public static final int DEFAULT_RECOVERY_WINDOW_DAYS = 30;

    private SecretsKmsCrypto() {}

    public static int validateDeleteSecretWindow(boolean forceDelete, Integer recoveryWindowInDays) {
        if (forceDelete) {
            if (recoveryWindowInDays != null) {
                throw new IllegalArgumentException(
                        "Cannot specify both ForceDeleteWithoutRecovery and RecoveryWindowInDays");
            }
            return 0;
        }
        if (recoveryWindowInDays == null) {
            return DEFAULT_RECOVERY_WINDOW_DAYS;
        }
        int days = recoveryWindowInDays;
        if (days < MIN_RECOVERY_WINDOW_DAYS || days > MAX_RECOVERY_WINDOW_DAYS) {
            throw new IllegalArgumentException(
                    "RecoveryWindowInDays must be between "
                            + MIN_RECOVERY_WINDOW_DAYS
                            + " and "
                            + MAX_RECOVERY_WINDOW_DAYS);
        }
        return days;
    }

    public static String resolveSecretVersionRef(
            String versionId, String versionStage, List<String> enabledVersions) {
        String vid = versionId == null ? "" : versionId.trim();
        if (!vid.isEmpty()) {
            return vid;
        }
        String stage = versionStage == null ? "" : versionStage.trim();
        if (stage.isEmpty() || "AWSCURRENT".equals(stage)) {
            return "latest";
        }
        if ("AWSPREVIOUS".equals(stage)) {
            Set<Integer> unique = new HashSet<>();
            if (enabledVersions != null) {
                for (String raw : enabledVersions) {
                    if (raw == null) {
                        continue;
                    }
                    String trimmed = raw.trim();
                    int slash = trimmed.lastIndexOf('/');
                    String seg = slash >= 0 ? trimmed.substring(slash + 1) : trimmed;
                    if (isAsciiDigits(seg) && seg.length() <= 9) {
                        int n = Integer.parseInt(seg);
                        if (n > 0) {
                            unique.add(n);
                        }
                    }
                }
            }
            if (unique.size() < 2) {
                throw new IllegalArgumentException("ResourceNotFoundException: no AWSPREVIOUS version exists");
            }
            List<Integer> sorted = new ArrayList<>(unique);
            sorted.sort(Collections.reverseOrder());
            return Integer.toString(sorted.get(1));
        }
        String lower = stage.toLowerCase(Locale.ROOT);
        StringBuilder sb = new StringBuilder("stage-");
        for (int i = 0; i < lower.length(); i++) {
            char c = lower.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
                sb.append(c);
            } else {
                sb.append('-');
            }
        }
        return sb.toString();
    }

    private static boolean isAsciiDigits(String s) {
        if (s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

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

    public static String appConfigSecretId(String key, String label) {
        Objects.requireNonNull(key, "key must not be null");
        String lblPart = (label != null && !label.isEmpty())
                ? "__lbl__" + encodeAppConfigSegment(label)
                : "__nolbl__";
        String sid = "appconfig_--_" + encodeAppConfigSegment(key) + lblPart;
        if (sid.length() <= 255) {
            return sid;
        }
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            byte[] digest = sha256.digest((key + "\0" + (label == null ? "" : label)).getBytes(StandardCharsets.UTF_8));
            String hex16 = HexFormat.of().formatHex(digest).substring(0, 16);
            return sid.substring(0, 230) + "__" + hex16;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String encodeAppConfigSegment(String raw) {
        StringBuilder sb = new StringBuilder(raw.length());
        for (int i = 0; i < raw.length(); ) {
            int cp = raw.codePointAt(i);
            i += Character.charCount(cp);
            if ((cp >= '0' && cp <= '9')
                    || (cp >= 'A' && cp <= 'Z')
                    || (cp >= 'a' && cp <= 'z')
                    || cp == '-'
                    || cp == '_') {
                sb.append((char) cp);
            } else {
                sb.append(String.format(Locale.ROOT, "_%02x_", cp));
            }
        }
        return sb.toString();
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
        private final Object lock = new Object();
        private final Map<String, CacheEntry<T>> entries = new HashMap<>();
        private final Map<String, Set<String>> byResource = new HashMap<>();
        private final Map<String, Long> resourceGen = new HashMap<>();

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

        public long generation(String namespace, String resource) {
            synchronized (lock) {
                return resourceGen.getOrDefault(namespace + "|" + resource, 0L);
            }
        }

        public int trackedKeyCount(String namespace, String resource) {
            synchronized (lock) {
                Set<String> keys = byResource.get(namespace + "|" + resource);
                return keys == null ? 0 : keys.size();
            }
        }

        public T get(String principal, String namespace, String resource, String variant) {
            String dk = deriveKey(principal, namespace, resource, variant);
            String rk = namespace + "|" + resource;
            synchronized (lock) {
                CacheEntry<T> entry = entries.get(dk);
                if (entry == null) {
                    return null;
                }
                if (!Instant.now().isBefore(entry.expiresAt())) {
                    entries.remove(dk);
                    Set<String> keys = byResource.get(rk);
                    if (keys != null) {
                        keys.remove(dk);
                        if (keys.isEmpty()) {
                            byResource.remove(rk);
                        }
                    }
                    return null;
                }
                return entry.value();
            }
        }

        public void set(String principal, String namespace, String resource, T value, String variant) {
            String dk = deriveKey(principal, namespace, resource, variant);
            String rk = namespace + "|" + resource;
            synchronized (lock) {
                entries.put(dk, new CacheEntry<>(Instant.now().plusMillis(ttlMillis), value));
                byResource.computeIfAbsent(rk, k -> new HashSet<>()).add(dk);
            }
        }

        public boolean setIfGeneration(
                String principal, String namespace, String resource, T value, String variant, long expectedGeneration) {
            String dk = deriveKey(principal, namespace, resource, variant);
            String rk = namespace + "|" + resource;
            synchronized (lock) {
                if (resourceGen.getOrDefault(rk, 0L) != expectedGeneration) {
                    return false;
                }
                entries.put(dk, new CacheEntry<>(Instant.now().plusMillis(ttlMillis), value));
                byResource.computeIfAbsent(rk, k -> new HashSet<>()).add(dk);
                return true;
            }
        }

        public void invalidateResource(String namespace, String resource) {
            String rk = namespace + "|" + resource;
            synchronized (lock) {
                resourceGen.put(rk, resourceGen.getOrDefault(rk, 0L) + 1L);
                Set<String> keys = byResource.remove(rk);
                if (keys != null) {
                    keys.forEach(entries::remove);
                }
            }
        }
    }
}

package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.ReceiptHandleIsInvalidException;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Stateless HMAC-signed SQS ReceiptHandle codec (AQEBv1.&lt;b64url&gt;.&lt;16hex&gt;). */
public final class ReceiptCodec {
    public static final String PREFIX = "AQEBv1.";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    public record Payload(String subShortId, String leaseUuid, long expiresEpochMs, String ackId) {}

    private final byte[] secret;

    public ReceiptCodec(byte[] secret) {
        Objects.requireNonNull(secret, "secret must not be null");
        if (secret.length == 0) {
            throw new IllegalArgumentException("receipt HMAC secret must be non-empty");
        }
        this.secret = secret.clone();
    }

    public ReceiptCodec(String secret) {
        this(Objects.requireNonNull(secret, "secret must not be null").getBytes(StandardCharsets.UTF_8));
    }

    public String encode(Payload payload) {
        try {
            Map<String, Object> doc = new LinkedHashMap<>();
            doc.put("a", payload.ackId());
            doc.put("e", payload.expiresEpochMs());
            doc.put("l", payload.leaseUuid());
            doc.put("s", payload.subShortId());
            byte[] raw = MAPPER.writeValueAsBytes(doc);
            String b64 = Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
            String sig = sign16Hex(b64);
            return PREFIX + b64 + "." + sig;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to encode receipt handle", e);
        }
    }

    public Payload decode(String handle, String expectedSubShortId) {
        if (handle == null || !handle.startsWith(PREFIX)) {
            throw new ReceiptHandleIsInvalidException("ReceiptHandle must begin with AQEBv1.");
        }
        String rest = handle.substring(PREFIX.length());
        int dot = rest.indexOf('.');
        if (dot <= 0) {
            throw new ReceiptHandleIsInvalidException("Malformed ReceiptHandle.");
        }
        String b64 = rest.substring(0, dot);
        String sig = rest.substring(dot + 1);
        if (sig.length() != 16) {
            throw new ReceiptHandleIsInvalidException("Invalid ReceiptHandle signature length.");
        }
        String expected = sign16Hex(b64);
        if (!MessageDigest.isEqual(
                sig.getBytes(StandardCharsets.UTF_8), expected.getBytes(StandardCharsets.UTF_8))) {
            throw new ReceiptHandleIsInvalidException("ReceiptHandle signature mismatch.");
        }
        Map<String, Object> doc;
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(b64);
            doc = MAPPER.readValue(decoded, MAP_TYPE);
        } catch (Exception e) {
            throw new ReceiptHandleIsInvalidException("Corrupt ReceiptHandle payload.");
        }
        String sub = doc.get("s") == null ? "" : String.valueOf(doc.get("s"));
        String ack = doc.get("a") == null ? "" : String.valueOf(doc.get("a"));
        if (sub.isEmpty() || ack.isEmpty()) {
            throw new ReceiptHandleIsInvalidException("Incomplete ReceiptHandle payload.");
        }
        if (expectedSubShortId != null && !expectedSubShortId.isEmpty() && !sub.equals(expectedSubShortId)) {
            throw new ReceiptHandleIsInvalidException("ReceiptHandle does not belong to this queue.");
        }
        String lease = doc.get("l") == null ? "" : String.valueOf(doc.get("l"));
        long exp = doc.get("e") instanceof Number n ? n.longValue() : 0L;
        return new Payload(sub, lease, exp, ack);
    }

    private String sign16Hex(String b64) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret, "HmacSHA256"));
            byte[] digest = mac.doFinal(b64.getBytes(StandardCharsets.US_ASCII));
            StringBuilder hex = new StringBuilder(16);
            for (int i = 0; i < 8; i++) {
                hex.append(String.format("%02x", digest[i] & 0xff));
            }
            return hex.toString();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }
}

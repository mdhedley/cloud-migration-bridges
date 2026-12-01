package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** AWS-compatible SQS MD5 digest computation and internal bridge attribute exclusion. */
public final class SqsMd5 {
    public static final List<String> SQS_INTERNAL_ATTR_PREFIXES = List.of(
            "_bridge_",
            "googclient_",
            "x-bridge-",
            "_t.",
            "_sqs_",
            "_dedup_id",
            "_dlq_");

    public static final String SQS_INTERNAL_ATTR_EXACT_CE = "ce-actorsubject";

    private SqsMd5() {}

    public static boolean isInternalSqsAttribute(String name) {
        if (name == null) {
            return false;
        }
        String lower = name.toLowerCase(Locale.ROOT);
        if (SQS_INTERNAL_ATTR_EXACT_CE.equals(lower)) {
            return true;
        }
        for (String prefix : SQS_INTERNAL_ATTR_PREFIXES) {
            if (lower.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    public static <V> Map<String, V> stripInternalAttributes(Map<String, V> attrs) {
        if (attrs == null || attrs.isEmpty()) {
            return Map.of();
        }
        Map<String, V> out = new LinkedHashMap<>();
        for (Map.Entry<String, V> e : attrs.entrySet()) {
            if (!isInternalSqsAttribute(e.getKey())) {
                out.put(e.getKey(), e.getValue());
            }
        }
        return Collections.unmodifiableMap(out);
    }

    public static String md5OfMessageBody(String body) {
        byte[] bytes = (body == null ? "" : body).getBytes(StandardCharsets.UTF_8);
        return HexFormat.of().formatHex(md5Digest().digest(bytes));
    }

    public static String md5OfMessageAttributes(Map<String, MessageAttributeValue> attrs) {
        if (attrs == null || attrs.isEmpty()) {
            return "";
        }
        List<String> keys = new ArrayList<>();
        for (String key : attrs.keySet()) {
            if (!isInternalSqsAttribute(key)) {
                keys.add(key);
            }
        }
        if (keys.isEmpty()) {
            return "";
        }
        Collections.sort(keys);

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (String key : keys) {
            MessageAttributeValue val = attrs.get(key);
            if (val == null) {
                continue;
            }
            String dt = val.dataType().isEmpty() ? "String" : val.dataType();
            writeLengthPrefixed(out, key.getBytes(StandardCharsets.UTF_8));
            writeLengthPrefixed(out, dt.getBytes(StandardCharsets.UTF_8));
            if (dt.startsWith("Binary")) {
                out.write(2);
                byte[] bin = val.binaryValue();
                writeLengthPrefixed(out, bin == null ? new byte[0] : bin);
            } else {
                out.write(1);
                String str = val.stringValue() == null ? "" : val.stringValue();
                writeLengthPrefixed(out, str.getBytes(StandardCharsets.UTF_8));
            }
        }
        return HexFormat.of().formatHex(md5Digest().digest(out.toByteArray()));
    }

    private static void writeLengthPrefixed(ByteArrayOutputStream out, byte[] data) {
        byte[] len = ByteBuffer.allocate(4).putInt(data.length).array();
        out.writeBytes(len);
        out.writeBytes(data);
    }

    private static MessageDigest md5Digest() {
        try {
            return MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 unavailable", e);
        }
    }
}

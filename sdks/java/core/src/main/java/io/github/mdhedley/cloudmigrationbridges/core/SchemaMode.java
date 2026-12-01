package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/**
 * SchemaMode controls native bilingual vs strict lossless wire envelope storage,
 * matching Stage 1 bridges/pkg/bridgecore/codec.
 */
public enum SchemaMode {
    BILINGUAL_NATIVE("BILINGUAL_NATIVE"),
    STRICT_ENVELOPE("STRICT_ENVELOPE");

    public static final String ENV_SCHEMA_MODE = "SCHEMA_MODE";
    public static final String ENV_DATA_MODE = "DATA_MODE";
    public static final String ENV_MESSAGE_MODE = "MESSAGE_MODE";

    public static final String META_BRIDGE_META = "_bridge_meta";
    public static final String META_BRIDGE_TYPES = "_bridge_types";
    public static final String META_HEADER_PREFIX = "x-bridge-";
    public static final String META_HEADER_SCHEMA_MODE = "x-bridge-schema-mode";
    public static final String META_HEADER_ACTOR_TOKEN = "X-Bridge-Actor-Token";
    public static final String META_HEADER_AUDIT_ACTOR = "x-bridge-audit-actor";
    public static final String META_HEADER_SOURCE_OP = "x-bridge-source-op";
    public static final String META_HEADER_ENCODING = "x-bridge-encoding";
    public static final String META_HEADER_VERSION = "x-bridge-version";

    private final String wireValue;

    SchemaMode(String wireValue) {
        this.wireValue = wireValue;
    }

    public String wireValue() {
        return wireValue;
    }

    public boolean isBilingualNative() {
        return this == BILINGUAL_NATIVE;
    }

    public boolean isStrictEnvelope() {
        return this == STRICT_ENVELOPE;
    }

    public static SchemaMode parse(String raw) {
        if (raw == null) {
            return BILINGUAL_NATIVE;
        }
        String trimmed = AuditSanitizer.trimSpace(raw).toUpperCase(Locale.ROOT);
        if (trimmed.isEmpty()) {
            return BILINGUAL_NATIVE;
        }
        return switch (trimmed) {
            case "BILINGUAL_NATIVE" -> BILINGUAL_NATIVE;
            case "STRICT_ENVELOPE" -> STRICT_ENVELOPE;
            default -> throw new IllegalArgumentException(
                    "invalid schema mode \"" + raw + "\" (expected BILINGUAL_NATIVE or STRICT_ENVELOPE)");
        };
    }

    public static SchemaMode fromEnv() {
        return fromEnv(System::getenv);
    }

    public static SchemaMode fromEnv(Function<String, String> lookup) {
        if (lookup == null) {
            return BILINGUAL_NATIVE;
        }
        for (String key : new String[]{ENV_SCHEMA_MODE, ENV_DATA_MODE, ENV_MESSAGE_MODE}) {
            String raw = lookup.apply(key);
            if (!AuditSanitizer.trimSpace(raw).isEmpty()) {
                try {
                    return parse(raw);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(key + ": " + e.getMessage(), e);
                }
            }
        }
        return BILINGUAL_NATIVE;
    }

    public static boolean isBridgeMetadataKey(String key) {
        if (key == null) {
            return false;
        }
        if (META_BRIDGE_META.equals(key) || META_BRIDGE_TYPES.equals(key)) {
            return true;
        }
        return key.toLowerCase(Locale.ROOT).startsWith(META_HEADER_PREFIX);
    }

    public static String formatBridgeHeader(String name) {
        String lower = AuditSanitizer.trimSpace(name).toLowerCase(Locale.ROOT);
        if (lower.startsWith(META_HEADER_PREFIX)) {
            lower = lower.substring(META_HEADER_PREFIX.length());
        }
        return META_HEADER_PREFIX + lower;
    }

    public static <V> Map<String, V> stripBridgeMetadata(Map<String, V> input) {
        if (input == null) {
            return null;
        }
        Map<String, V> out = new LinkedHashMap<>(input.size());
        for (Map.Entry<String, V> entry : input.entrySet()) {
            if (!isBridgeMetadataKey(entry.getKey())) {
                out.put(entry.getKey(), entry.getValue());
            }
        }
        return out;
    }
}

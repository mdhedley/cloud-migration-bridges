package io.github.mdhedley.cloudmigrationbridges.core;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;

/** Typed mirror of {@code terraform/modules/_shared} {@code locals.stage2_sdk_config}. */
public record Stage2SdkConfig(
        String bridgeSlug,
        String projectId,
        String region,
        String namePrefix,
        String backendProfile,
        String schemaMode,
        String authMode,
        String auditProfile,
        String auditSchemaVersion,
        boolean auditLogRawKeys,
        boolean autoProvisionDev,
        int immutableAuditRetentionDays,
        String workloadSaEmail,
        String workforceIdentityPoolId,
        String workloadIdentityPoolId,
        String workforcePrincipalSet,
        String oidcJwksUri,
        String oidcIssuer,
        String stsSessionKmsKeyId,
        boolean directPathEnabled,
        Map<String, String> gcpResourceIds,
        Map<String, String> labels,
        Map<String, Object> extra) {

    public static Stage2SdkConfig defaults() {
        return fromMap(Map.of());
    }

    public static Stage2SdkConfig fromMap(Map<String, ?> raw) {
        Objects.requireNonNull(raw, "raw must not be null");
        return new Stage2SdkConfig(
                asString(raw.get("bridge_slug"), ""),
                asString(raw.get("project_id"), ""),
                asString(raw.get("region"), "us-central1"),
                asString(raw.get("name_prefix"), ""),
                asString(raw.get("backend_profile"), ""),
                asString(raw.get("schema_mode"), "BILINGUAL_NATIVE"),
                asString(raw.get("auth_mode"), "FEDERATED_PRINCIPAL"),
                asString(raw.get("audit_profile"), "mutations_and_denials"),
                asString(raw.get("audit_schema_version"), "bridge.audit.v1"),
                asBoolean(raw.get("audit_log_raw_keys"), false),
                asBoolean(raw.get("auto_provision_dev"), false),
                asInt(raw.get("immutable_audit_retention_days"), 365),
                asString(raw.get("workload_sa_email"), ""),
                asString(raw.get("workforce_identity_pool_id"), ""),
                asString(raw.get("workload_identity_pool_id"), ""),
                asString(raw.get("workforce_principal_set"), ""),
                asString(raw.get("oidc_jwks_uri"), ""),
                asString(raw.get("oidc_issuer"), ""),
                asString(raw.get("sts_session_kms_key_id"), ""),
                asBoolean(raw.get("direct_path_enabled"), false),
                asStringMap(raw.get("gcp_resource_ids")),
                asStringMap(raw.get("labels")),
                asObjectMap(raw.get("extra")));
    }

    public static Stage2SdkConfig fromEnv() {
        return fromEnv(System.getenv());
    }

    public static Stage2SdkConfig fromEnv(Map<String, String> env) {
        Objects.requireNonNull(env, "env must not be null");
        String rawJson = env.get("STAGE2_SDK_CONFIG_JSON");
        if (rawJson != null && !rawJson.isBlank()) {
            return fromJson(rawJson);
        }
        Map<String, Object> map = new LinkedHashMap<>();
        putIfPresent(map, "bridge_slug", env.get("BRIDGE_SLUG"));
        putIfPresent(map, "project_id", env.get("GCP_PROJECT_ID"));
        putIfPresent(map, "region", env.get("GCP_REGION"));
        putIfPresent(map, "name_prefix", env.get("NAME_PREFIX"));
        putIfPresent(map, "backend_profile", env.get("BACKEND_PROFILE"));
        putIfPresent(map, "schema_mode", env.get("SCHEMA_MODE"));
        putIfPresent(map, "auth_mode", env.get("AUTH_MODE"));
        putIfPresent(map, "audit_profile", env.get("AUDIT_PROFILE"));
        putIfPresent(map, "audit_schema_version", env.get("AUDIT_SCHEMA_VERSION"));
        putIfPresent(map, "audit_log_raw_keys", env.get("AUDIT_LOG_RAW_KEYS"));
        putIfPresent(map, "auto_provision_dev", env.get("AUTO_PROVISION_DEV"));
        putIfPresent(map, "immutable_audit_retention_days", env.get("IMMUTABLE_AUDIT_RETENTION_DAYS"));
        putIfPresent(map, "workload_sa_email", env.get("WORKLOAD_SA_EMAIL"));
        putIfPresent(map, "workforce_identity_pool_id", env.get("WORKFORCE_IDENTITY_POOL_ID"));
        putIfPresent(map, "workload_identity_pool_id", env.get("WORKLOAD_IDENTITY_POOL_ID"));
        putIfPresent(map, "workforce_principal_set", env.get("WORKFORCE_PRINCIPAL_SET"));
        putIfPresent(map, "oidc_jwks_uri", env.get("OIDC_JWKS_URI"));
        putIfPresent(map, "oidc_issuer", env.get("OIDC_ISSUER"));
        putIfPresent(map, "sts_session_kms_key_id", env.get("STS_SESSION_KMS_KEY_ID"));
        putIfPresent(map, "direct_path_enabled", env.get("DIRECT_PATH_ENABLED"));
        return fromMap(map);
    }

    public static Stage2SdkConfig fromJsonFile(Path path) throws IOException {
        Objects.requireNonNull(path, "path must not be null");
        String raw = Files.readString(path, StandardCharsets.UTF_8);
        return fromJson(raw);
    }

    public static Stage2SdkConfig fromJson(String json) {
        Object parsed = new SimpleJsonParser(json).parseValue();
        if (!(parsed instanceof Map<?, ?> rawMap)) {
            throw new IllegalArgumentException("stage2_sdk_config JSON root must be an object");
        }
        Map<String, Object> typed = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : rawMap.entrySet()) {
            typed.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        return fromMap(typed);
    }

    private static void putIfPresent(Map<String, Object> target, String key, String value) {
        if (value != null && !value.isEmpty()) {
            target.put(key, value);
        }
    }

    private static String asString(Object val, String fallback) {
        if (val == null) {
            return fallback;
        }
        return String.valueOf(val);
    }

    private static boolean asBoolean(Object val, boolean fallback) {
        if (val instanceof Boolean b) {
            return b;
        }
        if (val instanceof String s) {
            String n = s.trim().toLowerCase(Locale.ROOT);
            return "true".equals(n) || "1".equals(n) || "yes".equals(n) || "on".equals(n);
        }
        return fallback;
    }

    private static int asInt(Object val, int fallback) {
        if (val instanceof Number n) {
            return n.intValue();
        }
        if (val instanceof String s && !s.isBlank()) {
            return Integer.parseInt(s.trim());
        }
        return fallback;
    }

    private static Map<String, String> asStringMap(Object val) {
        if (!(val instanceof Map<?, ?> raw)) {
            return Map.of();
        }
        Map<String, String> out = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : raw.entrySet()) {
            out.put(String.valueOf(e.getKey()), String.valueOf(e.getValue()));
        }
        return Map.copyOf(out);
    }

    private static Map<String, Object> asObjectMap(Object val) {
        if (!(val instanceof Map<?, ?> raw)) {
            return Map.of();
        }
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<?, ?> e : raw.entrySet()) {
            out.put(String.valueOf(e.getKey()), e.getValue());
        }
        return Collections.unmodifiableMap(out);
    }

    private static final class SimpleJsonParser {
        private final String src;
        private int pos;

        SimpleJsonParser(String src) {
            this.src = Objects.requireNonNull(src, "json must not be null");
        }

        Object parseValue() {
            skipWhitespace();
            if (pos >= src.length()) {
                throw new IllegalArgumentException("Unexpected end of JSON");
            }
            char c = src.charAt(pos);
            return switch (c) {
                case '{' -> parseObject();
                case '[' -> parseArray();
                case '"' -> parseString();
                case 't', 'f' -> parseBoolean();
                case 'n' -> parseNull();
                default -> parseNumber();
            };
        }

        private Map<String, Object> parseObject() {
            expect('{');
            Map<String, Object> out = new LinkedHashMap<>();
            skipWhitespace();
            if (peek('}')) {
                pos++;
                return out;
            }
            while (true) {
                skipWhitespace();
                String key = parseString();
                skipWhitespace();
                expect(':');
                Object val = parseValue();
                out.put(key, val);
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                    continue;
                }
                expect('}');
                return out;
            }
        }

        private List<Object> parseArray() {
            expect('[');
            List<Object> out = new ArrayList<>();
            skipWhitespace();
            if (peek(']')) {
                pos++;
                return out;
            }
            while (true) {
                out.add(parseValue());
                skipWhitespace();
                if (peek(',')) {
                    pos++;
                    continue;
                }
                expect(']');
                return out;
            }
        }

        private String parseString() {
            expect('"');
            StringBuilder sb = new StringBuilder();
            while (pos < src.length()) {
                char c = src.charAt(pos++);
                if (c == '"') {
                    return sb.toString();
                }
                if (c == '\\') {
                    if (pos >= src.length()) {
                        throw new IllegalArgumentException("Unterminated escape in JSON string");
                    }
                    char esc = src.charAt(pos++);
                    switch (esc) {
                        case '"', '\\', '/' -> sb.append(esc);
                        case 'b' -> sb.append('\b');
                        case 'f' -> sb.append('\f');
                        case 'n' -> sb.append('\n');
                        case 'r' -> sb.append('\r');
                        case 't' -> sb.append('\t');
                        case 'u' -> {
                            if (pos + 4 > src.length()) {
                                throw new IllegalArgumentException("Invalid unicode escape in JSON string");
                            }
                            String hex = src.substring(pos, pos + 4);
                            pos += 4;
                            sb.append((char) Integer.parseInt(hex, 16));
                        }
                        default -> throw new IllegalArgumentException("Invalid JSON escape: \\" + esc);
                    }
                } else {
                    sb.append(c);
                }
            }
            throw new IllegalArgumentException("Unterminated JSON string");
        }

        private Boolean parseBoolean() {
            if (src.startsWith("true", pos)) {
                pos += 4;
                return Boolean.TRUE;
            }
            if (src.startsWith("false", pos)) {
                pos += 5;
                return Boolean.FALSE;
            }
            throw new IllegalArgumentException("Invalid JSON boolean at " + pos);
        }

        private Object parseNull() {
            if (src.startsWith("null", pos)) {
                pos += 4;
                return null;
            }
            throw new IllegalArgumentException("Invalid JSON null at " + pos);
        }

        private Number parseNumber() {
            int start = pos;
            while (pos < src.length()) {
                char c = src.charAt(pos);
                if ((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') {
                    pos++;
                } else {
                    break;
                }
            }
            if (start == pos) {
                throw new IllegalArgumentException("Unexpected character in JSON at " + pos);
            }
            String token = src.substring(start, pos);
            if (token.contains(".") || token.contains("e") || token.contains("E")) {
                return Double.parseDouble(token);
            }
            long val = Long.parseLong(token);
            if (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) {
                return (int) val;
            }
            return val;
        }

        private void skipWhitespace() {
            while (pos < src.length() && Character.isWhitespace(src.charAt(pos))) {
                pos++;
            }
        }

        private boolean peek(char expected) {
            return pos < src.length() && src.charAt(pos) == expected;
        }

        private void expect(char expected) {
            if (pos >= src.length() || src.charAt(pos) != expected) {
                throw new IllegalArgumentException("Expected '" + expected + "' at position " + pos);
            }
            pos++;
        }
    }
}

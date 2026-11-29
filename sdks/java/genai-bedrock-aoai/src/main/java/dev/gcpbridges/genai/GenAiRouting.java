package dev.gcpbridges.genai;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public final class GenAiRouting {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Pattern CLAUDE_RE = Pattern.compile("^(?:(?:us|eu|apac)\\.)?anthropic\\.claude-.*$");
    private static final Pattern EMBED_RE = Pattern.compile("^(?:amazon\\.titan-embed-|cohere\\.embed-|text-embedding-).*$");
    private static final Pattern FLASH_RE = Pattern.compile("^(?:gpt-4o-mini|gpt-4\\.1-mini|amazon\\.nova-lite|amazon\\.nova-micro).*$");
    private static final Pattern CLAUDE_PREFIX_RE = Pattern.compile("^(?:(?:us|eu|apac)\\.)?(?:anthropic\\.)?");
    private static final Set<String> STRIPPED_KEYS = Set.of(
            "$schema", "$id", "$defs", "$comment", "additionalProperties", "strict");

    private GenAiRouting() {}

    public record ModelTarget(
            String sourceModel,
            String publisher,
            String modelId,
            String endpointMode,
            String resourcePath) {}

    public static Map<String, String> parseModelRoutingMap(String raw) {
        if (raw == null || raw.isBlank()) {
            return Map.of();
        }
        try {
            Map<String, String> parsed = MAPPER.readValue(raw, new TypeReference<>() {});
            return parsed == null ? Map.of() : Map.copyOf(parsed);
        } catch (Exception ex) {
            throw GenAiBridgeException.validation("Invalid MODEL_ROUTING_MAP JSON: " + ex.getMessage());
        }
    }

    public static ModelTarget resolveModelTarget(
            String rawModelId,
            String projectId,
            String region,
            Map<String, String> routingMap,
            boolean forceGeminiTranslation) {
        String model = rawModelId == null ? "" : URLDecoder.decode(rawModelId, StandardCharsets.UTF_8).trim();
        if (model.isEmpty()) {
            throw GenAiBridgeException.validation("modelId / deployment must not be empty");
        }
        String proj = (projectId == null || projectId.isBlank()) ? "e2e-project" : projectId;
        String loc = (region == null || region.isBlank()) ? "us-central1" : region;

        if (routingMap != null && routingMap.containsKey(model)) {
            String mapped = routingMap.get(model).trim();
            if (mapped.startsWith("projects/")) {
                int colon = mapped.lastIndexOf(':');
                String mode = colon >= 0 ? mapped.substring(colon + 1) : "generateContent";
                String pub = mapped.contains("/publishers/anthropic/") ? "anthropic" : "google";
                int modelsIdx = mapped.lastIndexOf("/models/");
                String tail = modelsIdx >= 0 ? mapped.substring(modelsIdx + 8) : mapped;
                String mId = tail.contains(":") ? tail.substring(0, tail.indexOf(':')) : tail;
                return new ModelTarget(model, pub, mId, mode, mapped);
            }
            String path = "projects/" + proj + "/locations/" + loc + "/publishers/google/models/" + mapped + ":generateContent";
            return new ModelTarget(model, "google", mapped, "generateContent", path);
        }

        if (CLAUDE_RE.matcher(model).matches()) {
            if (forceGeminiTranslation) {
                String path = "projects/" + proj + "/locations/" + loc + "/publishers/google/models/gemini-2.5-pro:generateContent";
                return new ModelTarget(model, "google", "gemini-2.5-pro", "generateContent", path);
            }
            String bare = CLAUDE_PREFIX_RE.matcher(model).replaceFirst("");
            String path = "projects/" + proj + "/locations/" + loc + "/publishers/anthropic/models/" + bare + ":rawPredict";
            return new ModelTarget(model, "anthropic", bare, "rawPredict", path);
        }

        if (EMBED_RE.matcher(model).matches()) {
            String path = "projects/" + proj + "/locations/" + loc + "/publishers/google/models/gemini-embedding-001:predict";
            return new ModelTarget(model, "google", "gemini-embedding-001", "predict", path);
        }

        String targetModel = FLASH_RE.matcher(model).matches() ? "gemini-2.5-flash" : "gemini-2.5-pro";
        String path = "projects/" + proj + "/locations/" + loc + "/publishers/google/models/" + targetModel + ":generateContent";
        return new ModelTarget(model, "google", targetModel, "generateContent", path);
    }

    @SuppressWarnings("unchecked")
    public static Object normalizeToolSchema(Object schema) {
        if (schema instanceof List<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            for (Object item : list) {
                out.add(normalizeToolSchema(item));
            }
            return out;
        }
        if (!(schema instanceof Map<?, ?> map)) {
            return schema;
        }
        Map<String, Object> out = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            String key = String.valueOf(entry.getKey());
            Object val = entry.getValue();
            if (STRIPPED_KEYS.contains(key)) {
                continue;
            }
            if ("type".equals(key) && val instanceof List<?> types) {
                boolean hasNull = false;
                String firstNonNull = null;
                for (Object t : types) {
                    String s = String.valueOf(t);
                    if ("null".equals(s)) {
                        hasNull = true;
                    } else if (firstNonNull == null) {
                        firstNonNull = s;
                    }
                }
                if (hasNull) {
                    out.put("nullable", Boolean.TRUE);
                }
                if (firstNonNull != null) {
                    out.put("type", firstNonNull);
                }
                continue;
            }
            out.put(key, normalizeToolSchema(val));
        }
        return out;
    }

    public static String deterministicToolUseId(int turn, int index, String fnName, String existingId) {
        if (existingId != null && !existingId.isBlank()) {
            return existingId.trim();
        }
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] hash = md.digest((turn + ":" + index + ":" + fnName).getBytes(StandardCharsets.UTF_8));
            return "call_" + HexFormat.of().formatHex(hash).substring(0, 12);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    public static int resolveEmbeddingDimensions(String modelOrDeployment, Integer dimensions) {
        if (dimensions != null) {
            if (dimensions <= 0 || dimensions > 4096) {
                throw GenAiBridgeException.validation("dimensions must be between 1 and 4096");
            }
            return dimensions;
        }
        String lower = modelOrDeployment == null
                ? ""
                : URLDecoder.decode(modelOrDeployment, StandardCharsets.UTF_8).trim().toLowerCase(Locale.ROOT);
        if (lower.contains("text-embedding-3-large")) {
            return 3072;
        }
        if (lower.contains("text-embedding-3-small") || lower.contains("text-embedding-ada-002")) {
            return 1536;
        }
        return 768;
    }

    public static Map<String, Object> rewriteAnthropicVersion(Map<String, Object> payload) {
        Map<String, Object> cloned = new LinkedHashMap<>(payload);
        if (cloned.containsKey("anthropic_version") || cloned.containsKey("messages")) {
            cloned.put("anthropic_version", "vertex-2023-10-16");
        }
        return cloned;
    }
}

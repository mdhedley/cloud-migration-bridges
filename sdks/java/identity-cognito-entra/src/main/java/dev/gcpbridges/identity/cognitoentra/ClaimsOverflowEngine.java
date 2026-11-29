package dev.gcpbridges.identity.cognitoentra;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.InvalidParameterException;
import dev.gcpbridges.identity.cognitoentra.IdentityBridgeException.ValidationException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class ClaimsOverflowEngine {
    public static final int CLAIMS_OVERFLOW_MAX_BYTES = 950;
    public static final int HARD_CLAIMS_CEILING_BYTES = 1000;
    public static final String CLAIMS_OVERFLOW_COLLECTION = "_bridge_idp_claims";

    private static final ObjectMapper MAPPER = JsonMapper.builder().build();
    private static final Set<String> RESERVED_KEYS = Set.of(
            "claims_overflow", "claims_ref", "oid", "tid", "sub", "cognito:username");
    private static final List<String> PRIORITY_ARRAY_KEYS = List.of("cognito:groups", "roles", "scp");

    private ClaimsOverflowEngine() {}

    public record BudgetResult(
            Map<String, Object> trimmedClaims,
            Map<String, Object> fullClaims,
            boolean overflow,
            String claimsRef) {}

    public static int compactJsonByteLength(Map<String, Object> claims) {
        return compactValueByteLength(claims);
    }

    private static int compactValueByteLength(Object value) {
        StringBuilder sb = new StringBuilder();
        appendJsonValue(sb, value);
        return sb.toString().getBytes(StandardCharsets.UTF_8).length;
    }

    private static void appendJsonValue(StringBuilder sb, Object value) {
        if (value == null) {
            sb.append("null");
            return;
        }
        if (value instanceof Boolean b) {
            sb.append(b.booleanValue() ? "true" : "false");
            return;
        }
        if (value instanceof CharSequence cs) {
            appendJsonString(sb, cs.toString());
            return;
        }
        if (value instanceof Character ch) {
            appendJsonString(sb, String.valueOf(ch));
            return;
        }
        if (value instanceof Number num) {
            if (num instanceof Double d) {
                if (!Double.isFinite(d)) {
                    throw new ValidationException("Failed to serialize claims: non-finite double");
                }
                sb.append(d.toString());
            } else if (num instanceof Float f) {
                if (!Float.isFinite(f)) {
                    throw new ValidationException("Failed to serialize claims: non-finite float");
                }
                sb.append(f.toString());
            } else if (num instanceof BigDecimal bd) {
                sb.append(bd.toString());
            } else {
                sb.append(num.toString());
            }
            return;
        }
        if (value instanceof Map<?, ?> map) {
            sb.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                appendJsonString(sb, String.valueOf(entry.getKey()));
                sb.append(':');
                appendJsonValue(sb, entry.getValue());
            }
            sb.append('}');
            return;
        }
        if (value instanceof Iterable<?> iterable) {
            sb.append('[');
            boolean first = true;
            for (Object item : iterable) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                appendJsonValue(sb, item);
            }
            sb.append(']');
            return;
        }
        if (value instanceof Object[] arr) {
            sb.append('[');
            for (int i = 0; i < arr.length; i++) {
                if (i > 0) {
                    sb.append(',');
                }
                appendJsonValue(sb, arr[i]);
            }
            sb.append(']');
            return;
        }
        if (value instanceof int[] arr) {
            sb.append('[');
            for (int i = 0; i < arr.length; i++) {
                if (i > 0) sb.append(',');
                sb.append(arr[i]);
            }
            sb.append(']');
            return;
        }
        if (value instanceof long[] arr) {
            sb.append('[');
            for (int i = 0; i < arr.length; i++) {
                if (i > 0) sb.append(',');
                sb.append(arr[i]);
            }
            sb.append(']');
            return;
        }
        if (value instanceof double[] arr) {
            sb.append('[');
            for (int i = 0; i < arr.length; i++) {
                if (i > 0) sb.append(',');
                appendJsonValue(sb, arr[i]);
            }
            sb.append(']');
            return;
        }
        if (value instanceof boolean[] arr) {
            sb.append('[');
            for (int i = 0; i < arr.length; i++) {
                if (i > 0) sb.append(',');
                sb.append(arr[i]);
            }
            sb.append(']');
            return;
        }
        try {
            JsonNode node = MAPPER.valueToTree(value);
            appendJsonNode(sb, node);
        } catch (IllegalArgumentException e) {
            throw new ValidationException("Failed to serialize claims: " + e.getMessage());
        }
    }

    private static void appendJsonNode(StringBuilder sb, JsonNode node) {
        if (node == null || node.isNull()) {
            sb.append("null");
        } else if (node.isBoolean()) {
            sb.append(node.booleanValue() ? "true" : "false");
        } else if (node.isNumber()) {
            sb.append(node.numberValue().toString());
        } else if (node.isTextual()) {
            appendJsonString(sb, node.textValue());
        } else if (node.isArray()) {
            sb.append('[');
            for (int i = 0; i < node.size(); i++) {
                if (i > 0) sb.append(',');
                appendJsonNode(sb, node.get(i));
            }
            sb.append(']');
        } else if (node.isObject()) {
            sb.append('{');
            boolean first = true;
            for (Map.Entry<String, JsonNode> entry : node.properties()) {
                if (!first) sb.append(',');
                first = false;
                appendJsonString(sb, entry.getKey());
                sb.append(':');
                appendJsonNode(sb, entry.getValue());
            }
            sb.append('}');
        } else {
            appendJsonString(sb, node.asText());
        }
    }

    private static void appendJsonString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); ) {
            int cp = s.codePointAt(i);
            int charCount = Character.charCount(cp);
            switch (cp) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (cp < 0x20 || (Character.isBmpCodePoint(cp) && Character.isSurrogate((char) cp))) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", cp));
                    } else {
                        sb.appendCodePoint(cp);
                    }
                }
            }
            i += charCount;
        }
        sb.append('"');
    }

    public static Map<String, Object> deepCopyMap(Map<String, Object> src) {
        if (src == null) {
            return new LinkedHashMap<>();
        }
        Map<String, Object> out = new LinkedHashMap<>(src.size());
        for (Map.Entry<String, Object> e : src.entrySet()) {
            out.put(e.getKey(), deepCopyValue(e.getValue()));
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Object deepCopyValue(Object v) {
        if (v instanceof Map<?, ?> m) {
            Map<String, Object> copy = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : m.entrySet()) {
                copy.put(String.valueOf(e.getKey()), deepCopyValue(e.getValue()));
            }
            return copy;
        }
        if (v instanceof List<?> list) {
            List<Object> copy = new ArrayList<>(list.size());
            for (Object item : list) {
                copy.add(deepCopyValue(item));
            }
            return copy;
        }
        return v;
    }

    private static Map.Entry<String, List<Object>> pickLargestArray(Map<String, Object> claims) {
        String bestKey = null;
        List<Object> bestArr = null;
        int bestBytes = -1;

        List<String> orderedKeys = new ArrayList<>(PRIORITY_ARRAY_KEYS);
        List<String> others = new ArrayList<>();
        for (String k : claims.keySet()) {
            if (!PRIORITY_ARRAY_KEYS.contains(k)) {
                others.add(k);
            }
        }
        Collections.sort(others);
        orderedKeys.addAll(others);

        for (String k : orderedKeys) {
            Object val = claims.get(k);
            if (!(val instanceof List<?> rawList) || rawList.isEmpty()) {
                continue;
            }
            try {
                int bytes = compactValueByteLength(rawList);
                if (bytes > bestBytes) {
                    bestBytes = bytes;
                    bestKey = k;
                    bestArr = new ArrayList<>(rawList);
                }
            } catch (ValidationException ignored) {
                // skip unserializable
            }
        }
        if (bestKey == null || bestArr == null) {
            return null;
        }
        return Map.entry(bestKey, bestArr);
    }

    public static BudgetResult enforceClaimsBudget(String uid, Map<String, Object> claims, int maxBytes) {
        if (maxBytes <= 0 || maxBytes > HARD_CLAIMS_CEILING_BYTES) {
            throw new InvalidParameterException("claims_overflow_max_bytes must be in [1, 1000]");
        }
        Map<String, Object> normalized = deepCopyMap(claims);
        String cleanUid = uid == null ? "" : uid.trim();
        if (!cleanUid.isEmpty() && !normalized.containsKey("oid")) {
            normalized.put("oid", cleanUid);
        }

        if (compactJsonByteLength(normalized) <= maxBytes) {
            return new BudgetResult(normalized, deepCopyMap(normalized), false, null);
        }

        Map<String, Object> fullClaims = deepCopyMap(normalized);
        Map<String, Object> trimmed = deepCopyMap(normalized);
        String cleanSub = trimmed.get("sub") instanceof String s ? s.trim() : "";
        String cleanOid = trimmed.get("oid") instanceof String o ? o.trim() : "";
        String ref = !cleanUid.isEmpty()
                ? cleanUid
                : (!cleanSub.isEmpty() ? cleanSub : (!cleanOid.isEmpty() ? cleanOid : "unknown"));
        trimmed.put("claims_overflow", true);
        trimmed.put("claims_ref", ref);

        while (compactJsonByteLength(trimmed) > maxBytes) {
            var largest = pickLargestArray(trimmed);
            if (largest != null) {
                String arrKey = largest.getKey();
                List<Object> arr = largest.getValue();
                int lo = 0;
                int hi = arr.size() - 1;
                int best = -1;
                while (lo <= hi) {
                    int mid = (lo + hi) >>> 1;
                    trimmed.put(arrKey, new ArrayList<>(arr.subList(0, mid)));
                    if (compactJsonByteLength(trimmed) <= maxBytes) {
                        best = mid;
                        lo = mid + 1;
                    } else {
                        hi = mid - 1;
                    }
                }
                if (best > 0) {
                    trimmed.put(arrKey, new ArrayList<>(arr.subList(0, best)));
                    break;
                }
                if (RESERVED_KEYS.contains(arrKey)) {
                    trimmed.put(arrKey, new ArrayList<>());
                } else {
                    trimmed.remove(arrKey);
                }
                continue;
            }

            List<String> nonReserved = new ArrayList<>();
            for (String k : trimmed.keySet()) {
                if (!RESERVED_KEYS.contains(k)) {
                    nonReserved.add(k);
                }
            }
            Collections.sort(nonReserved);
            String emptyArrKey = null;
            for (String k : nonReserved) {
                if (trimmed.get(k) instanceof List<?> l && l.isEmpty()) {
                    emptyArrKey = k;
                    break;
                }
            }
            if (emptyArrKey != null) {
                trimmed.remove(emptyArrKey);
                continue;
            }
            if (!nonReserved.isEmpty()) {
                trimmed.remove(nonReserved.get(0));
                continue;
            }
            break;
        }

        int finalBytes = compactJsonByteLength(trimmed);
        if (finalBytes > HARD_CLAIMS_CEILING_BYTES || finalBytes > maxBytes) {
            throw new ValidationException("Reserved claims alone exceed custom claims byte ceiling");
        }
        return new BudgetResult(trimmed, fullClaims, true, ref);
    }
}

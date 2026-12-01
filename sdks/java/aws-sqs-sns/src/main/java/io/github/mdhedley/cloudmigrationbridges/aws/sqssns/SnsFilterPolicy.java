package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** AWS SNS FilterPolicy evaluator and Cloud Pub/Sub subscription filter compiler. */
public final class SnsFilterPolicy {
    private static final int MAX_PUBSUB_FILTER_BYTES = 256;
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final TypeReference<List<Object>> LIST_TYPE = new TypeReference<>() {};
    private static final Set<String> OP_KEYS = Set.of(
            "exists", "prefix", "suffix", "anything-but", "numeric", "cidr", "equals-ignore-case", "wildcard");

    private SnsFilterPolicy() {}

    public static boolean matchesFilterPolicy(
            String policyJson, Map<String, MessageAttributeValue> attributes, String body, String scope) {
        if (policyJson == null || policyJson.isBlank()) {
            return true;
        }
        try {
            Map<String, Object> parsed = MAPPER.readValue(policyJson, MAP_TYPE);
            if (parsed == null) {
                return false;
            }
            return matchesFilterPolicy(parsed, attributes, body, scope);
        } catch (Exception e) {
            return false;
        }
    }

    public static boolean matchesFilterPolicy(
            Map<String, Object> policy, Map<String, ?> attributes, String body, String scope) {
        if (policy == null || policy.isEmpty()) {
            return true;
        }
        boolean isBody = "MessageBody".equals(scope);
        Map<String, ?> target;
        if (isBody) {
            try {
                target = (body == null || body.isBlank()) ? Map.of() : MAPPER.readValue(body, MAP_TYPE);
            } catch (Exception e) {
                return false;
            }
            if (target == null) {
                return false;
            }
        } else {
            target = attributes == null ? Map.of() : attributes;
        }
        return evalPolicyObject(policy, target, isBody);
    }

    public static String compilePubSubFilter(String policyJson) {
        return compilePubSubFilter(policyJson, "MessageAttributes");
    }

    public static String compilePubSubFilter(String policyJson, String scope) {
        if (policyJson == null || policyJson.isBlank() || "MessageBody".equals(scope)) {
            return "";
        }
        try {
            return compilePubSubFilter(MAPPER.readValue(policyJson, MAP_TYPE), scope);
        } catch (Exception e) {
            return "";
        }
    }

    public static String compilePubSubFilter(Map<String, Object> policy) {
        return compilePubSubFilter(policy, "MessageAttributes");
    }

    public static String compilePubSubFilter(Map<String, Object> policy, String scope) {
        if (policy == null || policy.isEmpty() || "MessageBody".equals(scope)) {
            return "";
        }
        List<String> keys = new ArrayList<>(policy.keySet());
        Collections.sort(keys);
        List<String> clauses = new ArrayList<>();
        for (String key : keys) {
            if ("$or".equals(key) || SqsMd5.isInternalSqsAttribute(key)) {
                return "";
            }
            Object rule = policy.get(key);
            if (!(rule instanceof List<?> list) || list.isEmpty()) {
                return "";
            }
            String[] refs = formatPubSubAttrRefs(key);
            if (refs == null) {
                return "";
            }
            String attrRef = refs[0];
            String hasAttrRef = refs[1];
            List<String> subClauses = new ArrayList<>();
            boolean needsStringArrayFallback = false;
            for (Object clause : list) {
                if (clause instanceof String s) {
                    needsStringArrayFallback = true;
                    subClauses.add(attrRef + " = " + quotePubSubStr(s));
                } else if (clause instanceof Map<?, ?> m) {
                    if (m.get("exists") instanceof Boolean ex) {
                        subClauses.add(ex ? hasAttrRef : "NOT " + hasAttrRef);
                    } else if (m.get("prefix") instanceof String p) {
                        needsStringArrayFallback = true;
                        subClauses.add("hasPrefix(" + attrRef + ", " + quotePubSubStr(p) + ")");
                    } else if (m.get("anything-but") instanceof List<?> ab && !ab.isEmpty()) {
                        needsStringArrayFallback = true;
                        List<String> abParts = new ArrayList<>();
                        abParts.add(hasAttrRef);
                        for (Object item : ab) {
                            if (!(item instanceof String s)) {
                                return "";
                            }
                            abParts.add(attrRef + " != " + quotePubSubStr(s));
                        }
                        subClauses.add("(" + String.join(" AND ", abParts) + ")");
                    } else {
                        return "";
                    }
                } else {
                    return "";
                }
            }
            if (needsStringArrayFallback) {
                subClauses.add("attributes." + quotePubSubStr("_t." + key) + " = \"String.Array\"");
            }
            if (subClauses.size() == 1) {
                clauses.add(subClauses.get(0));
            } else {
                clauses.add("(" + String.join(" OR ", subClauses) + ")");
            }
        }
        String expr = String.join(" AND ", clauses);
        if (expr.getBytes(StandardCharsets.UTF_8).length > MAX_PUBSUB_FILTER_BYTES) {
            return "";
        }
        return expr;
    }

    private static String[] formatPubSubAttrRefs(String key) {
        if (isSimplePubSubIdent(key)) {
            return new String[] {"attributes." + key, "attributes:" + key};
        }
        if (!isQuotablePubSubKey(key)) {
            return null;
        }
        String q = "\"" + key + "\"";
        return new String[] {"attributes." + q, "attributes:" + q};
    }

    private static boolean isSimplePubSubIdent(String s) {
        if (s == null || s.isEmpty()) {
            return false;
        }
        char c0 = s.charAt(0);
        if (!((c0 >= 'a' && c0 <= 'z') || (c0 >= 'A' && c0 <= 'Z') || c0 == '_')) {
            return false;
        }
        for (int i = 1; i < s.length(); i++) {
            char c = s.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_')) {
                return false;
            }
        }
        return true;
    }

    private static boolean isQuotablePubSubKey(String s) {
        if (s == null || s.isEmpty()) {
            return false;
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x20 || c > 0x7e || c == '"' || c == '\\') {
                return false;
            }
        }
        return true;
    }

    private static String quotePubSubStr(String s) {
        try {
            return MAPPER.writeValueAsString(s);
        } catch (Exception e) {
            return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
    }

    @SuppressWarnings("unchecked")
    private static boolean evalPolicyObject(Map<String, Object> policy, Map<String, ?> target, boolean isBody) {
        for (Map.Entry<String, Object> entry : policy.entrySet()) {
            String key = entry.getKey();
            Object rule = entry.getValue();
            if ("$or".equals(key)) {
                if (!(rule instanceof List<?> branches) || branches.isEmpty()) {
                    return false;
                }
                boolean any = false;
                for (Object b : branches) {
                    if (b instanceof Map<?, ?> bm && evalPolicyObject((Map<String, Object>) bm, target, isBody)) {
                        any = true;
                        break;
                    }
                }
                if (!any) {
                    return false;
                }
                continue;
            }
            if (isBody && rule instanceof Map<?, ?> nestedRule && !looksLikeOpMap(nestedRule)) {
                Object nestedTarget = target.get(key);
                if (!(nestedTarget instanceof Map<?, ?> nt)) {
                    return false;
                }
                if (!evalPolicyObject((Map<String, Object>) nestedRule, (Map<String, ?>) nt, true)) {
                    return false;
                }
                continue;
            }
            if (!(rule instanceof List<?> list)) {
                return false;
            }
            if (!matchKeyRules(key, list, target, isBody)) {
                return false;
            }
        }
        return true;
    }

    private static boolean looksLikeOpMap(Map<?, ?> m) {
        for (Object k : m.keySet()) {
            if (k instanceof String s && OP_KEYS.contains(s)) {
                return true;
            }
        }
        return false;
    }

    private static boolean matchKeyRules(String key, List<?> rules, Map<String, ?> target, boolean isBody) {
        boolean present = target.containsKey(key);
        List<Object> values = extractValues(key, target, isBody);
        for (Object clause : rules) {
            if (clause instanceof Map<?, ?> m && m.containsKey("exists")) {
                if (m.get("exists") instanceof Boolean want && present == want) {
                    return true;
                }
                continue;
            }
            if (!present) {
                continue;
            }
            for (Object v : values) {
                if (matchSingleClause(clause, v)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static List<Object> extractValues(String key, Map<String, ?> target, boolean isBody) {
        if (!target.containsKey(key)) {
            return List.of();
        }
        Object raw = target.get(key);
        if (isBody && raw instanceof List<?> l) {
            return new ArrayList<>(l);
        }
        if (!isBody && raw instanceof MessageAttributeValue mav) {
            if ("String.Array".equals(mav.dataType()) && mav.stringValue() != null) {
                try {
                    List<Object> parsedArr = MAPPER.readValue(mav.stringValue(), LIST_TYPE);
                    if (parsedArr != null) {
                        return parsedArr;
                    }
                } catch (Exception ignored) {
                    // fall through
                }
            }
            return Collections.singletonList(mav.stringValue() == null ? "" : mav.stringValue());
        }
        return Collections.singletonList(raw);
    }

    private static boolean matchSingleClause(Object clause, Object actual) {
        if (clause == null) {
            return actual == null;
        }
        if (clause instanceof Boolean b) {
            return actual instanceof Boolean ab && ab.equals(b);
        }
        if (clause instanceof Number n) {
            Double parsed = tryDouble(actual);
            return parsed != null && Double.compare(parsed, n.doubleValue()) == 0;
        }
        if (clause instanceof String s) {
            return s.equals(String.valueOf(actual));
        }
        if (!(clause instanceof Map<?, ?> op)) {
            return false;
        }
        if (op.containsKey("prefix")) {
            return String.valueOf(actual).startsWith(String.valueOf(op.get("prefix")));
        }
        if (op.containsKey("suffix")) {
            return String.valueOf(actual).endsWith(String.valueOf(op.get("suffix")));
        }
        if (op.containsKey("equals-ignore-case")) {
            return String.valueOf(actual).equalsIgnoreCase(String.valueOf(op.get("equals-ignore-case")));
        }
        if (op.containsKey("wildcard")) {
            return op.get("wildcard") instanceof String pat && wildcardMatch(pat, String.valueOf(actual));
        }
        if (op.containsKey("anything-but")) {
            Object banned = op.get("anything-but");
            if (banned instanceof Map<?, ?> bm) {
                return !matchSingleClause(bm, actual);
            }
            if (banned instanceof List<?> l) {
                for (Object item : l) {
                    if (matchSingleClause(item, actual)) {
                        return false;
                    }
                }
                return true;
            }
            return !String.valueOf(actual).equals(String.valueOf(banned));
        }
        if (op.containsKey("numeric") && op.get("numeric") instanceof List<?> spec) {
            Double num = tryDouble(actual);
            if (num == null || spec.size() < 2 || spec.size() % 2 != 0) {
                return false;
            }
            for (int i = 0; i < spec.size(); i += 2) {
                String cmp = String.valueOf(spec.get(i));
                Double bound = tryDouble(spec.get(i + 1));
                if (bound == null) return false;
                switch (cmp) {
                    case "=" -> { if (!(num.doubleValue() == bound.doubleValue())) return false; }
                    case ">" -> { if (!(num > bound)) return false; }
                    case ">=" -> { if (!(num >= bound)) return false; }
                    case "<" -> { if (!(num < bound)) return false; }
                    case "<=" -> { if (!(num <= bound)) return false; }
                    default -> { return false; }
                }
            }
            return true;
        }
        if (op.containsKey("cidr")) {
            return matchCidr(String.valueOf(op.get("cidr")), String.valueOf(actual));
        }
        return false;
    }

    private static Double tryDouble(Object v) {
        if (v instanceof Number n) return n.doubleValue();
        try {
            return Double.parseDouble(String.valueOf(v));
        } catch (Exception e) {
            return null;
        }
    }

    private static boolean matchCidr(String cidr, String ipStr) {
        String[] parts = cidr.split("/", 2);
        if (parts.length != 2) return false;
        try {
            int prefix = Integer.parseInt(parts[1]);
            byte[] netBytes = InetAddress.getByName(parts[0]).getAddress();
            byte[] addrBytes = InetAddress.getByName(ipStr).getAddress();
            if (netBytes.length != addrBytes.length || prefix < 0 || prefix > netBytes.length * 8) {
                return false;
            }
            int fullBytes = prefix / 8;
            for (int i = 0; i < fullBytes; i++) {
                if (netBytes[i] != addrBytes[i]) return false;
            }
            int rem = prefix % 8;
            if (rem > 0) {
                int mask = (0xff << (8 - rem)) & 0xff;
                return (netBytes[fullBytes] & mask) == (addrBytes[fullBytes] & mask);
            }
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static boolean wildcardMatch(String pat, String s) {
        int pi = 0;
        int si = 0;
        int starIdx = -1;
        int matchIdx = 0;
        while (si < s.length()) {
            if (pi < pat.length() && pat.charAt(pi) == s.charAt(si)) {
                pi++;
                si++;
            } else if (pi < pat.length() && pat.charAt(pi) == '*') {
                starIdx = pi;
                matchIdx = si;
                pi++;
            } else if (starIdx != -1) {
                pi = starIdx + 1;
                matchIdx++;
                si = matchIdx;
            } else {
                return false;
            }
        }
        while (pi < pat.length() && pat.charAt(pi) == '*') {
            pi++;
        }
        return pi == pat.length();
    }

    public static String normalizeName(String name) {
        return name == null ? "" : name.trim().toLowerCase(Locale.ROOT);
    }
}

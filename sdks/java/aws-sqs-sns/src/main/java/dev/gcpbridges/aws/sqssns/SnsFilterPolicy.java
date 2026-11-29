package dev.gcpbridges.aws.sqssns;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** AWS SNS FilterPolicy evaluator and Cloud Pub/Sub subscription filter compiler. */
public final class SnsFilterPolicy {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};
    private static final TypeReference<List<Object>> LIST_TYPE = new TypeReference<>() {};
    private static final Set<String> OP_KEYS = Set.of(
            "exists", "prefix", "suffix", "anything-but", "numeric", "cidr", "equals-ignore-case");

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
        if (policyJson == null || policyJson.isBlank()) {
            return "";
        }
        try {
            return compilePubSubFilter(MAPPER.readValue(policyJson, MAP_TYPE));
        } catch (Exception e) {
            return "";
        }
    }

    public static String compilePubSubFilter(Map<String, Object> policy) {
        if (policy == null || policy.isEmpty()) {
            return "";
        }
        List<String> keys = new ArrayList<>(policy.keySet());
        Collections.sort(keys);
        List<String> parts = new ArrayList<>();
        for (String key : keys) {
            Object rule = policy.get(key);
            if ("$or".equals(key) || !(rule instanceof List<?> list)) {
                return "";
            }
            List<String> orClauses = new ArrayList<>();
            for (Object clause : list) {
                if (clause instanceof String s) {
                    orClauses.add("attributes." + key + " = \"" + s.replace("\"", "\\\"") + "\"");
                } else if (clause instanceof Map<?, ?> m && m.get("prefix") instanceof String p) {
                    orClauses.add("hasPrefix(attributes." + key + ", \"" + p.replace("\"", "\\\"") + "\")");
                } else {
                    return "";
                }
            }
            if (!orClauses.isEmpty()) {
                String joined = String.join(" OR ", orClauses);
                parts.add(orClauses.size() > 1 ? "(" + joined + ")" : joined);
            }
        }
        return String.join(" AND ", parts);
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
        if (op.containsKey("anything-but")) {
            Object banned = op.get("anything-but");
            if (banned instanceof Map<?, ?> bm) {
                if (bm.containsKey("prefix")) {
                    return !String.valueOf(actual).startsWith(String.valueOf(bm.get("prefix")));
                }
                if (bm.containsKey("suffix")) {
                    return !String.valueOf(actual).endsWith(String.valueOf(bm.get("suffix")));
                }
            }
            List<?> items = banned instanceof List<?> l ? l : Collections.singletonList(banned);
            String act = String.valueOf(actual);
            for (Object item : items) {
                if (act.equals(String.valueOf(item))) {
                    return false;
                }
            }
            return true;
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

    public static String normalizeName(String name) {
        return name == null ? "" : name.trim().toLowerCase(Locale.ROOT);
    }
}

package dev.gcpbridges.aws.eventbridge;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import dev.gcpbridges.aws.eventbridge.EventBridgeBridgeException.InvalidEventPatternException;
import dev.gcpbridges.aws.eventbridge.EventBridgeBridgeException.ValidationException;
import java.math.BigInteger;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

/** Local EventBridge EventPattern validator and evaluator. */
public final class EventPatternMatcher {
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    private static final Set<String> NUMERIC_OPS = Set.of("=", "!=", "<", "<=", ">", ">=");

    private EventPatternMatcher() {}

    public static void validate(String patternJson) {
        parseAndValidate(patternJson);
    }

    public static boolean matches(String patternJson, String eventJson) {
        JsonNode pat = parseAndValidate(patternJson);
        final JsonNode ev;
        try {
            ev = MAPPER.readTree(eventJson);
        } catch (Exception e) {
            throw new ValidationException("invalid Event JSON: " + e.getMessage());
        }
        if (ev == null || !ev.isObject()) {
            throw new ValidationException("Event must be a JSON object");
        }
        return matchObject(pat, ev);
    }

    private static JsonNode parseAndValidate(String patternJson) {
        if (patternJson == null || patternJson.isBlank()) {
            throw new InvalidEventPatternException("EventPattern must not be empty");
        }
        final JsonNode pat;
        try {
            pat = MAPPER.readTree(patternJson);
        } catch (Exception e) {
            throw new InvalidEventPatternException("invalid EventPattern JSON: " + e.getMessage());
        }
        validateObject(pat);
        return pat;
    }

    private static void validateObject(JsonNode obj) {
        if (obj == null || !obj.isObject() || obj.isEmpty()) {
            throw new InvalidEventPatternException("EventPattern must be a non-empty JSON object");
        }
        Iterator<Map.Entry<String, JsonNode>> fields = obj.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            String k = entry.getKey();
            JsonNode v = entry.getValue();
            if ("$or".equals(k)) {
                if (!v.isArray() || v.isEmpty()) {
                    throw new InvalidEventPatternException("$or must be a non-empty array of pattern objects");
                }
                for (JsonNode br : v) {
                    validateObject(br);
                }
            } else if (v.isObject()) {
                validateObject(v);
            } else if (v.isArray()) {
                if (v.isEmpty()) {
                    throw new InvalidEventPatternException("pattern array for '" + k + "' must not be empty");
                }
                for (JsonNode m : v) {
                    validateMatcher(m);
                }
            } else {
                throw new InvalidEventPatternException("pattern value for '" + k + "' must be an array or object");
            }
        }
    }

    private static void validateMatcher(JsonNode m) {
        if (m.isNull() || m.isTextual() || m.isNumber() || m.isBoolean()) {
            return;
        }
        if (!m.isObject() || m.size() != 1) {
            throw new InvalidEventPatternException("invalid pattern matcher element");
        }
        Map.Entry<String, JsonNode> entry = m.fields().next();
        String op = entry.getKey();
        JsonNode arg = entry.getValue();
        switch (op) {
            case "prefix", "suffix" -> {
                if (arg.isTextual()) {
                    return;
                }
                if (arg.isObject() && arg.size() == 1 && arg.has("equals-ignore-case") && arg.get("equals-ignore-case").isTextual()) {
                    return;
                }
                throw new InvalidEventPatternException(op + " requires a string operand");
            }
            case "equals-ignore-case", "wildcard" -> {
                if (!arg.isTextual()) {
                    throw new InvalidEventPatternException(op + " requires a string operand");
                }
            }
            case "exists" -> {
                if (!arg.isBoolean()) {
                    throw new InvalidEventPatternException("exists requires a boolean operand");
                }
            }
            case "cidr" -> {
                if (!arg.isTextual() || parseCidr(arg.asText()) == null) {
                    throw new InvalidEventPatternException("invalid cidr operand");
                }
            }
            case "anything-but" -> validateAnythingBut(arg);
            case "numeric" -> validateNumeric(arg);
            default -> throw new InvalidEventPatternException("unknown pattern operator '" + op + "'");
        }
    }

    private static void validateAnythingBut(JsonNode arg) {
        if (arg.isTextual() || arg.isNumber()) {
            return;
        }
        if (arg.isArray()) {
            if (arg.isEmpty()) {
                throw new InvalidEventPatternException("anything-but list must not be empty");
            }
            for (JsonNode el : arg) {
                if (!el.isTextual() && !el.isNumber()) {
                    throw new InvalidEventPatternException("anything-but list elements must be strings or numbers");
                }
            }
            return;
        }
        if (arg.isObject() && arg.size() == 1) {
            Map.Entry<String, JsonNode> sub = arg.fields().next();
            String op = sub.getKey();
            if (("prefix".equals(op) || "suffix".equals(op) || "equals-ignore-case".equals(op) || "wildcard".equals(op))
                    && sub.getValue().isTextual()) {
                return;
            }
        }
        throw new InvalidEventPatternException("invalid anything-but operand");
    }

    private static void validateNumeric(JsonNode arg) {
        if (!arg.isArray()) {
            throw new InvalidEventPatternException("numeric requires an array");
        }
        if (arg.size() == 2) {
            JsonNode op = arg.get(0);
            JsonNode num = arg.get(1);
            if (!op.isTextual() || !NUMERIC_OPS.contains(op.asText()) || !num.isNumber()) {
                throw new InvalidEventPatternException("invalid numeric clause");
            }
            if (!Double.isFinite(num.doubleValue())) {
                throw new InvalidEventPatternException("numeric bound must be finite");
            }
            return;
        }
        if (arg.size() == 4) {
            JsonNode op1 = arg.get(0);
            JsonNode n1 = arg.get(1);
            JsonNode op2 = arg.get(2);
            JsonNode n2 = arg.get(3);
            if (!op1.isTextual() || !op2.isTextual() || !n1.isNumber() || !n2.isNumber()) {
                throw new InvalidEventPatternException("invalid numeric range");
            }
            String s1 = op1.asText();
            String s2 = op2.asText();
            if ((!">".equals(s1) && !">=".equals(s1)) || (!"<".equals(s2) && !"<=".equals(s2))) {
                throw new InvalidEventPatternException("invalid numeric range operators");
            }
            double d1 = n1.doubleValue();
            double d2 = n2.doubleValue();
            if (!Double.isFinite(d1) || !Double.isFinite(d2)) {
                throw new InvalidEventPatternException("numeric bound must be finite");
            }
            if (d1 > d2 || (d1 == d2 && (!">=".equals(s1) || !"<=".equals(s2)))) {
                throw new InvalidEventPatternException("numeric lower bound exceeds upper bound");
            }
            return;
        }
        throw new InvalidEventPatternException("numeric array must have 2 or 4 elements");
    }

    private static boolean matchObject(JsonNode patObj, JsonNode evObj) {
        Iterator<Map.Entry<String, JsonNode>> fields = patObj.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            String k = entry.getKey();
            JsonNode pv = entry.getValue();
            if ("$or".equals(k)) {
                boolean any = false;
                for (JsonNode br : pv) {
                    if (matchObject(br, evObj)) {
                        any = true;
                        break;
                    }
                }
                if (!any) {
                    return false;
                }
                continue;
            }
            boolean present = evObj.has(k);
            JsonNode evVal = evObj.get(k);
            if (pv.isObject()) {
                if (!present) {
                    if (!matchObject(pv, JsonNodeFactory.instance.objectNode())) {
                        return false;
                    }
                    continue;
                }
                if (!evVal.isObject() || !matchObject(pv, evVal)) {
                    return false;
                }
            } else if (pv.isArray()) {
                boolean any = false;
                for (JsonNode m : pv) {
                    if (matchSingle(m, evVal, present)) {
                        any = true;
                        break;
                    }
                }
                if (!any) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return true;
    }

    private static boolean matchSingle(JsonNode matcher, JsonNode evVal, boolean present) {
        if (matcher.isObject()) {
            if (matcher.has("exists")) {
                return present == matcher.get("exists").asBoolean();
            }
            if (!present) {
                return false;
            }
            if (evVal.isArray()) {
                if (matcher.has("anything-but")) {
                    if (evVal.isEmpty()) {
                        return false;
                    }
                    for (JsonNode el : evVal) {
                        if (!matchOperator(matcher, el)) {
                            return false;
                        }
                    }
                    return true;
                }
                for (JsonNode el : evVal) {
                    if (matchOperator(matcher, el)) {
                        return true;
                    }
                }
                return false;
            }
            return matchOperator(matcher, evVal);
        }
        if (!present) {
            return false;
        }
        if (evVal.isArray()) {
            for (JsonNode el : evVal) {
                if (matchLiteral(matcher, el)) {
                    return true;
                }
            }
            return false;
        }
        return matchLiteral(matcher, evVal);
    }

    private static boolean matchLiteral(JsonNode matcher, JsonNode evVal) {
        if (matcher.isNull()) {
            return evVal != null && evVal.isNull();
        }
        if (matcher.isBoolean()) {
            return evVal.isBoolean() && matcher.asBoolean() == evVal.asBoolean();
        }
        if (matcher.isTextual()) {
            return evVal.isTextual() && matcher.asText().equals(evVal.asText());
        }
        if (matcher.isNumber()) {
            return evVal.isNumber() && matcher.doubleValue() == evVal.doubleValue();
        }
        return false;
    }

    private static boolean matchOperator(JsonNode opMap, JsonNode evVal) {
        Map.Entry<String, JsonNode> entry = opMap.fields().next();
        String op = entry.getKey();
        JsonNode arg = entry.getValue();
        return switch (op) {
            case "prefix" -> {
                if (!evVal.isTextual()) {
                    yield false;
                }
                String s = evVal.asText();
                if (arg.isTextual()) {
                    yield s.startsWith(arg.asText());
                }
                String p = arg.get("equals-ignore-case").asText();
                yield s.length() >= p.length() && s.substring(0, p.length()).equalsIgnoreCase(p);
            }
            case "suffix" -> {
                if (!evVal.isTextual()) {
                    yield false;
                }
                String s = evVal.asText();
                if (arg.isTextual()) {
                    yield s.endsWith(arg.asText());
                }
                String p = arg.get("equals-ignore-case").asText();
                yield s.length() >= p.length() && s.substring(s.length() - p.length()).equalsIgnoreCase(p);
            }
            case "equals-ignore-case" -> evVal.isTextual() && evVal.asText().equalsIgnoreCase(arg.asText());
            case "wildcard" -> evVal.isTextual() && wildcardMatch(arg.asText(), evVal.asText());
            case "cidr" -> evVal.isTextual() && cidrContains(arg.asText(), evVal.asText());
            case "numeric" -> {
                if (!evVal.isNumber()) {
                    yield false;
                }
                double v = evVal.doubleValue();
                if (arg.size() == 2) {
                    yield evalNumCmp(v, arg.get(0).asText(), arg.get(1).doubleValue());
                }
                yield evalNumCmp(v, arg.get(0).asText(), arg.get(1).doubleValue())
                        && evalNumCmp(v, arg.get(2).asText(), arg.get(3).doubleValue());
            }
            case "anything-but" -> evalAnythingBut(arg, evVal);
            default -> false;
        };
    }

    private static boolean evalAnythingBut(JsonNode arg, JsonNode evVal) {
        if (evVal == null || evVal.isNull()) {
            return false;
        }
        if (arg.isTextual()) {
            return evVal.isTextual() && !evVal.asText().equals(arg.asText());
        }
        if (arg.isNumber()) {
            return evVal.isNumber() && evVal.doubleValue() != arg.doubleValue();
        }
        if (arg.isArray()) {
            for (JsonNode el : arg) {
                if (matchLiteral(el, evVal)) {
                    return false;
                }
            }
            return true;
        }
        if (arg.isObject() && arg.size() == 1) {
            if (!evVal.isTextual()) {
                return false;
            }
            String s = evVal.asText();
            Map.Entry<String, JsonNode> sub = arg.fields().next();
            String p = sub.getValue().asText();
            return switch (sub.getKey()) {
                case "prefix" -> !s.startsWith(p);
                case "suffix" -> !s.endsWith(p);
                case "equals-ignore-case" -> !s.equalsIgnoreCase(p);
                case "wildcard" -> !wildcardMatch(p, s);
                default -> false;
            };
        }
        return false;
    }

    private static boolean evalNumCmp(double v, String op, double bound) {
        return switch (op) {
            case "=" -> v == bound;
            case "!=" -> v != bound;
            case "<" -> v < bound;
            case "<=" -> v <= bound;
            case ">" -> v > bound;
            case ">=" -> v >= bound;
            default -> false;
        };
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

    private record CidrRange(byte[] networkBytes, int prefixLen) {}

    private static CidrRange parseCidr(String cidr) {
        if (cidr == null) {
            return null;
        }
        int slash = cidr.indexOf('/');
        if (slash <= 0 || slash >= cidr.length() - 1) {
            return null;
        }
        String ipStr = cidr.substring(0, slash);
        String prefixStr = cidr.substring(slash + 1);
        if (prefixStr.isEmpty() || prefixStr.length() > 3 || (prefixStr.length() > 1 && prefixStr.charAt(0) == '0')) {
            return null;
        }
        int prefixLen = 0;
        for (int i = 0; i < prefixStr.length(); i++) {
            char c = prefixStr.charAt(i);
            if (c < '0' || c > '9') {
                return null;
            }
            prefixLen = prefixLen * 10 + (c - '0');
        }
        byte[] raw = parseIpLiteral(ipStr);
        if (raw == null) {
            return null;
        }
        int maxBits = raw.length * 8;
        if (prefixLen < 0 || prefixLen > maxBits) {
            return null;
        }
        return new CidrRange(raw, prefixLen);
    }

    private static boolean cidrContains(String cidr, String ipStr) {
        CidrRange range = parseCidr(cidr);
        if (range == null) {
            return false;
        }
        byte[] candidate = parseIpLiteral(ipStr);
        if (candidate == null || candidate.length != range.networkBytes().length) {
            return false;
        }
        int bits = candidate.length * 8;
        int shift = bits - range.prefixLen();
        BigInteger net = new BigInteger(1, range.networkBytes()).shiftRight(shift);
        BigInteger cand = new BigInteger(1, candidate).shiftRight(shift);
        return net.equals(cand);
    }

    private static byte[] parseIpLiteral(String ip) {
        if (ip == null || ip.isEmpty() || ip.indexOf('%') >= 0) {
            return null;
        }
        if (ip.indexOf(':') >= 0) {
            return parseIpv6Literal(ip);
        }
        return parseIpv4Literal(ip);
    }

    private static byte[] parseIpv4Literal(String ip) {
        String[] parts = ip.split("\\.", -1);
        if (parts.length != 4) {
            return null;
        }
        byte[] out = new byte[4];
        for (int i = 0; i < 4; i++) {
            String p = parts[i];
            if (p.isEmpty() || p.length() > 3) {
                return null;
            }
            if (p.length() > 1 && p.charAt(0) == '0') {
                return null;
            }
            int val = 0;
            for (int j = 0; j < p.length(); j++) {
                char c = p.charAt(j);
                if (c < '0' || c > '9') {
                    return null;
                }
                val = val * 10 + (c - '0');
            }
            if (val > 255) {
                return null;
            }
            out[i] = (byte) val;
        }
        return out;
    }

    private static byte[] parseIpv6Literal(String ip) {
        int doubleColon = ip.indexOf("::");
        if (doubleColon >= 0 && ip.indexOf("::", doubleColon + 2) >= 0) {
            return null;
        }
        final String[] leftGroups;
        final String[] rightGroups;
        if (doubleColon >= 0) {
            String leftPart = ip.substring(0, doubleColon);
            String rightPart = ip.substring(doubleColon + 2);
            leftGroups = leftPart.isEmpty() ? new String[0] : leftPart.split(":", -1);
            rightGroups = rightPart.isEmpty() ? new String[0] : rightPart.split(":", -1);
        } else {
            leftGroups = ip.split(":", -1);
            rightGroups = new String[0];
        }

        byte[] trailingV4 = null;
        int leftLen = leftGroups.length;
        int rightLen = rightGroups.length;

        for (int i = 0; i < leftLen; i++) {
            if (leftGroups[i].isEmpty()) {
                return null;
            }
            if (leftGroups[i].indexOf('.') >= 0) {
                if (doubleColon >= 0 || i != leftLen - 1) {
                    return null;
                }
                trailingV4 = parseIpv4Literal(leftGroups[i]);
                if (trailingV4 == null) {
                    return null;
                }
                leftLen--;
            }
        }
        for (int i = 0; i < rightLen; i++) {
            if (rightGroups[i].isEmpty()) {
                return null;
            }
            if (rightGroups[i].indexOf('.') >= 0) {
                if (i != rightLen - 1) {
                    return null;
                }
                trailingV4 = parseIpv4Literal(rightGroups[i]);
                if (trailingV4 == null) {
                    return null;
                }
                rightLen--;
            }
        }

        int explicitHextets = leftLen + rightLen + (trailingV4 != null ? 2 : 0);
        if (doubleColon < 0) {
            if (explicitHextets != 8) {
                return null;
            }
        } else if (explicitHextets >= 8) {
            return null;
        }

        byte[] out = new byte[16];
        int pos = 0;
        for (int i = 0; i < leftLen; i++) {
            int h = parseHextet(leftGroups[i]);
            if (h < 0) {
                return null;
            }
            out[pos++] = (byte) (h >> 8);
            out[pos++] = (byte) (h & 0xff);
        }
        pos += (8 - explicitHextets) * 2;
        for (int i = 0; i < rightLen; i++) {
            int h = parseHextet(rightGroups[i]);
            if (h < 0) {
                return null;
            }
            out[pos++] = (byte) (h >> 8);
            out[pos++] = (byte) (h & 0xff);
        }
        if (trailingV4 != null) {
            System.arraycopy(trailingV4, 0, out, pos, 4);
        }
        return out;
    }

    private static int parseHextet(String s) {
        if (s.isEmpty() || s.length() > 4) {
            return -1;
        }
        int val = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            final int d;
            if (c >= '0' && c <= '9') {
                d = c - '0';
            } else if (c >= 'a' && c <= 'f') {
                d = 10 + (c - 'a');
            } else if (c >= 'A' && c <= 'F') {
                d = 10 + (c - 'A');
            } else {
                return -1;
            }
            val = (val << 4) | d;
        }
        return val;
    }
}

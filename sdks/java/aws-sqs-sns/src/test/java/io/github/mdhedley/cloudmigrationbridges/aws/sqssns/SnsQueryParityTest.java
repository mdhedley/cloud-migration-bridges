package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

class SnsQueryParityTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static Path findRepoRoot() {
        Path cur = Path.of(".").toAbsolutePath().normalize();
        while (cur != null) {
            if (Files.isDirectory(cur.resolve("conformance")) && Files.isDirectory(cur.resolve("sdks"))) {
                return cur;
            }
            cur = cur.getParent();
        }
        return Path.of("..", "..", "..").toAbsolutePath().normalize();
    }

    private static Map<String, String> encodePubSubAttributes(Map<String, MessageAttributeValue> attrs) {
        Map<String, String> out = new LinkedHashMap<>();
        for (var e : attrs.entrySet()) {
            String dt = e.getValue().dataType() == null || e.getValue().dataType().isEmpty()
                    ? "String"
                    : e.getValue().dataType();
            out.put("_t." + e.getKey(), dt);
            out.put(e.getKey(), e.getValue().stringValue() == null ? "" : e.getValue().stringValue());
        }
        return out;
    }

    private record PsTok(String kind, String lit) {}

    private static List<PsTok> tokenizePubSubFilter(String expr) throws Exception {
        List<PsTok> out = new ArrayList<>();
        int i = 0;
        int n = expr.length();
        while (i < n) {
            char c = expr.charAt(i);
            if (Character.isWhitespace(c)) {
                i++;
                continue;
            }
            if (c == '(' || c == ')' || c == ',' || c == ':' || c == '.' || c == '=') {
                out.add(new PsTok(String.valueOf(c), String.valueOf(c)));
                i++;
                continue;
            }
            if (i + 1 < n && expr.charAt(i) == '!' && expr.charAt(i + 1) == '=') {
                out.add(new PsTok("!=", "!="));
                i += 2;
                continue;
            }
            if (c == '"') {
                int j = i + 1;
                boolean esc = false;
                while (j < n) {
                    char ch = expr.charAt(j);
                    if (esc) {
                        esc = false;
                        j++;
                        continue;
                    }
                    if (ch == '\\') {
                        esc = true;
                        j++;
                        continue;
                    }
                    if (ch == '"') {
                        j++;
                        break;
                    }
                    j++;
                }
                out.add(new PsTok("STR", MAPPER.readValue(expr.substring(i, j), String.class)));
                i = j;
                continue;
            }
            if (Character.isLetterOrDigit(c) || c == '_' || c == '-') {
                int start = i;
                while (i < n) {
                    char ch = expr.charAt(i);
                    if (!(Character.isLetterOrDigit(ch) || ch == '_' || ch == '-')) break;
                    i++;
                }
                out.add(new PsTok("ID", expr.substring(start, i)));
                continue;
            }
            throw new IllegalArgumentException("Unexpected char: " + c);
        }
        out.add(new PsTok("EOF", ""));
        return out;
    }

    private static final class PsParser {
        private final List<PsTok> toks;
        private int pos = 0;

        PsParser(List<PsTok> toks) {
            this.toks = toks;
        }

        PsTok peek() {
            return pos < toks.size() ? toks.get(pos) : new PsTok("EOF", "");
        }

        PsTok next() {
            PsTok t = peek();
            if (pos < toks.size() - 1) pos++;
            return t;
        }

        Predicate<Map<String, String>> parse() {
            Predicate<Map<String, String>> fn = parseOr();
            assertEquals("EOF", peek().kind());
            return fn;
        }

        Predicate<Map<String, String>> parseOr() {
            Predicate<Map<String, String>> left = parseAnd();
            while ("ID".equals(peek().kind()) && "OR".equals(peek().lit())) {
                next();
                Predicate<Map<String, String>> right = parseAnd();
                left = left.or(right);
            }
            return left;
        }

        Predicate<Map<String, String>> parseAnd() {
            Predicate<Map<String, String>> left = parseNot();
            while ("ID".equals(peek().kind()) && "AND".equals(peek().lit())) {
                next();
                Predicate<Map<String, String>> right = parseNot();
                left = left.and(right);
            }
            return left;
        }

        Predicate<Map<String, String>> parseNot() {
            if ("ID".equals(peek().kind()) && "NOT".equals(peek().lit())) {
                next();
                return parseNot().negate();
            }
            return parsePrimary();
        }

        Predicate<Map<String, String>> parsePrimary() {
            PsTok t = peek();
            if ("(".equals(t.kind())) {
                next();
                Predicate<Map<String, String>> inner = parseOr();
                assertEquals(")", next().kind());
                return inner;
            }
            if ("ID".equals(t.kind()) && "hasPrefix".equals(t.lit())) {
                next();
                assertEquals("(", next().kind());
                assertEquals("attributes", next().lit());
                assertEquals(".", next().kind());
                PsTok kt = next();
                assertEquals(",", next().kind());
                PsTok st = next();
                assertEquals(")", next().kind());
                return a -> a.containsKey(kt.lit()) && a.get(kt.lit()).startsWith(st.lit());
            }
            if ("ID".equals(t.kind()) && "attributes".equals(t.lit())) {
                next();
                PsTok sep = next();
                if (":".equals(sep.kind())) {
                    PsTok kt = next();
                    return a -> a.containsKey(kt.lit());
                }
                if (".".equals(sep.kind())) {
                    PsTok kt = next();
                    PsTok op = next();
                    PsTok st = next();
                    if ("=".equals(op.kind())) {
                        return a -> a.containsKey(kt.lit()) && a.get(kt.lit()).equals(st.lit());
                    }
                    if ("!=".equals(op.kind())) {
                        return a -> a.containsKey(kt.lit()) && !a.get(kt.lit()).equals(st.lit());
                    }
                }
            }
            throw new IllegalArgumentException("Unexpected token: " + t);
        }
    }

    private static boolean evalPubSubFilter(String expr, Map<String, String> psAttrs) throws Exception {
        if (expr == null || expr.isBlank()) return true;
        return new PsParser(tokenizePubSubFilter(expr)).parse().test(psAttrs);
    }

    @Test
    void snsFilterGoldenParityAndCompilePubSubSoundness() throws Exception {
        Path goldenPath = findRepoRoot().resolve("conformance/vectors/queries/sns-eventbridge-pattern.golden.json");
        Assumptions.assumeTrue(Files.isRegularFile(goldenPath), "Golden file not recorded yet: " + goldenPath);

        JsonNode root = MAPPER.readTree(Files.readString(goldenPath));
        int executed = 0;
        for (JsonNode vec : root.get("vectors")) {
            if (!"sns-filter".equals(vec.get("subMode").asText())) continue;
            executed++;
            String vid = vec.get("id").asText();
            JsonNode inp = vec.get("input");
            JsonNode polNode = inp.get("policy");
            String policyJson = polNode.isTextual() ? polNode.asText() : MAPPER.writeValueAsString(polNode);
            String scope = inp.has("scope") && !inp.get("scope").isNull() ? inp.get("scope").asText() : "MessageAttributes";
            String bodyStr = "";
            if (inp.has("messageBody") && !inp.get("messageBody").isNull()) {
                JsonNode bNode = inp.get("messageBody");
                bodyStr = bNode.isTextual() ? bNode.asText() : MAPPER.writeValueAsString(bNode);
            }
            Map<String, MessageAttributeValue> attrs = new LinkedHashMap<>();
            if (inp.has("messageAttributes") && inp.get("messageAttributes").isObject()) {
                var fields = inp.get("messageAttributes").properties().iterator();
                while (fields.hasNext()) {
                    var e = fields.next();
                    JsonNode v = e.getValue();
                    if (v.isObject()) {
                        String dt = v.has("DataType") ? v.get("DataType").asText() : "String";
                        String sv = v.has("StringValue") ? v.get("StringValue").asText() : "";
                        attrs.put(e.getKey(), new MessageAttributeValue(dt, sv, null));
                    } else if (v.isTextual()) {
                        attrs.put(e.getKey(), MessageAttributeValue.ofString(v.asText()));
                    } else {
                        attrs.put(e.getKey(), MessageAttributeValue.ofNumber(v.asText()));
                    }
                }
            }

            boolean got = SnsFilterPolicy.matchesFilterPolicy(policyJson, attrs, bodyStr, scope);
            boolean want = vec.get("expected").get("matched").asBoolean();
            assertEquals(want, got, "[" + vid + "] policy=" + policyJson);

            String compiled = SnsFilterPolicy.compilePubSubFilter(policyJson, scope);
            if (!compiled.isEmpty()) {
                assertTrue(compiled.getBytes(StandardCharsets.UTF_8).length <= 256);
                boolean psMatch = evalPubSubFilter(compiled, encodePubSubAttributes(attrs));
                assertFalse(got && !psMatch, "[" + vid + "] soundness violation: " + compiled);
            }
        }
        assertEquals(100, executed);

        // Explicit checks for wildcard, anything-but wildcard, exists, key quoting, numeric, >256B
        assertTrue(SnsFilterPolicy.matchesFilterPolicy(
                Map.of(
                        "event", List.of(Map.of("wildcard", "order.*.created")),
                        "sku", List.of(Map.of("anything-but", Map.of("wildcard", "test-*")))),
                Map.of(
                        "event", MessageAttributeValue.ofString("order.eu.created"),
                        "sku", MessageAttributeValue.ofString("prod-123")),
                "",
                "MessageAttributes"));
        assertFalse(SnsFilterPolicy.matchesFilterPolicy(
                Map.of("sku", List.of(Map.of("anything-but", Map.of("wildcard", "test-*")))),
                Map.of("sku", MessageAttributeValue.ofString("test-999")),
                "",
                "MessageAttributes"));
        assertEquals("", SnsFilterPolicy.compilePubSubFilter(Map.of("price", List.of(10))));
        assertEquals(
                "attributes:\"my-key\" AND ((attributes:status AND attributes.status != \"closed\") OR attributes.\"_t.status\" = \"String.Array\")",
                SnsFilterPolicy.compilePubSubFilter(Map.of(
                        "my-key", List.of(Map.of("exists", true)),
                        "status", List.of(Map.of("anything-but", List.of("closed"))))));
        assertEquals("", SnsFilterPolicy.compilePubSubFilter(Map.of("k", List.of("a".repeat(250)))));
    }
}

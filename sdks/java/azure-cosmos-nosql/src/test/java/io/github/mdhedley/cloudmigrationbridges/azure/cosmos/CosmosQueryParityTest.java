package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.LongNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

class CosmosQueryParityTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final ObjectMapper CANON_MAPPER =
            new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

    private static final List<String> EXCLUDED_TOKENS = List.of(
            "DISTINCT",
            "GROUP BY",
            "COUNT(",
            "MAX(",
            "MIN(",
            "SUM(",
            "FAMILIES.",
            "REGEXMATCH",
            "IIF(",
            "DATETIME",
            "ST_DISTANCE",
            "UDF.",
            "OVER ",
            "EXISTS(",
            "ARRAY(SELECT",
            "FROM R",
            "{");

    private static boolean isTierASql(String query) {
        String upper = query.toUpperCase(Locale.ROOT);
        for (String tok : EXCLUDED_TOKENS) {
            if (upper.contains(tok)) {
                return false;
            }
        }
        return true;
    }

    private static Object decodePreservingInt64(JsonNode node) {
        if (node == null || node.isNull() || node.isMissingNode()) return null;
        if (node.isBoolean()) return node.booleanValue();
        if (node.isTextual()) return node.textValue();
        if (node.isNumber()) {
            if (node.isIntegralNumber() && node.canConvertToLong()) {
                return node.longValue();
            }
            return node.doubleValue();
        }
        if (node.isArray()) {
            List<Object> list = new ArrayList<>(node.size());
            for (JsonNode el : node) {
                list.add(decodePreservingInt64(el));
            }
            return list;
        }
        if (node.isObject()) {
            Map<String, Object> map = new LinkedHashMap<>();
            var fields = node.fields();
            while (fields.hasNext()) {
                var e = fields.next();
                map.put(e.getKey(), decodePreservingInt64(e.getValue()));
            }
            return map;
        }
        return MAPPER.convertValue(node, Object.class);
    }

    private static JsonNode canonicalizeItem(JsonNode node, boolean stripUnderscoreTopLevel) {
        if (node == null || node.isNull()) return node;
        if (node.isNumber()) {
            if (node.isIntegralNumber() && node.canConvertToLong()) {
                return LongNode.valueOf(node.longValue());
            }
            double d = node.doubleValue();
            if (Double.isFinite(d) && Math.rint(d) == d && Math.abs(d) <= 9007199254740991.0) {
                return LongNode.valueOf((long) d);
            }
            return DoubleNode.valueOf(d);
        }
        if (node.isArray()) {
            ArrayNode arr = MAPPER.createArrayNode();
            for (JsonNode el : node) {
                arr.add(canonicalizeItem(el, false));
            }
            return arr;
        }
        if (node.isObject()) {
            ObjectNode obj = MAPPER.createObjectNode();
            var fields = node.fields();
            while (fields.hasNext()) {
                var e = fields.next();
                if (stripUnderscoreTopLevel && e.getKey().startsWith("_")) {
                    continue;
                }
                obj.set(e.getKey(), canonicalizeItem(e.getValue(), false));
            }
            return obj;
        }
        return node;
    }

    private static boolean hasDistinguishingOrderBy(
            CosmosBridgeClient.ContainerProxy container, String query) {
        String upper = query.toUpperCase(Locale.ROOT);
        int idx = upper.indexOf("ORDER BY");
        if (idx < 0) return false;
        String rest = query.substring(idx + "ORDER BY".length()).trim();
        int offIdx = rest.toUpperCase(Locale.ROOT).indexOf("OFFSET");
        if (offIdx >= 0) {
            rest = rest.substring(0, offIdx).trim();
        }
        for (String term : rest.split(",")) {
            String expr = term.trim();
            String upTerm = expr.toUpperCase(Locale.ROOT);
            if (upTerm.endsWith(" DESC")) expr = expr.substring(0, expr.length() - 5).trim();
            else if (upTerm.endsWith(" ASC")) expr = expr.substring(0, expr.length() - 4).trim();
            if (expr.isEmpty()) continue;
            try {
                List<Object> rows = container.queryItems("SELECT (" + expr + ") AS v FROM c", Map.of(), null);
                Set<String> seen = new HashSet<>();
                for (Object r : rows) {
                    seen.add(CANON_MAPPER.writeValueAsString(r));
                    if (seen.size() > 1) return true;
                }
            } catch (Exception ex) {
                return true;
            }
        }
        return false;
    }

    private static final class InMemoryBackend implements CosmosBridgeClient.DocumentStoreBackend {
        final Map<String, Map<String, CosmosBridgeClient.StoredDoc>> cols = new ConcurrentHashMap<>();
        final AtomicLong clock = new AtomicLong(1_700_000_000_000_000_000L);

        @Override
        public CosmosBridgeClient.StoredDoc get(String collection, String id) {
            CosmosBridgeClient.StoredDoc d = cols.getOrDefault(collection, Map.of()).get(id);
            if (d == null) return null;
            @SuppressWarnings("unchecked")
            Map<String, Object> copy = (Map<String, Object>) CosmosCodec.deepClone(d.fields());
            return new CosmosBridgeClient.StoredDoc(id, copy, d.updateTimeNs());
        }

        @Override
        public void set(String collection, String id, Map<String, Object> fields) {
            @SuppressWarnings("unchecked")
            Map<String, Object> copy = (Map<String, Object>) CosmosCodec.deepClone(fields);
            cols.computeIfAbsent(collection, k -> new ConcurrentHashMap<>())
                    .put(id, new CosmosBridgeClient.StoredDoc(id, copy, clock.addAndGet(1_000_000L)));
        }

        @Override
        public void delete(String collection, String id) {
            cols.getOrDefault(collection, Map.of()).remove(id);
        }

        @Override
        public List<CosmosBridgeClient.StoredDoc> list(String collection) {
            List<CosmosBridgeClient.StoredDoc> out = new ArrayList<>();
            for (var e : cols.getOrDefault(collection, Map.of()).entrySet()) {
                out.add(new CosmosBridgeClient.StoredDoc(e.getKey(), e.getValue().fields(), e.getValue().updateTimeNs()));
            }
            return out;
        }

        @Override
        public <T> T runInTransaction(Function<CosmosBridgeClient.TxContext, T> fn) {
            throw new UnsupportedOperationException();
        }
    }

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

    @Test
    void cosmosSqlOracleParity() throws Exception {
        Path repoRoot = findRepoRoot();
        Path goldenPath = repoRoot.resolve("conformance/vectors/queries/cosmos-sql.golden.json");
        Assumptions.assumeTrue(Files.isRegularFile(goldenPath), "cosmos-sql.golden.json not recorded yet: " + goldenPath);

        Path seedPath = repoRoot.resolve("conformance/queries/datasets/torture-seed.v1.json");
        JsonNode golden = MAPPER.readTree(Files.readString(goldenPath));
        JsonNode seed = MAPPER.readTree(Files.readString(seedPath));

        InMemoryBackend backend = new InMemoryBackend();
        try (CosmosBridgeClient client = CosmosBridgeClient.builder()
                .projectId("parity-test")
                .backend(backend)
                .build()) {
            CosmosBridgeClient.ContainerProxy container = client.getDatabase("conformance").getContainer("torture");
            for (JsonNode rec : seed.get("records")) {
                @SuppressWarnings("unchecked")
                Map<String, Object> doc = (Map<String, Object>) decodePreservingInt64(rec);
                doc.remove("numDec");
                container.createItem(doc, doc.get("pk"));
            }

            int tested = 0;
            for (JsonNode vec : golden.get("vectors")) {
                String vid = vec.get("id").asText();
                String query = vec.get("input").get("query").asText();
                if (!isTierASql(query)) continue;

                tested++;
                JsonNode pkNode = vec.get("input").get("partitionKey");
                Object pk = (pkNode == null || pkNode.isNull()) ? null : MAPPER.convertValue(pkNode, Object.class);
                Map<String, Object> params = new LinkedHashMap<>();
                JsonNode pArr = vec.get("input").get("parameters");
                if (pArr != null && pArr.isArray()) {
                    for (JsonNode p : pArr) {
                        params.put(p.get("name").asText(), decodePreservingInt64(p.get("value")));
                    }
                }

                int expectedStatus = vec.get("expected").get("status").asInt();
                if (expectedStatus >= 400) {
                    assertThrows(CosmosBridgeException.BadRequestException.class,
                            () -> container.queryItems(query, params, pk),
                            "[" + vid + "] expected 400 for " + query);
                    continue;
                }

                List<Object> res = container.queryItems(query, params, pk);
                JsonNode gotNode = MAPPER.valueToTree(res);
                JsonNode wantNode = vec.get("expected").get("items");
                List<String> gotCanon = new ArrayList<>();
                for (JsonNode n : gotNode) {
                    gotCanon.add(CANON_MAPPER.writeValueAsString(
                            CANON_MAPPER.treeToValue(canonicalizeItem(n, true), Object.class)));
                }
                List<String> wantCanon = new ArrayList<>();
                for (JsonNode n : wantNode) {
                    wantCanon.add(CANON_MAPPER.writeValueAsString(
                            CANON_MAPPER.treeToValue(canonicalizeItem(n, true), Object.class)));
                }
                if (!hasDistinguishingOrderBy(container, query)) {
                    gotCanon.sort(Comparator.naturalOrder());
                    wantCanon.sort(Comparator.naturalOrder());
                }
                assertEquals(wantCanon, gotCanon, "[" + vid + "] " + query);
            }
            assertTrue(tested >= 100, "Expected >= 100 Tier-A parity vectors, tested " + tested);
        }
    }
}

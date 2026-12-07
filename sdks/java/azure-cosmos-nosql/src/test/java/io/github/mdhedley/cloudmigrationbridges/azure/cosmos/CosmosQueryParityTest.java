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
            var fields = node.properties().iterator();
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
            var fields = node.properties().iterator();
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

    @Test
    void cosmosPatchGoldenParity() throws Exception {
        Path repoRoot = findRepoRoot();
        Path goldenPath = repoRoot.resolve("conformance/vectors/queries/cosmos-patch.golden.json");
        Assumptions.assumeTrue(Files.isRegularFile(goldenPath), "cosmos-patch.golden.json missing");
        Path seedPath = repoRoot.resolve("conformance/queries/datasets/torture-seed.v1.json");
        JsonNode golden = MAPPER.readTree(Files.readString(goldenPath));
        JsonNode seed = MAPPER.readTree(Files.readString(seedPath));

        Map<String, Map<String, Object>> seedById = new LinkedHashMap<>();
        for (JsonNode rec : seed.get("records")) {
            @SuppressWarnings("unchecked")
            Map<String, Object> doc = (Map<String, Object>) decodePreservingInt64(rec);
            doc.remove("numDec");
            seedById.put(String.valueOf(doc.get("id")), doc);
        }

        int tested = 0;
        for (JsonNode vec : golden.get("vectors")) {
            String vid = vec.get("id").asText();
            JsonNode inp = vec.get("input");
            String targetId = inp.get("targetId").asText();
            Object pk = inp.has("partitionKey") && !inp.get("partitionKey").isNull()
                    ? decodePreservingInt64(inp.get("partitionKey"))
                    : null;
            String condition = inp.has("filterPredicate") && !inp.get("filterPredicate").isNull()
                    ? inp.get("filterPredicate").asText()
                    : null;

            List<CosmosCodec.PatchOp> ops = new ArrayList<>();
            if (inp.has("operations") && inp.get("operations").isArray()) {
                for (JsonNode opNode : inp.get("operations")) {
                    String op = opNode.get("op").asText();
                    String path = opNode.get("path").asText();
                    String from = opNode.has("from") && !opNode.get("from").isNull() ? opNode.get("from").asText() : null;
                    Object val = opNode.has("value") ? decodePreservingInt64(opNode.get("value")) : null;
                    ops.add(new CosmosCodec.PatchOp(op, path, from, val));
                }
            }

            InMemoryBackend backend = new InMemoryBackend();
            try (CosmosBridgeClient client = CosmosBridgeClient.builder()
                    .projectId("patch-parity")
                    .backend(backend)
                    .build()) {
                CosmosBridgeClient.ContainerProxy container = client.getDatabase("conformance").getContainer("torture");
                Map<String, Object> seedDoc = seedById.get(targetId);
                assertNotNull(seedDoc, "Missing seed doc " + targetId);
                container.createItem(seedDoc, pk);

                int wantStatus = vec.get("expected").get("status").asInt();
                if (wantStatus == 412) {
                    assertThrows(CosmosBridgeException.PreconditionFailedException.class,
                            () -> container.patchItem(targetId, pk, ops, condition, null),
                            "[" + vid + "] expected 412");
                } else if (wantStatus >= 400) {
                    CosmosBridgeException ex = assertThrows(CosmosBridgeException.BadRequestException.class,
                            () -> container.patchItem(targetId, pk, ops, condition, null),
                            "[" + vid + "] expected 400");
                    if (vec.path("strictModeExpected").asBoolean(false)) {
                        assertEquals(vec.path("strictErrorOrigin").asText(), ex.errorOrigin(), "[" + vid + "]");
                    }
                } else {
                    Map<String, Object> patched = container.patchItem(targetId, pk, ops, condition, null);
                    assertEquals(targetId, patched.get("id"), "[" + vid + "]");
                }
                tested++;
            }
        }
        assertTrue(tested >= 100, "Expected >= 100 cosmos-patch vectors, tested " + tested);
    }

    @Test
    void tableOdataGoldenParity() throws Exception {
        Path repoRoot = findRepoRoot();
        Path goldenPath = repoRoot.resolve("conformance/vectors/queries/table-odata.golden.json");
        Assumptions.assumeTrue(Files.isRegularFile(goldenPath), "table-odata.golden.json missing");
        Path seedPath = repoRoot.resolve("conformance/queries/datasets/torture-seed.v1.json");
        JsonNode golden = MAPPER.readTree(Files.readString(goldenPath));
        JsonNode seed = MAPPER.readTree(Files.readString(seedPath));

        InMemoryBackend backend = new InMemoryBackend();
        try (CosmosBridgeClient client = CosmosBridgeClient.builder()
                .projectId("odata-parity")
                .backend(backend)
                .build()) {
            CosmosBridgeClient.TableProxy table = client.getTableClient("torture");
            for (JsonNode rec : seed.get("records")) {
                Map<String, Object> ent = new LinkedHashMap<>();
                String pkSafe = rec.get("pk").asText().replace("/", "_SLASH_").replace("#", "_HASH_");
                ent.put("PartitionKey", pkSafe);
                ent.put("RowKey", rec.get("id").asText());
                ent.put("id", rec.get("id").asText());
                ent.put("sk", rec.get("sk").asText());
                ent.put("bool", rec.get("bool").asBoolean());
                ent.put("status", rec.get("status").asText());
                ent.put("count", rec.get("count").asLong());
                ent.put("count64", rec.get("count").asLong());
                ent.put("value", rec.get("value").asText());
                ent.put("createdAt", rec.get("createdAt").asText());
                ent.put("guid", rec.get("guid").asText());
                ent.put("bin", java.util.Base64.getDecoder().decode(rec.get("bin").asText()));
                if (rec.has("str") && !rec.get("str").isNull()) {
                    ent.put("str", rec.get("str").asText());
                }
                JsonNode numNode = rec.get("num");
                if (numNode != null && !numNode.isNull()) {
                    if (numNode.isIntegralNumber() && numNode.canConvertToLong()) {
                        long lv = numNode.longValue();
                        if (Math.abs(lv) <= 9007199254740991L) {
                            ent.put("num", lv);
                        }
                    } else if (numNode.isFloatingPointNumber()) {
                        ent.put("num", numNode.doubleValue());
                    }
                }
                table.createEntity(ent);
            }

            int tested = 0;
            for (JsonNode vec : golden.get("vectors")) {
                String vid = vec.get("id").asText();
                JsonNode inp = vec.get("input");
                String filter = inp.path("filter").asText("")
                        .replace("P/SPECIAL", "P_SLASH_SPECIAL")
                        .replace("P#🚀", "P_HASH_🚀");
                List<String> selectCols = List.of();
                if (inp.has("select") && !inp.get("select").isNull() && !inp.get("select").asText().isBlank()) {
                    selectCols = List.of(inp.get("select").asText().split(","));
                }
                int wantStatus = vec.get("expected").get("status").asInt();
                if (wantStatus >= 400) {
                    assertThrows(CosmosBridgeException.BadRequestException.class,
                            () -> table.queryEntities(filter),
                            "[" + vid + "] expected 400 for filter=" + filter);
                } else {
                    List<Map<String, Object>> got = table.queryEntities(filter, selectCols);
                    List<String> gotIds = new ArrayList<>(got.size());
                    for (Map<String, Object> row : got) {
                        if (row.containsKey("RowKey")) {
                            gotIds.add(String.valueOf(row.get("RowKey")));
                        }
                    }
                    gotIds.sort(Comparator.naturalOrder());
                    if (inp.has("top") && !inp.get("top").isNull()) {
                        int top = inp.get("top").asInt();
                        if (gotIds.size() > top) {
                            gotIds = gotIds.subList(0, top);
                        }
                        assertEquals(vec.get("expected").get("matchedIds").size(), gotIds.size(), "[" + vid + "]");
                    } else {
                        List<String> wantIds = new ArrayList<>();
                        for (JsonNode idNode : vec.get("expected").get("matchedIds")) {
                            wantIds.add(idNode.asText());
                        }
                        wantIds.sort(Comparator.naturalOrder());
                        assertEquals(wantIds, gotIds, "[" + vid + "] filter=" + filter);
                    }
                }
                tested++;
            }
            assertTrue(tested >= 100, "Expected >= 100 table-odata vectors, tested " + tested);
        }
    }
}

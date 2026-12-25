package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

class DynamoDbQueryParityTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final class InMemoryBackend implements DynamoDbBridgeClient.DocumentStoreBackend {
        final Map<String, Map<String, Map<String, Object>>> cols = new ConcurrentHashMap<>();

        @Override
        public Map<String, Object> get(String collection, String id) {
            Map<String, Object> d = cols.getOrDefault(collection, Map.of()).get(id);
            return d == null ? null : new LinkedHashMap<>(d);
        }

        @Override
        public void set(String collection, String id, Map<String, Object> fields) {
            cols.computeIfAbsent(collection, k -> new ConcurrentHashMap<>()).put(id, new LinkedHashMap<>(fields));
        }

        @Override
        public void delete(String collection, String id) {
            cols.getOrDefault(collection, Map.of()).remove(id);
        }

        @Override
        public List<Map<String, Object>> list(String collection) {
            return new ArrayList<>(cols.getOrDefault(collection, Map.of()).values());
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

    private static DynamoAttributeValue jsonToAv(JsonNode node) {
        if (node == null || node.isNull()) {
            return DynamoAttributeValue.fromNul(true);
        }
        if (node.isBoolean()) {
            return DynamoAttributeValue.fromBool(node.booleanValue());
        }
        if (node.isNumber()) {
            return DynamoAttributeValue.fromN(node.asText());
        }
        if (node.isTextual()) {
            return DynamoAttributeValue.fromS(node.asText());
        }
        if (node.isArray()) {
            List<DynamoAttributeValue> list = new ArrayList<>(node.size());
            for (JsonNode el : node) {
                list.add(jsonToAv(el));
            }
            return DynamoAttributeValue.fromL(list);
        }
        if (node.isObject()) {
            Map<String, DynamoAttributeValue> map = new LinkedHashMap<>();
            var fields = node.properties().iterator();
            while (fields.hasNext()) {
                var e = fields.next();
                map.put(e.getKey(), jsonToAv(e.getValue()));
            }
            return DynamoAttributeValue.fromM(map);
        }
        return DynamoAttributeValue.fromS(node.asText());
    }

    private static Map<String, DynamoAttributeValue> recordToDdbItem(JsonNode rec) {
        Map<String, DynamoAttributeValue> item = new LinkedHashMap<>();
        var fields = rec.properties().iterator();
        while (fields.hasNext()) {
            var e = fields.next();
            String k = e.getKey();
            JsonNode v = e.getValue();
            if ("numDec".equals(k)) {
                continue;
            }
            if ("num".equals(k)) {
                String numStr = rec.has("numDec") ? rec.get("numDec").asText() : v.asText();
                item.put("num", DynamoAttributeValue.fromN(numStr));
                continue;
            }
            if ("bin".equals(k) && v.isTextual()) {
                item.put("bin", DynamoAttributeValue.fromB(Base64.getDecoder().decode(v.asText())));
                continue;
            }
            if ("sets".equals(k) && v.isObject()) {
                Map<String, DynamoAttributeValue> setsMap = new LinkedHashMap<>();
                if (v.has("ss") && v.get("ss").isArray() && !v.get("ss").isEmpty()) {
                    List<String> ss = new ArrayList<>();
                    v.get("ss").forEach(el -> ss.add(el.asText()));
                    setsMap.put("ss", DynamoAttributeValue.fromSs(ss));
                }
                if (v.has("ns") && v.get("ns").isArray() && !v.get("ns").isEmpty()) {
                    List<String> ns = new ArrayList<>();
                    v.get("ns").forEach(el -> ns.add(el.asText()));
                    setsMap.put("ns", DynamoAttributeValue.fromNs(ns));
                }
                if (v.has("bs") && v.get("bs").isArray() && !v.get("bs").isEmpty()) {
                    List<byte[]> bs = new ArrayList<>();
                    v.get("bs").forEach(el -> bs.add(Base64.getDecoder().decode(el.asText())));
                    setsMap.put("bs", DynamoAttributeValue.fromBs(bs));
                }
                item.put("sets", DynamoAttributeValue.fromM(setsMap));
                continue;
            }
            item.put(k, jsonToAv(v));
        }
        return item;
    }

    private static DynamoAttributeValue wireNodeToAv(JsonNode v) {
        if (v.has("S")) return DynamoAttributeValue.fromS(v.get("S").asText());
        if (v.has("N")) return DynamoAttributeValue.fromN(v.get("N").asText());
        if (v.has("B")) {
            JsonNode bNode = v.get("B");
            if (bNode.isTextual()) {
                return DynamoAttributeValue.fromB(Base64.getDecoder().decode(bNode.asText()));
            }
            return DynamoAttributeValue.fromB(new byte[0]);
        }
        if (v.has("BOOL")) return DynamoAttributeValue.fromBool(v.get("BOOL").asBoolean());
        if (v.has("NULL")) return DynamoAttributeValue.fromNul(v.get("NULL").asBoolean());
        if (v.has("L")) {
            List<DynamoAttributeValue> list = new ArrayList<>();
            v.get("L").forEach(el -> list.add(wireNodeToAv(el)));
            return DynamoAttributeValue.fromL(list);
        }
        if (v.has("M")) {
            Map<String, DynamoAttributeValue> map = new LinkedHashMap<>();
            var f = v.get("M").properties().iterator();
            while (f.hasNext()) {
                var e = f.next();
                map.put(e.getKey(), wireNodeToAv(e.getValue()));
            }
            return DynamoAttributeValue.fromM(map);
        }
        if (v.has("SS")) {
            List<String> list = new ArrayList<>();
            v.get("SS").forEach(el -> list.add(el.asText()));
            return DynamoAttributeValue.fromSs(list);
        }
        if (v.has("NS")) {
            List<String> list = new ArrayList<>();
            v.get("NS").forEach(el -> list.add(el.asText()));
            return DynamoAttributeValue.fromNs(list);
        }
        if (v.has("BS")) {
            List<byte[]> list = new ArrayList<>();
            v.get("BS").forEach(el -> list.add(Base64.getDecoder().decode(el.asText())));
            return DynamoAttributeValue.fromBs(list);
        }
        return jsonToAv(v);
    }

    private static void assertItemsEquivalent(
            Map<String, DynamoAttributeValue> want,
            Map<String, DynamoAttributeValue> got,
            String context) {
        assertNotNull(got, context + ": got item was null");
        assertEquals(want.keySet(), got.keySet(), context + ": attribute key mismatch");
        for (String k : want.keySet()) {
            assertAvEquivalent(want.get(k), got.get(k), context + "." + k);
        }
    }

    private static void assertAvEquivalent(
            DynamoAttributeValue want,
            DynamoAttributeValue got,
            String path) {
        assertNotNull(got, path + ": missing attribute");
        assertEquals(want.type(), got.type(), path + ": type mismatch");
        switch (want.type()) {
            case N -> assertEquals(
                    0,
                    new BigDecimal(want.n()).compareTo(new BigDecimal(got.n())),
                    path + ": numeric mismatch want=" + want.n() + " got=" + got.n());
            case L -> {
                assertEquals(want.l().size(), got.l().size(), path + ": list length mismatch");
                for (int i = 0; i < want.l().size(); i++) {
                    assertAvEquivalent(want.l().get(i), got.l().get(i), path + "[" + i + "]");
                }
            }
            case M -> assertItemsEquivalent(want.m(), got.m(), path);
            case SS -> assertEquals(new LinkedHashSet<>(want.ss()), new LinkedHashSet<>(got.ss()), path);
            case NS -> {
                Set<String> wantElen = new LinkedHashSet<>();
                for (String n : want.ns()) wantElen.add(DynamoDbCodec.encodeElen(n));
                Set<String> gotElen = new LinkedHashSet<>();
                for (String n : got.ns()) gotElen.add(DynamoDbCodec.encodeElen(n));
                assertEquals(wantElen, gotElen, path);
            }
            case BS -> {
                assertEquals(want.bs().size(), got.bs().size(), path + ": BS length mismatch");
                for (byte[] wb : want.bs()) {
                    assertTrue(got.bs().stream().anyMatch(gb -> Arrays.equals(wb, gb)), path + ": missing BS element");
                }
            }
            default -> assertEquals(want, got, path);
        }
    }

    private static Map<String, Object> tortureTableSchema() {
        return Map.of(
                "name", "torture",
                "pk", Map.of("name", "pk", "type", "S"),
                "sk", Map.of("name", "sk", "type", "S"),
                "gsis", Map.of(
                        "gsi_status", Map.of(
                                "name", "gsi_status",
                                "projectionType", "ALL",
                                "pk", Map.of("name", "status", "type", "S"),
                                "sk", Map.of("name", "count", "type", "N"))));
    }

    @Test
    void nullAvValidationStrictEnvelopeConditionAndIdempotency() {
        assertThrows(DynamoDbBridgeException.ValidationException.class, () -> DynamoAttributeValue.fromNul(false));
        assertEquals(Boolean.TRUE, DynamoAttributeValue.fromNul(true).nul());

        for (SchemaMode mode : List.of(SchemaMode.BILINGUAL_NATIVE, SchemaMode.STRICT_ENVELOPE)) {
            InMemoryBackend backend = new InMemoryBackend();
            try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                    .projectId("ddb-test")
                    .schemaMode(mode)
                    .backend(backend)
                    .build()) {
                Map<String, DynamoAttributeValue> item = Map.of(
                        "PK", DynamoAttributeValue.fromS("U1"),
                        "SK", DynamoAttributeValue.fromS("A"),
                        "tier", DynamoAttributeValue.fromS("gold"),
                        "score", DynamoAttributeValue.fromN("42"));

                // Complex condition expression (not naive string check!)
                client.putItem("Users", item, "attribute_not_exists(PK)");
                assertThrows(DynamoDbBridgeException.ConditionalCheckFailedException.class, () ->
                        client.putItem("Users", item, "attribute_exists(PK) AND #t = :silver",
                                Map.of("#t", "tier"),
                                Map.of(":silver", DynamoAttributeValue.fromS("silver"))));
                client.putItem("Users",
                        Map.of(
                                "PK", DynamoAttributeValue.fromS("U1"),
                                "SK", DynamoAttributeValue.fromS("A"),
                                "tier", DynamoAttributeValue.fromS("platinum"),
                                "score", DynamoAttributeValue.fromN("100")),
                        "attribute_exists(PK) AND (#t = :gold AND score >= :min)",
                        Map.of("#t", "tier"),
                        Map.of(
                                ":gold", DynamoAttributeValue.fromS("gold"),
                                ":min", DynamoAttributeValue.fromN("40")));
                assertEquals("platinum", client.getItem("Users", Map.of(
                        "PK", DynamoAttributeValue.fromS("U1"),
                        "SK", DynamoAttributeValue.fromS("A"))).get("tier").s());

                // Invalid condition syntax -> ValidationException
                assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                        client.putItem("Users", item, "attribute_exists(("));

                // Idempotency token reuse & mismatch
                List<DynamoDbBridgeClient.TransactPut> tx1 = List.of(
                        new DynamoDbBridgeClient.TransactPut(
                                "Users",
                                Map.of("PK", DynamoAttributeValue.fromS("U2"), "SK", DynamoAttributeValue.fromS("B")),
                                "attribute_not_exists(PK)"));
                client.transactWritePuts(tx1, "tok-1");
                client.transactWritePuts(tx1, "tok-1");
                assertThrows(DynamoDbBridgeException.IdempotentParameterMismatchException.class, () ->
                        client.transactWritePuts(List.of(
                                new DynamoDbBridgeClient.TransactPut(
                                        "Users",
                                        Map.of("PK", DynamoAttributeValue.fromS("U3"), "SK", DynamoAttributeValue.fromS("C")),
                                        null)),
                                "tok-1"));
            }
        }
    }

    @Test
    void ddbExprAndPartiqlGoldenParity() throws Exception {
        Path repoRoot = findRepoRoot();
        Path exprGolden = repoRoot.resolve("conformance/vectors/queries/ddb-expr.golden.json");
        Path partiqlGolden = repoRoot.resolve("conformance/vectors/queries/ddb-partiql.golden.json");
        Assumptions.assumeTrue(Files.isRegularFile(exprGolden) && Files.isRegularFile(partiqlGolden));

        Path seedPath = repoRoot.resolve("conformance/queries/datasets/torture-seed.v1.json");
        JsonNode seed = MAPPER.readTree(Files.readString(seedPath));

        InMemoryBackend backend = new InMemoryBackend();
        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                .projectId("ddb-parity")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .backend(backend)
                .build()) {
            Map<String, Map<String, DynamoAttributeValue>> seedById = new LinkedHashMap<>();
            for (JsonNode rec : seed.get("records")) {
                Map<String, DynamoAttributeValue> item = recordToDdbItem(rec);
                seedById.put(rec.get("id").asText(), item);
                backend.set("torture", rec.get("id").asText(),
                        DynamoDbCodec.itemToDocumentFields(item, SchemaMode.BILINGUAL_NATIVE, false));
            }

            JsonNode exprRoot = MAPPER.readTree(Files.readString(exprGolden));
            int testedExpr = 0;
            int testedUpdate = 0;
            for (JsonNode vec : exprRoot.get("vectors")) {
                String vid = vec.get("id").asText();
                String subMode = vec.get("subMode").asText();
                JsonNode inp = vec.get("input");
                if (!"scan".equals(subMode) && !"condition".equals(subMode) && !"update".equals(subMode)) {
                    continue;
                }
                if (!inp.path("useTortureSeed").asBoolean(true) && inp.has("upstreamFile")) {
                    continue;
                }
                Map<String, String> names = new LinkedHashMap<>();
                if (inp.has("expressionAttributeNames") && inp.get("expressionAttributeNames").isObject()) {
                    var f = inp.get("expressionAttributeNames").properties().iterator();
                    while (f.hasNext()) {
                        var e = f.next();
                        names.put(e.getKey(), e.getValue().asText());
                    }
                }
                Map<String, DynamoAttributeValue> values = new LinkedHashMap<>();
                if (inp.has("expressionAttributeValues") && inp.get("expressionAttributeValues").isObject()) {
                    var f = inp.get("expressionAttributeValues").properties().iterator();
                    while (f.hasNext()) {
                        var e = f.next();
                        values.put(e.getKey(), wireNodeToAv(e.getValue()));
                    }
                }
                int wantStatus = vec.get("expected").get("status").asInt();

                if ("scan".equals(subMode)) {
                    String fexpr = inp.has("filterExpression")
                            ? inp.get("filterExpression").asText()
                            : inp.path("expression").asText("");
                    if (wantStatus >= 400) {
                        assertThrows(DynamoDbBridgeException.ValidationException.class,
                                () -> client.queryItems("torture", null, fexpr, names, values, tortureTableSchema(), null),
                                "[" + vid + "] expected ValidationException for " + fexpr);
                    } else {
                        List<Map<String, DynamoAttributeValue>> got = client.queryItems(
                                "torture", null, fexpr, names, values, tortureTableSchema(), null);
                        List<String> gotIds = new ArrayList<>();
                        for (Map<String, DynamoAttributeValue> it : got) {
                            if (it.containsKey("id")) gotIds.add(it.get("id").s());
                        }
                        gotIds.sort(Comparator.naturalOrder());
                        List<String> wantIds = new ArrayList<>();
                        vec.get("expected").get("matchedIds").forEach(n -> wantIds.add(n.asText()));
                        wantIds.sort(Comparator.naturalOrder());
                        assertEquals(wantIds, gotIds, "[" + vid + "] scan filter=" + fexpr);
                    }
                    testedExpr++;
                } else if ("update".equals(subMode)) {
                    String targetId = inp.path("targetId").asText("rec-00");
                    Map<String, DynamoAttributeValue> targetItem = seedById.get(targetId);
                    assertNotNull(targetItem, "[" + vid + "] missing seed record " + targetId);
                    String updExpr = inp.has("updateExpression")
                            ? inp.get("updateExpression").asText()
                            : inp.path("expression").asText("");
                    String condExpr = inp.has("conditionExpression")
                            ? inp.get("conditionExpression").asText()
                            : null;
                    Map<String, DynamoAttributeValue> key = Map.of(
                            "pk", targetItem.get("pk"),
                            "sk", targetItem.get("sk"));
                    Map<String, Object> mutSchema = Map.of(
                            "name", "torture_mut",
                            "pk", Map.of("name", "pk", "type", "S"),
                            "sk", Map.of("name", "sk", "type", "S"));
                    InMemoryBackend mutBackend = new InMemoryBackend();
                    try (DynamoDbBridgeClient mutClient = DynamoDbBridgeClient.builder()
                            .projectId("ddb-upd")
                            .backend(mutBackend)
                            .tableSchema("torture_mut", mutSchema)
                            .build()) {
                        mutClient.putItem("torture_mut", targetItem);
                        if (wantStatus >= 400) {
                            String errCode = vec.get("expected").path("errorCode").asText("");
                            if ("ConditionalCheckFailedException".equals(errCode)) {
                                assertThrows(DynamoDbBridgeException.ConditionalCheckFailedException.class,
                                        () -> mutClient.updateItem(
                                                "torture_mut", key, updExpr, condExpr, names, values, "ALL_NEW"),
                                        "[" + vid + "] update=" + updExpr);
                            } else {
                                assertThrows(DynamoDbBridgeException.ValidationException.class,
                                        () -> mutClient.updateItem(
                                                "torture_mut", key, updExpr, condExpr, names, values, "ALL_NEW"),
                                        "[" + vid + "] update=" + updExpr);
                            }
                            assertItemsEquivalent(targetItem, mutClient.getItem("torture_mut", key), "[" + vid + "] unchanged");
                        } else {
                            Map<String, DynamoAttributeValue> got = mutClient.updateItem(
                                    "torture_mut", key, updExpr, condExpr, names, values, "ALL_NEW");
                            Map<String, DynamoAttributeValue> want =
                                    new LinkedHashMap<>(recordToDdbItem(vec.get("expected").get("result")));
                            if (targetItem.containsKey("count64") && !want.containsKey("count64")) {
                                assertEquals(targetItem.get("count64"), got.get("count64"), "[" + vid + "] count64");
                                want.put("count64", targetItem.get("count64"));
                            }
                            assertItemsEquivalent(want, got, "[" + vid + "] update=" + updExpr);
                            Map<String, DynamoAttributeValue> persisted = mutClient.getItem("torture_mut", key);
                            assertItemsEquivalent(want, persisted, "[" + vid + "] persisted");
                        }
                    }
                    testedUpdate++;
                    testedExpr++;
                } else {
                    String targetId = inp.path("targetId").asText("rec-00");
                    Map<String, DynamoAttributeValue> targetItem = seedById.get(targetId);
                    if (targetItem == null) continue;
                    String condExpr = inp.has("conditionExpression")
                            ? inp.get("conditionExpression").asText()
                            : inp.path("expression").asText("");
                    InMemoryBackend mutBackend = new InMemoryBackend();
                    try (DynamoDbBridgeClient mutClient = DynamoDbBridgeClient.builder()
                            .projectId("ddb-cond")
                            .backend(mutBackend)
                            .build()) {
                        mutClient.putItem("torture_mut", targetItem);
                        if (wantStatus >= 400) {
                            String errCode = vec.get("expected").path("errorCode").asText("");
                            if ("ConditionalCheckFailedException".equals(errCode)) {
                                assertThrows(DynamoDbBridgeException.ConditionalCheckFailedException.class,
                                        () -> mutClient.putItem("torture_mut", targetItem, condExpr, names, values),
                                        "[" + vid + "] cond=" + condExpr);
                            } else {
                                assertThrows(DynamoDbBridgeException.class,
                                        () -> mutClient.putItem("torture_mut", targetItem, condExpr, names, values),
                                        "[" + vid + "] cond=" + condExpr);
                            }
                        } else {
                            mutClient.putItem("torture_mut", targetItem, condExpr, names, values);
                        }
                    }
                    testedExpr++;
                }
            }
            assertEquals(86, testedUpdate, "Expected all 86 ddb-expr update golden vectors to run");
            assertTrue(testedExpr >= 186, "Expected >= 186 ddb-expr vectors, tested " + testedExpr);

            JsonNode pqlRoot = MAPPER.readTree(Files.readString(partiqlGolden));
            int testedPql = 0;
            for (JsonNode vec : pqlRoot.get("vectors")) {
                String vid = vec.get("id").asText();
                if (!"partiql-select".equals(vec.get("subMode").asText())) {
                    continue;
                }
                JsonNode inp = vec.get("input");
                String stmt = inp.get("statement").asText();
                List<DynamoAttributeValue> params = new ArrayList<>();
                if (inp.has("parameters") && inp.get("parameters").isArray()) {
                    for (JsonNode p : inp.get("parameters")) {
                        params.add(wireNodeToAv(p));
                    }
                }
                int wantStatus = vec.get("expected").get("status").asInt();
                if (wantStatus >= 400) {
                    assertThrows(DynamoDbBridgeException.ValidationException.class,
                            () -> client.executePartiQL(stmt, params, tortureTableSchema(), null),
                            "[" + vid + "] expected ValidationException for " + stmt);
                } else {
                    List<Map<String, DynamoAttributeValue>> got =
                            client.executePartiQL(stmt, params, tortureTableSchema(), null);
                    List<String> gotIds = new ArrayList<>();
                    for (Map<String, DynamoAttributeValue> it : got) {
                        if (it.containsKey("id")) gotIds.add(it.get("id").s());
                    }
                    gotIds.sort(Comparator.naturalOrder());
                    List<String> wantIds = new ArrayList<>();
                    vec.get("expected").get("matchedIds").forEach(n -> wantIds.add(n.asText()));
                    wantIds.sort(Comparator.naturalOrder());
                    int wantCount = vec.get("expected").get("items").size();
                    if (wantIds.isEmpty() && wantCount > 0) {
                        assertEquals(wantCount, got.size(), "[" + vid + "] partiql count=" + stmt);
                    } else {
                        assertEquals(wantIds, gotIds, "[" + vid + "] partiql=" + stmt);
                    }
                }
                testedPql++;
            }
            assertTrue(testedPql >= 100, "Expected >= 100 ddb-partiql vectors, tested " + testedPql);
        }
    }

    @Test
    void residualScanCeilingPropagatesStrictErrorOrigin() {
        InMemoryBackend backend = new InMemoryBackend();
        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                .projectId("ddb-ceiling")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .backend(backend)
                .build()) {
            for (int i = 0; i < 6; i++) {
                client.putItem("Orders", Map.of(
                        "PK", DynamoAttributeValue.fromS("P1"),
                        "SK", DynamoAttributeValue.fromS("SK#" + i),
                        "status", DynamoAttributeValue.fromS("open")));
            }

            Map<String, Object> ordersSchema = Map.of(
                    "name", "Orders",
                    "pk", Map.of("name", "PK", "type", "S"),
                    "sk", Map.of("name", "SK", "type", "S"));

            String prev = System.getProperty("bridge.max.residual.scan.docs");
            System.setProperty("bridge.max.residual.scan.docs", "5");
            try {
                DynamoDbBridgeException.ValidationException scanEx = assertThrows(
                        DynamoDbBridgeException.ValidationException.class,
                        () -> client.queryItems(
                                "Orders",
                                null,
                                "#st = :s",
                                Map.of("#st", "status"),
                                Map.of(":s", DynamoAttributeValue.fromS("open")),
                                ordersSchema,
                                null));
                assertEquals(400, scanEx.httpStatus());
                assertEquals("bridge-semantic-strict", scanEx.errorOrigin());

                DynamoDbBridgeException.ValidationException queryEx = assertThrows(
                        DynamoDbBridgeException.ValidationException.class,
                        () -> client.queryItems(
                                "Orders",
                                "PK = :pk",
                                null,
                                Map.of(),
                                Map.of(":pk", DynamoAttributeValue.fromS("P1")),
                                ordersSchema,
                                null));
                assertEquals(400, queryEx.httpStatus());
                assertEquals("bridge-semantic-strict", queryEx.errorOrigin());

                for (String stmt : List.of(
                        "SELECT * FROM \"Orders\" WHERE \"status\" = ?",
                        "SELECT * FROM Orders WHERE status = ?")) {
                    DynamoDbBridgeException.ValidationException pqlEx = assertThrows(
                            DynamoDbBridgeException.ValidationException.class,
                            () -> client.executePartiQL(
                                    stmt,
                                    List.of(DynamoAttributeValue.fromS("open")),
                                    null,
                                    null),
                            "Expected overflow ValidationException for: " + stmt);
                    assertEquals(400, pqlEx.httpStatus(), stmt);
                    assertEquals("bridge-semantic-strict", pqlEx.errorOrigin(), stmt);
                }

                DynamoDbBridgeException.ValidationException unfilteredPqlEx = assertThrows(
                        DynamoDbBridgeException.ValidationException.class,
                        () -> client.executePartiQL("SELECT * FROM Orders", List.of(), null, null));
                assertEquals(400, unfilteredPqlEx.httpStatus());
                assertEquals("bridge-semantic-strict", unfilteredPqlEx.errorOrigin());
            } finally {
                if (prev == null) {
                    System.clearProperty("bridge.max.residual.scan.docs");
                } else {
                    System.setProperty("bridge.max.residual.scan.docs", prev);
                }
            }
        }
    }

    @Test
    void partiqlResolvesTableNameFromStatementWithoutSchema() {
        InMemoryBackend backend = new InMemoryBackend();
        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                .projectId("ddb-partiql-fallback")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .backend(backend)
                .build()) {
            client.putItem("Orders", Map.of(
                    "PK", DynamoAttributeValue.fromS("P1"),
                    "SK", DynamoAttributeValue.fromS("SK#1"),
                    "status", DynamoAttributeValue.fromS("open")));
            client.putItem("Orders", Map.of(
                    "PK", DynamoAttributeValue.fromS("P1"),
                    "SK", DynamoAttributeValue.fromS("SK#2"),
                    "status", DynamoAttributeValue.fromS("closed")));

            List<DynamoAttributeValue> openParam = List.of(DynamoAttributeValue.fromS("open"));
            for (String stmt : List.of(
                    "SELECT * FROM \"Orders\" WHERE \"status\" = ?",
                    "SELECT * FROM \"Orders\".\"gsi_status\" WHERE status = ?",
                    "SELECT * FROM Orders WHERE status = ?",
                    "SELECT * FROM Orders.gsi_status WHERE status = ?")) {
                List<Map<String, DynamoAttributeValue>> rows = client.executePartiQL(stmt, openParam, null, null);
                assertEquals(1, rows.size(), stmt);
                assertEquals("SK#1", rows.get(0).get("SK").s(), stmt);
            }

            List<Map<String, DynamoAttributeValue>> emptyNameSchemaRows = client.executePartiQL(
                    "SELECT * FROM \"Orders\" WHERE \"status\" = ?",
                    openParam,
                    Map.of("name", ""),
                    null);
            assertEquals(1, emptyNameSchemaRows.size());
            assertEquals("SK#1", emptyNameSchemaRows.get(0).get("SK").s());
        }
    }

    @Test
    void queryAndScanPagePaginationPreFilterLimitAndBoundedPushdown() {
        final class PushdownBackend implements DynamoDbBridgeClient.DocumentStoreBackend {
            final Map<String, Map<String, Map<String, Object>>> cols = new ConcurrentHashMap<>();
            int docsRead = 0;

            @Override
            public Map<String, Object> get(String collection, String id) {
                Map<String, Object> d = cols.getOrDefault(collection, Map.of()).get(id);
                return d == null ? null : new LinkedHashMap<>(d);
            }

            @Override
            public void set(String collection, String id, Map<String, Object> fields) {
                cols.computeIfAbsent(collection, k -> new ConcurrentHashMap<>()).put(id, new LinkedHashMap<>(fields));
            }

            @Override
            public void delete(String collection, String id) {
                cols.getOrDefault(collection, Map.of()).remove(id);
            }

            @Override
            public List<Map<String, Object>> list(String collection) {
                throw new AssertionError("Unbounded list() must not be called when scanRange() is implemented");
            }

            @Override
            public DynamoDbBridgeClient.ScanRangeResult scanRange(
                    String collection,
                    io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec.KeyRange kr,
                    int maxReadDocs) {
                Map<String, Map<String, Object>> col = cols.getOrDefault(collection, Map.of());
                List<DynamoDbBridgeClient.DocumentEntry> out = new ArrayList<>();
                for (Map.Entry<String, Map<String, Object>> e : col.entrySet()) {
                    String id = e.getKey();
                    if (kr != null) {
                        if (kr.prefixId() != null && !kr.prefixId().isEmpty() && !id.startsWith(kr.prefixId())) continue;
                        if (kr.startAt() != null && !kr.startAt().isEmpty() && id.compareTo(kr.startAt()) < 0) continue;
                        if (kr.afterId() != null && !kr.afterId().isEmpty() && id.compareTo(kr.afterId()) <= 0) continue;
                        if (kr.endAt() != null && !kr.endAt().isEmpty() && id.compareTo(kr.endAt()) > 0) continue;
                        if (kr.endBefore() != null && !kr.endBefore().isEmpty() && id.compareTo(kr.endBefore()) >= 0) continue;
                        if (kr.startAfter() != null && !kr.startAfter().isEmpty()) {
                            if (kr.descending() && id.compareTo(kr.startAfter()) >= 0) continue;
                            if (!kr.descending() && id.compareTo(kr.startAfter()) <= 0) continue;
                        }
                    }
                    out.add(new DynamoDbBridgeClient.DocumentEntry(id, new LinkedHashMap<>(e.getValue())));
                }
                Comparator<DynamoDbBridgeClient.DocumentEntry> cmp = Comparator.comparing(DynamoDbBridgeClient.DocumentEntry::id);
                if (kr != null && kr.descending()) {
                    cmp = cmp.reversed();
                }
                out.sort(cmp);
                boolean more = false;
                if (maxReadDocs > 0 && out.size() > maxReadDocs) {
                    more = true;
                    out = new ArrayList<>(out.subList(0, maxReadDocs));
                }
                docsRead += out.size();
                return new DynamoDbBridgeClient.ScanRangeResult(out, more);
            }
        }

        PushdownBackend backend = new PushdownBackend();
        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                .projectId("ddb-page")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .backend(backend)
                .build()) {
            for (int i = 0; i < 50; i++) {
                String sk = String.format("%03d", i);
                String status = (i == 2 || i == 3 || i == 5 || i == 49) ? "keep" : "skip";
                client.putItem("Events", Map.of(
                        "PK", DynamoAttributeValue.fromS("U1"),
                        "SK", DynamoAttributeValue.fromS(sk),
                        "status", DynamoAttributeValue.fromS(status)));
            }
            for (int i = 0; i < 2; i++) {
                client.putItem("Events", Map.of(
                        "PK", DynamoAttributeValue.fromS("U2"),
                        "SK", DynamoAttributeValue.fromS(String.format("%03d", i)),
                        "status", DynamoAttributeValue.fromS("keep")));
            }

            backend.docsRead = 0;
            DynamoDbBridgeClient.QueryResult p1 = client.queryPage(
                    "Events",
                    "PK = :pk",
                    "#s = :keep",
                    null,
                    Map.of("#s", "status"),
                    Map.of(":pk", DynamoAttributeValue.fromS("U1"), ":keep", DynamoAttributeValue.fromS("keep")),
                    null,
                    null,
                    null,
                    2,
                    true,
                    null);
            assertEquals(0, p1.count());
            assertTrue(p1.items().isEmpty());
            assertEquals(2, p1.scannedCount());
            assertNotNull(p1.lastEvaluatedKey());
            assertEquals("U1", p1.lastEvaluatedKey().get("PK").s());
            assertEquals("001", p1.lastEvaluatedKey().get("SK").s());
            assertEquals(3, backend.docsRead);

            List<String> seenSks = new ArrayList<>();
            Map<String, DynamoAttributeValue> esk = p1.lastEvaluatedKey();
            while (esk != null) {
                DynamoDbBridgeClient.QueryResult r = client.queryPage(
                        "Events",
                        "PK = :pk",
                        "#s = :keep",
                        null,
                        Map.of("#s", "status"),
                        Map.of(":pk", DynamoAttributeValue.fromS("U1"), ":keep", DynamoAttributeValue.fromS("keep")),
                        null,
                        null,
                        esk,
                        2,
                        true,
                        null);
                for (Map<String, DynamoAttributeValue> it : r.items()) {
                    seenSks.add(it.get("SK").s());
                }
                esk = r.lastEvaluatedKey();
            }
            assertEquals(List.of("002", "003", "005", "049"), seenSks);

            List<String> revSks = new ArrayList<>();
            esk = null;
            while (true) {
                DynamoDbBridgeClient.QueryResult r = client.queryPage(
                        "Events",
                        "PK = :pk",
                        "#s = :keep",
                        null,
                        Map.of("#s", "status"),
                        Map.of(":pk", DynamoAttributeValue.fromS("U1"), ":keep", DynamoAttributeValue.fromS("keep")),
                        null,
                        null,
                        esk,
                        5,
                        false,
                        null);
                for (Map<String, DynamoAttributeValue> it : r.items()) {
                    revSks.add(it.get("SK").s());
                }
                esk = r.lastEvaluatedKey();
                if (esk == null) break;
            }
            assertEquals(List.of("049", "005", "003", "002"), revSks);

            backend.docsRead = 0;
            DynamoDbBridgeClient.QueryResult sp1 = client.scanPage(
                    "Events",
                    "#s = :keep",
                    null,
                    Map.of("#s", "status"),
                    Map.of(":keep", DynamoAttributeValue.fromS("keep")),
                    null,
                    null,
                    null,
                    2,
                    null);
            assertEquals(0, sp1.count());
            assertEquals(2, sp1.scannedCount());
            assertEquals("001", sp1.lastEvaluatedKey().get("SK").s());
            assertEquals(3, backend.docsRead);

            // scan(...) convenience wrappers
            List<Map<String, DynamoAttributeValue>> allScanned = client.scan("Events");
            assertEquals(52, allScanned.size());
            List<Map<String, DynamoAttributeValue>> keepScanned = client.scan(
                    "Events",
                    "#s = :keep",
                    Map.of("#s", "status"),
                    Map.of(":keep", DynamoAttributeValue.fromS("keep")),
                    null,
                    null);
            assertEquals(6, keepScanned.size());

            // scanPage with indexName + exclusiveStartKey uses shadow-index cursor
            Map<String, Object> idxTableSchema = Map.of(
                    "name", "IndexedEvents",
                    "pk", Map.of("name", "PK", "type", "S"),
                    "sk", Map.of("name", "SK", "type", "S"),
                    "gsis", Map.of(
                            "gsi_cat", Map.of(
                                    "name", "gsi_cat",
                                    "isGsi", true,
                                    "projectionType", "ALL",
                                    "pk", Map.of("name", "cat", "type", "S"),
                                    "sk", Map.of("name", "seq", "type", "N"))));
            client.setTableSchema("IndexedEvents", idxTableSchema);
            for (int i = 1; i <= 5; i++) {
                client.putItem("IndexedEvents", Map.of(
                        "PK", DynamoAttributeValue.fromS("P" + i),
                        "SK", DynamoAttributeValue.fromS("S" + i),
                        "cat", DynamoAttributeValue.fromS(i <= 3 ? "A" : "B"),
                        "seq", DynamoAttributeValue.fromN(String.valueOf(i * 10))));
            }
            List<String> gsiScanSeqs = new ArrayList<>();
            Map<String, DynamoAttributeValue> gsiCursor = null;
            do {
                DynamoDbBridgeClient.QueryResult page = client.scanPage(
                        "IndexedEvents", null, null, Map.of(), Map.of(), null, "gsi_cat", gsiCursor, 2, null);
                for (Map<String, DynamoAttributeValue> it : page.items()) {
                    gsiScanSeqs.add(it.get("seq").n());
                }
                gsiCursor = page.lastEvaluatedKey();
            } while (gsiCursor != null);
            assertEquals(List.of("10", "20", "30", "40", "50"), gsiScanSeqs);

            String prev = System.getProperty("bridge.max.residual.scan.docs");
            System.setProperty("bridge.max.residual.scan.docs", "5");
            try {
                backend.docsRead = 0;
                assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                        client.scanPage("Events", null, null, Map.of(), Map.of(), null, null, null, null, null));
                assertEquals(6, backend.docsRead);
            } finally {
                if (prev == null) System.clearProperty("bridge.max.residual.scan.docs");
                else System.setProperty("bridge.max.residual.scan.docs", prev);
            }
        }
    }
}

package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.*;

import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.Test;

final class DynamoDbUpdateItemTest {
    private static final class MapBackend implements DynamoDbBridgeClient.DocumentStoreBackend {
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

        @Override
        public DynamoDbBridgeClient.ScanRangeResult scanRange(
                String collection, BatchCodec.KeyRange kr, int maxReadDocs) {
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
            Comparator<DynamoDbBridgeClient.DocumentEntry> cmp =
                    Comparator.comparing(DynamoDbBridgeClient.DocumentEntry::id);
            if (kr != null && kr.descending()) {
                cmp = cmp.reversed();
            }
            out.sort(cmp);
            boolean hasMore = false;
            if (maxReadDocs > 0 && out.size() > maxReadDocs) {
                hasMore = true;
                out = new ArrayList<>(out.subList(0, maxReadDocs));
            }
            return new DynamoDbBridgeClient.ScanRangeResult(out, hasMore);
        }
    }

    @Test
    void updateItemClausesFunctionsDecimalArithmeticSetsAndReturnValuesAcrossModes() {
        for (SchemaMode mode : List.of(SchemaMode.BILINGUAL_NATIVE, SchemaMode.STRICT_ENVELOPE)) {
            MapBackend backend = new MapBackend();
            try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                    .projectId("ddb-upd-test")
                    .schemaMode(mode)
                    .backend(backend)
                    .build()) {
                Map<String, DynamoAttributeValue> key = Map.of(
                        "PK", DynamoAttributeValue.fromS("U1"),
                        "SK", DynamoAttributeValue.fromS("PROFILE"));

                // Upsert on missing item with NONE ReturnValues
                Map<String, DynamoAttributeValue> noneRet = client.updateItem(
                        "Users",
                        key,
                        "SET #n = if_not_exists(#n, :name), tags = :tags, #it = :items, "
                                + "nested = :nested, price = :p1 + :p2 "
                                + "ADD credits :c, nsVals :ns, bsVals :bs",
                        Map.of("#n", "name", "#it", "items"),
                        Map.of(
                                ":name", DynamoAttributeValue.fromS("Alice"),
                                ":tags", DynamoAttributeValue.fromSs(List.of("alpha", "beta")),
                                ":items", DynamoAttributeValue.fromL(List.of(DynamoAttributeValue.fromS("x"))),
                                ":nested", DynamoAttributeValue.fromM(Map.of(
                                        "tier", DynamoAttributeValue.fromS("silver"),
                                        "scratch", DynamoAttributeValue.fromS("drop-me"))),
                                ":p1", DynamoAttributeValue.fromN("10.25"),
                                ":p2", DynamoAttributeValue.fromN("2.50"),
                                ":c", DynamoAttributeValue.fromN("5"),
                                ":ns", DynamoAttributeValue.fromNs(List.of("1", "1.0", "2")),
                                ":bs", DynamoAttributeValue.fromBs(List.of(
                                        "a".getBytes(StandardCharsets.UTF_8),
                                        "b".getBytes(StandardCharsets.UTF_8)))));
                assertNull(noneRet);

                // UPDATED_NEW & multi-clause update (SET arithmetic/list_append/nested, REMOVE, ADD, DELETE)
                Map<String, DynamoAttributeValue> updNew = client.updateItem(
                        "Users",
                        key,
                        "SET nested.tier = :gold, #it = list_append(#it, :more), "
                                + "price = price - :disc "
                                + "REMOVE nested.scratch "
                                + "ADD credits :c2, tags :newTag, nsVals :ns2 "
                                + "DELETE bsVals :delBs",
                        null,
                        Map.of("#it", "items"),
                        Map.of(
                                ":gold", DynamoAttributeValue.fromS("gold"),
                                ":more", DynamoAttributeValue.fromL(List.of(DynamoAttributeValue.fromS("y"))),
                                ":disc", DynamoAttributeValue.fromN("0.75"),
                                ":c2", DynamoAttributeValue.fromN("3"),
                                ":newTag", DynamoAttributeValue.fromSs(List.of("beta", "gamma")),
                                ":ns2", DynamoAttributeValue.fromNs(List.of("2.0", "3")),
                                ":delBs", DynamoAttributeValue.fromBs(List.of(
                                        "a".getBytes(StandardCharsets.UTF_8),
                                        "b".getBytes(StandardCharsets.UTF_8)))),
                        "UPDATED_NEW");
                assertNotNull(updNew);
                assertFalse(updNew.containsKey("PK"));
                assertFalse(updNew.containsKey("name"));
                assertEquals("gold", updNew.get("nested").m().get("tier").s());
                assertFalse(updNew.get("nested").m().containsKey("scratch"));
                assertEquals(List.of("x", "y"),
                        updNew.get("items").l().stream().map(DynamoAttributeValue::s).toList());
                assertEquals("12", updNew.get("price").n());
                assertEquals("8", updNew.get("credits").n());
                assertEquals(List.of("alpha", "beta", "gamma"), updNew.get("tags").ss());
                assertEquals(Set.of("1", "2", "3"), new LinkedHashSet<>(updNew.get("nsVals").ns()));
                assertFalse(updNew.containsKey("bsVals"), "DELETE removing all elements must delete attribute");

                // OOB list index append
                Map<String, DynamoAttributeValue> oobRet = client.updateItem(
                        "Users",
                        key,
                        "SET #it[999] = :tail",
                        null,
                        Map.of("#it", "items"),
                        Map.of(":tail", DynamoAttributeValue.fromS("z")),
                        "UPDATED_NEW");
                assertEquals(List.of("x", "y", "z"),
                        oobRet.get("items").l().stream().map(DynamoAttributeValue::s).toList());

                // UPDATED_OLD & ALL_OLD & ALL_NEW
                Map<String, DynamoAttributeValue> updOld = client.updateItem(
                        "Users",
                        key,
                        "DELETE nsVals :rmNs REMOVE #it[1]",
                        null,
                        Map.of("#it", "items"),
                        Map.of(":rmNs", DynamoAttributeValue.fromNs(List.of("1.0", "3.00"))),
                        "UPDATED_OLD");
                assertNotNull(updOld);
                assertEquals(Set.of("nsVals", "items"), updOld.keySet());
                assertEquals(3, updOld.get("items").l().size());

                Map<String, DynamoAttributeValue> allOld = client.updateItem(
                        "Users",
                        key,
                        "SET #n = :n2",
                        null,
                        Map.of("#n", "name"),
                        Map.of(":n2", DynamoAttributeValue.fromS("Alice2")),
                        "ALL_OLD");
                assertNotNull(allOld);
                assertEquals("Alice", allOld.get("name").s());
                assertEquals(List.of("2"), allOld.get("nsVals").ns());
                assertEquals(List.of("x", "z"),
                        allOld.get("items").l().stream().map(DynamoAttributeValue::s).toList());

                Map<String, DynamoAttributeValue> allNew = client.updateItem(
                        "Users",
                        key,
                        "SET #n = :n3",
                        null,
                        Map.of("#n", "name"),
                        Map.of(":n3", DynamoAttributeValue.fromS("Alice3")),
                        "ALL_NEW");
                assertNotNull(allNew);
                assertEquals("Alice3", allNew.get("name").s());
                assertEquals("8", allNew.get("credits").n());
            }
        }
    }

    @Test
    void updateItemValidationKeyMutationConditionAndSizeLimit() {
        MapBackend backend = new MapBackend();
        Map<String, Object> customSchema = Map.of(
                "name", "Accounts",
                "pk", Map.of("name", "accountId", "type", "S"),
                "sk", Map.of("name", "region", "type", "S"));
        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                .projectId("ddb-upd-val")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .strictItemLimit(true)
                .tableSchema("Accounts", customSchema)
                .backend(backend)
                .build()) {
            Map<String, DynamoAttributeValue> key = Map.of(
                    "accountId", DynamoAttributeValue.fromS("acct-1"),
                    "region", DynamoAttributeValue.fromS("us-east-1"));
            client.putItem("Accounts", Map.of(
                    "accountId", DynamoAttributeValue.fromS("acct-1"),
                    "region", DynamoAttributeValue.fromS("us-east-1"),
                    "balance", DynamoAttributeValue.fromN("100"),
                    "tags", DynamoAttributeValue.fromSs(List.of("vip"))));

            // Primary key mutations rejected across all 4 clauses
            for (String expr : List.of(
                    "SET accountId = :v",
                    "SET region = :v",
                    "REMOVE accountId",
                    "ADD accountId :v",
                    "DELETE region :v")) {
                Map<String, DynamoAttributeValue> vals = expr.contains(":v")
                        ? Map.of(":v", DynamoAttributeValue.fromS("x"))
                        : Map.of();
                assertThrows(DynamoDbBridgeException.ValidationException.class,
                        () -> client.updateItem("Accounts", key, expr, Map.of(), vals),
                        expr);
            }

            // Invalid ReturnValues, duplicate sections, reserved keywords, overlaps, unused aliases, type mismatches
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "SET balance = :b", null,
                            Map.of(), Map.of(":b", DynamoAttributeValue.fromN("1")), "INVALID_RV"));
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "SET balance = :a SET note = :b", Map.of(),
                            Map.of(":a", DynamoAttributeValue.fromN("1"), ":b", DynamoAttributeValue.fromS("x"))));
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "SET status = :s", Map.of(),
                            Map.of(":s", DynamoAttributeValue.fromS("ok"))));
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "SET m.a = :x, m = :y", Map.of(),
                            Map.of(":x", DynamoAttributeValue.fromS("1"), ":y", DynamoAttributeValue.fromM(Map.of()))));
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "SET note = :v", Map.of("#unused", "u"),
                            Map.of(":v", DynamoAttributeValue.fromS("ok"))));
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "ADD balance :s", Map.of(),
                            Map.of(":s", DynamoAttributeValue.fromS("not-a-num"))));
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "DELETE tags :ns", Map.of(),
                            Map.of(":ns", DynamoAttributeValue.fromNs(List.of("1")))));

            // Condition-only & update-only alias splitting + rollback on failed condition
            Map<String, DynamoAttributeValue> condOk = client.updateItem(
                    "Accounts",
                    key,
                    "SET #note = :newNote",
                    "#bal = :expectedBal",
                    Map.of("#note", "note", "#bal", "balance"),
                    Map.of(
                            ":newNote", DynamoAttributeValue.fromS("verified"),
                            ":expectedBal", DynamoAttributeValue.fromN("100")),
                    "ALL_NEW");
            assertEquals("verified", condOk.get("note").s());

            DynamoDbBridgeException.ConditionalCheckFailedException ccf = assertThrows(
                    DynamoDbBridgeException.ConditionalCheckFailedException.class,
                    () -> client.updateItem(
                            "Accounts",
                            key,
                            "SET #note = :badNote",
                            "#bal = :wrongBal",
                            Map.of("#note", "note", "#bal", "balance"),
                            Map.of(
                                    ":badNote", DynamoAttributeValue.fromS("mutated"),
                                    ":wrongBal", DynamoAttributeValue.fromN("999")),
                            "ALL_NEW"));
            assertNotNull(ccf.item());
            assertEquals("verified", ccf.item().get("note").s());
            assertEquals("verified", client.getItem("Accounts", key).get("note").s());

            // strictItemLimit rejects > 400KB item produced by updateItem
            String huge = "x".repeat(410 * 1024);
            assertThrows(DynamoDbBridgeException.ValidationException.class, () ->
                    client.updateItem("Accounts", key, "SET payload = :p", Map.of(),
                            Map.of(":p", DynamoAttributeValue.fromS(huge))));
            assertFalse(client.getItem("Accounts", key).containsKey("payload"));
        }
    }

    @Test
    void sparseGsiAndLsiShadowIndexMaintenanceAcrossCrudUpdateAndTransactWritePuts() {
        MapBackend backend = new MapBackend();
        Map<String, Object> ordersSchema = Map.of(
                "name", "Orders",
                "pk", Map.of("name", "PK", "type", "S"),
                "sk", Map.of("name", "SK", "type", "S"),
                "gsis", Map.of(
                        "gsi_status", Map.of(
                                "name", "gsi_status",
                                "isGsi", true,
                                "projectionType", "INCLUDE",
                                "nonKeyAttributes", List.of("total"),
                                "pk", Map.of("name", "status", "type", "S"),
                                "sk", Map.of("name", "priority", "type", "N"))),
                "lsis", Map.of(
                        "lsi_created", Map.of(
                                "name", "lsi_created",
                                "isGsi", false,
                                "projectionType", "KEYS_ONLY",
                                "pk", Map.of("name", "PK", "type", "S"),
                                "sk", Map.of("name", "createdAt", "type", "S"))));

        try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder()
                .projectId("ddb-idx-sync")
                .schemaMode(SchemaMode.BILINGUAL_NATIVE)
                .tableSchema("Orders", ordersSchema)
                .backend(backend)
                .build()) {
            // 1. putItem inserts base doc + both GSI & LSI shadow docs
            client.putItem("Orders", Map.of(
                    "PK", DynamoAttributeValue.fromS("C1"),
                    "SK", DynamoAttributeValue.fromS("O1"),
                    "status", DynamoAttributeValue.fromS("OPEN"),
                    "priority", DynamoAttributeValue.fromN("10"),
                    "createdAt", DynamoAttributeValue.fromS("2026-01-01"),
                    "total", DynamoAttributeValue.fromN("99.5"),
                    "secretNote", DynamoAttributeValue.fromS("excluded-from-include")));

            assertEquals(1, backend.cols.get("__idx__Orders__gsi_status").size());
            assertEquals(1, backend.cols.get("__idx__Orders__lsi_created").size());

            // Verify INCLUDE projection excludes secretNote, while KEYS_ONLY excludes total & secretNote
            List<Map<String, DynamoAttributeValue>> gsiOpen = client.queryItems(
                    "Orders", "#st = :s", null, Map.of("#st", "status"),
                    Map.of(":s", DynamoAttributeValue.fromS("OPEN")), null, "gsi_status");
            assertEquals(1, gsiOpen.size());
            assertEquals("99.5", gsiOpen.get(0).get("total").n());
            assertFalse(gsiOpen.get(0).containsKey("secretNote"));

            List<Map<String, DynamoAttributeValue>> lsiRows = client.queryItems(
                    "Orders", "PK = :pk AND createdAt >= :d", null, Map.of(),
                    Map.of(
                            ":pk", DynamoAttributeValue.fromS("C1"),
                            ":d", DynamoAttributeValue.fromS("2026-01-01")),
                    null,
                    "lsi_created");
            assertEquals(1, lsiRows.size());
            assertFalse(lsiRows.get(0).containsKey("total"));

            // 2. updateItem moving GSI key deletes stale GSI entry and writes new GSI entry
            client.updateItem(
                    "Orders",
                    Map.of("PK", DynamoAttributeValue.fromS("C1"), "SK", DynamoAttributeValue.fromS("O1")),
                    "SET #s = :shipped, priority = :p",
                    Map.of("#s", "status"),
                    Map.of(
                            ":shipped", DynamoAttributeValue.fromS("SHIPPED"),
                            ":p", DynamoAttributeValue.fromN("20")));

            assertEquals(1, backend.cols.get("__idx__Orders__gsi_status").size());
            assertTrue(client.queryItems(
                    "Orders", "#st = :s", null, Map.of("#st", "status"),
                    Map.of(":s", DynamoAttributeValue.fromS("OPEN")), null, "gsi_status").isEmpty());
            assertEquals(1, client.queryItems(
                    "Orders", "#st = :s", null, Map.of("#st", "status"),
                    Map.of(":s", DynamoAttributeValue.fromS("SHIPPED")), null, "gsi_status").size());

            // 3. updateItem removing GSI key omits item from sparse GSI while keeping LSI
            client.updateItem(
                    "Orders",
                    Map.of("PK", DynamoAttributeValue.fromS("C1"), "SK", DynamoAttributeValue.fromS("O1")),
                    "REMOVE priority");
            assertTrue(backend.cols.get("__idx__Orders__gsi_status").isEmpty());
            assertEquals(1, backend.cols.get("__idx__Orders__lsi_created").size());

            // 4. transactWritePuts syncs shadow indexes too
            client.transactWritePuts(List.of(
                    new DynamoDbBridgeClient.TransactPut(
                            "Orders",
                            Map.of(
                                    "PK", DynamoAttributeValue.fromS("C1"),
                                    "SK", DynamoAttributeValue.fromS("O2"),
                                    "status", DynamoAttributeValue.fromS("OPEN"),
                                    "priority", DynamoAttributeValue.fromN("5"),
                                    "createdAt", DynamoAttributeValue.fromS("2026-01-02")),
                            "attribute_not_exists(PK)")),
                    null);
            assertEquals(1, backend.cols.get("__idx__Orders__gsi_status").size());
            assertEquals(2, backend.cols.get("__idx__Orders__lsi_created").size());

            // 5. deleteItem removes shadow index docs too
            client.deleteItem(
                    "Orders",
                    Map.of("PK", DynamoAttributeValue.fromS("C1"), "SK", DynamoAttributeValue.fromS("O2")));
            assertTrue(backend.cols.get("__idx__Orders__gsi_status").isEmpty());
            assertEquals(1, backend.cols.get("__idx__Orders__lsi_created").size());
        }
    }
}

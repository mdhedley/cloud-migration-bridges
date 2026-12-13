package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class GoldenVectorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HexFormat HEX = HexFormat.of();

    private static JsonNode loadVectors() throws IOException {
        Path cur = Path.of("").toAbsolutePath();
        for (int i = 0; i < 10; i++) {
            Path candidate = cur.resolve("conformance/vectors/tier-a/azure-servicebus-queues.golden.json");
            if (Files.isRegularFile(candidate)) {
                return MAPPER.readTree(candidate.toFile());
            }
            cur = cur.getParent();
            if (cur == null) {
                break;
            }
        }
        throw new IOException("azure-servicebus-queues.golden.json not found");
    }

    private static Object jsonScalar(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isBoolean()) {
            return node.asBoolean();
        }
        if (node.isIntegralNumber()) {
            return node.asLong();
        }
        if (node.isFloatingPointNumber()) {
            return node.asDouble();
        }
        return node.asText();
    }

    private static Map<String, Object> toMessageMap(JsonNode msgNode) {
        Map<String, Object> msg = new LinkedHashMap<>();
        msgNode.properties().forEach(e -> {
            if ("appProperties".equals(e.getKey())) {
                Map<String, Object> ap = new LinkedHashMap<>();
                e.getValue().properties().forEach(ae -> ap.put(ae.getKey(), jsonScalar(ae.getValue())));
                msg.put("appProperties", ap);
            } else {
                msg.put(e.getKey(), jsonScalar(e.getValue()));
            }
        });
        return msg;
    }

    @Test
    void tierAGoldenVectors() throws Exception {
        JsonNode vec = loadVectors();
        assertEquals("tier-a.vectors.v1", vec.get("schemaVersion").asText());
        assertEquals("azure-servicebus-queues", vec.get("bridgeId").asText());

        JsonNode guidNode = vec.get("dotnetGuid");
        for (JsonNode c : guidNode.get("roundTrip")) {
            String name = c.get("name").asText();
            UUID uuid = UUID.fromString(c.get("uuid").asText());
            byte[] bytes = DotNetGuid.toBytes(uuid);
            assertEquals(c.get("expectedHex").asText(), HEX.formatHex(bytes), name);
            assertEquals(uuid, DotNetGuid.fromBytes(bytes), name);
        }
        for (JsonNode c : guidNode.get("invalidBytesHex")) {
            byte[] bad = HEX.parseHex(c.get("hex").asText());
            assertThrows(IllegalArgumentException.class, () -> DotNetGuid.fromBytes(bad), c.get("name").asText());
        }

        JsonNode sqlFilter = vec.get("sqlFilter");
        Map<String, Object> filterMsg = toMessageMap(sqlFilter.get("message"));
        for (JsonNode c : sqlFilter.get("cases")) {
            assertEquals(
                    c.get("expected").asBoolean(),
                    ServiceBusRuleEvaluator.matchesSqlFilter(c.get("expr").asText(), filterMsg),
                    c.get("name").asText());
        }

        for (JsonNode c : vec.get("sqlAction").get("cases")) {
            String name = c.get("name").asText();
            String action = c.get("action").asText();
            Map<String, Object> msg = toMessageMap(c.get("message"));
            if (c.get("expectError").asBoolean()) {
                assertThrows(
                        ServiceBusBridgeException.InvalidArgumentException.class,
                        () -> ServiceBusRuleEvaluator.applyRuleAction(action, msg),
                        name);
                continue;
            }
            Map<String, Object> updated = ServiceBusRuleEvaluator.applyRuleAction(action, msg);
            @SuppressWarnings("unchecked")
            Map<String, Object> ap = (Map<String, Object>) updated.get("appProperties");
            c.get("expectedAppProperties").properties().forEach(e -> {
                assertEquals(jsonScalar(e.getValue()), ap.get(e.getKey()), name + ":" + e.getKey());
            });
            if (c.has("removedKeys")) {
                for (JsonNode rk : c.get("removedKeys")) {
                    assertFalse(ap.containsKey(rk.asText()), name + ":removed:" + rk.asText());
                }
            }
            if (c.has("expectedSubject")) {
                Object subj = updated.get("subject");
                if (subj == null && updated.get("properties") instanceof Map<?, ?> props) {
                    subj = props.get("Subject");
                }
                assertEquals(c.get("expectedSubject").asText(), subj, name);
            }
        }

        for (JsonNode c : vec.get("reservedApplicationProperties")) {
            assertEquals(
                    c.get("isReserved").asBoolean(),
                    GcpServiceBusClient.isReservedApplicationProperty(c.get("key").asText()),
                    c.get("name").asText());
        }
    }
}

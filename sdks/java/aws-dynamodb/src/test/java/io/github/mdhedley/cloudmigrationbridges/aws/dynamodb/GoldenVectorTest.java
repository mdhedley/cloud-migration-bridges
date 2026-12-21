package io.github.mdhedley.cloudmigrationbridges.aws.dynamodb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class GoldenVectorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Map<String, Object>>> WIRE_ITEM_TYPE = new TypeReference<>() {};
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private static JsonNode loadVectors() throws IOException {
        Path cur = Path.of("").toAbsolutePath();
        for (int i = 0; i < 10; i++) {
            Path candidate = cur.resolve("conformance/vectors/tier-a/aws-dynamodb.golden.json");
            if (Files.isRegularFile(candidate)) {
                return MAPPER.readTree(candidate.toFile());
            }
            cur = cur.getParent();
            if (cur == null) {
                break;
            }
        }
        throw new IOException("aws-dynamodb.golden.json not found");
    }

    private static Map<String, DynamoAttributeValue> parseItem(JsonNode itemNode) throws IOException {
        Map<String, Map<String, Object>> raw = MAPPER.convertValue(itemNode, WIRE_ITEM_TYPE);
        Map<String, DynamoAttributeValue> out = new LinkedHashMap<>();
        raw.forEach((k, v) -> out.put(k, DynamoAttributeValue.fromWireMap(v)));
        return out;
    }

    @Test
    void tierAGoldenVectors() throws Exception {
        JsonNode vec = loadVectors();
        assertEquals("tier-a.vectors.v1", vec.get("schemaVersion").asText());
        assertEquals("aws-dynamodb", vec.get("bridgeId").asText());

        for (JsonNode c : vec.get("docKeyEncoding")) {
            String name = c.get("name").asText();
            String input = c.get("input").asText();
            assertEquals(c.get("isPlainSafe").asBoolean(), DynamoDbCodec.isPlainSafeKey(input), name);
            assertEquals(c.get("expectedDocKey").asText(), DynamoDbCodec.encodeDocKeyComponent(input), name);
            assertEquals(c.get("expectedOrderedKey").asText(), DynamoDbCodec.encodeOrderedStringKey(input), name);
        }

        for (JsonNode c : vec.get("encodeElen")) {
            String name = c.get("name").asText();
            String input = c.get("input").asText();
            if (c.get("expectError").asBoolean()) {
                assertThrows(DynamoDbBridgeException.ValidationException.class, () -> DynamoDbCodec.encodeElen(input), name);
            } else {
                assertEquals(c.get("expected").asText(), DynamoDbCodec.encodeElen(input), name);
            }
        }

        JsonNode rt = vec.get("itemBilingualRoundTrip");
        Map<String, DynamoAttributeValue> item = parseItem(rt.get("item"));
        DynamoDbCodec.validateItemSize(item, true);
        for (JsonNode modeNode : rt.get("modes")) {
            String modeName = modeNode.asText();
            SchemaMode mode = SchemaMode.valueOf(modeName);
            Map<String, Object> fields = DynamoDbCodec.itemToDocumentFields(item, mode, true);
            Map<String, DynamoAttributeValue> restored = DynamoDbCodec.documentFieldsToItem(fields);
            assertEquals(item, restored, modeName);
        }

        for (JsonNode c : rt.get("invalidItems")) {
            Map<String, DynamoAttributeValue> badItem = parseItem(c.get("item"));
            assertThrows(
                    DynamoDbBridgeException.ValidationException.class,
                    () -> DynamoDbCodec.validateItemSize(badItem, true),
                    c.get("name").asText());
        }

        for (JsonNode c : vec.get("staleMetaCases")) {
            String name = c.get("name").asText();
            Map<String, Object> fields = MAPPER.convertValue(c.get("fields"), MAP_TYPE);
            Map<String, DynamoAttributeValue> expected = parseItem(c.get("expectedItem"));
            assertEquals(expected, DynamoDbCodec.documentFieldsToItem(fields), name);
        }

        for (JsonNode c : vec.get("setDedupCases")) {
            String name = c.get("name").asText();
            Map<String, DynamoAttributeValue> inItem = parseItem(c.get("inputItem"));
            Map<String, DynamoAttributeValue> expected = parseItem(c.get("expectedItem"));
            Map<String, Object> fields = DynamoDbCodec.itemToDocumentFields(inItem, SchemaMode.BILINGUAL_NATIVE, true);
            assertEquals(expected, DynamoDbCodec.documentFieldsToItem(fields), name);
        }

        for (JsonNode c : vec.get("floatFormattingCases")) {
            String name = c.get("name").asText();
            double val = c.get("value").asDouble();
            String expected = c.get("expected").asText();
            assertEquals(expected, DynamoDbCodec.formatFloatGoG(val), name);
            Map<String, Object> f = new LinkedHashMap<>();
            f.put("v", val);
            assertEquals(DynamoAttributeValue.fromN(expected), DynamoDbCodec.documentFieldsToItem(f).get("v"), name);
        }

        Map<String, DynamoAttributeValue> fltItem = parseItem(vec.get("floatRoundTripItem"));
        Map<String, Object> fltFields = DynamoDbCodec.itemToDocumentFields(fltItem, SchemaMode.BILINGUAL_NATIVE, true);
        assertEquals(fltItem, DynamoDbCodec.documentFieldsToItem(fltFields), "floatRoundTripItem");

        for (JsonNode c : vec.get("metaPathEscapingCases")) {
            String name = c.get("name").asText();
            Map<String, DynamoAttributeValue> escItem = parseItem(c.get("item"));
            Map<String, Object> escFields = DynamoDbCodec.itemToDocumentFields(escItem, SchemaMode.BILINGUAL_NATIVE, true);
            Map<String, Object> expectedMeta = MAPPER.convertValue(c.get("expectedMeta"), MAP_TYPE);
            assertEquals(expectedMeta, escFields.get(DynamoDbCodec.DDB_META_FIELD), name + ":expectedMeta");
            assertEquals(escItem, DynamoDbCodec.documentFieldsToItem(escFields), name + ":roundTrip");
            if (c.has("stage1Fields")) {
                Map<String, Object> stage1Fields = MAPPER.convertValue(c.get("stage1Fields"), MAP_TYPE);
                assertEquals(escItem, DynamoDbCodec.documentFieldsToItem(stage1Fields), name + ":stage1Fields");
            }
        }
    }
}

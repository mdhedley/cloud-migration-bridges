package io.github.mdhedley.cloudmigrationbridges.azure.cosmos;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;

final class GoldenVectorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode loadVectors() throws IOException {
        Path cur = Path.of("").toAbsolutePath();
        for (int i = 0; i < 10; i++) {
            Path candidate = cur.resolve("conformance/vectors/tier-a/azure-cosmos-nosql.golden.json");
            if (Files.isRegularFile(candidate)) {
                return MAPPER.readTree(candidate.toFile());
            }
            cur = cur.getParent();
            if (cur == null) {
                break;
            }
        }
        throw new IOException("azure-cosmos-nosql.golden.json not found");
    }

    @Test
    void tierAGoldenVectors() throws Exception {
        JsonNode vec = loadVectors();
        assertEquals("tier-a.vectors.v1", vec.get("schemaVersion").asText());
        assertEquals("azure-cosmos-nosql", vec.get("bridgeId").asText());

        for (JsonNode c : vec.get("docKeyEncoding")) {
            String name = c.get("name").asText();
            String pk = c.get("partitionKey").asText();
            String itemId = c.get("itemId").asText();
            assertEquals(c.get("pkIsPlainSafe").asBoolean(), CosmosCodec.isPlainSafeKey(pk), name);
            assertEquals(c.get("pkDocKey").asText(), CosmosCodec.encodeDocKeyComponent(pk), name);
            assertEquals(c.get("pkOrderedKey").asText(), CosmosCodec.encodeOrderedStringKey(pk), name);
            assertEquals(c.get("expectedCosmosDocId").asText(), CosmosCodec.cosmosDocId(pk, itemId), name);
        }

        JsonNode etagNode = vec.get("etag");
        for (JsonNode c : etagNode.get("roundTrip")) {
            String name = c.get("name").asText();
            long tsNs = c.get("tsNs").asLong();
            String etag = CosmosCodec.formatCosmosEtag(tsNs);
            assertEquals(c.get("expectedEtag").asText(), etag, name);
            assertEquals(tsNs, CosmosCodec.parseCosmosEtag(etag), name);
            assertEquals(tsNs, CosmosCodec.parseCosmosEtag(c.get("weakEtag").asText()), name);
        }

        for (JsonNode c : etagNode.get("invalid")) {
            String name = c.get("name").asText();
            String input = c.get("input").asText();
            assertThrows(CosmosBridgeException.PreconditionFailedException.class, () -> CosmosCodec.parseCosmosEtag(input), name);
        }

        for (JsonNode c : vec.get("deterministicRid")) {
            String rid = CosmosCodec.deterministicRid(
                    "doc",
                    c.get("databaseId").asText(),
                    c.get("containerId").asText(),
                    c.get("docId").asText());
            assertEquals(c.get("expectedStage1Rid").asText(), rid, c.get("name").asText());
            assertEquals(24, rid.length(), c.get("name").asText());
        }

        for (JsonNode c : vec.get("deterministicRidHierarchy")) {
            JsonNode partsNode = c.get("parts");
            String[] parts = new String[partsNode.size()];
            for (int i = 0; i < partsNode.size(); i++) {
                parts[i] = partsNode.get(i).asText();
            }
            assertEquals(c.get("expectedRid").asText(), CosmosCodec.deterministicRid(parts), c.get("name").asText());
        }
    }
}

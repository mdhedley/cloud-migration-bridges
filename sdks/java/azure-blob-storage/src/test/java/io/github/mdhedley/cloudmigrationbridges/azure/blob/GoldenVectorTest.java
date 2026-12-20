package io.github.mdhedley.cloudmigrationbridges.azure.blob;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import org.junit.jupiter.api.Test;

final class GoldenVectorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode loadVectors() throws IOException {
        Path cur = Path.of("").toAbsolutePath();
        for (int i = 0; i < 10; i++) {
            Path candidate = cur.resolve("conformance/vectors/tier-a/azure-blob-storage.golden.json");
            if (Files.isRegularFile(candidate)) {
                return MAPPER.readTree(candidate.toFile());
            }
            cur = cur.getParent();
            if (cur == null) {
                break;
            }
        }
        throw new IOException("azure-blob-storage.golden.json not found");
    }

    @Test
    void tierAGoldenVectors() throws Exception {
        JsonNode vec = loadVectors();
        assertEquals("tier-a.vectors.v1", vec.get("schemaVersion").asText());
        assertEquals("azure-blob-storage", vec.get("bridgeId").asText());

        for (JsonNode c : vec.get("crc64NvmeAzure")) {
            byte[] raw = Base64.getDecoder().decode(c.get("inputBase64").asText());
            assertEquals(c.get("expected").asText(), BlobBridgeChecksums.crc64NvmeAzureBase64(raw), c.get("name").asText());
        }

        for (JsonNode c : vec.get("md5Base64")) {
            byte[] raw = Base64.getDecoder().decode(c.get("inputBase64").asText());
            assertEquals(c.get("expected").asText(), BlobBridgeChecksums.md5Base64(raw), c.get("name").asText());
        }

        try (BlobServiceBridgeClient client = BlobServiceBridgeClient.builder().host("http://127.0.0.1:1").build()) {
            for (JsonNode c : vec.get("pageRangeValidation")) {
                long offset = c.get("offset").asLong();
                long length = c.get("length").asLong();
                String name = c.get("name").asText();
                if (c.get("expectError").asBoolean()) {
                    assertThrows(IllegalArgumentException.class, () -> client.validatePageRange(offset, length), name);
                } else {
                    assertDoesNotThrow(() -> client.validatePageRange(offset, length), name);
                }
            }
        }

        for (JsonNode c : vec.get("rangeCrc64Validation")) {
            long length = c.get("length").asLong();
            String name = c.get("name").asText();
            if (c.get("expectError").asBoolean()) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> BlobBridgeChecksums.validateRangeCrc64Length(length),
                        name);
            } else {
                assertDoesNotThrow(() -> BlobBridgeChecksums.validateRangeCrc64Length(length), name);
            }
        }
    }
}

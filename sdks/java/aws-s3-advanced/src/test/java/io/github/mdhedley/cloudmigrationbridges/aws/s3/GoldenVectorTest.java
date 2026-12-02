package io.github.mdhedley.cloudmigrationbridges.aws.s3;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class GoldenVectorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode loadVectors() throws IOException {
        Path cur = Path.of("").toAbsolutePath();
        for (int i = 0; i < 10; i++) {
            Path candidate = cur.resolve("conformance/vectors/tier-a/aws-s3-advanced.golden.json");
            if (Files.isRegularFile(candidate)) {
                return MAPPER.readTree(candidate.toFile());
            }
            cur = cur.getParent();
            if (cur == null) {
                break;
            }
        }
        throw new IOException("aws-s3-advanced.golden.json not found");
    }

    @Test
    void tierAGoldenVectors() throws Exception {
        JsonNode vec = loadVectors();
        assertEquals("tier-a.vectors.v1", vec.get("schemaVersion").asText());
        assertEquals("aws-s3-advanced", vec.get("bridgeId").asText());

        for (JsonNode c : vec.get("checksums")) {
            byte[] raw = Base64.getDecoder().decode(c.get("inputBase64").asText());
            String name = c.get("name").asText();
            assertEquals(c.get("crc32Base64").asText(), S3BridgeChecksums.crc32Base64(raw), name);
            assertEquals(c.get("crc32cBase64").asText(), S3BridgeChecksums.crc32cBase64(raw), name);
            assertEquals(c.get("crc64NvmeS3Base64").asText(), S3BridgeChecksums.crc64NvmeS3Base64(raw), name);
        }

        for (JsonNode c : vec.get("stripAwsChunkedEncoding")) {
            assertEquals(
                    c.get("expected").asText(),
                    S3BridgeChecksums.stripAwsChunkedEncoding(c.get("input").asText()),
                    c.get("name").asText());
        }

        for (JsonNode c : vec.get("decodeAwsChunked")) {
            byte[] raw = c.get("raw").asText().getBytes(StandardCharsets.UTF_8);
            String name = c.get("name").asText();
            if (c.get("expectError").asBoolean()) {
                assertThrows(IllegalArgumentException.class, () -> S3BridgeChecksums.decodeAwsChunked(raw), name);
            } else {
                S3BridgeChecksums.DecodedChunked res = S3BridgeChecksums.decodeAwsChunked(raw);
                assertEquals(c.get("expectedBody").asText(), new String(res.body(), StandardCharsets.UTF_8), name);
                Map<String, String> expectedTrailers = new LinkedHashMap<>();
                c.get("expectedTrailers").fields().forEachRemaining(e -> expectedTrailers.put(e.getKey(), e.getValue().asText()));
                assertEquals(expectedTrailers, res.trailers(), name);
            }
        }
    }
}

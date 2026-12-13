package io.github.mdhedley.cloudmigrationbridges.secretskms;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

final class GoldenVectorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static JsonNode loadVectors() throws IOException {
        Path cur = Path.of("").toAbsolutePath();
        for (int i = 0; i < 10; i++) {
            Path candidate = cur.resolve("conformance/vectors/tier-a/secrets-config-kms.golden.json");
            if (Files.isRegularFile(candidate)) {
                return MAPPER.readTree(candidate.toFile());
            }
            cur = cur.getParent();
            if (cur == null) {
                break;
            }
        }
        throw new IOException("secrets-config-kms.golden.json not found");
    }

    @Test
    void tierAGoldenVectors() throws Exception {
        JsonNode vec = loadVectors();
        assertEquals("tier-a.vectors.v1", vec.get("schemaVersion").asText());
        assertEquals("secrets-config-kms", vec.get("bridgeId").asText());

        for (JsonNode c : vec.get("normalizeSecretName")) {
            SecretsKmsCrypto.NormalizedName got = SecretsKmsCrypto.normalizeSecretName(c.get("raw").asText());
            String name = c.get("name").asText();
            assertEquals(c.get("expectedAwsName").asText(), got.awsName(), name);
            assertEquals(c.get("expectedGcpId").asText(), got.gcpId(), name);
        }

        for (JsonNode c : vec.get("canonicalAad")) {
            Map<String, String> ctx = new LinkedHashMap<>();
            c.get("context").properties().forEach(e -> ctx.put(e.getKey(), e.getValue().asText()));
            byte[] aad = SecretsKmsCrypto.canonicalAad(ctx);
            assertEquals(c.get("expected").asText(), new String(aad, StandardCharsets.UTF_8), c.get("name").asText());
        }

        for (JsonNode c : vec.get("gkmsEnvelope").get("valid")) {
            byte[] ct = Base64.getDecoder().decode(c.get("ciphertextBase64").asText());
            byte[] wrapped = SecretsKmsCrypto.wrapGkms(c.get("keyName").asText(), ct);
            String name = c.get("name").asText();
            assertEquals(c.get("expectedBlobBase64").asText(), Base64.getEncoder().encodeToString(wrapped), name);
            SecretsKmsCrypto.UnwrappedGkms unwrapped = SecretsKmsCrypto.unwrapGkms(wrapped);
            assertEquals(c.get("keyName").asText(), unwrapped.keyName(), name);
            assertArrayEquals(ct, unwrapped.ciphertext(), name);
        }

        for (JsonNode c : vec.get("gkmsEnvelope").get("invalid")) {
            byte[] blob = Base64.getDecoder().decode(c.get("blobBase64").asText());
            assertThrows(IllegalArgumentException.class, () -> SecretsKmsCrypto.unwrapGkms(blob), c.get("name").asText());
        }

        for (JsonNode c : vec.get("deleteSecretRecoveryWindow")) {
            String name = c.get("name").asText();
            boolean force = c.get("forceDelete").asBoolean();
            Integer window = c.get("recoveryWindowInDays").isNull() ? null : c.get("recoveryWindowInDays").asInt();
            if (c.get("expectError").asBoolean()) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> SecretsKmsCrypto.validateDeleteSecretWindow(force, window),
                        name);
            } else {
                assertEquals(
                        c.get("expectedDays").asInt(),
                        SecretsKmsCrypto.validateDeleteSecretWindow(force, window),
                        name);
            }
        }

        for (JsonNode c : vec.get("secretVersionResolution")) {
            String name = c.get("name").asText();
            String vid = c.get("versionId").asText();
            String stage = c.get("versionStage").asText();
            List<String> enabled = new ArrayList<>();
            for (JsonNode v : c.get("enabledVersions")) {
                enabled.add(v.asText());
            }
            if (c.get("expectError").asBoolean()) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> SecretsKmsCrypto.resolveSecretVersionRef(vid, stage, enabled),
                        name);
            } else {
                assertEquals(
                        c.get("expectedVersion").asText(),
                        SecretsKmsCrypto.resolveSecretVersionRef(vid, stage, enabled),
                        name);
            }
        }
    }
}

package io.github.mdhedley.cloudmigrationbridges.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Stage2ConfigTest {
    private static final class StubNativeClient {
        String ping() {
            return "ok";
        }
    }

    @Test
    void defaultsAndLoadersWork(@TempDir Path tempDir) throws Exception {
        Stage2SdkConfig defaults = Stage2SdkConfig.defaults();
        assertEquals("", defaults.bridgeSlug());
        assertEquals("us-central1", defaults.region());
        assertEquals("BILINGUAL_NATIVE", defaults.schemaMode());
        assertEquals("FEDERATED_PRINCIPAL", defaults.authMode());
        assertEquals("mutations_and_denials", defaults.auditProfile());
        assertEquals("bridge.audit.v1", defaults.auditSchemaVersion());
        assertEquals(365, defaults.immutableAuditRetentionDays());

        Path cfgPath = tempDir.resolve("stage2_sdk_config.json");
        Files.writeString(
                cfgPath,
                "{\"bridge_slug\":\"aws-eventbridge\",\"project_id\":\"file-proj\",\"region\":\"us-east1\","
                        + "\"schema_mode\":\"STRICT_ENVELOPE\",\"audit_log_raw_keys\":true,"
                        + "\"auto_provision_dev\":true,\"immutable_audit_retention_days\":730,"
                        + "\"direct_path_enabled\":true,\"gcp_resource_ids\":{\"bus\":\"events-bus\"},"
                        + "\"labels\":{\"env\":\"staging\"},\"extra\":{\"shards\":2}}");
        Stage2SdkConfig fromFile = Stage2SdkConfig.fromJsonFile(cfgPath);
        assertEquals("aws-eventbridge", fromFile.bridgeSlug());
        assertEquals("file-proj", fromFile.projectId());
        assertEquals("us-east1", fromFile.region());
        assertEquals("STRICT_ENVELOPE", fromFile.schemaMode());
        assertTrue(fromFile.auditLogRawKeys());
        assertTrue(fromFile.autoProvisionDev());
        assertEquals(730, fromFile.immutableAuditRetentionDays());
        assertTrue(fromFile.directPathEnabled());
        assertEquals("events-bus", fromFile.gcpResourceIds().get("bus"));
        assertEquals("staging", fromFile.labels().get("env"));
        assertEquals(2, fromFile.extra().get("shards"));

        Stage2SdkConfig fromEnv = Stage2SdkConfig.fromEnv(Map.of(
                "BRIDGE_SLUG", "aws-kinesis",
                "GCP_PROJECT_ID", "env-proj",
                "GCP_REGION", "europe-west1",
                "AUDIT_LOG_RAW_KEYS", "yes",
                "AUTO_PROVISION_DEV", "1",
                "IMMUTABLE_AUDIT_RETENTION_DAYS", "90",
                "DIRECT_PATH_ENABLED", "true"));
        assertEquals("aws-kinesis", fromEnv.bridgeSlug());
        assertEquals("env-proj", fromEnv.projectId());
        assertEquals("europe-west1", fromEnv.region());
        assertTrue(fromEnv.auditLogRawKeys());
        assertTrue(fromEnv.autoProvisionDev());
        assertEquals(90, fromEnv.immutableAuditRetentionDays());
        assertTrue(fromEnv.directPathEnabled());

        Stage2SdkConfig fromJsonEnv = Stage2SdkConfig.fromEnv(Map.of(
                "STAGE2_SDK_CONFIG_JSON",
                "{\"bridge_slug\":\"azure-eventgrid\",\"project_id\":\"json-env\"}"));
        assertEquals("azure-eventgrid", fromJsonEnv.bridgeSlug());
        assertEquals("json-env", fromJsonEnv.projectId());

        assertThrows(IllegalArgumentException.class, () -> Stage2SdkConfig.fromJson("[]"));
    }

    @Test
    void envelopeExposesNativeConfigAndAuditHeaders() {
        StubNativeClient nativeClient = new StubNativeClient();
        Stage2SdkConfig cfg = Stage2SdkConfig.fromMap(Map.of(
                "bridge_slug", "aws-eventbridge",
                "project_id", "demo-project",
                "schema_mode", "STRICT_ENVELOPE",
                "gcp_resource_ids", Map.of("primary", "res-1")));
        Stage2Envelope<StubNativeClient> envelope = new Stage2Envelope<>(nativeClient, cfg);

        assertSame(nativeClient, envelope.nativeClient());
        assertEquals(SchemaMode.STRICT_ENVELOPE, envelope.schemaMode());
        assertEquals("res-1", envelope.config().gcpResourceIds().get("primary"));

        AuditActor actor = AuditActor.builder().actor("user:alice@example.com").reason("unit-test").build();
        String res = envelope.withAuditActor(
                actor,
                () -> envelope.invoke("PutEvents", (n, h) -> n.ping() + ":" + h.requestReason(), "trace-1"));
        assertTrue(res.contains("ok:actor=user:alice@example.com"));

        Stage2Envelope<StubNativeClient> bound = envelope.forAuditActor(
                AuditActor.builder().actor("bound@example.com").reason("bound").build());
        assertSame(nativeClient, bound.nativeClient());
        assertTrue(bound.buildAuditHeaders(AuditHeaderOptions.builder().srcOp("Publish").build())
                .requestReason()
                .contains("actor=bound@example.com"));
    }
}

package io.github.mdhedley.cloudmigrationbridges.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class CoreTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static JsonNode golden;

    @BeforeAll
    static void loadGolden() throws IOException {
        String envPath = System.getenv("STAGE2_CORE_GOLDEN_PATH");
        if (envPath != null && !envPath.isEmpty()) {
            Path p = Path.of(envPath);
            assertTrue(Files.isRegularFile(p), "STAGE2_CORE_GOLDEN_PATH missing: " + p);
            golden = MAPPER.readTree(p.toFile());
            return;
        }
        Path dir = Path.of("").toAbsolutePath();
        List<String> searched = new ArrayList<>();
        for (int i = 0; i < 10 && dir != null; i++) {
            Path candidate = dir.resolve("conformance").resolve("vectors").resolve("stage2-core.golden.json");
            searched.add(candidate.toString());
            if (Files.isRegularFile(candidate)) {
                golden = MAPPER.readTree(candidate.toFile());
                return;
            }
            dir = dir.getParent();
        }
        throw new AssertionError("stage2-core.golden.json not found; searched: " + searched);
    }

    @Test
    void goldenSchemaMode() {
        assertEquals("stage2-core.vectors.v1", golden.get("schemaVersion").asText());

        for (JsonNode tc : golden.get("schemaMode").get("parse")) {
            String name = tc.get("name").asText();
            String input = tc.get("input").asText();
            if (tc.get("expectError").asBoolean()) {
                assertThrows(IllegalArgumentException.class, () -> SchemaMode.parse(input), name);
            } else {
                assertEquals(tc.get("expected").asText(), SchemaMode.parse(input).wireValue(), name);
            }
        }

        for (JsonNode tc : golden.get("schemaMode").get("envPrecedence")) {
            String name = tc.get("name").asText();
            Map<String, String> env = toStringMap(tc.get("env"));
            if (tc.get("expectError").asBoolean()) {
                assertThrows(IllegalArgumentException.class, () -> SchemaMode.fromEnv(env::get), name);
            } else {
                assertEquals(tc.get("expected").asText(), SchemaMode.fromEnv(env::get).wireValue(), name);
            }
        }

        for (JsonNode tc : golden.get("schemaMode").get("metadataKeys")) {
            assertEquals(
                    tc.get("isBridgeMetadata").asBoolean(),
                    SchemaMode.isBridgeMetadataKey(tc.get("key").asText()),
                    tc.get("key").asText());
        }

        for (JsonNode tc : golden.get("schemaMode").get("formatBridgeHeader")) {
            assertEquals(
                    tc.get("expected").asText(),
                    SchemaMode.formatBridgeHeader(tc.get("input").asText()));
        }

        Map<String, String> orig = new LinkedHashMap<>();
        orig.put("_bridge_meta", "1");
        orig.put("_bridge_types", "2");
        orig.put("X-Bridge-Actor-Token", "tok");
        orig.put("pk", "ORD#1");
        Map<String, String> stripped = SchemaMode.stripBridgeMetadata(orig);
        assertEquals(Map.of("pk", "ORD#1"), stripped);
        assertEquals(4, orig.size());
    }

    @Test
    void goldenSanitizationAndAuditBuilders() {
        for (JsonNode tc : golden.get("sanitization").get("headerValue")) {
            assertEquals(
                    tc.get("expected").asText(),
                    AuditSanitizer.sanitizeHeaderValue(tc.get("input").asText(), tc.get("maxLen").asInt()),
                    tc.get("name").asText());
        }
        for (JsonNode tc : golden.get("sanitization").get("kvValue")) {
            assertEquals(
                    tc.get("expected").asText(),
                    AuditSanitizer.sanitizeKVValue(tc.get("input").asText(), tc.get("maxLen").asInt()),
                    tc.get("name").asText());
        }
        for (JsonNode tc : golden.get("requestReason")) {
            assertEquals(
                    tc.get("expected").asText(),
                    AuditSanitizer.formatRequestReason(
                            tc.get("actor").asText(),
                            tc.get("srcOp").asText(),
                            tc.get("traceId").asText(),
                            tc.get("maxLen").asInt()),
                    tc.get("name").asText());
        }
        for (JsonNode tc : golden.get("gcsCustomAuditHeaders")) {
            JsonNode inp = tc.get("input");
            Map<String, String> got = AuditSanitizer.gcsCustomAuditHeaders(
                    inp.get("actor").asText(),
                    inp.get("oid").asText(),
                    inp.get("srcOp").asText(),
                    inp.get("tenant").asText());
            assertTrue(got.size() <= 4);
            assertEquals(toStringMap(tc.get("expected")), got, tc.get("name").asText());
        }
        for (JsonNode tc : golden.get("spannerRequestTag")) {
            JsonNode inp = tc.get("input");
            String got = AuditSanitizer.formatSpannerRequestTag(
                    inp.get("actor").asText(),
                    inp.get("operation").asText(),
                    inp.get("traceId").asText(),
                    inp.get("table").asText(),
                    inp.get("collection").asText(),
                    tc.get("maxLen").asInt());
            assertEquals(tc.get("expected").asText(), got, tc.get("name").asText());
        }
        for (JsonNode tc : golden.get("pubsubAuditAttributes").get("build")) {
            assertEquals(
                    toStringMap(tc.get("expected")),
                    AuditSanitizer.pubsubAuditAttributes(tc.get("actor").asText()),
                    tc.get("name").asText());
        }
        for (JsonNode tc : golden.get("pubsubAuditAttributes").get("extract")) {
            assertEquals(
                    tc.get("expected").asText(),
                    AuditSanitizer.extractPubSubActorSubject(toStringMap(tc.get("attributes"))),
                    tc.get("name").asText());
        }
        Map<String, String> baseAttrs = new LinkedHashMap<>(Map.of("existing", "v1"));
        Map<String, String> injected = AuditSanitizer.injectPubSubAuditAttributes(baseAttrs, "alice@corp.com");
        assertEquals(1, baseAttrs.size());
        assertEquals("alice@corp.com", injected.get("ce-actorsubject"));
        assertEquals("v1", injected.get("existing"));

        for (JsonNode tc : golden.get("principals").get("workforce")) {
            assertEquals(
                    tc.get("expected").asText(),
                    AuditSanitizer.formatWorkforcePrincipal(tc.get("poolId").asText(), tc.get("subject").asText()),
                    tc.get("name").asText());
        }
        for (JsonNode tc : golden.get("principals").get("workload")) {
            assertEquals(
                    tc.get("expected").asText(),
                    AuditSanitizer.formatWorkloadPrincipal(tc.get("poolId").asText(), tc.get("subject").asText()),
                    tc.get("name").asText());
        }
    }

    @Test
    void goldenTraceNormalization() {
        JsonNode tn = golden.get("traceNormalization");
        for (JsonNode tc : tn.get("roundTrip")) {
            String name = tc.get("name").asText();
            TraceContext expected = new TraceContext(
                    tc.get("traceId").asText(), tc.get("spanId").asText(), tc.get("flags").asInt());

            TraceContext w3c = TraceContext.parseW3CTraceparent(tc.get("w3cTraceparent").asText());
            assertEquals(expected, w3c, name);
            assertEquals(tc.get("w3cTraceparent").asText(), w3c.toW3CTraceparent());
            assertEquals(tc.get("awsXRay").asText(), w3c.toXRayTraceId());
            assertEquals(tc.get("azureDiagnosticId").asText(), w3c.toAzureDiagnosticId());
            assertEquals(tc.get("azureLegacyRequestId").asText(), w3c.toAzureLegacyRequestId());
            assertEquals(tc.get("gcpCloudTraceContext").asText(), w3c.toCloudTraceContext());

            assertEquals(expected, TraceContext.parseXRayTraceId(tc.get("awsXRay").asText()));
            assertEquals(expected, TraceContext.parseAzureDiagnosticId(tc.get("azureDiagnosticId").asText()));
            assertEquals(
                    new TraceContext(tc.get("traceId").asText(), tc.get("spanId").asText(), 1),
                    TraceContext.parseAzureDiagnosticId(tc.get("azureLegacyRequestId").asText()));
            assertEquals(expected, TraceContext.parseCloudTraceContext(tc.get("gcpCloudTraceContext").asText()));
        }

        for (JsonNode tc : tn.get("parseEdgeCases")) {
            TraceContext got = parseByFormat(tc.get("format").asText(), tc.get("input").asText());
            JsonNode exp = tc.get("expected");
            assertEquals(
                    new TraceContext(exp.get("traceId").asText(), exp.get("spanId").asText(), exp.get("flags").asInt()),
                    got,
                    tc.get("name").asText());
        }

        for (JsonNode tc : tn.get("invalid")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> parseByFormat(tc.get("format").asText(), tc.get("input").asText()),
                    tc.get("format").asText() + ":" + tc.get("reason").asText());
        }

        for (JsonNode tc : tn.get("extractPrecedence")) {
            Optional<TraceContext> got = TraceContext.extract(toStringMap(tc.get("headers")));
            assertTrue(got.isPresent(), tc.get("name").asText());
            assertEquals(tc.get("expectedTraceId").asText(), got.get().traceId(), tc.get("name").asText());
        }
    }

    @Test
    void goldenKeyHashPolicyAndAuditRecordV1() throws IOException {
        for (JsonNode tc : golden.get("keyHash")) {
            assertEquals(
                    tc.get("expected").asText(),
                    AuditKeyHasher.computeKeyHash(tc.get("rawKey").asText(), tc.get("salt").asText()),
                    tc.get("name").asText());
        }
        assertThrows(IllegalArgumentException.class, () -> AuditKeyHasher.computeKeyHash("ssn:123", ""));
        assertThrows(IllegalArgumentException.class, () -> AuditKeyHasher.computeKeyHash("ssn:123", new byte[0]));

        for (JsonNode tc : golden.get("auditProfileMatrix")) {
            AuditProfile profile = AuditProfile.parse(tc.get("profile").asText());
            boolean got = AuditPolicy.shouldEmit(
                    profile,
                    AuditDecision.valueOf(tc.get("decision").asText()),
                    OperationCategory.valueOf(tc.get("category").asText()),
                    tc.get("forceEmit").asBoolean(),
                    tc.get("dataReadSampleRate").asDouble(),
                    null);
            assertEquals(tc.get("expectedEmit").asBoolean(), got);
        }

        JsonNode v1 = golden.get("auditRecordV1");
        String rawKey = v1.get("allowInputRawKey").asText();
        AuditRecord allowRec = AuditRecord.builder(
                        new AuditRecord.SourceOperation("dynamodb", "PutItem", "PatientCharts", "", rawKey))
                .decision(AuditDecision.ALLOW)
                .category(OperationCategory.DATA_WRITE)
                .authMode(AuthMode.FEDERATED_PRINCIPAL)
                .actorVerified(true)
                .sourcePrincipal(new AuditRecord.SourcePrincipal(
                        "aws",
                        "arn:aws:sts::123456789012:assumed-role/ClinicalReader/dr.smith@hospital.org",
                        "",
                        "",
                        "dr.smith@hospital.org",
                        "clinic-west"))
                .gcpIdentity(new AuditRecord.GCPIdentity(
                        GCPIdentityType.WORKFORCE_FEDERATION,
                        "principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org",
                        List.of()))
                .gcpTarget(new AuditRecord.GCPTarget(
                        "spanner.googleapis.com",
                        "projects/my-gcp-prod/instances/hipaa/databases/ehr/tables/PatientCharts"))
                .traceId("4bf92f3577b34da6a3ce929d0e0e4736")
                .timestamp(v1.get("timestamp").asText())
                .salt(v1.get("salt").asText())
                .logRawKeys(false)
                .build();

        String allowJson = allowRec.toJson();
        assertFalse(allowJson.contains(rawKey));
        assertEquals(v1.get("allowRedactedExpected"), MAPPER.readTree(allowJson));

        AuditRecord denyRec = AuditRecord.builder(
                        new AuditRecord.SourceOperation("dynamodb", "CreateTable", "orders", "", ""))
                .decision(AuditDecision.DENY)
                .authMode(AuthMode.FEDERATED_PRINCIPAL)
                .actorVerified(false)
                .sourcePrincipal(new AuditRecord.SourcePrincipal("aws", "", "", "", "", ""))
                .reason("control-plane writes managed by Terraform")
                .errorCode("AccessDenied")
                .timestamp(v1.get("timestamp").asText())
                .salt(v1.get("salt").asText())
                .build();
        assertEquals(v1.get("denyExpected"), MAPPER.readTree(denyRec.toJson()));
    }

    @Test
    void bridgeClientNestingExceptionIdempotentOutOfOrderAndCleanup() {
        StringBuilder nativeClient = new StringBuilder("native-spanner");
        BridgeClient<StringBuilder> client = new BridgeClient<>(nativeClient);
        assertSame(nativeClient, client.nativeClient());
        assertSame(nativeClient, client.nativeClient(CharSequence.class));
        assertEquals(SchemaMode.BILINGUAL_NATIVE, client.schemaMode());
        assertEquals(SchemaMode.STRICT_ENVELOPE, new BridgeClient<>(nativeClient, "strict_envelope").schemaMode());
        assertThrows(IllegalArgumentException.class, () -> new BridgeClient<>(nativeClient, "BOGUS"));

        AuditActor outer = AuditActor.of("outer@corp.com");
        AuditActor inner = AuditActor.of("inner@corp.com");
        AuditActor deep = AuditActor.of("deep@corp.com");

        try (AuditScope s1 = client.withAuditActor(outer)) {
            assertFalse(s1.isClosed());
            assertEquals(Optional.of(outer), client.effectiveAuditActor());
            assertThrows(IllegalStateException.class, () -> client.withAuditActor(inner, () -> {
                assertEquals(Optional.of(inner), client.effectiveAuditActor());
                try (AuditScope s3 = client.withAuditActor(deep)) {
                    assertEquals(deep, s3.actor());
                    assertEquals(Optional.of(deep), client.effectiveAuditActor());
                }
                assertEquals(Optional.of(inner), client.effectiveAuditActor());
                throw new IllegalStateException("boom");
            }));
            assertEquals(Optional.of(outer), client.effectiveAuditActor());
        }
        assertTrue(AuditContext.isThreadLocalCleared());

        // Idempotent double/triple close on standalone scope
        AuditScope standalone = client.withAuditActor(outer);
        assertEquals(Optional.of(outer), AuditContext.current());
        standalone.close();
        standalone.close();
        standalone.close();
        assertTrue(standalone.isClosed());
        assertTrue(AuditContext.isThreadLocalCleared());

        // Out-of-order close removes only the closed scope and leaves inner intact
        AuditScope first = client.withAuditActor(outer);
        AuditScope second = client.withAuditActor(inner);
        first.close();
        assertEquals(Optional.of(inner), AuditContext.current());
        second.close();
        second.close();
        assertTrue(AuditContext.isThreadLocalCleared());

        // Bound vs ambient precedence
        BridgeClient<StringBuilder> bound = client.forAuditActor(AuditActor.of("bound@corp.com"));
        assertTrue(client.boundAuditActor().isEmpty());
        assertSame(nativeClient, bound.nativeClient());
        assertEquals("bound@corp.com", bound.effectiveAuditActor().orElseThrow().actor());
        String inside = bound.withAuditActor(AuditActor.of("ambient@corp.com"),
                () -> bound.effectiveAuditActor().orElseThrow().actor());
        assertEquals("ambient@corp.com", inside);
        assertEquals("bound@corp.com", bound.effectiveAuditActor().orElseThrow().actor());
        assertTrue(AuditContext.isThreadLocalCleared());
    }

    @Test
    void concurrentPlatformAndVirtualThreadIsolation() throws Exception {
        BridgeClient<Object> client = new BridgeClient<>(new Object());
        verifyExecutorIsolation(client, Executors.newFixedThreadPool(8), "pool");
        verifyExecutorIsolation(client, Executors.newVirtualThreadPerTaskExecutor(), "vthread");
    }

    private static void verifyExecutorIsolation(
            BridgeClient<Object> client, ExecutorService exec, String prefix) throws Exception {
        try (exec) {
            List<Callable<String>> tasks = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                final int id = i;
                tasks.add(() -> {
                    String name = prefix + "-" + id + "@corp.com";
                    try (AuditScope scope = client.withAuditActor(AuditActor.of(name))) {
                        assertEquals(name, scope.actor().actor());
                        Thread.sleep(1);
                        AuditHeaders hdrs = client.buildAuditHeaders(
                                AuditHeaderOptions.builder().srcOp("dynamodb.GetItem").build());
                        assertEquals("actor=" + name + ";src=dynamodb.GetItem", hdrs.requestReason());
                    }
                    assertTrue(AuditContext.isThreadLocalCleared());
                    return name;
                });
            }
            List<Future<String>> futures = exec.invokeAll(tasks);
            for (int i = 0; i < futures.size(); i++) {
                assertEquals(prefix + "-" + i + "@corp.com", futures.get(i).get());
            }
        }
    }

    @Test
    void auditActorRedactsOidcToken() {
        String secretJwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.SUPER_SECRET_SIG";
        AuditActor actor = AuditActor.builder()
                .actor("alice@corp.com")
                .oid("oid-1")
                .oidcToken(secretJwt)
                .tenant("clinic-west")
                .srcOp("dynamodb.PutItem")
                .traceId("4bf92f3577b34da6a3ce929d0e0e4736")
                .build();

        assertFalse(actor.toString().contains(secretJwt));
        assertTrue(actor.toString().contains("[REDACTED]"));
        try {
            String json = MAPPER.writeValueAsString(actor);
            assertFalse(json.contains(secretJwt));
            assertFalse(json.contains("oidcToken"));
            assertTrue(json.contains("\"actor\":\"alice@corp.com\""));
        } catch (Exception e) {
            throw new AssertionError("AuditActor JSON serialization failed", e);
        }

        AuditHeaders hdrs = AuditHeaders.build(AuditHeaderOptions.builder().actor(actor).build());
        assertFalse(hdrs.requestReason().contains(secretJwt));
        assertFalse(hdrs.spannerRequestTag().contains(secretJwt));
        hdrs.toHttpHeaders(true).values().forEach(v -> assertFalse(v.contains(secretJwt)));
        hdrs.toGrpcMetadata(true).values().forEach(v -> assertFalse(v.contains(secretJwt)));
        hdrs.pubsubAttributes().values().forEach(v -> assertFalse(v.contains(secretJwt)));
    }

    @Test
    void controlCharFailClosedAndUnicodeWhitespaceParity() {
        // SchemaMode.parse: NUL/SOH must fail closed; NBSP & Unicode Zs/Zl/Zp trim like Go unicode.IsSpace
        assertThrows(IllegalArgumentException.class, () -> SchemaMode.parse("\u0000"));
        assertThrows(IllegalArgumentException.class, () -> SchemaMode.parse("\u0001"));
        assertThrows(IllegalArgumentException.class, () -> SchemaMode.parse("\u0000STRICT_ENVELOPE\u0000"));
        assertEquals(SchemaMode.STRICT_ENVELOPE, SchemaMode.parse("\u00a0STRICT_ENVELOPE\u00a0"));
        assertEquals(SchemaMode.BILINGUAL_NATIVE, SchemaMode.parse("\u0085\u00a0\u2003\u3000"));

        // SchemaMode.fromEnv: NUL in higher-precedence key must fail closed (no fallthrough)
        Map<String, String> nulEnv = Map.of("SCHEMA_MODE", "\u0000", "DATA_MODE", "STRICT_ENVELOPE");
        assertThrows(IllegalArgumentException.class, () -> SchemaMode.fromEnv(nulEnv::get));
        Map<String, String> nbspEnv = Map.of("SCHEMA_MODE", "\u00a0STRICT_ENVELOPE\u00a0");
        assertEquals(SchemaMode.STRICT_ENVELOPE, SchemaMode.fromEnv(nbspEnv::get));

        // SchemaMode.formatBridgeHeader: preserve NUL, strip NBSP
        assertEquals("x-bridge-\u0000x-bridge-foo", SchemaMode.formatBridgeHeader("\u0000x-bridge-foo"));
        assertEquals("x-bridge-bar", SchemaMode.formatBridgeHeader("\u00a0X-Bridge-Bar\u00a0"));

        // AuditProfile.parse: NUL fails closed; NBSP trims
        assertThrows(IllegalArgumentException.class, () -> AuditProfile.parse("\u0000"));
        assertEquals(AuditProfile.MINIMAL, AuditProfile.parse("\u00a0minimal\u00a0"));

        // TraceContext parsers & normalizeTraceId: NUL fails closed; NBSP trims
        String w3cValid = "00-deadbeef0123456789abcdef01234567-fedcba9876543210-01";
        assertThrows(IllegalArgumentException.class, () -> TraceContext.parseW3CTraceparent("\u0000" + w3cValid));
        TraceContext w3cNbsp = TraceContext.parseW3CTraceparent("\u00a0" + w3cValid + "\u00a0");
        assertEquals(new TraceContext("deadbeef0123456789abcdef01234567", "fedcba9876543210", 1), w3cNbsp);

        String cloudValid = "deadbeef0123456789abcdef01234567/1;o=1";
        assertThrows(IllegalArgumentException.class, () -> TraceContext.parseCloudTraceContext("\u0000" + cloudValid));
        TraceContext cloudNbsp = TraceContext.parseCloudTraceContext("\u00a0" + cloudValid + "\u00a0");
        assertEquals(new TraceContext("deadbeef0123456789abcdef01234567", "0000000000000001", 1), cloudNbsp);

        assertEquals("", TraceContext.normalizeTraceId("\u0000" + w3cValid));
        assertEquals("deadbeef0123456789abcdef01234567", TraceContext.normalizeTraceId("\u00a0" + w3cValid + "\u00a0"));

        String xrayValid = "Root=1-deadbeef-0123456789abcdef01234567;Parent=fedcba9876543210;Sampled=1";
        assertThrows(IllegalArgumentException.class, () -> TraceContext.parseXRayTraceId("\u0000" + xrayValid));
        assertEquals(
                new TraceContext("deadbeef0123456789abcdef01234567", "fedcba9876543210", 1),
                TraceContext.parseXRayTraceId("\u00a0" + xrayValid + "\u00a0"));

        // AuditSanitizer.extractPubSubActorSubject: NUL is non-empty; NBSP falls back
        assertEquals(
                "\u0000",
                AuditSanitizer.extractPubSubActorSubject(
                        Map.of("ce-actorsubject", "\u0000", "x-bridge-audit-actor", "fallback@corp.com")));
        assertEquals(
                "fallback@corp.com",
                AuditSanitizer.extractPubSubActorSubject(
                        Map.of("ce-actorsubject", "\u00a0", "x-bridge-audit-actor", "fallback@corp.com")));

        // AuditRecord.builder fail-fast null check
        assertThrows(NullPointerException.class, () -> AuditRecord.builder(null));
    }

    private static TraceContext parseByFormat(String format, String input) {
        return switch (format) {
            case "w3c" -> TraceContext.parseW3CTraceparent(input);
            case "xray" -> TraceContext.parseXRayTraceId(input);
            case "azure" -> TraceContext.parseAzureDiagnosticId(input);
            case "gcp" -> TraceContext.parseCloudTraceContext(input);
            default -> throw new AssertionError("unknown format: " + format);
        };
    }

    private static Map<String, String> toStringMap(JsonNode node) {
        return MAPPER.convertValue(node, new TypeReference<>() {});
    }
}

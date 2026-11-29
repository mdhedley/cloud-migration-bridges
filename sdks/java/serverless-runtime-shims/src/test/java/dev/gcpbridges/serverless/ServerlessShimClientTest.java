package dev.gcpbridges.serverless;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditSanitizer;
import dev.gcpbridges.core.AuthMode;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.serverless.ServerlessShimClient.HttpShimResponse;
import dev.gcpbridges.serverless.ServerlessShimClient.NativeInvocation;
import dev.gcpbridges.serverless.aws.CloudRunLambdaServer;
import dev.gcpbridges.serverless.azure.AzureFunctionsAdapter;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class ServerlessShimClientTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void nativeClientAuditScopingLiveHttpRoundTripAndZeroSevereLogs() throws Exception {
        List<LogRecord> severeLogs = new CopyOnWriteArrayList<>();
        Logger root = Logger.getLogger("");
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severeLogs.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        root.addHandler(capture);

        try {
            try (ServerlessShimClient<HttpServer> base = CloudRunLambdaServer.startHttpV2Server(0, (ev, ctx) -> {
                ObjectNode out = MAPPER.createObjectNode();
                out.put("method", ev.path("requestContext").path("http").path("method").asText());
                out.put("rawPath", ev.path("rawPath").asText());
                out.put("trace", ctx.xrayTraceId());
                return out;
            })) {
                int port = base.nativeClient().getAddress().getPort();
                assertTrue(port > 0);

                AuditActor actor = AuditActor.builder()
                        .actor("java-fn@corp.com")
                        .oidcToken("eyJhbGciOiJSUzI1NiJ9.java-serverless-secret")
                        .authMode(AuthMode.FEDERATED_PRINCIPAL)
                        .build();
                ServerlessShimClient<HttpServer> scoped = base.forAuditActor(actor);
                assertNotSame(base, scoped);
                assertEquals(
                        "java-fn@corp.com",
                        scoped.buildAuditHeaders(null).pubsubAttributes().get(AuditSanitizer.ATTR_CE_ACTOR_SUBJECT));
                assertFalse(actor.toString().contains("java-serverless-secret"));

                HttpClient hc = HttpClient.newHttpClient();
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create("http://127.0.0.1:" + port + "/hello"))
                        .header("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
                        .GET()
                        .build();
                HttpResponse<String> resp = hc.send(req, HttpResponse.BodyHandlers.ofString());
                assertEquals(200, resp.statusCode());
                assertTrue(resp.body().contains("\"rawPath\":\"/hello\""));
                assertTrue(resp.body().contains("4bf92f35"));
            }

            // SQS batchItemFailures -> 500
            String psBody = MAPPER.writeValueAsString(Map.of(
                    "message", Map.of(
                            "data", Base64.getEncoder().encodeToString("order-1".getBytes(StandardCharsets.UTF_8)),
                            "messageId", "m-1",
                            "orderingKey", "grp-1")));
            HttpShimResponse sqsResp = CloudRunLambdaServer.invokeSqsPush(
                    new NativeInvocation("POST", "/", "", Map.of(), psBody.getBytes(StandardCharsets.UTF_8)),
                    (ev, ctx) -> {
                        ObjectNode r = MAPPER.createObjectNode();
                        r.putArray("batchItemFailures").addObject().put(
                                "itemIdentifier", ev.path("Records").get(0).path("messageId").asText());
                        return r;
                    });
            assertEquals(500, sqsResp.statusCode());

            // S3 %2B key fidelity
            HttpShimResponse s3Resp = CloudRunLambdaServer.invokeS3CloudEvent(
                    new NativeInvocation(
                            "POST",
                            "/",
                            "",
                            Map.of("ce-type", "google.cloud.storage.object.v1.finalized"),
                            "{\"bucket\":\"b\",\"name\":\"dir/a+b c/café.txt\",\"size\":\"12\"}"
                                    .getBytes(StandardCharsets.UTF_8)),
                    (ev, ctx) -> {
                        String encKey = ev.path("Records").get(0).path("s3").path("object").path("key").asText();
                        assertTrue(encKey.toUpperCase().contains("%2B"));
                        assertEquals("dir/a+b c/café.txt", URLDecoder.decode(encKey, StandardCharsets.UTF_8));
                        return MAPPER.createObjectNode().put("ok", true);
                    });
            assertEquals(200, s3Resp.statusCode());

            // Firestore -> DDB JSON
            ObjectNode ddbImg = CloudRunLambdaServer.firestoreFieldsToDdb(
                    MAPPER.readTree("{\"status\":{\"stringValue\":\"PAID\"}}"));
            assertEquals("PAID", ddbImg.path("status").path("S").asText());

            // Azure webhook validation & SchemaMode
            HttpShimResponse whResp = AzureFunctionsAdapter.handleEventGridWebhook(new NativeInvocation(
                    "POST",
                    "/_shim/azure/webhook",
                    "",
                    Map.of("aeg-event-type", "SubscriptionValidation"),
                    "[{\"eventType\":\"Microsoft.EventGrid.SubscriptionValidationEvent\",\"data\":{\"validationCode\":\"val-9\"}}]"
                            .getBytes(StandardCharsets.UTF_8)));
            assertEquals(200, whResp.statusCode());
            assertTrue(new String(whResp.body(), StandardCharsets.UTF_8).contains("val-9"));
            assertEquals(SchemaMode.BILINGUAL_NATIVE, SchemaMode.parse(null));
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severeLogs.isEmpty(), () -> "Unexpected SEVERE logs: " + severeLogs);
    }

    @Test
    void idempotentCloseParityAdaptersV2FidelityStrictEnvelopeAndActorPropagation() throws Exception {
        // 1. Double close() idempotency & clone non-disposal
        AtomicInteger closeCount = new AtomicInteger(0);
        ServerlessShimClient<String> client = new ServerlessShimClient<>(
                "native",
                "proj",
                "us-central1",
                "us-east-1",
                "000000000000",
                "fn",
                SchemaMode.BILINGUAL_NATIVE,
                null,
                closeCount::incrementAndGet);
        ServerlessShimClient<String> clone = client.forAuditActor(AuditActor.builder().actor("c@corp.com").build());
        clone.close();
        assertEquals(0, closeCount.get());
        client.close();
        client.close();
        assertEquals(1, closeCount.get());

        // 2. APIGW v2 queryStringParameters, non-UTF-8 binary base64, and Set-Cookie cookies
        HttpShimResponse v2Bin = CloudRunLambdaServer.invokeHttpV2(
                new NativeInvocation(
                        "POST",
                        "/bin",
                        "a=1&a=2&b=hello%20world",
                        Map.of("Content-Type", "text/plain"),
                        new byte[] {0x00, (byte) 0xff, (byte) 0xfe}),
                (ev, ctx) -> {
                    ObjectNode res = MAPPER.createObjectNode();
                    res.put("statusCode", 201);
                    res.putArray("cookies").add("sid=abc; Path=/");
                    res.putObject("body")
                            .put("isB64", ev.path("isBase64Encoded").asBoolean())
                            .put("a", ev.path("queryStringParameters").path("a").asText())
                            .put("b", ev.path("queryStringParameters").path("b").asText());
                    return res;
                });
        assertEquals(201, v2Bin.statusCode());
        assertEquals(List.of("sid=abc; Path=/"), v2Bin.cookies());
        JsonNode binDoc = MAPPER.readTree(v2Bin.body());
        assertTrue(binDoc.path("isB64").asBoolean());
        assertEquals("1,2", binDoc.path("a").asText());
        assertEquals("hello world", binDoc.path("b").asText());

        // 3. S3 malformed JSON -> 400 vs handler throw -> 500
        assertEquals(
                400,
                CloudRunLambdaServer.invokeS3CloudEvent(
                                new NativeInvocation("POST", "/", "", Map.of(), "{bad".getBytes(StandardCharsets.UTF_8)),
                                (ev, ctx) -> MAPPER.createObjectNode())
                        .statusCode());
        assertEquals(
                500,
                CloudRunLambdaServer.invokeS3CloudEvent(
                                new NativeInvocation(
                                        "POST",
                                        "/",
                                        "",
                                        Map.of(),
                                        "{\"bucket\":\"b\",\"name\":\"k\"}".getBytes(StandardCharsets.UTF_8)),
                                (ev, ctx) -> {
                                    throw new RuntimeException("boom");
                                })
                        .statusCode());

        // 4. Complete firestoreFieldsToDdb types
        ObjectNode ddbAll = CloudRunLambdaServer.firestoreFieldsToDdb(MAPPER.readTree("""
                {
                  "s": {"stringValue": "ok"},
                  "i": {"integerValue": "42"},
                  "d": {"doubleValue": 3.14},
                  "b": {"booleanValue": true},
                  "n": {"nullValue": null},
                  "by": {"bytesValue": "AQID"},
                  "ts": {"timestampValue": "2026-01-01T00:00:00Z"},
                  "ref": {"referenceValue": "projects/p/databases/(default)/documents/a/1"},
                  "arr": {"arrayValue": {"values": [{"stringValue": "x"}, {"integerValue": "7"}]}},
                  "mp": {"mapValue": {"fields": {"k": {"stringValue": "v"}}}}
                }
                """));
        assertEquals("ok", ddbAll.path("s").path("S").asText());
        assertEquals("42", ddbAll.path("i").path("N").asText());
        assertEquals("3.14", ddbAll.path("d").path("N").asText());
        assertTrue(ddbAll.path("b").path("BOOL").asBoolean());
        assertTrue(ddbAll.path("n").path("NULL").asBoolean());
        assertEquals("AQID", ddbAll.path("by").path("B").asText());
        assertEquals("2026-01-01T00:00:00Z", ddbAll.path("ts").path("S").asText());
        assertTrue(ddbAll.path("ref").path("S").asText().endsWith("/a/1"));
        assertEquals("x", ddbAll.path("arr").path("L").get(0).path("S").asText());
        assertEquals("v", ddbAll.path("mp").path("M").path("k").path("S").asText());

        // 5. Parity adapters: invokeHttpV1, invokeDynamoDbStream, invokeEventBridge, Azure invokeHttp & invokeCosmosTrigger
        HttpShimResponse v1 = CloudRunLambdaServer.invokeHttpV1(
                new NativeInvocation("GET", "/v1", "x=9", Map.of("ce-actorsubject", "v1@corp.com"), new byte[0]),
                (ev, ctx) -> MAPPER.createObjectNode()
                        .put("method", ev.path("httpMethod").asText())
                        .put("x", ev.path("queryStringParameters").path("x").asText())
                        .put("actor", ctx.effectiveAuditActor().map(AuditActor::actor).orElse("")));
        assertEquals(200, v1.statusCode());
        JsonNode v1Doc = MAPPER.readTree(v1.body());
        assertEquals("GET", v1Doc.path("method").asText());
        assertEquals("9", v1Doc.path("x").asText());
        assertEquals("v1@corp.com", v1Doc.path("actor").asText());

        HttpShimResponse ddbResp = CloudRunLambdaServer.invokeDynamoDbStream(
                new NativeInvocation(
                        "POST",
                        "/",
                        "",
                        Map.of("ce-actorsubject", "ddb@corp.com"),
                        "{\"value\":{\"fields\":{\"status\":{\"stringValue\":\"PAID\"}}}}".getBytes(StandardCharsets.UTF_8)),
                (ev, ctx) -> MAPPER.createObjectNode()
                        .put("s", ev.path("Records").get(0).path("dynamodb").path("NewImage").path("status").path("S").asText())
                        .put("actor", ctx.effectiveAuditActor().map(AuditActor::actor).orElse("")));
        assertEquals(200, ddbResp.statusCode());
        assertEquals("PAID", MAPPER.readTree(ddbResp.body()).path("s").asText());
        assertEquals("ddb@corp.com", MAPPER.readTree(ddbResp.body()).path("actor").asText());
        assertEquals(
                400,
                CloudRunLambdaServer.invokeDynamoDbStream(
                                new NativeInvocation("POST", "/", "", Map.of(), "{bad".getBytes(StandardCharsets.UTF_8)),
                                (ev, ctx) -> MAPPER.createObjectNode())
                        .statusCode());

        HttpShimResponse ebResp = CloudRunLambdaServer.invokeEventBridge(
                new NativeInvocation(
                        "POST",
                        "/",
                        "",
                        Map.of("ce-type", "order.created", "ce-actorsubject", "eb@corp.com"),
                        "{\"id\":7}".getBytes(StandardCharsets.UTF_8)),
                (ev, ctx) -> MAPPER.createObjectNode()
                        .put("dt", ev.path("detail-type").asText())
                        .put("id", ev.path("detail").path("id").asInt())
                        .put("actor", ctx.effectiveAuditActor().map(AuditActor::actor).orElse("")));
        assertEquals(200, ebResp.statusCode());
        assertEquals("order.created", MAPPER.readTree(ebResp.body()).path("dt").asText());
        assertEquals(7, MAPPER.readTree(ebResp.body()).path("id").asInt());
        assertEquals("eb@corp.com", MAPPER.readTree(ebResp.body()).path("actor").asText());

        HttpShimResponse azHttp = AzureFunctionsAdapter.invokeHttp(
                new NativeInvocation("GET", "/api/orders", "", Map.of("ce-actorsubject", "az@corp.com"), new byte[0]),
                (inv, ctx) -> MAPPER.createObjectNode()
                        .put("statusCode", 202)
                        .put("body", ctx.effectiveAuditActor().map(AuditActor::actor).orElse("")),
                SchemaMode.STRICT_ENVELOPE,
                null);
        assertEquals(202, azHttp.statusCode());
        assertEquals("az@corp.com", new String(azHttp.body(), StandardCharsets.UTF_8));
        assertTrue(azHttp.headers().containsKey("x-ms-invocation-id"));

        HttpShimResponse azCosmos = AzureFunctionsAdapter.invokeCosmosTrigger(
                new NativeInvocation(
                        "POST",
                        "/_shim/azure/cosmos-trigger",
                        "",
                        Map.of("ce-actorsubject", "cos@corp.com"),
                        "[{\"id\":\"1\"},{\"id\":\"2\"}]".getBytes(StandardCharsets.UTF_8)),
                (docs, ctx) -> MAPPER.createObjectNode()
                        .put("count", docs.size())
                        .put("actor", ctx.effectiveAuditActor().map(AuditActor::actor).orElse("")));
        assertEquals(200, azCosmos.statusCode());
        assertEquals(2, MAPPER.readTree(azCosmos.body()).path("count").asInt());
        assertEquals("cos@corp.com", MAPPER.readTree(azCosmos.body()).path("actor").asText());
        assertEquals(
                400,
                AzureFunctionsAdapter.invokeCosmosTrigger(
                                new NativeInvocation("POST", "/", "", Map.of(), "{bad".getBytes(StandardCharsets.UTF_8)),
                                (docs, ctx) -> MAPPER.createObjectNode())
                        .statusCode());

        // 6. STRICT_ENVELOPE vs BILINGUAL_NATIVE (HTTP v2, SQS, S3)
        HttpShimResponse v2Strict = CloudRunLambdaServer.invokeHttpV2(
                new NativeInvocation(
                        "GET",
                        "/",
                        "",
                        Map.of("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
                        new byte[0]),
                (ev, ctx) -> MAPPER.createObjectNode().put("ok", true),
                SchemaMode.STRICT_ENVELOPE,
                null);
        assertTrue(v2Strict.headers().containsKey("x-amzn-requestid"));
        assertTrue(v2Strict.headers().containsKey("x-amzn-trace-id"));
        assertEquals(
                413,
                CloudRunLambdaServer.invokeHttpV2(
                                new NativeInvocation("POST", "/", "", Map.of(), new byte[6 * 1024 * 1024 + 1]),
                                (ev, ctx) -> MAPPER.createObjectNode(),
                                SchemaMode.STRICT_ENVELOPE,
                                null)
                        .statusCode());

        String snsWrapped = Base64.getEncoder()
                .encodeToString("{\"Type\":\"Notification\",\"Message\":\"unwrapped\"}".getBytes(StandardCharsets.UTF_8));
        byte[] psSns = ("{\"message\":{\"data\":\"" + snsWrapped + "\"}}").getBytes(StandardCharsets.UTF_8);
        HttpShimResponse sqsBi = CloudRunLambdaServer.invokeSqsPush(
                new NativeInvocation("POST", "/", "", Map.of(), psSns),
                (ev, ctx) -> MAPPER.createObjectNode()
                        .put("body", ev.path("Records").get(0).path("body").asText()),
                SchemaMode.BILINGUAL_NATIVE,
                null);
        HttpShimResponse sqsSt = CloudRunLambdaServer.invokeSqsPush(
                new NativeInvocation("POST", "/", "", Map.of(), psSns),
                (ev, ctx) -> MAPPER.createObjectNode()
                        .put("body", ev.path("Records").get(0).path("body").asText())
                        .put("mode", ev.path("Records").get(0).path("attributes").path("MessageEnvelopeMode").asText()),
                SchemaMode.STRICT_ENVELOPE,
                null);
        assertEquals("unwrapped", MAPPER.readTree(sqsBi.body()).path("body").asText());
        assertTrue(MAPPER.readTree(sqsSt.body()).path("body").asText().contains("Notification"));
        assertEquals("STRICT_ENVELOPE", MAPPER.readTree(sqsSt.body()).path("mode").asText());

        HttpShimResponse s3TestEv = CloudRunLambdaServer.invokeS3CloudEvent(
                new NativeInvocation(
                        "POST",
                        "/",
                        "",
                        Map.of(),
                        "{\"Event\":\"s3:TestEvent\"}".getBytes(StandardCharsets.UTF_8)),
                (ev, ctx) -> MAPPER.createObjectNode(),
                SchemaMode.STRICT_ENVELOPE,
                null);
        assertEquals(200, s3TestEv.statusCode());
        assertTrue(new String(s3TestEv.body(), StandardCharsets.UTF_8).contains("s3:TestEvent"));

        // 7. SQS push validation negative cases (must return HTTP 400, never uncaught exception)
        for (String badSqs : List.of(
                "null",
                "{\"message\":\"bad\"}",
                "{\"message\":{\"data\":1234}}",
                "{\"message\":{\"data\":\"not-valid-b64!!!\"}}",
                "{\"message\":{\"data\":\"//4=\"}}",
                "{\"message\":{\"data\":\"\",\"attributes\":\"bad\"}}",
                "{\"message\":{\"data\":\"\"},\"deliveryAttempt\":{\"bad\":1}}",
                "{\"message\":{\"data\":\"\"},\"deliveryAttempt\":true}",
                "{\"message\":{\"data\":\"\"},\"deliveryAttempt\":\"2\"}",
                "{\"message\":{\"data\":\"\"},\"deliveryAttempt\":2147483648}")) {
            HttpShimResponse badResp = CloudRunLambdaServer.invokeSqsPush(
                    new NativeInvocation("POST", "/", "", Map.of(), badSqs.getBytes(StandardCharsets.UTF_8)),
                    (ev, ctx) -> MAPPER.createObjectNode());
            assertEquals(400, badResp.statusCode(), "Expected 400 for payload: " + badSqs);
        }

        // Blank messageId falls back to ctx.awsRequestId()
        HttpShimResponse blankMsgIdResp = CloudRunLambdaServer.invokeSqsPush(
                new NativeInvocation(
                        "POST",
                        "/",
                        "",
                        Map.of(),
                        "{\"message\":{\"data\":\"\",\"messageId\":\"\"}}".getBytes(StandardCharsets.UTF_8)),
                (ev, ctx) -> MAPPER.createObjectNode()
                        .put("messageId", ev.path("Records").get(0).path("messageId").asText())
                        .put("awsRequestId", ctx.awsRequestId()));
        assertEquals(200, blankMsgIdResp.statusCode());
        JsonNode blankMsgIdDoc = MAPPER.readTree(blankMsgIdResp.body());
        assertFalse(blankMsgIdDoc.path("messageId").asText().isBlank());
        assertEquals(
                blankMsgIdDoc.path("awsRequestId").asText(),
                blankMsgIdDoc.path("messageId").asText());

        // 8. Azure Cosmos & EventGrid Webhook negative cases ("null", "[null]", primitives) -> 400
        for (String badCosmos : List.of("null", "[null]", "123", "{\"Documents\":\"bad\"}", "{\"Documents\":[null]}")) {
            assertEquals(
                    400,
                    AzureFunctionsAdapter.invokeCosmosTrigger(
                                    new NativeInvocation(
                                            "POST", "/", "", Map.of(), badCosmos.getBytes(StandardCharsets.UTF_8)),
                                    (docs, ctx) -> MAPPER.createObjectNode())
                            .statusCode(),
                    "Expected 400 for cosmos payload: " + badCosmos);
        }
        for (String badWebhook : List.of(
                "null",
                "[null]",
                "123",
                "{\"eventType\":123,\"data\":{}}",
                "{\"eventType\":\"t\",\"data\":\"bad\"}",
                "{\"eventType\":\"Microsoft.EventGrid.SubscriptionValidationEvent\",\"data\":{\"validationCode\":123}}")) {
            assertEquals(
                    400,
                    AzureFunctionsAdapter.handleEventGridWebhook(
                                    new NativeInvocation(
                                            "POST", "/", "", Map.of(), badWebhook.getBytes(StandardCharsets.UTF_8)),
                                    (events, ctx) -> MAPPER.createObjectNode())
                            .statusCode(),
                    "Expected 400 for webhook payload: " + badWebhook);
        }
    }
}

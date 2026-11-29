package dev.gcpbridges.serverless.aws;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.serverless.ServerlessShimClient;
import dev.gcpbridges.serverless.ServerlessShimClient.HttpShimResponse;
import dev.gcpbridges.serverless.ServerlessShimClient.NativeInvocation;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.net.URLEncoder;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/**
 * Pure-JDK Cloud Run HTTP adapter for AWS Lambda handlers
 * (APIGW v2/v1, SQS, S3, DynamoDB Streams, EventBridge).
 */
public final class CloudRunLambdaServer {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int STRICT_MAX_SYNC_BYTES = 6 * 1024 * 1024;
    private static final List<String> BINARY_CT_PREFIXES = List.of(
            "application/octet-stream",
            "image/",
            "audio/",
            "video/",
            "application/protobuf",
            "application/x-protobuf",
            "multipart/form-data",
            "application/pdf",
            "application/zip");

    private CloudRunLambdaServer() {}

    public static String encodeS3ObjectKey(String key) {
        if (key == null || key.isEmpty()) {
            return "";
        }
        String[] parts = key.split("/", -1);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < parts.length; i++) {
            if (i > 0) {
                sb.append('/');
            }
            sb.append(URLEncoder.encode(parts[i], StandardCharsets.UTF_8));
        }
        return sb.toString();
    }

    public static HttpShimResponse invokeHttpV2(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler) {
        return invokeHttpV2(req, handler, null, null);
    }

    public static HttpShimResponse invokeHttpV2(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        LambdaContext ctx = buildContext(req, schemaMode, boundAuditActor);
        byte[] body = req.body() == null ? new byte[0] : req.body();
        if (ctx.schemaMode() == SchemaMode.STRICT_ENVELOPE && body.length > STRICT_MAX_SYNC_BYTES) {
            return new HttpShimResponse(
                    413,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"request payload exceeds 6 MiB strict envelope limit\"}"
                            .getBytes(StandardCharsets.UTF_8));
        }

        ObjectNode event = MAPPER.createObjectNode();
        event.put("version", "2.0");
        event.put("routeKey", "$default");
        event.put("rawPath", req.path() == null ? "/" : req.path());
        event.put("rawQueryString", req.queryString() == null ? "" : req.queryString());

        ObjectNode hdrs = event.putObject("headers");
        ArrayNode cookies = event.putArray("cookies");
        if (req.headers() != null) {
            for (Map.Entry<String, String> e : req.headers().entrySet()) {
                if (e.getKey() == null) {
                    continue;
                }
                String lk = e.getKey().toLowerCase(Locale.ROOT);
                String val = e.getValue() == null ? "" : e.getValue();
                hdrs.put(lk, val);
                if ("cookie".equals(lk)) {
                    for (String part : val.split(";")) {
                        String trimmed = part.trim();
                        if (!trimmed.isEmpty()) {
                            cookies.add(trimmed);
                        }
                    }
                }
            }
        }

        Map<String, List<String>> qsMap = parseQueryString(req.queryString());
        if (!qsMap.isEmpty()) {
            ObjectNode qsObj = event.putObject("queryStringParameters");
            for (Map.Entry<String, List<String>> e : qsMap.entrySet()) {
                qsObj.put(e.getKey(), String.join(",", e.getValue()));
            }
        }

        String ct = LambdaContext.headerCI(req.headers(), "content-type");
        boolean isBinary = isBinaryPayload(ct, body);
        event.put("isBase64Encoded", isBinary);
        event.put("body", isBinary ? Base64.getEncoder().encodeToString(body) : new String(body, StandardCharsets.UTF_8));

        ObjectNode reqCtx = event.putObject("requestContext");
        ObjectNode httpObj = reqCtx.putObject("http");
        httpObj.put("method", req.method() == null ? "GET" : req.method());
        httpObj.put("path", req.path() == null ? "/" : req.path());
        httpObj.put("protocol", "HTTP/1.1");
        reqCtx.put("requestId", ctx.awsRequestId());
        reqCtx.put("routeKey", "$default");
        reqCtx.put("stage", "$default");

        try {
            JsonNode out = invokeWithActor(ctx, req, () -> handler.apply(event, ctx));
            return applyStrictHttpHeaders(parseApiGwResponse(out), ctx);
        } catch (Exception e) {
            return new HttpShimResponse(
                    502,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"function invocation failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static HttpShimResponse invokeHttpV1(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler) {
        return invokeHttpV1(req, handler, null, null);
    }

    public static HttpShimResponse invokeHttpV1(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        LambdaContext ctx = buildContext(req, schemaMode, boundAuditActor);
        byte[] body = req.body() == null ? new byte[0] : req.body();
        if (ctx.schemaMode() == SchemaMode.STRICT_ENVELOPE && body.length > STRICT_MAX_SYNC_BYTES) {
            return new HttpShimResponse(
                    413,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"request payload exceeds 6 MiB strict envelope limit\"}"
                            .getBytes(StandardCharsets.UTF_8));
        }

        String path = req.path() == null ? "/" : req.path();
        String method = req.method() == null ? "GET" : req.method();
        ObjectNode event = MAPPER.createObjectNode();
        event.put("resource", "/{proxy+}");
        event.put("path", path);
        event.put("httpMethod", method);

        ObjectNode hdrs = event.putObject("headers");
        ObjectNode multiHdrs = event.putObject("multiValueHeaders");
        if (req.headers() != null) {
            for (Map.Entry<String, String> e : req.headers().entrySet()) {
                if (e.getKey() == null) {
                    continue;
                }
                String lk = e.getKey().toLowerCase(Locale.ROOT);
                String val = e.getValue() == null ? "" : e.getValue();
                hdrs.put(lk, val);
                multiHdrs.putArray(lk).add(val);
            }
        }

        Map<String, List<String>> qsMap = parseQueryString(req.queryString());
        if (qsMap.isEmpty()) {
            event.putNull("queryStringParameters");
            event.putNull("multiValueQueryStringParameters");
        } else {
            ObjectNode qsSingle = event.putObject("queryStringParameters");
            ObjectNode qsMulti = event.putObject("multiValueQueryStringParameters");
            for (Map.Entry<String, List<String>> e : qsMap.entrySet()) {
                if (!e.getValue().isEmpty()) {
                    qsSingle.put(e.getKey(), e.getValue().get(0));
                    ArrayNode arr = qsMulti.putArray(e.getKey());
                    for (String v : e.getValue()) {
                        arr.add(v);
                    }
                }
            }
        }

        String ct = LambdaContext.headerCI(req.headers(), "content-type");
        boolean isBinary = isBinaryPayload(ct, body);
        event.put("isBase64Encoded", isBinary);
        event.put("body", isBinary ? Base64.getEncoder().encodeToString(body) : new String(body, StandardCharsets.UTF_8));

        ObjectNode reqCtx = event.putObject("requestContext");
        reqCtx.put("requestId", ctx.awsRequestId());
        reqCtx.put("httpMethod", method);
        reqCtx.put("path", path);

        try {
            JsonNode out = invokeWithActor(ctx, req, () -> handler.apply(event, ctx));
            return applyStrictHttpHeaders(parseApiGwResponse(out), ctx);
        } catch (Exception e) {
            return new HttpShimResponse(
                    502,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"function invocation failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static HttpShimResponse invokeSqsPush(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler) {
        return invokeSqsPush(req, handler, null, null);
    }

    public static HttpShimResponse invokeSqsPush(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        LambdaContext ctx = buildContext(req, schemaMode, boundAuditActor);
        final JsonNode push;
        try {
            push = MAPPER.readTree(req.body() == null ? new byte[0] : req.body());
            if (push == null || !push.isObject()) {
                throw new IOException("expected JSON object");
            }
        } catch (Exception e) {
            return new HttpShimResponse(
                    400,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"invalid Pub/Sub JSON\"}".getBytes(StandardCharsets.UTF_8));
        }

        JsonNode msgNode = push.get("message");
        if (msgNode != null && !msgNode.isNull() && !msgNode.isObject()) {
            return new HttpShimResponse(
                    400,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"invalid Pub/Sub message\"}".getBytes(StandardCharsets.UTF_8));
        }
        JsonNode msg = (msgNode != null && msgNode.isObject()) ? msgNode : MAPPER.createObjectNode();

        String decoded = "";
        JsonNode dataNode = msg.get("data");
        if (dataNode != null && !dataNode.isNull()) {
            if (!dataNode.isTextual()) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid base64 message.data\"}".getBytes(StandardCharsets.UTF_8));
            }
            String b64Data = dataNode.asText();
            if (!b64Data.isEmpty()) {
                try {
                    byte[] rawBytes = Base64.getDecoder().decode(b64Data);
                    decoded = StandardCharsets.UTF_8.newDecoder()
                            .onMalformedInput(CodingErrorAction.REPORT)
                            .onUnmappableCharacter(CodingErrorAction.REPORT)
                            .decode(ByteBuffer.wrap(rawBytes))
                            .toString();
                } catch (IllegalArgumentException | CharacterCodingException e) {
                    return new HttpShimResponse(
                            400,
                            Map.of("content-type", "application/json"),
                            "{\"error\":\"invalid base64 message.data\"}".getBytes(StandardCharsets.UTF_8));
                }
            }
        }

        JsonNode attrsNode = msg.get("attributes");
        if (attrsNode != null && !attrsNode.isNull() && !attrsNode.isObject()) {
            return new HttpShimResponse(
                    400,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"invalid Pub/Sub attributes\"}".getBytes(StandardCharsets.UTF_8));
        }

        int deliveryAttempt = 1;
        JsonNode attemptNode = push.get("deliveryAttempt");
        if (attemptNode != null && !attemptNode.isNull()) {
            if (!attemptNode.isIntegralNumber() || !attemptNode.canConvertToInt()) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid Pub/Sub deliveryAttempt\"}".getBytes(StandardCharsets.UTF_8));
            }
            deliveryAttempt = attemptNode.asInt();
        }

        JsonNode msgIdNode = msg.get("messageId");
        String rawMsgId = (msgIdNode != null && msgIdNode.isTextual()) ? msgIdNode.asText() : "";
        String msgId = rawMsgId.isBlank() ? ctx.awsRequestId() : rawMsgId;

        ObjectNode event = MAPPER.createObjectNode();
        ArrayNode records = event.putArray("Records");
        ObjectNode rec = records.addObject();
        rec.put("messageId", msgId);
        rec.put("receiptHandle", "pubsub-push-" + msgId);
        ObjectNode attrs = rec.putObject("attributes");
        attrs.put("ApproximateReceiveCount", String.valueOf(deliveryAttempt));
        String ord = msg.path("orderingKey").asText("");
        if (!ord.isEmpty()) {
            attrs.put("MessageGroupId", ord);
        }
        if (ctx.schemaMode() == SchemaMode.STRICT_ENVELOPE) {
            attrs.put("MessageEnvelopeMode", "STRICT_ENVELOPE");
        } else {
            try {
                JsonNode inner = MAPPER.readTree(decoded);
                if (inner != null
                        && inner.isObject()
                        && "Notification".equals(inner.path("Type").asText(""))
                        && inner.has("Message")
                        && inner.get("Message").isTextual()) {
                    decoded = inner.get("Message").asText();
                }
            } catch (Exception ignored) {
                // Keep plain text / non-SNS JSON untouched
            }
        }
        rec.put("body", decoded);
        rec.put("eventSource", "aws:sqs");

        try {
            JsonNode res = invokeWithActor(ctx, req, () -> handler.apply(event, ctx));
            if (res != null && res.has("batchItemFailures") && res.get("batchItemFailures").size() > 0) {
                return new HttpShimResponse(
                        500,
                        Map.of("content-type", "application/json"),
                        MAPPER.writeValueAsBytes(res));
            }
            return new HttpShimResponse(
                    200,
                    Map.of("content-type", "application/json"),
                    MAPPER.writeValueAsBytes(res != null ? res : MAPPER.createObjectNode().put("status", "ok")));
        } catch (Exception e) {
            return new HttpShimResponse(
                    500,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"sqs handler failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static HttpShimResponse invokeS3CloudEvent(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler) {
        return invokeS3CloudEvent(req, handler, null, null);
    }

    public static HttpShimResponse invokeS3CloudEvent(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        LambdaContext ctx = buildContext(req, schemaMode, boundAuditActor);
        final JsonNode obj;
        try {
            obj = MAPPER.readTree(req.body() == null ? new byte[0] : req.body());
            if (obj == null || !obj.isObject()) {
                throw new IOException("expected JSON object");
            }
        } catch (Exception e) {
            return new HttpShimResponse(
                    400,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"invalid S3 CloudEvent\"}".getBytes(StandardCharsets.UTF_8));
        }

        if (ctx.schemaMode() == SchemaMode.STRICT_ENVELOPE && "s3:TestEvent".equals(obj.path("Event").asText(""))) {
            return new HttpShimResponse(
                    200,
                    Map.of("content-type", "application/json"),
                    "{\"event\":\"s3:TestEvent\"}".getBytes(StandardCharsets.UTF_8));
        }

        String ceType = LambdaContext.headerCI(req.headers(), "ce-type");
        String evName = ceType.endsWith(".deleted") ? "ObjectRemoved:Delete" : "ObjectCreated:Put";

        ObjectNode event = MAPPER.createObjectNode();
        ObjectNode rec = event.putArray("Records").addObject();
        rec.put("eventSource", "aws:s3");
        rec.put("eventName", evName);
        ObjectNode s3 = rec.putObject("s3");
        s3.putObject("bucket").put("name", obj.path("bucket").asText(""));
        ObjectNode s3Obj = s3.putObject("object");
        s3Obj.put("key", encodeS3ObjectKey(obj.path("name").asText("")));
        s3Obj.put("size", obj.path("size").asLong(0L));
        s3Obj.put("versionId", obj.path("generation").asText(""));
        if (ctx.schemaMode() == SchemaMode.STRICT_ENVELOPE) {
            s3.put("configurationId", "strict-envelope");
        }

        try {
            JsonNode res = invokeWithActor(ctx, req, () -> handler.apply(event, ctx));
            return new HttpShimResponse(
                    200,
                    Map.of("content-type", "application/json"),
                    MAPPER.writeValueAsBytes(res != null ? res : MAPPER.createObjectNode()));
        } catch (Exception e) {
            return new HttpShimResponse(
                    500,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"s3 handler failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static HttpShimResponse invokeDynamoDbStream(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler) {
        return invokeDynamoDbStream(req, handler, null, null);
    }

    public static HttpShimResponse invokeDynamoDbStream(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        LambdaContext ctx = buildContext(req, schemaMode, boundAuditActor);
        final JsonNode docEv;
        try {
            docEv = MAPPER.readTree(req.body() == null ? new byte[0] : req.body());
            if (docEv == null || !docEv.isObject()) {
                throw new IOException("expected JSON object");
            }
        } catch (Exception e) {
            return new HttpShimResponse(
                    400,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"invalid CloudEvent JSON\"}".getBytes(StandardCharsets.UTF_8));
        }

        JsonNode newFields = docEv.path("value").path("fields");
        JsonNode oldFields = docEv.path("oldValue").path("fields");
        ObjectNode newImg = newFields.isObject() && !newFields.isEmpty() ? firestoreFieldsToDdb(newFields) : null;
        ObjectNode oldImg = oldFields.isObject() && !oldFields.isEmpty() ? firestoreFieldsToDdb(oldFields) : null;

        String evName = (newImg != null && oldImg == null)
                ? "INSERT"
                : ((oldImg != null && newImg == null) ? "REMOVE" : "MODIFY");

        ObjectNode event = MAPPER.createObjectNode();
        ObjectNode rec = event.putArray("Records").addObject();
        rec.put("eventID", ctx.awsRequestId());
        rec.put("eventSource", "aws:dynamodb");
        rec.put("eventName", evName);
        ObjectNode ddb = rec.putObject("dynamodb");
        ddb.put("StreamViewType", "NEW_AND_OLD_IMAGES");
        if (newImg != null) {
            ddb.set("NewImage", newImg);
        }
        if (oldImg != null) {
            ddb.set("OldImage", oldImg);
        }

        try {
            JsonNode res = invokeWithActor(ctx, req, () -> handler.apply(event, ctx));
            return new HttpShimResponse(
                    200,
                    Map.of("content-type", "application/json"),
                    MAPPER.writeValueAsBytes(res != null ? res : MAPPER.createObjectNode()));
        } catch (Exception e) {
            return new HttpShimResponse(
                    500,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"dynamodb handler failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static HttpShimResponse invokeEventBridge(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler) {
        return invokeEventBridge(req, handler, null, null);
    }

    public static HttpShimResponse invokeEventBridge(
            NativeInvocation req,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        LambdaContext ctx = buildContext(req, schemaMode, boundAuditActor);
        final JsonNode detail;
        byte[] body = req.body() == null ? new byte[0] : req.body();
        String raw = new String(body, StandardCharsets.UTF_8).trim();
        if (raw.isEmpty()) {
            detail = MAPPER.createObjectNode();
        } else {
            try {
                detail = MAPPER.readTree(raw);
            } catch (Exception e) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid CloudEvent JSON\"}".getBytes(StandardCharsets.UTF_8));
            }
        }

        String ceType = LambdaContext.headerCI(req.headers(), "ce-type");
        String ceSource = LambdaContext.headerCI(req.headers(), "ce-source");
        ObjectNode event = MAPPER.createObjectNode();
        event.put("version", "0");
        event.put("id", ctx.awsRequestId());
        event.put("detail-type", ceType.isEmpty() ? "Scheduled Event" : ceType);
        event.put("source", ceSource.isEmpty() ? "aws.events" : ceSource);
        event.put("account", "000000000000");
        event.put("region", "us-east-1");
        event.set("detail", detail);

        try {
            JsonNode res = invokeWithActor(ctx, req, () -> handler.apply(event, ctx));
            return new HttpShimResponse(
                    200,
                    Map.of("content-type", "application/json"),
                    MAPPER.writeValueAsBytes(res != null ? res : MAPPER.createObjectNode()));
        } catch (Exception e) {
            return new HttpShimResponse(
                    500,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"eventbridge handler failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static ObjectNode firestoreFieldsToDdb(JsonNode fields) {
        ObjectNode out = MAPPER.createObjectNode();
        if (fields == null || !fields.isObject()) {
            return out;
        }
        Iterator<Map.Entry<String, JsonNode>> it = fields.fields();
        while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            ObjectNode conv = firestoreValueToDdb(e.getValue());
            if (conv != null) {
                out.set(e.getKey(), conv);
            }
        }
        return out;
    }

    private static ObjectNode firestoreValueToDdb(JsonNode val) {
        if (val == null || !val.isObject()) {
            return null;
        }
        ObjectNode item = MAPPER.createObjectNode();
        if (val.has("stringValue")) {
            item.put("S", val.get("stringValue").asText());
            return item;
        }
        if (val.has("integerValue")) {
            item.put("N", val.get("integerValue").asText());
            return item;
        }
        if (val.has("doubleValue")) {
            item.put("N", val.get("doubleValue").asText());
            return item;
        }
        if (val.has("booleanValue")) {
            item.put("BOOL", val.get("booleanValue").asBoolean());
            return item;
        }
        if (val.has("nullValue")) {
            item.put("NULL", true);
            return item;
        }
        if (val.has("bytesValue")) {
            item.put("B", val.get("bytesValue").asText());
            return item;
        }
        if (val.has("timestampValue")) {
            item.put("S", val.get("timestampValue").asText());
            return item;
        }
        if (val.has("referenceValue")) {
            item.put("S", val.get("referenceValue").asText());
            return item;
        }
        if (val.has("arrayValue")) {
            ArrayNode list = item.putArray("L");
            JsonNode values = val.path("arrayValue").path("values");
            if (values.isArray()) {
                for (JsonNode elem : values) {
                    ObjectNode conv = firestoreValueToDdb(elem);
                    if (conv != null) {
                        list.add(conv);
                    }
                }
            }
            return item;
        }
        if (val.has("mapValue")) {
            item.set("M", firestoreFieldsToDdb(val.path("mapValue").path("fields")));
            return item;
        }
        return null;
    }

    public static ServerlessShimClient<HttpServer> startHttpV2Server(
            int port,
            BiFunction<ObjectNode, LambdaContext, JsonNode> handler) throws IOException {
        HttpServer srv = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 0);
        srv.createContext("/", (HttpExchange ex) -> {
            byte[] body = ex.getRequestBody().readAllBytes();
            Map<String, String> hdrMap = new LinkedHashMap<>();
            Headers reqHdrs = ex.getRequestHeaders();
            for (Map.Entry<String, List<String>> e : reqHdrs.entrySet()) {
                if (e.getKey() != null && e.getValue() != null && !e.getValue().isEmpty()) {
                    hdrMap.put(e.getKey().toLowerCase(Locale.ROOT), String.join(",", e.getValue()));
                }
            }
            NativeInvocation inv = new NativeInvocation(
                    ex.getRequestMethod(),
                    ex.getRequestURI().getPath(),
                    ex.getRequestURI().getRawQuery(),
                    hdrMap,
                    body);
            HttpShimResponse resp = invokeHttpV2(inv, handler);
            for (Map.Entry<String, String> h : resp.headers().entrySet()) {
                ex.getResponseHeaders().set(h.getKey(), h.getValue());
            }
            for (String cookie : resp.cookies()) {
                ex.getResponseHeaders().add("Set-Cookie", cookie);
            }
            ex.sendResponseHeaders(resp.statusCode(), resp.body().length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(resp.body());
            }
        });
        srv.start();
        return new ServerlessShimClient<>(
                srv,
                "gcp-migration-bridges",
                "us-central1",
                "us-east-1",
                "000000000000",
                "lambda-http-v2",
                SchemaMode.fromEnv(),
                null,
                () -> srv.stop(0));
    }

    private static LambdaContext buildContext(
            NativeInvocation req,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        SchemaMode resolved = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
        return new LambdaContext(req, null, null, "shim", "$LATEST", 512, 300, resolved, boundAuditActor);
    }

    private static <T> T invokeWithActor(LambdaContext ctx, NativeInvocation req, Supplier<T> fn) {
        String sub = LambdaContext.headerCI(req.headers(), "ce-actorsubject");
        AuditActor actor = !sub.isEmpty()
                ? AuditActor.builder().actor(sub).build()
                : ctx.boundAuditActor().orElse(null);
        if (actor != null) {
            return ctx.withAuditActor(actor, fn);
        }
        return fn.get();
    }

    private static HttpShimResponse applyStrictHttpHeaders(HttpShimResponse resp, LambdaContext ctx) {
        if (ctx.schemaMode() != SchemaMode.STRICT_ENVELOPE) {
            return resp;
        }
        Map<String, String> hdrs = new LinkedHashMap<>(resp.headers());
        boolean hasReqId = hdrs.keySet().stream().anyMatch(k -> k.equalsIgnoreCase("x-amzn-requestid"));
        if (!hasReqId) {
            hdrs.put("x-amzn-requestid", ctx.awsRequestId());
        }
        boolean hasTrace = hdrs.keySet().stream().anyMatch(k -> k.equalsIgnoreCase("x-amzn-trace-id"));
        if (!hasTrace && ctx.xrayTraceId() != null && !ctx.xrayTraceId().isEmpty()) {
            hdrs.put("x-amzn-trace-id", ctx.xrayTraceId());
        }
        return new HttpShimResponse(resp.statusCode(), hdrs, resp.body(), resp.cookies());
    }

    private static boolean isBinaryPayload(String contentType, byte[] body) {
        String ct = contentType == null ? "" : contentType.toLowerCase(Locale.ROOT).trim();
        for (String prefix : BINARY_CT_PREFIXES) {
            if (ct.startsWith(prefix)) {
                return true;
            }
        }
        if (body == null || body.length == 0) {
            return false;
        }
        try {
            StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(body));
            return false;
        } catch (CharacterCodingException e) {
            return true;
        }
    }

    private static Map<String, List<String>> parseQueryString(String rawQuery) {
        Map<String, List<String>> out = new LinkedHashMap<>();
        if (rawQuery == null || rawQuery.isBlank()) {
            return out;
        }
        for (String pair : rawQuery.split("&")) {
            if (pair.isEmpty()) {
                continue;
            }
            int idx = pair.indexOf('=');
            String rawKey = idx >= 0 ? pair.substring(0, idx) : pair;
            String rawVal = idx >= 0 ? pair.substring(idx + 1) : "";
            String key = URLDecoder.decode(rawKey, StandardCharsets.UTF_8);
            String val = URLDecoder.decode(rawVal, StandardCharsets.UTF_8);
            if (!key.isEmpty()) {
                out.computeIfAbsent(key, k -> new ArrayList<>()).add(val);
            }
        }
        return out;
    }

    private static HttpShimResponse parseApiGwResponse(JsonNode out) throws IOException {
        if (out != null && out.isObject() && out.has("statusCode")) {
            int code = out.path("statusCode").asInt(200);
            Map<String, String> hdrs = new LinkedHashMap<>();
            if (out.has("headers") && out.get("headers").isObject()) {
                Iterator<Map.Entry<String, JsonNode>> it = out.get("headers").fields();
                while (it.hasNext()) {
                    Map.Entry<String, JsonNode> e = it.next();
                    hdrs.put(e.getKey(), e.getValue().asText());
                }
            }
            List<String> cookies = new ArrayList<>();
            if (out.has("cookies") && out.get("cookies").isArray()) {
                for (JsonNode c : out.get("cookies")) {
                    cookies.add(c.asText());
                }
            }
            byte[] bodyBytes;
            JsonNode bNode = out.get("body");
            if (bNode == null || bNode.isNull()) {
                bodyBytes = new byte[0];
            } else if (bNode.isTextual()) {
                String s = bNode.asText();
                bodyBytes = out.path("isBase64Encoded").asBoolean(false)
                        ? Base64.getDecoder().decode(s)
                        : s.getBytes(StandardCharsets.UTF_8);
            } else {
                bodyBytes = MAPPER.writeValueAsBytes(bNode);
            }
            return new HttpShimResponse(code, hdrs, bodyBytes, cookies);
        }
        return new HttpShimResponse(
                200,
                Map.of("content-type", "application/json"),
                MAPPER.writeValueAsBytes(out != null ? out : MAPPER.createObjectNode()));
    }
}

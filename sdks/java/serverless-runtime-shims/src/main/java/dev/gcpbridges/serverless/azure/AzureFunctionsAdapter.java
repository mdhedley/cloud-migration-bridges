package dev.gcpbridges.serverless.azure;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.serverless.ServerlessShimClient.HttpShimResponse;
import dev.gcpbridges.serverless.ServerlessShimClient.NativeInvocation;
import dev.gcpbridges.serverless.aws.LambdaContext;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Supplier;

/**
 * Azure Functions Stage 2 adapters for HTTP, Cosmos Change Feed, and Event Grid webhooks.
 */
public final class AzureFunctionsAdapter {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int STRICT_MAX_SYNC_BYTES = 6 * 1024 * 1024;

    private AzureFunctionsAdapter() {}

    public static HttpShimResponse invokeHttp(
            NativeInvocation req,
            BiFunction<NativeInvocation, AzureFunctionContext, JsonNode> handler) {
        return invokeHttp(req, handler, null, null);
    }

    public static HttpShimResponse invokeHttp(
            NativeInvocation req,
            BiFunction<NativeInvocation, AzureFunctionContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        AzureFunctionContext ctx = createContext(req, "http-trigger", schemaMode, boundAuditActor);
        byte[] body = req.body() == null ? new byte[0] : req.body();
        if (ctx.schemaMode() == SchemaMode.STRICT_ENVELOPE && body.length > STRICT_MAX_SYNC_BYTES) {
            return new HttpShimResponse(
                    413,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"request payload exceeds 6 MiB strict envelope limit\"}"
                            .getBytes(StandardCharsets.UTF_8));
        }
        try {
            JsonNode out = invokeWithActor(ctx, req, () -> handler.apply(req, ctx));
            HttpShimResponse base;
            if (out != null && out.isObject() && out.has("statusCode") && out.has("body")) {
                int code = out.path("statusCode").asInt(200);
                Map<String, String> hdrs = new LinkedHashMap<>();
                if (out.has("headers") && out.get("headers").isObject()) {
                    Iterator<Map.Entry<String, JsonNode>> it = out.get("headers").fields();
                    while (it.hasNext()) {
                        Map.Entry<String, JsonNode> e = it.next();
                        hdrs.put(e.getKey(), e.getValue().asText());
                    }
                }
                JsonNode bNode = out.get("body");
                byte[] outBytes;
                if (bNode == null || bNode.isNull()) {
                    outBytes = new byte[0];
                } else if (bNode.isTextual()) {
                    outBytes = bNode.asText().getBytes(StandardCharsets.UTF_8);
                } else {
                    outBytes = MAPPER.writeValueAsBytes(bNode);
                }
                base = new HttpShimResponse(code, hdrs, outBytes);
            } else {
                base = new HttpShimResponse(
                        200,
                        Map.of("content-type", "application/json"),
                        MAPPER.writeValueAsBytes(
                                out != null ? out : MAPPER.createObjectNode().put("status", "ok")));
            }
            return applyStrictAzureHeaders(base, ctx);
        } catch (Exception e) {
            return new HttpShimResponse(
                    500,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"azure http handler failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static HttpShimResponse invokeCosmosTrigger(
            NativeInvocation req,
            BiFunction<ArrayNode, AzureFunctionContext, JsonNode> handler) {
        return invokeCosmosTrigger(req, handler, null, null);
    }

    public static HttpShimResponse invokeCosmosTrigger(
            NativeInvocation req,
            BiFunction<ArrayNode, AzureFunctionContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        AzureFunctionContext ctx = createContext(req, "cosmos-trigger", schemaMode, boundAuditActor);
        ArrayNode docs = MAPPER.createArrayNode();
        byte[] body = req.body() == null ? new byte[0] : req.body();
        String raw = new String(body, StandardCharsets.UTF_8).trim();
        if (!raw.isEmpty()) {
            final JsonNode parsed;
            try {
                parsed = MAPPER.readTree(raw);
            } catch (Exception e) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid cosmos trigger JSON\"}".getBytes(StandardCharsets.UTF_8));
            }
            if (parsed == null || (!parsed.isArray() && !parsed.isObject())) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid cosmos trigger JSON\"}".getBytes(StandardCharsets.UTF_8));
            }
            if (parsed.isArray()) {
                for (JsonNode item : parsed) {
                    if (item == null || !item.isObject()) {
                        return new HttpShimResponse(
                                400,
                                Map.of("content-type", "application/json"),
                                "{\"error\":\"invalid cosmos trigger JSON\"}".getBytes(StandardCharsets.UTF_8));
                    }
                    docs.add(item);
                }
            } else {
                JsonNode embedded = parsed.get("Documents");
                if (embedded != null && !embedded.isNull()) {
                    if (!embedded.isArray()) {
                        return new HttpShimResponse(
                                400,
                                Map.of("content-type", "application/json"),
                                "{\"error\":\"invalid cosmos trigger Documents\"}".getBytes(StandardCharsets.UTF_8));
                    }
                    for (JsonNode item : embedded) {
                        if (item == null || !item.isObject()) {
                            return new HttpShimResponse(
                                    400,
                                    Map.of("content-type", "application/json"),
                                    "{\"error\":\"invalid cosmos trigger Documents\"}"
                                            .getBytes(StandardCharsets.UTF_8));
                        }
                        docs.add(item);
                    }
                } else {
                    docs.add(parsed);
                }
            }
        }
        try {
            JsonNode out = invokeWithActor(ctx, req, () -> handler.apply(docs, ctx));
            byte[] respBytes = out != null
                    ? MAPPER.writeValueAsBytes(out)
                    : MAPPER.writeValueAsBytes(Map.of("status", "processed", "documents", docs.size()));
            return new HttpShimResponse(200, Map.of("content-type", "application/json"), respBytes);
        } catch (Exception e) {
            return new HttpShimResponse(
                    500,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"cosmos handler failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static HttpShimResponse handleEventGridWebhook(NativeInvocation req) {
        return handleEventGridWebhook(req, null, null, null);
    }

    public static HttpShimResponse handleEventGridWebhook(
            NativeInvocation req,
            BiFunction<ArrayNode, AzureFunctionContext, JsonNode> handler) {
        return handleEventGridWebhook(req, handler, null, null);
    }

    public static HttpShimResponse handleEventGridWebhook(
            NativeInvocation req,
            BiFunction<ArrayNode, AzureFunctionContext, JsonNode> handler,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        if ("OPTIONS".equalsIgnoreCase(req.method())) {
            String origin = LambdaContext.headerCI(req.headers(), "WebHook-Request-Origin");
            if (origin.isEmpty()) {
                origin = "*";
            }
            return new HttpShimResponse(
                    200,
                    Map.of("WebHook-Allowed-Origin", origin, "WebHook-Allowed-Rate", "*"),
                    new byte[0]);
        }
        final ArrayNode events = MAPPER.createArrayNode();
        try {
            JsonNode parsed = MAPPER.readTree(req.body() == null ? new byte[0] : req.body());
            if (parsed == null || (!parsed.isArray() && !parsed.isObject())) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid webhook JSON\"}".getBytes(StandardCharsets.UTF_8));
            }
            if (parsed.isArray()) {
                for (JsonNode item : parsed) {
                    if (item == null || !item.isObject()) {
                        return new HttpShimResponse(
                                400,
                                Map.of("content-type", "application/json"),
                                "{\"error\":\"invalid webhook event object\"}".getBytes(StandardCharsets.UTF_8));
                    }
                    events.add(item);
                }
            } else {
                events.add(parsed);
            }
        } catch (Exception e) {
            return new HttpShimResponse(
                    400,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"invalid webhook JSON\"}".getBytes(StandardCharsets.UTF_8));
        }

        boolean isValidationHeader = "SubscriptionValidation"
                .equalsIgnoreCase(LambdaContext.headerCI(req.headers(), "aeg-event-type"));
        for (JsonNode ev : events) {
            JsonNode evTypeNode = ev.get("eventType");
            if (evTypeNode != null && !evTypeNode.isNull() && !evTypeNode.isTextual()) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid webhook eventType\"}".getBytes(StandardCharsets.UTF_8));
            }
            String evType = (evTypeNode != null && evTypeNode.isTextual()) ? evTypeNode.asText() : "";
            JsonNode dataNode = ev.get("data");
            if (dataNode != null && !dataNode.isNull() && !dataNode.isObject()) {
                return new HttpShimResponse(
                        400,
                        Map.of("content-type", "application/json"),
                        "{\"error\":\"invalid webhook event data\"}".getBytes(StandardCharsets.UTF_8));
            }
            if ("Microsoft.EventGrid.SubscriptionValidationEvent".equals(evType) || isValidationHeader) {
                if (dataNode != null && dataNode.isObject()) {
                    JsonNode codeNode = dataNode.get("validationCode");
                    if (codeNode != null && !codeNode.isNull() && !codeNode.isTextual()) {
                        return new HttpShimResponse(
                                400,
                                Map.of("content-type", "application/json"),
                                "{\"error\":\"invalid webhook validationCode\"}".getBytes(StandardCharsets.UTF_8));
                    }
                    String code = (codeNode != null && codeNode.isTextual()) ? codeNode.asText() : "";
                    if (!code.isEmpty()) {
                        try {
                            return new HttpShimResponse(
                                    200,
                                    Map.of("content-type", "application/json"),
                                    MAPPER.writeValueAsBytes(Map.of("validationResponse", code)));
                        } catch (Exception ignored) {
                            // unreachable for Map<String, String>
                        }
                    }
                }
            }
        }

        if (handler == null) {
            return new HttpShimResponse(
                    200,
                    Map.of("content-type", "application/json"),
                    "{\"status\":\"accepted\"}".getBytes(StandardCharsets.UTF_8));
        }
        AzureFunctionContext ctx = createContext(req, "eventgrid-webhook", schemaMode, boundAuditActor);
        try {
            JsonNode out = invokeWithActor(ctx, req, () -> handler.apply(events, ctx));
            byte[] respBytes = out != null
                    ? MAPPER.writeValueAsBytes(out)
                    : MAPPER.writeValueAsBytes(Map.of("status", "accepted", "count", events.size()));
            return new HttpShimResponse(200, Map.of("content-type", "application/json"), respBytes);
        } catch (Exception e) {
            return new HttpShimResponse(
                    500,
                    Map.of("content-type", "application/json"),
                    "{\"error\":\"webhook handler failed\"}".getBytes(StandardCharsets.UTF_8));
        }
    }

    public static AzureFunctionContext createContext(NativeInvocation req, String functionName) {
        return createContext(req, functionName, null, null);
    }

    public static AzureFunctionContext createContext(
            NativeInvocation req,
            String functionName,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        SchemaMode resolved = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
        return new AzureFunctionContext(req, null, functionName, resolved, boundAuditActor);
    }

    private static <T> T invokeWithActor(AzureFunctionContext ctx, NativeInvocation req, Supplier<T> fn) {
        String sub = LambdaContext.headerCI(req.headers(), "ce-actorsubject");
        AuditActor actor = !sub.isEmpty()
                ? AuditActor.builder().actor(sub).build()
                : ctx.boundAuditActor().orElse(null);
        if (actor != null) {
            return ctx.withAuditActor(actor, fn);
        }
        return fn.get();
    }

    private static HttpShimResponse applyStrictAzureHeaders(HttpShimResponse resp, AzureFunctionContext ctx) {
        if (ctx.schemaMode() != SchemaMode.STRICT_ENVELOPE) {
            return resp;
        }
        Map<String, String> hdrs = new LinkedHashMap<>(resp.headers());
        boolean hasInvId = hdrs.keySet().stream().anyMatch(k -> k.equalsIgnoreCase("x-ms-invocation-id"));
        if (!hasInvId) {
            hdrs.put("x-ms-invocation-id", ctx.invocationId());
        }
        return new HttpShimResponse(resp.statusCode(), hdrs, resp.body(), resp.cookies());
    }
}

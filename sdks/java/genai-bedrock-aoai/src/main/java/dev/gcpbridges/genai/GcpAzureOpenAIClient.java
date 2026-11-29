package dev.gcpbridges.genai;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.genai.Client;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class GcpAzureOpenAIClient extends BridgeClient<Client> implements AutoCloseable {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String projectId;
    private final String region;
    private final String modelArmorTemplate;
    private final boolean modelArmorEnabled;
    private final Map<String, String> routingMap;
    private final GenAiTransport transport;
    private final boolean ownsClient;

    public GcpAzureOpenAIClient(Client nativeClient) {
        this(
                nativeClient,
                SchemaMode.BILINGUAL_NATIVE,
                null,
                "e2e-project",
                "us-central1",
                "",
                true,
                Map.of(),
                new InMemoryGenAiTransport(),
                false);
    }

    protected GcpAzureOpenAIClient(
            Client nativeClient,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            String projectId,
            String region,
            String modelArmorTemplate,
            boolean modelArmorEnabled,
            Map<String, String> routingMap,
            GenAiTransport transport,
            boolean ownsClient) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.projectId = (projectId == null || projectId.isBlank()) ? "e2e-project" : projectId;
        this.region = (region == null || region.isBlank()) ? "us-central1" : region;
        this.modelArmorTemplate = modelArmorTemplate == null ? "" : modelArmorTemplate;
        this.modelArmorEnabled = modelArmorEnabled;
        this.routingMap = routingMap == null ? Map.of() : Map.copyOf(routingMap);
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        this.ownsClient = ownsClient;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public GcpAzureOpenAIClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpAzureOpenAIClient(
                nativeClient(),
                schemaMode(),
                actor,
                projectId,
                region,
                modelArmorTemplate,
                modelArmorEnabled,
                routingMap,
                transport,
                false);
    }

    private Map<String, String> outgoingHeaders(String srcOp) {
        AuditHeaders audit = buildAuditHeaders(AuditHeaderOptions.builder().srcOp(srcOp).build());
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Bridge-Schema-Mode", schemaMode().wireValue());
        if (!audit.requestReason().isEmpty()) {
            headers.put("X-Goog-Request-Reason", audit.requestReason());
        }
        effectiveAuditActor().ifPresent(actor -> {
            if (!actor.oidcToken().isEmpty()) {
                headers.put("Authorization", "Bearer " + actor.oidcToken());
            }
        });
        return headers;
    }

    private static RuntimeException mapAoaiError(RuntimeException ex) {
        if (ex instanceof GenAiBridgeException) {
            return ex;
        }
        String msg = ex.getMessage() == null ? "" : ex.getMessage();
        if (msg.contains("429") || msg.contains("RESOURCE_EXHAUSTED")) {
            return GenAiBridgeException.rateLimit(msg, 1);
        }
        return ex;
    }

    private static String extractPromptText(List<Map<String, Object>> messages) {
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> m : messages) {
            Object content = m.get("content");
            if (content instanceof String s) {
                if (!sb.isEmpty()) sb.append('\n');
                sb.append(s);
            }
        }
        return sb.toString();
    }

    private void enforcePromptArmor(String promptText, Map<String, String> headers) {
        if (modelArmorTemplate.isEmpty() && !modelArmorEnabled) {
            return;
        }
        String tmpl = ModelArmorGuardrail.resolveTemplate(projectId, region, modelArmorTemplate, null);
        GenAiTransport.SanitizationResult san;
        try {
            san = transport.sanitizeUserPrompt(tmpl, promptText, headers);
        } catch (RuntimeException ex) {
            throw mapAoaiError(ex);
        }
        if (san.matched()) {
            throw GenAiBridgeException.contentFilter(
                    "The response was filtered due to the prompt triggering Google Cloud Model Armor safety policy (ResponsibleAIPolicyViolation: jailbreak detected).");
        }
    }

    private static List<Map<String, Object>> sanitizeAoaiTools(List<Map<String, Object>> tools) {
        if (tools == null || tools.isEmpty()) {
            return null;
        }
        List<Map<String, Object>> cleaned = new ArrayList<>(tools.size());
        for (Map<String, Object> t : tools) {
            if (t == null) {
                continue;
            }
            Object fnObj = t.get("function");
            if (fnObj instanceof Map<?, ?> fnMap && fnMap.containsKey("parameters")) {
                Map<String, Object> cleanedFn = new LinkedHashMap<>();
                for (Map.Entry<?, ?> e : fnMap.entrySet()) {
                    cleanedFn.put(String.valueOf(e.getKey()), e.getValue());
                }
                cleanedFn.put("parameters", GenAiRouting.normalizeToolSchema(fnMap.get("parameters")));
                Map<String, Object> cleanedTool = new LinkedHashMap<>(t);
                cleanedTool.put("function", cleanedFn);
                cleaned.add(cleanedTool);
            } else {
                cleaned.add(t);
            }
        }
        return cleaned;
    }

    public Map<String, Object> chatCompletions(
            String model,
            List<Map<String, Object>> messages,
            Map<String, Object> responseFormat) {
        return chatCompletions(model, messages, null, responseFormat);
    }

    public Map<String, Object> chatCompletions(
            String model,
            List<Map<String, Object>> messages,
            List<Map<String, Object>> tools,
            Map<String, Object> responseFormat) {
        if (messages == null || messages.isEmpty()) {
            throw GenAiBridgeException.validation("messages must contain at least one message");
        }
        Map<String, String> headers = outgoingHeaders("aoai.ChatCompletionsCreate");
        enforcePromptArmor(extractPromptText(messages), headers);

        GenAiRouting.ModelTarget target = GenAiRouting.resolveModelTarget(
                model, projectId, region, routingMap, true);
        Map<String, Object> genCfg = new LinkedHashMap<>();
        if (responseFormat != null) {
            if ("json_object".equals(responseFormat.get("type"))) {
                genCfg.put("responseMimeType", "application/json");
            } else if ("json_schema".equals(responseFormat.get("type"))
                    && responseFormat.get("json_schema") instanceof Map<?, ?> js
                    && js.get("schema") != null) {
                genCfg.put("responseMimeType", "application/json");
                genCfg.put("responseSchema", GenAiRouting.normalizeToolSchema(js.get("schema")));
            }
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("contents", messages);
        payload.put("generationConfig", genCfg);
        List<Map<String, Object>> cleanedTools = sanitizeAoaiTools(tools);
        if (cleanedTools != null && !cleanedTools.isEmpty()) {
            payload.put("tools", cleanedTools);
        }

        Map<String, Object> resp;
        try {
            resp = transport.generateContent(target.resourcePath(), payload, headers);
        } catch (RuntimeException ex) {
            throw mapAoaiError(ex);
        }

        StringBuilder textOut = new StringBuilder();
        List<Map<String, Object>> toolCalls = new ArrayList<>();
        if (resp.get("candidates") instanceof List<?> cands && !cands.isEmpty() && cands.get(0) instanceof Map<?, ?> c0) {
            if (c0.get("content") instanceof Map<?, ?> cm && cm.get("parts") instanceof List<?> parts) {
                for (int i = 0; i < parts.size(); i++) {
                    if (parts.get(i) instanceof Map<?, ?> pm) {
                        if (pm.get("text") instanceof String s) {
                            textOut.append(s);
                        } else if (pm.get("functionCall") instanceof Map<?, ?> fc) {
                            String fnName = fc.get("name") == null ? "fn" : String.valueOf(fc.get("name"));
                            if (fnName.isEmpty()) {
                                fnName = "fn";
                            }
                            String existingId = fc.get("id") == null ? "" : String.valueOf(fc.get("id"));
                            Object argsObj = fc.get("args") == null ? Map.of() : fc.get("args");
                            String argsJson;
                            try {
                                argsJson = MAPPER.writeValueAsString(argsObj);
                            } catch (JsonProcessingException ex) {
                                throw new IllegalStateException("Failed to serialize tool call arguments", ex);
                            }
                            toolCalls.add(Map.of(
                                    "id", GenAiRouting.deterministicToolUseId(0, i, fnName, existingId),
                                    "type", "function",
                                    "function", Map.of("name", fnName, "arguments", argsJson)));
                        }
                    }
                }
            }
        }
        int inTok = 0;
        int outTok = 0;
        int totalTok = 0;
        if (resp.get("usageMetadata") instanceof Map<?, ?> um) {
            if (um.get("promptTokenCount") instanceof Number n) inTok = n.intValue();
            if (um.get("candidatesTokenCount") instanceof Number n) outTok = n.intValue();
            if (um.get("totalTokenCount") instanceof Number n) totalTok = n.intValue();
        }
        if (totalTok == 0) {
            totalTok = inTok + outTok;
        }
        Map<String, Object> msgObj = new LinkedHashMap<>();
        msgObj.put("role", "assistant");
        if (textOut.length() > 0 || toolCalls.isEmpty()) {
            msgObj.put("content", textOut.toString());
        } else {
            msgObj.put("content", null);
        }
        if (!toolCalls.isEmpty()) {
            msgObj.put("tool_calls", toolCalls);
        }
        String finishReason = toolCalls.isEmpty() ? "stop" : "tool_calls";
        return Map.of(
                "id", "chatcmpl-bridge",
                "object", "chat.completion",
                "created", Instant.now().getEpochSecond(),
                "model", model,
                "choices", List.of(Map.of(
                        "index", 0,
                        "message", msgObj,
                        "finish_reason", finishReason)),
                "usage", Map.of("prompt_tokens", inTok, "completion_tokens", outTok, "total_tokens", totalTok));
    }

    public List<Map<String, Object>> chatCompletionsStream(
            String model,
            List<Map<String, Object>> messages,
            boolean includeUsage) {
        if (messages == null || messages.isEmpty()) {
            throw GenAiBridgeException.validation("messages must contain at least one message");
        }
        Map<String, String> headers = outgoingHeaders("aoai.ChatCompletionsCreate");
        enforcePromptArmor(extractPromptText(messages), headers);

        GenAiRouting.ModelTarget target = GenAiRouting.resolveModelTarget(
                model, projectId, region, routingMap, true);
        List<Map<String, Object>> chunks;
        try {
            chunks = transport.streamGenerateContent(
                    target.resourcePath(), Map.of("contents", messages, "generationConfig", Map.of()), headers);
        } catch (RuntimeException ex) {
            throw mapAoaiError(ex);
        }

        long created = Instant.now().getEpochSecond();
        List<Map<String, Object>> sse = new ArrayList<>();
        sse.add(Map.of(
                "id", "chatcmpl-bridge",
                "object", "chat.completion.chunk",
                "created", created,
                "model", model,
                "choices", List.of(Map.of("index", 0, "delta", Map.of("role", "assistant")))));

        int inTok = 0;
        int outTok = 0;
        for (Map<String, Object> chunk : chunks) {
            if (chunk.get("candidates") instanceof List<?> cands && !cands.isEmpty() && cands.get(0) instanceof Map<?, ?> c0) {
                if (c0.get("content") instanceof Map<?, ?> cm && cm.get("parts") instanceof List<?> parts) {
                    for (Object p : parts) {
                        if (p instanceof Map<?, ?> pm && pm.get("text") instanceof String s) {
                            sse.add(Map.of(
                                    "id", "chatcmpl-bridge",
                                    "object", "chat.completion.chunk",
                                    "created", created,
                                    "model", model,
                                    "choices", List.of(Map.of("index", 0, "delta", Map.of("content", s)))));
                        }
                    }
                }
            }
            if (chunk.get("usageMetadata") instanceof Map<?, ?> um) {
                if (um.get("promptTokenCount") instanceof Number n) inTok = n.intValue();
                if (um.get("candidatesTokenCount") instanceof Number n) outTok = n.intValue();
            }
        }
        sse.add(Map.of(
                "id", "chatcmpl-bridge",
                "object", "chat.completion.chunk",
                "created", created,
                "model", model,
                "choices", List.of(Map.of("index", 0, "delta", Map.of(), "finish_reason", "stop"))));
        if (includeUsage) {
            sse.add(Map.of(
                    "id", "chatcmpl-bridge",
                    "object", "chat.completion.chunk",
                    "created", created,
                    "model", model,
                    "choices", List.of(),
                    "usage", Map.of("prompt_tokens", inTok, "completion_tokens", outTok, "total_tokens", inTok + outTok)));
        }
        sse.add(Map.of("done", Boolean.TRUE, "sse_terminal", "[DONE]"));
        return sse;
    }

    public Map<String, Object> responses(String model, String input, String instructions) {
        if (input == null || input.isEmpty()) {
            throw GenAiBridgeException.validation("input must not be empty");
        }
        Map<String, String> headers = outgoingHeaders("aoai.ResponsesCreate");
        String combined = (instructions != null && !instructions.isEmpty()) ? (instructions + "\n" + input) : input;
        enforcePromptArmor(combined, headers);

        GenAiRouting.ModelTarget target = GenAiRouting.resolveModelTarget(
                model, projectId, region, routingMap, true);
        Map<String, Object> resp;
        try {
            resp = transport.generateContent(
                    target.resourcePath(),
                    Map.of("contents", List.of(Map.of("role", "user", "parts", List.of(Map.of("text", combined))))),
                    headers);
        } catch (RuntimeException ex) {
            throw mapAoaiError(ex);
        }

        String textOut = "";
        if (resp.get("candidates") instanceof List<?> cands && !cands.isEmpty() && cands.get(0) instanceof Map<?, ?> c0) {
            if (c0.get("content") instanceof Map<?, ?> cm && cm.get("parts") instanceof List<?> parts && !parts.isEmpty()) {
                if (parts.get(0) instanceof Map<?, ?> p0 && p0.get("text") instanceof String s) {
                    textOut = s;
                }
            }
        }
        int inTok = 0;
        int outTok = 0;
        int totalTok = 0;
        if (resp.get("usageMetadata") instanceof Map<?, ?> um) {
            if (um.get("promptTokenCount") instanceof Number n) inTok = n.intValue();
            if (um.get("candidatesTokenCount") instanceof Number n) outTok = n.intValue();
            if (um.get("totalTokenCount") instanceof Number n) totalTok = n.intValue();
        }
        if (totalTok == 0) {
            totalTok = inTok + outTok;
        }
        return Map.of(
                "id", "resp-bridge",
                "object", "response",
                "status", "completed",
                "model", model,
                "output", List.of(Map.of(
                        "type", "message",
                        "role", "assistant",
                        "content", List.of(Map.of("type", "output_text", "text", textOut)))),
                "usage", Map.of(
                        "input_tokens", inTok,
                        "output_tokens", outTok,
                        "total_tokens", totalTok));
    }

    public Map<String, Object> embeddings(String model, List<String> inputs, Integer dimensions) {
        if (inputs == null || inputs.isEmpty() || inputs.stream().anyMatch(s -> s == null || s.isEmpty())) {
            throw GenAiBridgeException.validation("input must contain at least one non-empty string");
        }
        Map<String, String> headers = outgoingHeaders("aoai.EmbeddingsCreate");
        int dims = GenAiRouting.resolveEmbeddingDimensions(model, dimensions);
        GenAiRouting.ModelTarget target = GenAiRouting.resolveModelTarget(
                model, projectId, region, routingMap, false);
        Map<String, Object> pred;
        try {
            pred = transport.predictEmbeddings(target.resourcePath(), inputs, dims, headers);
        } catch (RuntimeException ex) {
            throw mapAoaiError(ex);
        }

        List<Map<String, Object>> data = new ArrayList<>();
        int totalTokens = 0;
        if (pred.get("predictions") instanceof List<?> preds) {
            for (int i = 0; i < preds.size(); i++) {
                if (preds.get(i) instanceof Map<?, ?> item && item.get("embeddings") instanceof Map<?, ?> emb) {
                    data.add(Map.of("object", "embedding", "index", i, "embedding", emb.get("values")));
                    if (emb.get("statistics") instanceof Map<?, ?> stats && stats.get("token_count") instanceof Number n) {
                        totalTokens += n.intValue();
                    }
                }
            }
        }
        return Map.of(
                "object", "list",
                "data", data,
                "model", model,
                "usage", Map.of("prompt_tokens", totalTokens, "total_tokens", totalTokens));
    }

    @Override
    public void close() {
        if (ownsClient) {
            nativeClient().close();
        }
    }

    public static final class Builder {
        private Client nativeClient;
        private SchemaMode schemaMode = SchemaMode.BILINGUAL_NATIVE;
        private AuditActor boundAuditActor;
        private String projectId = "e2e-project";
        private String region = "us-central1";
        private String modelArmorTemplate = "";
        private boolean modelArmorEnabled = true;
        private Map<String, String> routingMap = Map.of();
        private GenAiTransport transport = new InMemoryGenAiTransport();

        private Builder() {}

        public Builder nativeClient(Client nativeClient) { this.nativeClient = nativeClient; return this; }
        public Builder schemaMode(SchemaMode schemaMode) { this.schemaMode = schemaMode; return this; }
        public Builder schemaMode(String raw) { this.schemaMode = SchemaMode.parse(raw); return this; }
        public Builder boundAuditActor(AuditActor actor) { this.boundAuditActor = actor; return this; }
        public Builder projectId(String projectId) { this.projectId = projectId; return this; }
        public Builder region(String region) { this.region = region; return this; }
        public Builder modelArmorTemplate(String tmpl) { this.modelArmorTemplate = tmpl; return this; }
        public Builder modelArmorEnabled(boolean enabled) { this.modelArmorEnabled = enabled; return this; }
        public Builder routingMap(String rawJson) { this.routingMap = GenAiRouting.parseModelRoutingMap(rawJson); return this; }
        public Builder routingMap(Map<String, String> map) { this.routingMap = map == null ? Map.of() : Map.copyOf(map); return this; }
        public Builder transport(GenAiTransport transport) { this.transport = transport; return this; }

        public GcpAzureOpenAIClient build() {
            boolean owns = nativeClient == null;
            Client client = owns
                    ? Client.builder().apiKey("offline-stage2-placeholder").build()
                    : nativeClient;
            return new GcpAzureOpenAIClient(
                    client,
                    schemaMode,
                    boundAuditActor,
                    projectId,
                    region,
                    modelArmorTemplate,
                    modelArmorEnabled,
                    routingMap,
                    transport,
                    owns);
        }
    }
}

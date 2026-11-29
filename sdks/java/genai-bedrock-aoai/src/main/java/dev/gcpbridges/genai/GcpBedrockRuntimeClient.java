package dev.gcpbridges.genai;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.genai.Client;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class GcpBedrockRuntimeClient extends BridgeClient<Client> implements AutoCloseable {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String projectId;
    private final String region;
    private final String modelArmorTemplate;
    private final boolean modelArmorEnabled;
    private final boolean modelArmorScanOutput;
    private final Map<String, String> routingMap;
    private final boolean forceGeminiTranslation;
    private final GenAiTransport transport;
    private final boolean ownsClient;

    public GcpBedrockRuntimeClient(Client nativeClient) {
        this(
                nativeClient,
                SchemaMode.BILINGUAL_NATIVE,
                null,
                "e2e-project",
                "us-central1",
                "",
                true,
                false,
                Map.of(),
                false,
                new InMemoryGenAiTransport(),
                false);
    }

    protected GcpBedrockRuntimeClient(
            Client nativeClient,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            String projectId,
            String region,
            String modelArmorTemplate,
            boolean modelArmorEnabled,
            boolean modelArmorScanOutput,
            Map<String, String> routingMap,
            boolean forceGeminiTranslation,
            GenAiTransport transport,
            boolean ownsClient) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.projectId = (projectId == null || projectId.isBlank()) ? "e2e-project" : projectId;
        this.region = (region == null || region.isBlank()) ? "us-central1" : region;
        this.modelArmorTemplate = modelArmorTemplate == null ? "" : modelArmorTemplate;
        this.modelArmorEnabled = modelArmorEnabled;
        this.modelArmorScanOutput = modelArmorScanOutput;
        this.routingMap = routingMap == null ? Map.of() : Map.copyOf(routingMap);
        this.forceGeminiTranslation = forceGeminiTranslation;
        this.transport = Objects.requireNonNull(transport, "transport must not be null");
        this.ownsClient = ownsClient;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public GcpBedrockRuntimeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpBedrockRuntimeClient(
                nativeClient(),
                schemaMode(),
                actor,
                projectId,
                region,
                modelArmorTemplate,
                modelArmorEnabled,
                modelArmorScanOutput,
                routingMap,
                forceGeminiTranslation,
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

    private boolean shouldRunGuardrail(String guardrailId) {
        if (guardrailId != null && !guardrailId.isEmpty()) {
            ModelArmorGuardrail.validateGuardrailIdentifier(guardrailId);
            return true;
        }
        return !modelArmorTemplate.isEmpty() || modelArmorEnabled;
    }

    private static RuntimeException mapVertexError(RuntimeException ex) {
        if (ex instanceof GenAiBridgeException) {
            return ex;
        }
        String msg = ex.getMessage() == null ? "" : ex.getMessage();
        if (msg.contains("429") || msg.contains("RESOURCE_EXHAUSTED")) {
            return GenAiBridgeException.throttling(msg, 1);
        }
        return ex;
    }

    @SuppressWarnings("unchecked")
    private static String extractPromptText(List<Map<String, Object>> messages, List<Map<String, Object>> system) {
        StringBuilder sb = new StringBuilder();
        if (system != null) {
            for (Map<String, Object> item : system) {
                Object txt = item.get("text");
                if (txt instanceof String s) {
                    if (!sb.isEmpty()) sb.append('\n');
                    sb.append(s);
                }
            }
        }
        for (Map<String, Object> msg : messages) {
            Object rawContent = msg.get("content");
            if (rawContent instanceof List<?> blocks) {
                for (Object b : blocks) {
                    if (b instanceof Map<?, ?> blockMap && blockMap.get("text") instanceof String s) {
                        if (!sb.isEmpty()) sb.append('\n');
                        sb.append(s);
                    }
                }
            }
        }
        return sb.toString();
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> sanitizeToolConfig(Map<String, Object> toolConfig) {
        if (toolConfig == null) {
            return null;
        }
        Object rawTools = toolConfig.get("tools");
        if (!(rawTools instanceof List<?> tools)) {
            return toolConfig;
        }
        List<Object> cleaned = new ArrayList<>(tools.size());
        for (Object item : tools) {
            if (item instanceof Map<?, ?> toolMap && toolMap.get("toolSpec") instanceof Map<?, ?> specMap) {
                Map<String, Object> specCopy = new LinkedHashMap<>();
                for (Map.Entry<?, ?> e : specMap.entrySet()) {
                    specCopy.put(String.valueOf(e.getKey()), e.getValue());
                }
                if (specCopy.get("inputSchema") instanceof Map<?, ?> inSchema && inSchema.containsKey("json")) {
                    specCopy.put("inputSchema", Map.of("json", GenAiRouting.normalizeToolSchema(inSchema.get("json"))));
                }
                cleaned.add(Map.of("toolSpec", specCopy));
            } else {
                cleaned.add(item);
            }
        }
        Map<String, Object> out = new LinkedHashMap<>(toolConfig);
        out.put("tools", cleaned);
        return out;
    }

    public Map<String, Object> converse(
            String modelId,
            List<Map<String, Object>> messages,
            List<Map<String, Object>> system,
            Map<String, Object> inferenceConfig,
            Map<String, Object> toolConfig,
            String guardrailIdentifier) {
        if (messages == null || messages.isEmpty()) {
            throw GenAiBridgeException.validation("messages must contain at least one message");
        }
        Map<String, String> headers = outgoingHeaders("bedrock.Converse");
        if (shouldRunGuardrail(guardrailIdentifier)) {
            String tmpl = ModelArmorGuardrail.resolveTemplate(projectId, region, modelArmorTemplate, guardrailIdentifier);
            GenAiTransport.SanitizationResult san;
            try {
                san = transport.sanitizeUserPrompt(tmpl, extractPromptText(messages, system), headers);
            } catch (RuntimeException ex) {
                throw mapVertexError(ex);
            }
            if (san.matched()) {
                return Map.of(
                        "output", Map.of("message", Map.of(
                                "role", "assistant",
                                "content", List.of(Map.of("text", "Request blocked by Google Cloud Model Armor guardrail policy.")))),
                        "stopReason", "guardrail_intervened",
                        "usage", Map.of("inputTokens", 0, "outputTokens", 0, "totalTokens", 0),
                        "metrics", Map.of("latencyMs", 1),
                        "trace", Map.of("guardrail", Map.of(
                                "action", "INTERVENED",
                                "inputAssessment", Map.of("modelArmor", Map.of("filterMatchState", "MATCH_FOUND")))));
            }
        }

        GenAiRouting.ModelTarget target = GenAiRouting.resolveModelTarget(
                modelId, projectId, region, routingMap, forceGeminiTranslation);
        Map<String, Object> cleanedTools = sanitizeToolConfig(toolConfig);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("contents", messages);
        payload.put("generationConfig", inferenceConfig == null ? Map.of() : inferenceConfig);
        if (cleanedTools != null && cleanedTools.containsKey("tools")) {
            payload.put("tools", cleanedTools.get("tools"));
        }

        Map<String, Object> resp;
        try {
            resp = transport.generateContent(target.resourcePath(), payload, headers);
        } catch (RuntimeException ex) {
            throw mapVertexError(ex);
        }

        List<Map<String, Object>> outContent = new ArrayList<>();
        String stopReason = "end_turn";
        if (resp.get("candidates") instanceof List<?> cands && !cands.isEmpty() && cands.get(0) instanceof Map<?, ?> c0) {
            if (c0.get("content") instanceof Map<?, ?> contentMap && contentMap.get("parts") instanceof List<?> parts) {
                for (int i = 0; i < parts.size(); i++) {
                    if (parts.get(i) instanceof Map<?, ?> part) {
                        if (part.get("text") instanceof String txt) {
                            outContent.add(Map.of("text", txt));
                        } else if (part.get("functionCall") instanceof Map<?, ?> fc) {
                            String fnName = String.valueOf(fc.get("name"));
                            String existingId = fc.get("id") == null ? "" : String.valueOf(fc.get("id"));
                            outContent.add(Map.of("toolUse", Map.of(
                                    "toolUseId", GenAiRouting.deterministicToolUseId(0, i, fnName, existingId),
                                    "name", fnName,
                                    "input", fc.get("args") == null ? Map.of() : fc.get("args"))));
                            stopReason = "tool_use";
                        }
                    }
                }
            }
        }

        if (modelArmorScanOutput) {
            String tmpl = ModelArmorGuardrail.resolveTemplate(projectId, region, modelArmorTemplate, guardrailIdentifier);
            StringBuilder outText = new StringBuilder();
            for (Map<String, Object> c : outContent) {
                if (c.get("text") instanceof String s) {
                    if (!outText.isEmpty()) outText.append('\n');
                    outText.append(s);
                }
            }
            GenAiTransport.SanitizationResult outSan;
            try {
                outSan = transport.sanitizeModelResponse(tmpl, outText.toString(), headers);
            } catch (RuntimeException ex) {
                throw mapVertexError(ex);
            }
            if (outSan.matched()) {
                return Map.of(
                        "output", Map.of("message", Map.of(
                                "role", "assistant",
                                "content", List.of(Map.of("text", "Response blocked by Google Cloud Model Armor guardrail policy.")))),
                        "stopReason", "guardrail_intervened",
                        "usage", Map.of("inputTokens", 0, "outputTokens", 0, "totalTokens", 0));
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
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("output", Map.of("message", Map.of("role", "assistant", "content", outContent)));
        result.put("stopReason", stopReason);
        result.put("usage", Map.of("inputTokens", inTok, "outputTokens", outTok, "totalTokens", totalTok));
        result.put("metrics", Map.of("latencyMs", 5));
        if (schemaMode() == SchemaMode.STRICT_ENVELOPE) {
            result.put("_bridgeMeta", Map.of("targetResource", target.resourcePath(), "schemaMode", schemaMode().wireValue()));
        }
        return result;
    }

    public List<Map<String, Object>> converseStream(
            String modelId,
            List<Map<String, Object>> messages,
            List<Map<String, Object>> system,
            Map<String, Object> inferenceConfig,
            Map<String, Object> toolConfig,
            String guardrailIdentifier) {
        if (messages == null || messages.isEmpty()) {
            throw GenAiBridgeException.validation("messages must contain at least one message");
        }
        Map<String, String> headers = outgoingHeaders("bedrock.ConverseStream");
        List<Map<String, Object>> events = new ArrayList<>();
        if (shouldRunGuardrail(guardrailIdentifier)) {
            String tmpl = ModelArmorGuardrail.resolveTemplate(projectId, region, modelArmorTemplate, guardrailIdentifier);
            GenAiTransport.SanitizationResult san;
            try {
                san = transport.sanitizeUserPrompt(tmpl, extractPromptText(messages, system), headers);
            } catch (RuntimeException ex) {
                throw mapVertexError(ex);
            }
            if (san.matched()) {
                events.add(Map.of("messageStart", Map.of("role", "assistant")));
                events.add(Map.of("contentBlockStart", Map.of("contentBlockIndex", 0, "start", Map.of())));
                events.add(Map.of("contentBlockDelta", Map.of("contentBlockIndex", 0, "delta", Map.of("text", "Request blocked by Google Cloud Model Armor guardrail policy."))));
                events.add(Map.of("contentBlockStop", Map.of("contentBlockIndex", 0)));
                events.add(Map.of("messageStop", Map.of("stopReason", "guardrail_intervened")));
                events.add(Map.of("metadata", Map.of("usage", Map.of("inputTokens", 0, "outputTokens", 0, "totalTokens", 0))));
                return events;
            }
        }

        GenAiRouting.ModelTarget target = GenAiRouting.resolveModelTarget(
                modelId, projectId, region, routingMap, forceGeminiTranslation);
        Map<String, Object> cleanedTools = sanitizeToolConfig(toolConfig);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("contents", messages);
        payload.put("generationConfig", inferenceConfig == null ? Map.of() : inferenceConfig);
        if (cleanedTools != null && cleanedTools.containsKey("tools")) {
            payload.put("tools", cleanedTools.get("tools"));
        }

        List<Map<String, Object>> chunks;
        try {
            chunks = transport.streamGenerateContent(target.resourcePath(), payload, headers);
        } catch (RuntimeException ex) {
            throw mapVertexError(ex);
        }

        events.add(Map.of("messageStart", Map.of("role", "assistant")));
        events.add(Map.of("contentBlockStart", Map.of("contentBlockIndex", 0, "start", Map.of())));
        int inTok = 0;
        int outTok = 0;
        for (Map<String, Object> chunk : chunks) {
            if (chunk.get("candidates") instanceof List<?> cands && !cands.isEmpty() && cands.get(0) instanceof Map<?, ?> c0) {
                if (c0.get("content") instanceof Map<?, ?> contentMap && contentMap.get("parts") instanceof List<?> parts) {
                    for (Object partObj : parts) {
                        if (partObj instanceof Map<?, ?> p && p.get("text") instanceof String txt) {
                            events.add(Map.of("contentBlockDelta", Map.of("contentBlockIndex", 0, "delta", Map.of("text", txt))));
                        }
                    }
                }
            }
            if (chunk.get("usageMetadata") instanceof Map<?, ?> um) {
                if (um.get("promptTokenCount") instanceof Number n) inTok = n.intValue();
                if (um.get("candidatesTokenCount") instanceof Number n) outTok = n.intValue();
            }
        }
        events.add(Map.of("contentBlockStop", Map.of("contentBlockIndex", 0)));
        events.add(Map.of("messageStop", Map.of("stopReason", "end_turn")));
        events.add(Map.of("metadata", Map.of(
                "usage", Map.of("inputTokens", inTok, "outputTokens", outTok, "totalTokens", inTok + outTok),
                "metrics", Map.of("latencyMs", 5))));
        return events;
    }

    public Map<String, Object> invokeModel(String modelId, String jsonBody) {
        if (jsonBody == null) {
            throw GenAiBridgeException.validation("InvokeModel body must be a JSON object");
        }
        Map<String, Object> parsed;
        try {
            parsed = MAPPER.readValue(jsonBody, new TypeReference<>() {});
        } catch (Exception ex) {
            throw GenAiBridgeException.validation("Invalid InvokeModel JSON: " + ex.getMessage());
        }
        if (parsed == null) {
            throw GenAiBridgeException.validation("InvokeModel body must be a JSON object");
        }
        Map<String, String> headers = outgoingHeaders("bedrock.InvokeModel");
        GenAiRouting.ModelTarget target = GenAiRouting.resolveModelTarget(
                modelId, projectId, region, routingMap, forceGeminiTranslation);

        if ("predict".equals(target.endpointMode())) {
            String textIn = String.valueOf(parsed.getOrDefault("inputText", ""));
            Integer dimsArg = parsed.get("dimensions") instanceof Number n ? n.intValue() : null;
            int dims = GenAiRouting.resolveEmbeddingDimensions(modelId, dimsArg);
            Map<String, Object> emb;
            try {
                emb = transport.predictEmbeddings(target.resourcePath(), List.of(textIn), dims, headers);
            } catch (RuntimeException ex) {
                throw mapVertexError(ex);
            }
            if (emb.get("predictions") instanceof List<?> preds && !preds.isEmpty() && preds.get(0) instanceof Map<?, ?> p0) {
                if (p0.get("embeddings") instanceof Map<?, ?> embMap) {
                    int tokCount = 0;
                    if (embMap.get("statistics") instanceof Map<?, ?> stats && stats.get("token_count") instanceof Number n) {
                        tokCount = n.intValue();
                    }
                    if (tokCount == 0) {
                        tokCount = 4;
                    }
                    return Map.of("embedding", embMap.get("values"), "inputTextTokenCount", tokCount);
                }
            }
            return Map.of("embedding", List.of(), "inputTextTokenCount", 0);
        }

        Map<String, Object> rewritten = GenAiRouting.rewriteAnthropicVersion(parsed);
        Map<String, Object> resp;
        try {
            resp = transport.generateContent(target.resourcePath(), rewritten, headers);
        } catch (RuntimeException ex) {
            throw mapVertexError(ex);
        }
        String textOut = "";
        if (resp.get("candidates") instanceof List<?> cands && !cands.isEmpty() && cands.get(0) instanceof Map<?, ?> c0) {
            if (c0.get("content") instanceof Map<?, ?> contentMap && contentMap.get("parts") instanceof List<?> parts && !parts.isEmpty()) {
                if (parts.get(0) instanceof Map<?, ?> p0 && p0.get("text") instanceof String s) {
                    textOut = s;
                }
            }
        }
        int inTok = 0;
        int outTok = 0;
        if (resp.get("usageMetadata") instanceof Map<?, ?> um) {
            if (um.get("promptTokenCount") instanceof Number n) inTok = n.intValue();
            if (um.get("candidatesTokenCount") instanceof Number n) outTok = n.intValue();
        }
        return Map.of(
                "id", "msg_bridge",
                "type", "message",
                "role", "assistant",
                "content", List.of(Map.of("type", "text", "text", textOut)),
                "model", target.modelId(),
                "stop_reason", "end_turn",
                "usage", Map.of("input_tokens", inTok, "output_tokens", outTok),
                "_vertexPayload", rewritten);
    }

    public List<Map<String, Object>> invokeModelWithResponseStream(String modelId, String jsonBody) {
        Map<String, Object> res = invokeModel(modelId, jsonBody);
        String textOut = "";
        if (res.get("content") instanceof List<?> list && !list.isEmpty() && list.get(0) instanceof Map<?, ?> m) {
            textOut = m.get("text") instanceof String s ? s : "";
        }
        try {
            String chunkJson = MAPPER.writeValueAsString(Map.of(
                    "type", "content_block_delta",
                    "delta", Map.of("type", "text_delta", "text", textOut)));
            String b64 = Base64.getEncoder().encodeToString(chunkJson.getBytes(StandardCharsets.UTF_8));
            return List.of(Map.of("chunk", Map.of("bytes", b64)));
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        }
    }

    public Map<String, Object> applyGuardrail(String guardrailIdentifier, String source, List<String> texts) {
        ModelArmorGuardrail.validateGuardrailIdentifier(guardrailIdentifier);
        Map<String, String> headers = outgoingHeaders("bedrock.ApplyGuardrail");
        String tmpl = ModelArmorGuardrail.resolveTemplate(projectId, region, modelArmorTemplate, guardrailIdentifier);
        String joined = texts == null ? "" : String.join("\n", texts);
        GenAiTransport.SanitizationResult res;
        try {
            res = "OUTPUT".equalsIgnoreCase(source)
                    ? transport.sanitizeModelResponse(tmpl, joined, headers)
                    : transport.sanitizeUserPrompt(tmpl, joined, headers);
        } catch (RuntimeException ex) {
            throw mapVertexError(ex);
        }
        if (res.matched()) {
            return Map.of(
                    "action", "GUARDRAIL_INTERVENED",
                    "outputs", List.of(Map.of("text", "Blocked by Google Cloud Model Armor guardrail policy.")),
                    "assessments", List.of(Map.of("modelArmor", Map.of("filterMatchState", "MATCH_FOUND", "template", tmpl))));
        }
        return Map.of(
                "action", "NONE",
                "outputs", List.of(),
                "assessments", List.of(Map.of("modelArmor", Map.of("filterMatchState", "NO_MATCH_FOUND", "template", tmpl))));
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
        private boolean modelArmorScanOutput = false;
        private Map<String, String> routingMap = Map.of();
        private boolean forceGeminiTranslation = false;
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
        public Builder modelArmorScanOutput(boolean scan) { this.modelArmorScanOutput = scan; return this; }
        public Builder routingMap(String rawJson) { this.routingMap = GenAiRouting.parseModelRoutingMap(rawJson); return this; }
        public Builder routingMap(Map<String, String> map) { this.routingMap = map == null ? Map.of() : Map.copyOf(map); return this; }
        public Builder forceGeminiTranslation(boolean force) { this.forceGeminiTranslation = force; return this; }
        public Builder transport(GenAiTransport transport) { this.transport = transport; return this; }

        public GcpBedrockRuntimeClient build() {
            boolean owns = nativeClient == null;
            Client client = owns
                    ? Client.builder().apiKey("offline-stage2-placeholder").build()
                    : nativeClient;
            return new GcpBedrockRuntimeClient(
                    client,
                    schemaMode,
                    boundAuditActor,
                    projectId,
                    region,
                    modelArmorTemplate,
                    modelArmorEnabled,
                    modelArmorScanOutput,
                    routingMap,
                    forceGeminiTranslation,
                    transport,
                    owns);
        }
    }
}

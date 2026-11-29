package dev.gcpbridges.genai;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class InMemoryGenAiTransport implements GenAiTransport {
    public record RecordedCall(
            String op,
            String resourcePath,
            String template,
            String text,
            Map<String, Object> payload,
            Map<String, String> headers) {}

    private final String responseText;
    private final List<RecordedCall> calls = new ArrayList<>();
    private RuntimeException nextError;

    public InMemoryGenAiTransport() {
        this("mockgcp-gemini-response");
    }

    public InMemoryGenAiTransport(String responseText) {
        this.responseText = responseText;
    }

    public void setNextError(RuntimeException nextError) {
        this.nextError = nextError;
    }

    public List<RecordedCall> calls() {
        return List.copyOf(calls);
    }

    private void maybeThrow() {
        if (nextError != null) {
            throw nextError;
        }
    }

    @Override
    public SanitizationResult sanitizeUserPrompt(String template, String text, Map<String, String> headers) {
        calls.add(new RecordedCall("sanitizeUserPrompt", "", template, text, Map.of(), Map.copyOf(headers)));
        maybeThrow();
        String sig = ModelArmorGuardrail.matchInjectionSignature(text);
        return new SanitizationResult(sig.isEmpty() ? "NO_MATCH_FOUND" : "MATCH_FOUND", template, sig);
    }

    @Override
    public SanitizationResult sanitizeModelResponse(String template, String text, Map<String, String> headers) {
        calls.add(new RecordedCall("sanitizeModelResponse", "", template, text, Map.of(), Map.copyOf(headers)));
        maybeThrow();
        String sig = ModelArmorGuardrail.matchInjectionSignature(text);
        return new SanitizationResult(sig.isEmpty() ? "NO_MATCH_FOUND" : "MATCH_FOUND", template, sig);
    }

    @Override
    public Map<String, Object> generateContent(
            String resourcePath, Map<String, Object> payload, Map<String, String> headers) {
        calls.add(new RecordedCall("generateContent", resourcePath, "", "", Map.copyOf(payload), Map.copyOf(headers)));
        maybeThrow();
        Map<String, Object> cand = Map.of(
                "content", Map.of("role", "model", "parts", List.of(Map.of("text", responseText))),
                "finishReason", "STOP");
        return Map.of(
                "candidates", List.of(cand),
                "usageMetadata", Map.of("promptTokenCount", 12, "candidatesTokenCount", 6, "totalTokenCount", 18));
    }

    @Override
    public List<Map<String, Object>> streamGenerateContent(
            String resourcePath, Map<String, Object> payload, Map<String, String> headers) {
        calls.add(new RecordedCall("streamGenerateContent", resourcePath, "", "", Map.copyOf(payload), Map.copyOf(headers)));
        maybeThrow();
        String[] words = responseText.split(" ");
        List<Map<String, Object>> out = new ArrayList<>(words.length);
        for (int i = 0; i < words.length; i++) {
            String piece = i == 0 ? words[i] : " " + words[i];
            boolean isLast = i == words.length - 1;
            Map<String, Object> cand = new LinkedHashMap<>();
            cand.put("content", Map.of("role", "model", "parts", List.of(Map.of("text", piece))));
            if (isLast) {
                cand.put("finishReason", "STOP");
            }
            Map<String, Object> chunk = new LinkedHashMap<>();
            chunk.put("candidates", List.of(cand));
            if (isLast) {
                chunk.put("usageMetadata", Map.of("promptTokenCount", 12, "candidatesTokenCount", 6, "totalTokenCount", 18));
            }
            out.add(chunk);
        }
        return out;
    }

    @Override
    public Map<String, Object> predictEmbeddings(
            String resourcePath, List<String> texts, int outputDimensionality, Map<String, String> headers) {
        calls.add(new RecordedCall("predict", resourcePath, "", "", Map.of("dimensions", outputDimensionality), Map.copyOf(headers)));
        maybeThrow();
        List<Map<String, Object>> preds = new ArrayList<>(texts.size());
        for (int i = 0; i < texts.size(); i++) {
            List<Double> vals = new ArrayList<>(outputDimensionality);
            for (int j = 0; j < outputDimensionality; j++) {
                double v = Double.parseDouble(String.format(Locale.ROOT, "%.6f", 0.01 * (((i + j) % 17) + 1)));
                vals.add(v);
            }
            preds.add(Map.of("embeddings", Map.of(
                    "values", vals,
                    "statistics", Map.of("token_count", 4, "truncated", Boolean.FALSE))));
        }
        return Map.of("predictions", preds);
    }
}

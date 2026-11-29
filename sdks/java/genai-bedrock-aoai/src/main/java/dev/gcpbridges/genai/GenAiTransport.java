package dev.gcpbridges.genai;

import java.util.List;
import java.util.Map;

public interface GenAiTransport {
    record SanitizationResult(String filterMatchState, String template, String matchedSignature) {
        public boolean matched() {
            return "MATCH_FOUND".equals(filterMatchState);
        }
    }

    SanitizationResult sanitizeUserPrompt(String template, String text, Map<String, String> headers);

    SanitizationResult sanitizeModelResponse(String template, String text, Map<String, String> headers);

    Map<String, Object> generateContent(String resourcePath, Map<String, Object> payload, Map<String, String> headers);

    List<Map<String, Object>> streamGenerateContent(
            String resourcePath, Map<String, Object> payload, Map<String, String> headers);

    Map<String, Object> predictEmbeddings(
            String resourcePath, List<String> texts, int outputDimensionality, Map<String, String> headers);
}

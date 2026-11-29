package dev.gcpbridges.genai;

import java.util.LinkedHashMap;
import java.util.Map;

public class GenAiBridgeException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private final String code;
    private final int statusCode;
    private final String errorOrigin;
    private final Integer retryAfter;

    public GenAiBridgeException(String code, String message, int statusCode, String errorOrigin, Integer retryAfter) {
        super(code + ": " + message);
        this.code = code;
        this.statusCode = statusCode;
        this.errorOrigin = errorOrigin;
        this.retryAfter = retryAfter;
    }

    public String code() {
        return code;
    }

    public int statusCode() {
        return statusCode;
    }

    public String errorOrigin() {
        return errorOrigin;
    }

    public Integer retryAfter() {
        return retryAfter;
    }

    public static GenAiBridgeException validation(String message) {
        return new GenAiBridgeException("ValidationException", message, 400, "bridge-validation", null);
    }

    public static GenAiBridgeException throttling(String message, int retryAfter) {
        return new GenAiBridgeException("ThrottlingException", message, 429, "gcp-quota", retryAfter);
    }

    public static GenAiBridgeException rateLimit(String message, int retryAfter) {
        return new GenAiBridgeException("rate_limit_exceeded", message, 429, "gcp-quota", retryAfter);
    }

    public static ContentFilterException contentFilter(String message) {
        return new ContentFilterException(message);
    }

    public static final class ContentFilterException extends GenAiBridgeException {
        private static final long serialVersionUID = 1L;

        public ContentFilterException(String message) {
            super("content_filter", message, 400, "gcp-model-armor", null);
        }

        public Map<String, Object> toAoaiErrorPayload() {
            Map<String, Object> jailbreak = Map.of("filtered", Boolean.TRUE, "detected", Boolean.TRUE);
            Map<String, Object> inner = Map.of(
                    "code", "ResponsibleAIPolicyViolation",
                    "content_filter_result", Map.of("jailbreak", jailbreak));
            Map<String, Object> err = new LinkedHashMap<>();
            err.put("message", getMessage());
            err.put("type", "invalid_request_error");
            err.put("param", "prompt");
            err.put("code", "content_filter");
            err.put("status", 400);
            err.put("innererror", inner);
            return Map.of("error", err);
        }
    }
}

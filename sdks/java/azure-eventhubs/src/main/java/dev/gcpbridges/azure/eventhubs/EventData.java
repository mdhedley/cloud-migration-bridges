package dev.gcpbridges.azure.eventhubs;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Source-compatible Azure Event Hubs event payload.
 */
public final class EventData {
    private final byte[] body;
    private final String contentType;
    private final String messageId;
    private final String correlationId;
    private final Map<String, String> properties;

    public EventData(byte[] body) {
        this(body, null, null, null, Map.of());
    }

    public EventData(String body) {
        this(body != null ? body.getBytes(StandardCharsets.UTF_8) : new byte[0],
                "text/plain; charset=utf-8",
                null,
                null,
                Map.of());
    }

    public EventData(
            byte[] body,
            String contentType,
            String messageId,
            String correlationId,
            Map<String, String> properties) {
        this.body = body != null ? body.clone() : new byte[0];
        this.contentType = contentType;
        this.messageId = messageId;
        this.correlationId = correlationId;
        this.properties = properties == null || properties.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(properties));
    }

    public static Builder builder() {
        return new Builder();
    }

    public byte[] body() {
        return body.clone();
    }

    public String bodyAsString() {
        return new String(body, StandardCharsets.UTF_8);
    }

    public String contentType() {
        return contentType;
    }

    public String messageId() {
        return messageId;
    }

    public String correlationId() {
        return correlationId;
    }

    public Map<String, String> properties() {
        return properties;
    }

    public static final class Builder {
        private byte[] body = new byte[0];
        private String contentType;
        private String messageId;
        private String correlationId;
        private final Map<String, String> properties = new LinkedHashMap<>();

        public Builder body(byte[] body) {
            this.body = body != null ? body.clone() : new byte[0];
            return this;
        }

        public Builder body(String body) {
            this.body = body != null ? body.getBytes(StandardCharsets.UTF_8) : new byte[0];
            if (this.contentType == null) {
                this.contentType = "text/plain; charset=utf-8";
            }
            return this;
        }

        public Builder contentType(String contentType) {
            this.contentType = contentType;
            return this;
        }

        public Builder messageId(String messageId) {
            this.messageId = messageId;
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder property(String key, String value) {
            Objects.requireNonNull(key, "key");
            if (value != null) {
                this.properties.put(key, value);
            }
            return this;
        }

        public Builder properties(Map<String, String> properties) {
            if (properties != null) {
                this.properties.putAll(properties);
            }
            return this;
        }

        public EventData build() {
            return new EventData(body, contentType, messageId, correlationId, properties);
        }
    }
}

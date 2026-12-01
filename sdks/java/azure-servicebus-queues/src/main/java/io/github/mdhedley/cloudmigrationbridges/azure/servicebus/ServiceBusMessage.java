package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Outbound Azure Service Bus message payload and metadata for Stage 2 publishing.
 */
public final class ServiceBusMessage {
    private final byte[] body;
    private final String messageId;
    private final String subject;
    private final String contentType;
    private final String correlationId;
    private final String sessionId;
    private final String partitionKey;
    private final String replyTo;
    private final String to;
    private final Map<String, Object> applicationProperties;

    private ServiceBusMessage(Builder builder) {
        this.body = builder.body.clone();
        this.messageId = builder.messageId;
        this.subject = builder.subject;
        this.contentType = builder.contentType;
        this.correlationId = builder.correlationId;
        this.sessionId = builder.sessionId;
        this.partitionKey = builder.partitionKey;
        this.replyTo = builder.replyTo;
        this.to = builder.to;
        this.applicationProperties = Collections.unmodifiableMap(new LinkedHashMap<>(builder.applicationProperties));
    }

    public static Builder builder(String body) {
        return new Builder(Objects.requireNonNull(body, "body must not be null").getBytes(StandardCharsets.UTF_8));
    }

    public static Builder builder(byte[] body) {
        return new Builder(Objects.requireNonNull(body, "body must not be null"));
    }

    public byte[] body() {
        return body.clone();
    }

    public String messageId() {
        return messageId;
    }

    public String subject() {
        return subject;
    }

    public String contentType() {
        return contentType;
    }

    public String correlationId() {
        return correlationId;
    }

    public String sessionId() {
        return sessionId;
    }

    public String partitionKey() {
        return partitionKey;
    }

    public String replyTo() {
        return replyTo;
    }

    public String to() {
        return to;
    }

    public Map<String, Object> applicationProperties() {
        return applicationProperties;
    }

    public static final class Builder {
        private final byte[] body;
        private String messageId;
        private String subject;
        private String contentType;
        private String correlationId;
        private String sessionId;
        private String partitionKey;
        private String replyTo;
        private String to;
        private final Map<String, Object> applicationProperties = new LinkedHashMap<>();

        private Builder(byte[] body) {
            this.body = body.clone();
        }

        public Builder messageId(String messageId) {
            this.messageId = messageId;
            return this;
        }

        public Builder subject(String subject) {
            this.subject = subject;
            return this;
        }

        public Builder contentType(String contentType) {
            this.contentType = contentType;
            return this;
        }

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder sessionId(String sessionId) {
            this.sessionId = sessionId;
            return this;
        }

        public Builder partitionKey(String partitionKey) {
            this.partitionKey = partitionKey;
            return this;
        }

        public Builder replyTo(String replyTo) {
            this.replyTo = replyTo;
            return this;
        }

        public Builder to(String to) {
            this.to = to;
            return this;
        }

        public Builder applicationProperty(String key, Object value) {
            this.applicationProperties.put(Objects.requireNonNull(key, "key"), value);
            return this;
        }

        public Builder applicationProperties(Map<String, ?> props) {
            if (props != null) {
                this.applicationProperties.putAll(props);
            }
            return this;
        }

        public ServiceBusMessage build() {
            return new ServiceBusMessage(this);
        }
    }
}

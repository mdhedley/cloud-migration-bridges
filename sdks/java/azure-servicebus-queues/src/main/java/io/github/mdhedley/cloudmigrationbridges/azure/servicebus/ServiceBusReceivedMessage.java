package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Received Azure Service Bus message containing mixed-endian .NET Guid {@code deliveryTag}
 * and settleable {@code lockToken}.
 */
public final class ServiceBusReceivedMessage {
    private final byte[] body;
    private final String messageId;
    private final String lockToken;
    private final byte[] deliveryTag;
    private final long sequenceNumber;
    private final int deliveryCount;
    private final String subject;
    private final String contentType;
    private final String correlationId;
    private final String sessionId;
    private final Map<String, String> applicationProperties;

    ServiceBusReceivedMessage(
            byte[] body,
            String messageId,
            String lockToken,
            byte[] deliveryTag,
            long sequenceNumber,
            int deliveryCount,
            String subject,
            String contentType,
            String correlationId,
            String sessionId,
            Map<String, String> applicationProperties) {
        this.body = body.clone();
        this.messageId = messageId;
        this.lockToken = lockToken;
        this.deliveryTag = deliveryTag.clone();
        this.sequenceNumber = sequenceNumber;
        this.deliveryCount = deliveryCount;
        this.subject = subject;
        this.contentType = contentType;
        this.correlationId = correlationId;
        this.sessionId = sessionId;
        this.applicationProperties = Collections.unmodifiableMap(new LinkedHashMap<>(applicationProperties));
    }

    public byte[] body() {
        return body.clone();
    }

    public String messageId() {
        return messageId;
    }

    public String lockToken() {
        return lockToken;
    }

    public byte[] deliveryTag() {
        return deliveryTag.clone();
    }

    public long sequenceNumber() {
        return sequenceNumber;
    }

    public int deliveryCount() {
        return deliveryCount;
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

    public Map<String, String> applicationProperties() {
        return applicationProperties;
    }
}

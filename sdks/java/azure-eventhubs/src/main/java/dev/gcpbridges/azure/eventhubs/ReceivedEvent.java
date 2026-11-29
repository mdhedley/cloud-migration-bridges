package dev.gcpbridges.azure.eventhubs;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Event received from a Cloud Pub/Sub partition subscription.
 */
public final class ReceivedEvent {
    private final byte[] body;
    private final long sequenceNumber;
    private final String offset;
    private final Instant enqueuedTime;
    private final String partitionId;
    private final String partitionKey;
    private final String messageId;
    private final String correlationId;
    private final String contentType;
    private final Map<String, String> properties;
    private final String ackId;
    private final String subscriptionPath;

    public ReceivedEvent(
            byte[] body,
            long sequenceNumber,
            String offset,
            Instant enqueuedTime,
            String partitionId,
            String partitionKey,
            String messageId,
            String correlationId,
            String contentType,
            Map<String, String> properties,
            String ackId,
            String subscriptionPath) {
        this.body = body != null ? body.clone() : new byte[0];
        this.sequenceNumber = sequenceNumber;
        this.offset = offset;
        this.enqueuedTime = enqueuedTime;
        this.partitionId = partitionId;
        this.partitionKey = partitionKey;
        this.messageId = messageId;
        this.correlationId = correlationId;
        this.contentType = contentType;
        this.properties = properties == null || properties.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(properties));
        this.ackId = ackId;
        this.subscriptionPath = subscriptionPath;
    }

    public byte[] body() {
        return body.clone();
    }

    public String bodyAsString() {
        return new String(body, StandardCharsets.UTF_8);
    }

    public long sequenceNumber() {
        return sequenceNumber;
    }

    public String offset() {
        return offset;
    }

    public Instant enqueuedTime() {
        return enqueuedTime;
    }

    public String partitionId() {
        return partitionId;
    }

    public String partitionKey() {
        return partitionKey;
    }

    public String messageId() {
        return messageId;
    }

    public String correlationId() {
        return correlationId;
    }

    public String contentType() {
        return contentType;
    }

    public Map<String, String> properties() {
        return properties;
    }

    public String ackId() {
        return ackId;
    }

    public String subscriptionPath() {
        return subscriptionPath;
    }
}

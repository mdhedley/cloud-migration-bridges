package dev.gcpbridges.azure.eventhubs;

import java.time.Instant;
import java.util.Objects;

/**
 * Starting position for Azure Event Hubs partition reads backed by Pub/Sub seek.
 */
public final class EventPosition {
    public enum Kind {
        EARLIEST,
        LATEST,
        OFFSET,
        SEQUENCE_NUMBER,
        ENQUEUED_TIME
    }

    private final Kind kind;
    private final String offset;
    private final Long sequenceNumber;
    private final Instant enqueuedTime;
    private final boolean inclusive;

    private EventPosition(
            Kind kind, String offset, Long sequenceNumber, Instant enqueuedTime, boolean inclusive) {
        this.kind = kind;
        this.offset = offset;
        this.sequenceNumber = sequenceNumber;
        this.enqueuedTime = enqueuedTime;
        this.inclusive = inclusive;
    }

    public static EventPosition earliest() {
        return new EventPosition(Kind.EARLIEST, null, null, null, true);
    }

    public static EventPosition latest() {
        return new EventPosition(Kind.LATEST, null, null, null, false);
    }

    public static EventPosition fromOffset(String offset, boolean isInclusive) {
        Objects.requireNonNull(offset, "offset");
        return new EventPosition(Kind.OFFSET, offset, null, null, isInclusive);
    }

    public static EventPosition fromSequenceNumber(long sequenceNumber, boolean isInclusive) {
        return new EventPosition(Kind.SEQUENCE_NUMBER, null, sequenceNumber, null, isInclusive);
    }

    public static EventPosition fromEnqueuedTime(Instant enqueuedTime) {
        Objects.requireNonNull(enqueuedTime, "enqueuedTime");
        return new EventPosition(Kind.ENQUEUED_TIME, null, null, enqueuedTime, true);
    }

    public Kind kind() {
        return kind;
    }

    public String offset() {
        return offset;
    }

    public Long sequenceNumber() {
        return sequenceNumber;
    }

    public Instant enqueuedTime() {
        return enqueuedTime;
    }

    public boolean isInclusive() {
        return inclusive;
    }
}

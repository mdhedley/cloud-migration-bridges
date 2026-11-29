package dev.gcpbridges.azure.eventhubs;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.TopicAdminSettings;
import com.google.cloud.pubsub.v1.stub.GrpcSubscriberStub;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import com.google.cloud.pubsub.v1.stub.SubscriberStubSettings;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import com.google.pubsub.v1.SeekRequest;
import com.google.pubsub.v1.TopicName;
import dev.gcpbridges.azure.eventhubs.EventHubsBridgeException.InvalidArgumentException;
import dev.gcpbridges.azure.eventhubs.EventHubsBridgeException.MessageSizeExceededException;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

/**
 * Stage 2 source-compatible Azure Event Hubs client backed by Cloud Pub/Sub
 * ({@link TopicAdminClient} + {@link SubscriberStub}) with 4-layer audit attribution.
 */
public final class GcpEventHubsClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final int DEFAULT_PARTITION_COUNT = 4;
    public static final int DEFAULT_MAX_BATCH_BYTES = 1_048_576;
    public static final String DEFAULT_CONSUMER_GROUP = "$Default";
    private static final long EH_EPOCH_MS = 1_577_836_800_000L; // 2020-01-01T00:00:00Z

    private final SubscriberStub subscriberStub;
    private final ManagedChannel managedChannel;
    private final boolean ownsClients;
    private final boolean ownsChannel;
    private final String projectId;
    private final int partitionCount;
    private final int maxBatchBytes;
    private final AtomicInteger rrCounter;
    private final AtomicLong seqCounter;
    private final AtomicBoolean closed;

    private GcpEventHubsClient(
            TopicAdminClient topicAdminClient,
            SubscriberStub subscriberStub,
            ManagedChannel managedChannel,
            boolean ownsClients,
            boolean ownsChannel,
            String projectId,
            int partitionCount,
            int maxBatchBytes,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            AtomicInteger rrCounter,
            AtomicLong seqCounter,
            AtomicBoolean closed) {
        super(topicAdminClient, schemaMode, boundAuditActor);
        this.subscriberStub = Objects.requireNonNull(subscriberStub, "subscriberStub");
        this.managedChannel = managedChannel;
        this.ownsClients = ownsClients;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.partitionCount = partitionCount;
        this.maxBatchBytes = maxBatchBytes;
        this.rrCounter = rrCounter;
        this.seqCounter = seqCounter;
        this.closed = closed;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String projectId() {
        return projectId;
    }

    public int partitionCount() {
        return partitionCount;
    }

    public int maxBatchBytes() {
        return maxBatchBytes;
    }

    public SubscriberStub nativeSubscriber() {
        return subscriberStub;
    }

    @Override
    public GcpEventHubsClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpEventHubsClient(
                nativeClient(),
                subscriberStub,
                managedChannel,
                false,
                false,
                projectId,
                partitionCount,
                maxBatchBytes,
                schemaMode(),
                actor,
                rrCounter,
                seqCounter,
                closed);
    }

    public String topicName(String eventHubName) {
        String hub = normalizeSegment(eventHubName, "eventHubName");
        return TopicName.of(projectId, "eh-" + sanitizePubSubId(hub)).toString();
    }

    public String subscriptionName(String eventHubName, String consumerGroup, String partitionId) {
        String hub = normalizeSegment(eventHubName, "eventHubName");
        String cg = normalizeConsumerGroup(consumerGroup);
        String pid = validatePartitionId(partitionId);
        return "projects/" + projectId + "/subscriptions/eh-" + sanitizePubSubId(hub) + "-cg-" + cg + "-p" + pid;
    }

    public List<String> getPartitionIds(String eventHubName) {
        normalizeSegment(eventHubName, "eventHubName");
        List<String> out = new ArrayList<>(partitionCount);
        for (int i = 0; i < partitionCount; i++) {
            out.add(Integer.toString(i));
        }
        return out;
    }

    public PartitionProperties getPartitionProperties(String eventHubName, String partitionId) {
        String hub = normalizeSegment(eventHubName, "eventHubName");
        String pid = validatePartitionId(partitionId);
        long lastSeq = seqCounter.get();
        return new PartitionProperties(
                hub,
                pid,
                0L,
                lastSeq,
                Long.toString(lastSeq),
                Instant.now(),
                lastSeq == 0L);
    }

    public EventDataBatch createBatch(String eventHubName, String partitionId, String partitionKey, int maxSizeInBytes) {
        String hub = normalizeSegment(eventHubName, "eventHubName");
        int cap = maxSizeInBytes > 0 ? Math.min(maxSizeInBytes, maxBatchBytes) : maxBatchBytes;
        String pid = partitionId != null && !partitionId.isEmpty() ? validatePartitionId(partitionId) : null;
        return new EventDataBatch(hub, pid, partitionKey, cap);
    }

    public EventDataBatch createBatch(String eventHubName) {
        return createBatch(eventHubName, null, null, maxBatchBytes);
    }

    public List<String> sendBatch(EventDataBatch batch) {
        Objects.requireNonNull(batch, "batch");
        if (batch.count() == 0) {
            return List.of();
        }
        return send(batch.eventHubName(), batch.events(), batch.partitionId(), batch.partitionKey());
    }

    public List<String> send(
            String eventHubName,
            List<EventData> events,
            String partitionId,
            String partitionKey) {
        String hub = normalizeSegment(eventHubName, "eventHubName");
        if (events == null || events.isEmpty()) {
            return List.of();
        }
        String resolvedPartition;
        if (partitionId != null && !partitionId.isEmpty()) {
            resolvedPartition = validatePartitionId(partitionId);
        } else if (partitionKey != null && !partitionKey.isEmpty()) {
            resolvedPartition = routePartitionKey(partitionKey);
        } else {
            int idx = Math.floorMod(rrCounter.getAndIncrement(), partitionCount);
            resolvedPartition = Integer.toString(idx);
        }

        int totalBytes = 0;
        List<PubsubMessage> pubsubMessages = new ArrayList<>(events.size());
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("eventhubs.SendBatch").build());
        Map<String, String> actorAttrs = headers.pubsubAttributes();

        for (EventData ev : events) {
            Objects.requireNonNull(ev, "event");
            byte[] body = ev.body();
            totalBytes += body.length + 64;
            if (totalBytes > maxBatchBytes) {
                throw new MessageSizeExceededException(
                        "Event batch exceeds maximum size of " + maxBatchBytes + " bytes.");
            }
            Map<String, String> attrs = new LinkedHashMap<>(actorAttrs);
            attrs.put("_eh_hub", hub);
            attrs.put("_eh_part", resolvedPartition);
            if (ev.contentType() != null && !ev.contentType().isEmpty()) {
                attrs.put("content-type", ev.contentType());
            }
            if (ev.messageId() != null && !ev.messageId().isEmpty()) {
                attrs.put("ce-id", ev.messageId());
            }
            if (ev.correlationId() != null && !ev.correlationId().isEmpty()) {
                attrs.put("correlation-id", ev.correlationId());
            }
            for (Map.Entry<String, String> prop : ev.properties().entrySet()) {
                if (prop.getKey() != null && prop.getValue() != null && !isInternalAttr(prop.getKey())) {
                    attrs.put(prop.getKey(), prop.getValue());
                }
            }
            if (partitionKey != null && !partitionKey.isEmpty()) {
                attrs.put("_eh_pk", partitionKey);
            }
            PubsubMessage.Builder mb = PubsubMessage.newBuilder()
                    .setData(ByteString.copyFrom(body))
                    .putAllAttributes(attrs);
            if (partitionKey != null && !partitionKey.isEmpty()) {
                mb.setOrderingKey(partitionKey);
            }
            pubsubMessages.add(mb.build());
        }

        PublishRequest req = PublishRequest.newBuilder()
                .setTopic(topicName(hub))
                .addAllMessages(pubsubMessages)
                .build();
        try {
            PublishResponse resp = nativeClient()
                    .publishCallable()
                    .call(req, auditCallContext(headers));
            return new ArrayList<>(resp.getMessageIdsList());
        } catch (RuntimeException ex) {
            throw EventHubsBridgeException.mapGcpException(ex);
        }
    }

    public List<ReceivedEvent> receiveFromPartition(
            String eventHubName,
            String consumerGroup,
            String partitionId,
            int maxEventCount,
            EventPosition startingPosition) {
        String hub = normalizeSegment(eventHubName, "eventHubName");
        String pid = validatePartitionId(partitionId);
        int maxMsgs = maxEventCount > 0 ? maxEventCount : 100;
        String subPath = subscriptionName(hub, consumerGroup, pid);
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("eventhubs.ReceivePartition").build());
        GrpcCallContext ctx = auditCallContext(headers);

        if (startingPosition != null) {
            Timestamp target = resolveSeekTimestamp(startingPosition);
            if (target != null) {
                try {
                    subscriberStub.seekCallable().call(
                            SeekRequest.newBuilder().setSubscription(subPath).setTime(target).build(),
                            ctx);
                } catch (RuntimeException ex) {
                    throw EventHubsBridgeException.mapGcpException(ex);
                }
            }
        }

        PullResponse resp;
        try {
            resp = subscriberStub.pullCallable().call(
                    PullRequest.newBuilder().setSubscription(subPath).setMaxMessages(maxMsgs).build(),
                    ctx);
        } catch (RuntimeException ex) {
            EventHubsBridgeException mapped = EventHubsBridgeException.mapGcpException(ex);
            if (mapped instanceof EventHubsBridgeException.ServiceTimeoutException) {
                return List.of();
            }
            throw mapped;
        }

        List<ReceivedEvent> events = new ArrayList<>(resp.getReceivedMessagesCount());
        for (ReceivedMessage rm : resp.getReceivedMessagesList()) {
            PubsubMessage msg = rm.getMessage();
            Map<String, String> attrs = msg.getAttributesMap();
            String msgPart = attrs.get("_eh_part");
            if (msgPart != null && !msgPart.isEmpty() && !pid.equals(msgPart)) {
                continue;
            }
            Instant enqueued = msg.hasPublishTime()
                    ? Instant.ofEpochSecond(msg.getPublishTime().getSeconds(), msg.getPublishTime().getNanos())
                    : Instant.now();
            long rawSeq = parsePositiveLongOrZero(attrs.get("_eh_seq"));
            long seq = rawSeq > 0L ? rawSeq : nextSeq(enqueued);
            String offset = attrs.getOrDefault("_eh_offset", String.format(Locale.ROOT, "%019d", seq));
            if (startingPosition != null && !matchesPosition(startingPosition, seq, offset, enqueued)) {
                continue;
            }
            Map<String, String> userProps = new LinkedHashMap<>();
            for (Map.Entry<String, String> entry : attrs.entrySet()) {
                String k = entry.getKey();
                if (k.startsWith("_eh_prop_")) {
                    String propKey = k.substring("_eh_prop_".length());
                    if (!propKey.isEmpty()) {
                        userProps.put(propKey, entry.getValue());
                    }
                } else if (!isInternalAttr(k)) {
                    userProps.put(k, entry.getValue());
                }
            }
            String pk = attrs.getOrDefault("_eh_pk", msg.getOrderingKey());
            String mid = attrs.getOrDefault("ce-id", attrs.get("_eh_mid"));
            String cid = attrs.getOrDefault("correlation-id", attrs.get("_eh_cid"));
            String ct = attrs.getOrDefault("content-type", attrs.get("_eh_ct"));
            events.add(new ReceivedEvent(
                    msg.getData().toByteArray(),
                    seq,
                    offset,
                    enqueued,
                    pid,
                    pk != null && pk.isEmpty() ? null : pk,
                    mid,
                    cid,
                    ct,
                    userProps,
                    rm.getAckId(),
                    subPath));
        }
        return events;
    }

    public void updateCheckpoint(ReceivedEvent event) {
        Objects.requireNonNull(event, "event");
        if (event.ackId() == null || event.ackId().isEmpty() || event.subscriptionPath() == null) {
            return;
        }
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("eventhubs.Checkpoint").build());
        try {
            subscriberStub.acknowledgeCallable().call(
                    AcknowledgeRequest.newBuilder()
                            .setSubscription(event.subscriptionPath())
                            .addAckIds(event.ackId())
                            .build(),
                    auditCallContext(headers));
        } catch (RuntimeException ex) {
            throw EventHubsBridgeException.mapGcpException(ex);
        }
    }

    public EventHubProducerClient createProducerClient(String eventHubName) {
        return new EventHubProducerClient(this, eventHubName);
    }

    public EventHubConsumerClient createConsumerClient(String eventHubName, String consumerGroup) {
        return new EventHubConsumerClient(this, eventHubName, consumerGroup);
    }

    private String routePartitionKey(String partitionKey) {
        CRC32 crc = new CRC32();
        crc.update(partitionKey.getBytes(StandardCharsets.UTF_8));
        return Integer.toString((int) (crc.getValue() % partitionCount));
    }

    private long nextSeq(Instant enqueued) {
        long ms = Math.max(0L, enqueued.toEpochMilli() - EH_EPOCH_MS);
        long low19 = seqCounter.incrementAndGet() & 0x7FFFFL;
        return (ms << 19) | low19;
    }

    private static Timestamp resolveSeekTimestamp(EventPosition pos) {
        return switch (pos.kind()) {
            case EARLIEST -> Timestamp.newBuilder().setSeconds(0L).setNanos(0).build();
            case LATEST -> {
                Instant now = Instant.now();
                yield Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()).build();
            }
            case ENQUEUED_TIME -> {
                Instant t = pos.enqueuedTime();
                yield Timestamp.newBuilder().setSeconds(t.getEpochSecond()).setNanos(t.getNano()).build();
            }
            case OFFSET -> timestampFromSeq(parseLongOrZero(pos.offset()));
            case SEQUENCE_NUMBER -> timestampFromSeq(pos.sequenceNumber() != null ? pos.sequenceNumber() : 0L);
        };
    }

    private static Timestamp timestampFromSeq(long seq) {
        if (seq < 0L) {
            return Timestamp.newBuilder().setSeconds(0L).setNanos(0).build();
        }
        long ms = seq == 0L ? EH_EPOCH_MS : ((seq >> 19) + EH_EPOCH_MS);
        long targetMs = Math.max(0L, ms - 1L);
        return Timestamp.newBuilder()
                .setSeconds(targetMs / 1000L)
                .setNanos((int) ((targetMs % 1000L) * 1_000_000L))
                .build();
    }

    private static long parsePositiveLongOrZero(String s) {
        if (s == null || s.isBlank()) {
            return 0L;
        }
        try {
            long val = Long.parseLong(s.trim());
            return val > 0L ? val : 0L;
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private static boolean isInternalAttr(String key) {
        return key.startsWith("_eh_")
                || key.startsWith("_bridge_")
                || key.startsWith("_t.")
                || key.startsWith("googclient_")
                || key.startsWith("x-bridge-")
                || "ce-id".equals(key)
                || "ce-actorsubject".equals(key)
                || "content-type".equals(key)
                || "correlation-id".equals(key);
    }

    private static boolean matchesPosition(
            EventPosition pos, long seq, String offset, Instant enqueued) {
        return switch (pos.kind()) {
            case SEQUENCE_NUMBER -> {
                long target = pos.sequenceNumber() != null ? pos.sequenceNumber() : 0L;
                yield pos.isInclusive() ? seq >= target : seq > target;
            }
            case OFFSET -> {
                long target = parseLongOrZero(pos.offset());
                long cur = parseLongOrZero(offset);
                yield pos.isInclusive() ? cur >= target : cur > target;
            }
            case ENQUEUED_TIME -> !enqueued.isBefore(pos.enqueuedTime());
            case EARLIEST, LATEST -> true;
        };
    }

    private static long parseLongOrZero(String s) {
        if (s == null || s.isEmpty() || "-1".equals(s)) {
            return -1L;
        }
        try {
            return Long.parseLong(s);
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    private GrpcCallContext auditCallContext(AuditHeaders headers) {
        Map<String, String> meta = headers.toGrpcMetadata(false);
        if (meta.isEmpty()) {
            return GrpcCallContext.createDefault();
        }
        Map<String, List<String>> extra = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : meta.entrySet()) {
            extra.put(e.getKey(), List.of(e.getValue()));
        }
        return GrpcCallContext.createDefault().withExtraHeaders(extra);
    }

    private static String normalizeSegment(String raw, String field) {
        if (raw == null || raw.isBlank()) {
            throw new InvalidArgumentException(field + " must not be blank", null);
        }
        return raw.trim();
    }

    private static String normalizeConsumerGroup(String raw) {
        if (raw == null || raw.isBlank() || DEFAULT_CONSUMER_GROUP.equalsIgnoreCase(raw.trim())) {
            return "default";
        }
        return sanitizePubSubId(raw.trim().replaceFirst("^\\$+", ""));
    }

    private static String sanitizePubSubId(String raw) {
        String res = raw.trim()
                .toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9_.-]", "-")
                .replaceAll("^-+|-+$", "");
        return res.isEmpty() ? "default" : res;
    }

    private String validatePartitionId(String partitionId) {
        if (partitionId == null || partitionId.isBlank()) {
            throw new InvalidArgumentException("partitionId must not be blank", null);
        }
        int idx;
        try {
            idx = Integer.parseInt(partitionId.trim());
        } catch (NumberFormatException ex) {
            throw new InvalidArgumentException("Invalid partitionId: " + partitionId, ex);
        }
        if (idx < 0 || idx >= partitionCount) {
            throw new InvalidArgumentException(
                    "partitionId out of range [0, " + partitionCount + "): " + partitionId, null);
        }
        return Integer.toString(idx);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        if (ownsClients) {
            try {
                nativeClient().close();
            } catch (Exception ignored) {
                // ignore shutdown noise
            }
            try {
                subscriberStub.close();
            } catch (Exception ignored) {
                // ignore shutdown noise
            }
        }
        if (ownsChannel && managedChannel != null) {
            managedChannel.shutdown();
            try {
                if (!managedChannel.awaitTermination(2, TimeUnit.SECONDS)) {
                    managedChannel.shutdownNow();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                managedChannel.shutdownNow();
            }
        }
    }

    public record PartitionProperties(
            String eventHubName,
            String id,
            long beginningSequenceNumber,
            long lastEnqueuedSequenceNumber,
            String lastEnqueuedOffset,
            Instant lastEnqueuedTime,
            boolean isEmpty) {}

    public static final class EventDataBatch {
        private final String eventHubName;
        private final String partitionId;
        private final String partitionKey;
        private final int maxSizeInBytes;
        private final List<EventData> events = new ArrayList<>();
        private int sizeInBytes = 0;

        EventDataBatch(String eventHubName, String partitionId, String partitionKey, int maxSizeInBytes) {
            this.eventHubName = eventHubName;
            this.partitionId = partitionId;
            this.partitionKey = partitionKey;
            this.maxSizeInBytes = maxSizeInBytes;
        }

        public boolean tryAdd(EventData event) {
            Objects.requireNonNull(event, "event");
            int delta = event.body().length + 64;
            if (sizeInBytes + delta > maxSizeInBytes) {
                return false;
            }
            events.add(event);
            sizeInBytes += delta;
            return true;
        }

        public int count() {
            return events.size();
        }

        public int sizeInBytes() {
            return sizeInBytes;
        }

        public int maxSizeInBytes() {
            return maxSizeInBytes;
        }

        public String eventHubName() {
            return eventHubName;
        }

        public String partitionId() {
            return partitionId;
        }

        public String partitionKey() {
            return partitionKey;
        }

        public List<EventData> events() {
            return List.copyOf(events);
        }
    }

    /**
     * Source-compatible EventHubProducerClient bound to a specific Event Hub.
     */
    public static final class EventHubProducerClient implements AutoCloseable {
        private final GcpEventHubsClient bridge;
        private final String eventHubName;

        public EventHubProducerClient(GcpEventHubsClient bridge, String eventHubName) {
            this.bridge = Objects.requireNonNull(bridge, "bridge");
            this.eventHubName = normalizeSegment(eventHubName, "eventHubName");
        }

        public List<String> getPartitionIds() {
            return bridge.getPartitionIds(eventHubName);
        }

        public EventDataBatch createBatch() {
            return bridge.createBatch(eventHubName);
        }

        public EventDataBatch createBatch(String partitionId, String partitionKey, int maxSizeInBytes) {
            return bridge.createBatch(eventHubName, partitionId, partitionKey, maxSizeInBytes);
        }

        public List<String> send(EventDataBatch batch) {
            return bridge.sendBatch(batch);
        }

        public List<String> send(List<EventData> events) {
            return bridge.send(eventHubName, events, null, null);
        }

        @Override
        public void close() {
            // Shared bridge lifecycle is managed by caller or GcpEventHubsClient.close()
        }
    }

    /**
     * Source-compatible EventHubConsumerClient bound to a hub and consumer group.
     */
    public static final class EventHubConsumerClient implements AutoCloseable {
        private final GcpEventHubsClient bridge;
        private final String eventHubName;
        private final String consumerGroup;

        public EventHubConsumerClient(
                GcpEventHubsClient bridge, String eventHubName, String consumerGroup) {
            this.bridge = Objects.requireNonNull(bridge, "bridge");
            this.eventHubName = normalizeSegment(eventHubName, "eventHubName");
            this.consumerGroup =
                    (consumerGroup == null || consumerGroup.isBlank()) ? DEFAULT_CONSUMER_GROUP : consumerGroup;
        }

        public List<String> getPartitionIds() {
            return bridge.getPartitionIds(eventHubName);
        }

        public List<ReceivedEvent> receiveFromPartition(
                String partitionId, int maxEventCount, EventPosition startingPosition) {
            return bridge.receiveFromPartition(
                    eventHubName, consumerGroup, partitionId, maxEventCount, startingPosition);
        }

        public void updateCheckpoint(ReceivedEvent event) {
            bridge.updateCheckpoint(event);
        }

        @Override
        public void close() {
            // Shared bridge lifecycle is managed by caller or GcpEventHubsClient.close()
        }
    }

    public static final class Builder {
        private String projectId = "gcp-migration-bridges";
        private int partitionCount = DEFAULT_PARTITION_COUNT;
        private int maxBatchBytes = DEFAULT_MAX_BATCH_BYTES;
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private AuditActor boundAuditActor;
        private TopicAdminClient topicAdminClient;
        private SubscriberStub subscriberStub;
        private ManagedChannel channel;
        private String endpointHost;
        private boolean plaintext;
        private Credentials credentials;
        private RetrySettings retrySettings;

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId, "projectId");
            return this;
        }

        public Builder partitionCount(int partitionCount) {
            if (partitionCount < 1 || partitionCount > 32) {
                throw new InvalidArgumentException("partitionCount must be between 1 and 32", null);
            }
            this.partitionCount = partitionCount;
            return this;
        }

        public Builder maxBatchBytes(int maxBatchBytes) {
            if (maxBatchBytes < 65) {
                throw new InvalidArgumentException("maxBatchBytes must be >= 65", null);
            }
            this.maxBatchBytes = maxBatchBytes;
            return this;
        }

        public Builder schemaMode(SchemaMode schemaMode) {
            this.schemaMode = schemaMode;
            return this;
        }

        public Builder boundAuditActor(AuditActor actor) {
            this.boundAuditActor = actor;
            return this;
        }

        public Builder topicAdminClient(TopicAdminClient client) {
            this.topicAdminClient = client;
            return this;
        }

        public Builder subscriberStub(SubscriberStub stub) {
            this.subscriberStub = stub;
            return this;
        }

        public Builder channel(ManagedChannel channel) {
            this.channel = channel;
            return this;
        }

        public Builder endpointHost(String host, boolean plaintext) {
            this.endpointHost = host;
            this.plaintext = plaintext;
            return this;
        }

        public Builder credentials(Credentials credentials) {
            this.credentials = credentials;
            return this;
        }

        public Builder retrySettings(RetrySettings retrySettings) {
            this.retrySettings = retrySettings;
            return this;
        }

        public GcpEventHubsClient build() {
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            TopicAdminClient tac = topicAdminClient;
            SubscriberStub sub = subscriberStub;
            ManagedChannel ch = channel;
            boolean ownsChannel = false;
            boolean ownsClients = false;

            if (tac == null || sub == null) {
                CredentialsProvider credsProvider =
                        resolveOfflineSafeCredentials(credentials, endpointHost, ch);
                TransportChannelProvider tcp = null;
                if (ch != null) {
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else if (endpointHost != null && !endpointHost.isEmpty()) {
                    ManagedChannelBuilder<?> mb = ManagedChannelBuilder.forTarget(endpointHost);
                    if (plaintext) {
                        mb.usePlaintext();
                    }
                    ch = mb.build();
                    ownsChannel = true;
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else {
                    String emu = System.getenv("PUBSUB_EMULATOR_HOST");
                    if (emu != null && !emu.isEmpty()) {
                        String clean = emu.replaceFirst("^https?://", "");
                        ch = ManagedChannelBuilder.forTarget(clean).usePlaintext().build();
                        ownsChannel = true;
                        tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                    } else if (credsProvider instanceof NoCredentialsProvider) {
                        ch = ManagedChannelBuilder.forTarget("127.0.0.1:1").usePlaintext().build();
                        ownsChannel = true;
                        tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                    }
                }
                try {
                    if (tac == null) {
                        TopicAdminSettings.Builder tb = TopicAdminSettings.newBuilder()
                                .setCredentialsProvider(credsProvider);
                        if (tcp != null) {
                            tb.setTransportChannelProvider(tcp);
                        }
                        if (retrySettings != null) {
                            tb.publishSettings().setRetrySettings(retrySettings);
                        }
                        tac = TopicAdminClient.create(tb.build());
                        ownsClients = true;
                    }
                    if (sub == null) {
                        SubscriberStubSettings.Builder sb = SubscriberStubSettings.newBuilder()
                                .setCredentialsProvider(credsProvider);
                        if (tcp != null) {
                            sb.setTransportChannelProvider(tcp);
                        }
                        if (retrySettings != null) {
                            sb.pullSettings().setRetrySettings(retrySettings);
                        }
                        sub = GrpcSubscriberStub.create(sb.build());
                        ownsClients = true;
                    }
                } catch (IOException e) {
                    if (ownsChannel && ch != null) {
                        ch.shutdownNow();
                    }
                    throw new UncheckedIOException("Failed to initialize Pub/Sub clients", e);
                }
            }

            return new GcpEventHubsClient(
                    tac,
                    sub,
                    ch,
                    ownsClients,
                    ownsChannel,
                    projectId,
                    partitionCount,
                    maxBatchBytes,
                    mode,
                    boundAuditActor,
                    new AtomicInteger(0),
                    new AtomicLong(0L),
                    new AtomicBoolean(false));
        }

        private static CredentialsProvider resolveOfflineSafeCredentials(
                Credentials credentials, String endpointHost, ManagedChannel ch) {
            if (credentials != null) {
                return FixedCredentialsProvider.create(credentials);
            }
            String emu = System.getenv("PUBSUB_EMULATOR_HOST");
            if ((emu != null && !emu.isEmpty()) || (endpointHost != null && !endpointHost.isEmpty()) || ch != null) {
                return NoCredentialsProvider.create();
            }
            if ("true".equalsIgnoreCase(System.getenv("NO_GCE_CHECK"))) {
                return NoCredentialsProvider.create();
            }
            String gac = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
            if (gac != null && !gac.isEmpty()) {
                if (!Files.exists(Path.of(gac))) {
                    return NoCredentialsProvider.create();
                }
                try {
                    return FixedCredentialsProvider.create(GoogleCredentials.getApplicationDefault());
                } catch (IOException e) {
                    return NoCredentialsProvider.create();
                }
            }
            return NoCredentialsProvider.create();
        }
    }
}

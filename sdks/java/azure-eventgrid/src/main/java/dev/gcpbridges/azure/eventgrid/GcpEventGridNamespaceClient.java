package dev.gcpbridges.azure.eventgrid;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.auth.Credentials;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.TopicAdminSettings;
import com.google.cloud.pubsub.v1.stub.GrpcSubscriberStub;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import com.google.cloud.pubsub.v1.stub.SubscriberStubSettings;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import com.google.pubsub.v1.TopicName;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.PayloadTooLargeException;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.ResourceNotFoundException;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.TokenLostException;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.ValidationException;
import dev.gcpbridges.azure.eventgrid.GcpEventGridPublisherClient.CloudEvent;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import io.grpc.Context;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 {@code GcpEventGridNamespaceClient} backed by Cloud Pub/Sub ({@link TopicAdminClient} +
 * {@link SubscriberStub}) implementing Namespaces Pull Delivery ({@code EgV1.} lockTokens,
 * {@code :acknowledge}, {@code :release}, {@code :reject}, {@code :renewLock}).
 */
public final class GcpEventGridNamespaceClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final int MAX_LOCK_TOKENS_PER_OP = 100;
    public static final int MAX_PUBSUB_ACK_DEADLINE_SECONDS = 600;
    public static final int DEFAULT_LOCK_DURATION_SECONDS = 60;

    private record LockEntry(String subPath, String ackId, String eventJson, Map<String, String> attributes) {}

    public record BrokerProperties(String lockToken, int deliveryCount) {}

    public record ReceiveDetail(BrokerProperties brokerProperties, CloudEvent event) {}

    public record ReceiveResult(List<ReceiveDetail> value) {}

    public record LockTokenError(String code, String message) {}

    public record FailedLockToken(String lockToken, LockTokenError error) {}

    public record SettlementResult(List<String> succeededLockTokens, List<FailedLockToken> failedLockTokens) {}

    private final SubscriberStub subscriberStub;
    private final ManagedChannel managedChannel;
    private final boolean ownsClients;
    private final boolean ownsChannel;
    private final String projectId;
    private final String topicName;
    private final String subscriptionName;
    private final Map<String, LockEntry> locks;

    private GcpEventGridNamespaceClient(
            TopicAdminClient topicAdminClient,
            SubscriberStub subscriberStub,
            ManagedChannel managedChannel,
            boolean ownsClients,
            boolean ownsChannel,
            String projectId,
            String topicName,
            String subscriptionName,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            Map<String, LockEntry> locks) {
        super(topicAdminClient, schemaMode, boundAuditActor);
        this.subscriberStub = Objects.requireNonNull(subscriberStub, "subscriberStub");
        this.managedChannel = managedChannel;
        this.ownsClients = ownsClients;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.topicName = topicName;
        this.subscriptionName = subscriptionName;
        this.locks = locks;
    }

    public static Builder builder() {
        return new Builder();
    }

    public SubscriberStub nativeSubscriber() {
        return subscriberStub;
    }

    public String topicPath() {
        return TopicName.of(projectId, "eg-" + GcpEventGridPublisherClient.sanitizeId(topicName)).toString();
    }

    public String subscriptionPath() {
        return "projects/" + projectId + "/subscriptions/eg-"
                + GcpEventGridPublisherClient.sanitizeId(topicName) + "--"
                + GcpEventGridPublisherClient.sanitizeId(subscriptionName);
    }

    public String dlqTopicPath() {
        return TopicName.of(
                        projectId,
                        "eg-" + GcpEventGridPublisherClient.sanitizeId(topicName) + "--"
                                + GcpEventGridPublisherClient.sanitizeId(subscriptionName) + "-dlq")
                .toString();
    }

    @Override
    public GcpEventGridNamespaceClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpEventGridNamespaceClient(
                nativeClient(),
                subscriberStub,
                managedChannel,
                false,
                false,
                projectId,
                topicName,
                subscriptionName,
                schemaMode(),
                actor,
                locks);
    }

    public List<String> publishCloudEvents(List<CloudEvent> events) {
        if (events == null || events.isEmpty()) {
            throw new ValidationException("Events batch must not be empty.");
        }
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("eventgrid.PublishNamespaceEvents").build());
        AuditActor actor = effectiveAuditActor().orElse(null);
        String actorLabel = actor != null && !actor.actor().isEmpty() ? actor.actor() : null;

        List<ObjectNode> normalized = new ArrayList<>(events.size());
        for (CloudEvent ev : events) {
            if (ev == null || GcpEventGridPublisherClient.isBlank(ev.source())
                    || GcpEventGridPublisherClient.isBlank(ev.type())) {
                throw new ValidationException("CloudEvent requires source and type.");
            }
            ObjectNode ce = GcpEventGridPublisherClient.MAPPER.createObjectNode();
            if (ev.extensions() != null) {
                for (Map.Entry<String, Object> e : ev.extensions().entrySet()) {
                    ce.set(e.getKey(), GcpEventGridPublisherClient.MAPPER.valueToTree(e.getValue()));
                }
            }
            ce.put("specversion", "1.0");
            ce.put("id", GcpEventGridPublisherClient.isBlank(ev.id()) ? UUID.randomUUID().toString() : ev.id());
            ce.put("source", ev.source());
            ce.put("type", ev.type());
            if (!GcpEventGridPublisherClient.isBlank(ev.subject())) {
                ce.put("subject", ev.subject());
            }
            ce.put("time", (ev.time() != null ? ev.time() : Instant.now()).toString());
            ce.put("datacontenttype", "application/json");
            if (actorLabel != null && !ce.has("actorsubject")) {
                ce.put("actorsubject", actorLabel);
            }
            if (ev.data() != null) {
                ce.set("data", GcpEventGridPublisherClient.MAPPER.valueToTree(ev.data()));
            }
            normalized.add(ce);
        }

        byte[] batchBytes;
        try {
            batchBytes = GcpEventGridPublisherClient.MAPPER.writeValueAsBytes(normalized);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        if (batchBytes.length > GcpEventGridPublisherClient.MAX_EVENT_BYTES) {
            throw new PayloadTooLargeException(
                    "Event batch size " + batchBytes.length + " exceeds "
                            + GcpEventGridPublisherClient.MAX_EVENT_BYTES + " bytes.");
        }

        List<PubsubMessage> pbMsgs = new ArrayList<>(normalized.size());
        for (ObjectNode ce : normalized) {
            Map<String, String> attrs = new LinkedHashMap<>();
            attrs.put("ce-specversion", "1.0");
            attrs.put("ce-id", ce.path("id").asText());
            attrs.put("ce-source", ce.path("source").asText());
            attrs.put("ce-type", ce.path("type").asText());
            if (ce.has("subject")) {
                attrs.put("ce-subject", ce.path("subject").asText());
            }
            if (ce.hasNonNull("egdomaintopic") && !ce.path("egdomaintopic").asText().isEmpty()) {
                attrs.put("egdomaintopic", ce.path("egdomaintopic").asText());
            }
            attrs.putAll(headers.pubsubAttributes());
            String raw;
            try {
                raw = GcpEventGridPublisherClient.MAPPER.writeValueAsString(ce);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            pbMsgs.add(PubsubMessage.newBuilder()
                    .setData(ByteString.copyFromUtf8(raw))
                    .putAllAttributes(attrs)
                    .build());
        }

        GrpcCallContext callCtx = auditCallContext(headers);
        Context prev = Context.current()
                .withValue(GcpEventGridPublisherClient.REQUEST_REASON_CTX, headers.requestReason())
                .attach();
        try {
            return nativeClient()
                    .publishCallable()
                    .call(
                            PublishRequest.newBuilder()
                                    .setTopic(topicPath())
                                    .addAllMessages(pbMsgs)
                                    .build(),
                            callCtx)
                    .getMessageIdsList();
        } catch (RuntimeException ex) {
            throw EventGridBridgeException.mapGcpException(ex);
        } finally {
            Context.current().detach(prev);
        }
    }

    public ReceiveResult receiveCloudEvents(int maxEvents) {
        if (maxEvents < 1 || maxEvents > 100) {
            throw new ValidationException("maxEvents must be between 1 and 100.");
        }
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("eventgrid.ReceiveCloudEvents").build());
        GrpcCallContext callCtx = auditCallContext(headers);
        Context prev = Context.current()
                .withValue(GcpEventGridPublisherClient.REQUEST_REASON_CTX, headers.requestReason())
                .attach();
        PullResponse resp;
        try {
            resp = subscriberStub.pullCallable().call(
                    PullRequest.newBuilder()
                            .setSubscription(subscriptionPath())
                            .setMaxMessages(maxEvents)
                            .build(),
                    callCtx);
        } catch (RuntimeException ex) {
            throw EventGridBridgeException.mapGcpException(ex);
        } finally {
            Context.current().detach(prev);
        }

        List<ReceiveDetail> details = new ArrayList<>();
        for (ReceivedMessage rm : resp.getReceivedMessagesList()) {
            PubsubMessage msg = rm.getMessage();
            Map<String, String> attrs = msg.getAttributesMap();
            String raw = msg.getData().toStringUtf8();
            JsonNode parsed = null;
            try {
                parsed = GcpEventGridPublisherClient.MAPPER.readTree(raw);
            } catch (IOException ignored) {
                // fallback to attributes below
            }
            String id = parsed != null && parsed.has("id")
                    ? parsed.get("id").asText()
                    : attrs.getOrDefault("ce-id", msg.getMessageId());
            String source = parsed != null && parsed.has("source")
                    ? parsed.get("source").asText()
                    : attrs.getOrDefault("ce-source", "/pubsub");
            String type = parsed != null && parsed.has("type")
                    ? parsed.get("type").asText()
                    : attrs.getOrDefault("ce-type", "com.google.cloud.pubsub");
            String subject = parsed != null && parsed.has("subject")
                    ? parsed.get("subject").asText()
                    : attrs.get("ce-subject");
            Object dataVal = parsed != null && parsed.has("data") ? parsed.get("data") : raw;

            String lockToken = encodeEgV1Token(subscriptionPath(), rm.getAckId());
            locks.put(lockToken, new LockEntry(subscriptionPath(), rm.getAckId(), raw, attrs));
            int attempt = Math.max(1, rm.getDeliveryAttempt());
            details.add(new ReceiveDetail(
                    new BrokerProperties(lockToken, attempt),
                    new CloudEvent(id, source, type, subject, dataVal, Instant.now(), Map.of())));
        }
        return new ReceiveResult(details);
    }

    public SettlementResult acknowledgeCloudEvents(List<String> lockTokens) {
        return settle("AcknowledgeCloudEvents", lockTokens, "ack", 0);
    }

    public SettlementResult releaseCloudEvents(List<String> lockTokens, int releaseDelayInSeconds) {
        if (releaseDelayInSeconds != 0
                && releaseDelayInSeconds != 10
                && releaseDelayInSeconds != 60
                && releaseDelayInSeconds != 600
                && releaseDelayInSeconds != 3600) {
            throw new ValidationException("releaseDelayInSeconds must be one of 0, 10, 60, 600, 3600.");
        }
        return settle("ReleaseCloudEvents", lockTokens, "release", releaseDelayInSeconds);
    }

    public SettlementResult rejectCloudEvents(List<String> lockTokens) {
        return settle("RejectCloudEvents", lockTokens, "reject", 0);
    }

    public SettlementResult renewCloudEventLocks(List<String> lockTokens) {
        return settle("RenewCloudEventLocks", lockTokens, "renew", 0);
    }

    private SettlementResult settle(String op, List<String> lockTokens, String mode, int delaySeconds) {
        if (lockTokens == null || lockTokens.isEmpty()) {
            throw new ValidationException("lockTokens must contain at least one token.");
        }
        if (lockTokens.size() > MAX_LOCK_TOKENS_PER_OP) {
            throw new ValidationException("At most 100 lockTokens may be settled per call.");
        }

        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("eventgrid." + op).build());
        GrpcCallContext callCtx = auditCallContext(headers);
        Context prev = Context.current()
                .withValue(GcpEventGridPublisherClient.REQUEST_REASON_CTX, headers.requestReason())
                .attach();

        List<String> succeeded = new ArrayList<>();
        List<FailedLockToken> failed = new ArrayList<>();
        try {
            for (String tok : lockTokens) {
                LockEntry entry = locks.get(tok);
                if (entry == null || !entry.subPath().equals(subscriptionPath())) {
                    failed.add(new FailedLockToken(
                            tok, new LockTokenError("TokenLost", "Lock token has expired or is invalid.")));
                    continue;
                }
                try {
                    switch (mode) {
                        case "ack" -> subscriberStub.acknowledgeCallable().call(
                                AcknowledgeRequest.newBuilder()
                                        .setSubscription(subscriptionPath())
                                        .addAckIds(entry.ackId())
                                        .build(),
                                callCtx);
                        case "release" -> subscriberStub.modifyAckDeadlineCallable().call(
                                ModifyAckDeadlineRequest.newBuilder()
                                        .setSubscription(subscriptionPath())
                                        .addAckIds(entry.ackId())
                                        .setAckDeadlineSeconds(Math.min(delaySeconds, MAX_PUBSUB_ACK_DEADLINE_SECONDS))
                                        .build(),
                                callCtx);
                        case "renew" -> subscriberStub.modifyAckDeadlineCallable().call(
                                ModifyAckDeadlineRequest.newBuilder()
                                        .setSubscription(subscriptionPath())
                                        .addAckIds(entry.ackId())
                                        .setAckDeadlineSeconds(DEFAULT_LOCK_DURATION_SECONDS)
                                        .build(),
                                callCtx);
                        case "reject" -> {
                            Map<String, String> dlqAttrs = new LinkedHashMap<>(entry.attributes());
                            dlqAttrs.put("_eg_rejected", "true");
                            nativeClient().publishCallable().call(
                                    PublishRequest.newBuilder()
                                            .setTopic(dlqTopicPath())
                                            .addMessages(PubsubMessage.newBuilder()
                                                    .setData(ByteString.copyFromUtf8(entry.eventJson()))
                                                    .putAllAttributes(dlqAttrs)
                                                    .build())
                                            .build(),
                                    callCtx);
                            subscriberStub.acknowledgeCallable().call(
                                    AcknowledgeRequest.newBuilder()
                                            .setSubscription(subscriptionPath())
                                            .addAckIds(entry.ackId())
                                            .build(),
                                    callCtx);
                        }
                        default -> throw new IllegalStateException("Unexpected mode: " + mode);
                    }
                    if (!"renew".equals(mode)) {
                        locks.remove(tok, entry);
                    }
                    succeeded.add(tok);
                } catch (RuntimeException ex) {
                    EventGridBridgeException mapped = EventGridBridgeException.mapGcpException(ex);
                    if (mapped instanceof ResourceNotFoundException
                            || mapped instanceof ValidationException
                            || mapped instanceof TokenLostException) {
                        locks.remove(tok, entry);
                    }
                    failed.add(new FailedLockToken(tok, new LockTokenError(mapped.code(), mapped.getMessage())));
                }
            }
        } finally {
            Context.current().detach(prev);
        }
        return new SettlementResult(succeeded, failed);
    }

    @Override
    public void close() {
        if (ownsClients) {
            try {
                nativeClient().close();
            } finally {
                subscriberStub.close();
            }
        }
        if (ownsChannel && managedChannel != null) {
            managedChannel.shutdown();
            try {
                if (!managedChannel.awaitTermination(2, TimeUnit.SECONDS)) {
                    managedChannel.shutdownNow();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                managedChannel.shutdownNow();
            }
        }
    }

    private GrpcCallContext auditCallContext(AuditHeaders headers) {
        Map<String, List<String>> extra = new LinkedHashMap<>();
        headers.toGrpcMetadata(false).forEach((k, v) -> extra.put(k, List.of(v)));
        return GrpcCallContext.createDefault().withExtraHeaders(extra);
    }

    private static String encodeEgV1Token(String subPath, String ackId) {
        String raw = subPath + "\u0000" + ackId + "\u0000" + UUID.randomUUID();
        return "EgV1." + Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    public static final class Builder {
        private String projectId = "gcp-migration-bridges";
        private String topicName = "orders-ns";
        private String subscriptionName = "orders-pull-sub";
        private SchemaMode schemaMode;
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

        public Builder topicName(String topicName) {
            this.topicName = Objects.requireNonNull(topicName, "topicName");
            return this;
        }

        public Builder subscriptionName(String subscriptionName) {
            this.subscriptionName = Objects.requireNonNull(subscriptionName, "subscriptionName");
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

        public GcpEventGridNamespaceClient build() {
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            TopicAdminClient tac = topicAdminClient;
            SubscriberStub sub = subscriberStub;
            ManagedChannel ch = channel;
            boolean ownsChannel = false;
            boolean ownsClients = false;

            if (tac == null || sub == null) {
                CredentialsProvider credsProvider =
                        GcpEventGridPublisherClient.resolveOfflineSafeCredentials(credentials, endpointHost, ch);
                TransportChannelProvider tcp = null;
                if (ch != null) {
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else if (endpointHost != null && !endpointHost.isEmpty()) {
                    ManagedChannelBuilder<?> mb = ManagedChannelBuilder.forTarget(endpointHost)
                            .intercept(GcpEventGridPublisherClient.REQUEST_REASON_INTERCEPTOR);
                    if (plaintext) {
                        mb.usePlaintext();
                    }
                    ch = mb.build();
                    ownsChannel = true;
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else {
                    String emu = System.getenv("PUBSUB_EMULATOR_HOST");
                    if (emu != null && !emu.isEmpty()) {
                        ch = ManagedChannelBuilder.forTarget(emu)
                                .usePlaintext()
                                .intercept(GcpEventGridPublisherClient.REQUEST_REASON_INTERCEPTOR)
                                .build();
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
                            sb.acknowledgeSettings().setRetrySettings(retrySettings);
                            sb.modifyAckDeadlineSettings().setRetrySettings(retrySettings);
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
            return new GcpEventGridNamespaceClient(
                    tac,
                    sub,
                    ch,
                    ownsClients,
                    ownsChannel,
                    projectId,
                    topicName,
                    subscriptionName,
                    mode,
                    boundAuditActor,
                    new ConcurrentHashMap<>());
        }
    }
}

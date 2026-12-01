package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.InstantiatingGrpcChannelProvider;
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
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.BatchEntryIdsNotDistinctException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.BatchRequestTooLongException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.EmptyBatchRequestException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.InvalidParameterValueException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.PurgeQueueInProgressException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.TooManyEntriesInBatchRequestException;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaderOptions;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaders;
import io.github.mdhedley.cloudmigrationbridges.core.AuditSanitizer;
import io.github.mdhedley.cloudmigrationbridges.core.BridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.Context;
import io.grpc.ForwardingClientCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 GcpSqsClient backed by Cloud Pub/Sub ({@link TopicAdminClient} + {@link SubscriberStub})
 * with {@link #nativeClient()} escape hatch and 4-layer audit attribution.
 */
public final class GcpSqsClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final int MAX_MESSAGE_BYTES = 262_144;
    public static final int MAX_BATCH_ENTRIES = 10;
    public static final int MAX_VISIBILITY_TIMEOUT_SECONDS = 43_200;
    public static final int MAX_WAIT_TIME_SECONDS = 20;
    private static final long PURGE_COOLDOWN_MS = 60_000L;
    private static final String DEFAULT_SECRET = "cloud-migration-bridges-stage2-sqs-receipt-secret";

    static final Context.Key<String> REQUEST_REASON_CTX = Context.key("gcp-bridges-sqs-reason");
    private static final ThreadLocal<String> REQUEST_REASON_TL = new ThreadLocal<>();
    private static final Metadata.Key<String> REQUEST_REASON_META_KEY =
            Metadata.Key.of(AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final ClientInterceptor REQUEST_REASON_INTERCEPTOR = new ClientInterceptor() {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
            ClientCall<ReqT, RespT> delegate = next.newCall(method, callOptions);
            String reason = resolveReason();
            if (reason == null || reason.isEmpty()) {
                return delegate;
            }
            return new ForwardingClientCall.SimpleForwardingClientCall<>(delegate) {
                @Override
                public void start(Listener<RespT> responseListener, Metadata headers) {
                    if (!headers.containsKey(REQUEST_REASON_META_KEY)) {
                        headers.put(REQUEST_REASON_META_KEY, reason);
                    }
                    super.start(responseListener, headers);
                }
            };
        }
    };

    public record SendMessageResult(
            String messageId,
            String md5OfMessageBody,
            String md5OfMessageAttributes,
            String sequenceNumber) {}

    public record BatchEntry(
            String id,
            String messageBody,
            Map<String, MessageAttributeValue> messageAttributes,
            String messageGroupId,
            String messageDeduplicationId,
            int delaySeconds) {}

    public record BatchSuccess(
            String id,
            String messageId,
            String md5OfMessageBody,
            String md5OfMessageAttributes,
            String sequenceNumber) {}

    public record BatchFailure(String id, boolean senderFault, String code, String message) {}

    public record SendMessageBatchResult(List<BatchSuccess> successful, List<BatchFailure> failed) {}

    public record ReceivedSqsMessage(
            String messageId,
            String receiptHandle,
            String body,
            String md5OfBody,
            Map<String, MessageAttributeValue> messageAttributes,
            String md5OfMessageAttributes,
            Map<String, String> attributes) {}

    public static final class Builder {
        private String projectId = "cloud-migration-bridges";
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private AuditActor boundAuditActor;
        private TopicAdminClient topicAdminClient;
        private SubscriberStub subscriberStub;
        private ManagedChannel sharedChannel;
        private String endpointHost;
        private boolean plaintext;
        private Credentials credentials;
        private RetrySettings retrySettings;
        private String receiptSecret = DEFAULT_SECRET;
        private String endpointBaseUrl = "http://localhost:8083/000000000000";

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId);
            return this;
        }

        public Builder schemaMode(SchemaMode schemaMode) {
            this.schemaMode = Objects.requireNonNull(schemaMode);
            return this;
        }

        public Builder boundAuditActor(AuditActor actor) {
            this.boundAuditActor = actor;
            return this;
        }

        public Builder topicAdminClient(TopicAdminClient topicAdminClient) {
            this.topicAdminClient = Objects.requireNonNull(topicAdminClient);
            return this;
        }

        public Builder subscriberStub(SubscriberStub subscriberStub) {
            this.subscriberStub = Objects.requireNonNull(subscriberStub);
            return this;
        }

        public Builder channel(ManagedChannel channel) {
            this.sharedChannel = Objects.requireNonNull(channel);
            return this;
        }

        public Builder endpointHost(String endpointHost, boolean plaintext) {
            this.endpointHost = Objects.requireNonNull(endpointHost);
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

        public Builder receiptSecret(String receiptSecret) {
            this.receiptSecret = Objects.requireNonNull(receiptSecret);
            return this;
        }

        public Builder endpointBaseUrl(String endpointBaseUrl) {
            this.endpointBaseUrl = Objects.requireNonNull(endpointBaseUrl);
            return this;
        }

        public GcpSqsClient build() {
            boolean ownsClients = false;
            boolean ownsChannel = false;
            ManagedChannel ch = this.sharedChannel;
            TopicAdminClient tac = this.topicAdminClient;
            SubscriberStub sub = this.subscriberStub;
            if (tac == null || sub == null) {
                TransportChannelProvider tcp;
                var credsProvider = credentials != null
                        ? FixedCredentialsProvider.create(credentials)
                        : NoCredentialsProvider.create();
                if (ch != null) {
                    tcp = FixedTransportChannelProvider.create(
                            com.google.api.gax.grpc.GrpcTransportChannel.create(ch));
                } else if (endpointHost != null && !endpointHost.isBlank()) {
                    ManagedChannelBuilder<?> mb = ManagedChannelBuilder.forTarget(endpointHost)
                            .intercept(REQUEST_REASON_INTERCEPTOR);
                    if (plaintext) {
                        mb.usePlaintext();
                    }
                    ch = mb.build();
                    ownsChannel = true;
                    tcp = FixedTransportChannelProvider.create(
                            com.google.api.gax.grpc.GrpcTransportChannel.create(ch));
                } else {
                    String emu = System.getenv("PUBSUB_EMULATOR_HOST");
                    if (emu != null && !emu.isBlank()) {
                        ch = ManagedChannelBuilder.forTarget(emu)
                                .usePlaintext()
                                .intercept(REQUEST_REASON_INTERCEPTOR)
                                .build();
                        ownsChannel = true;
                        tcp = FixedTransportChannelProvider.create(
                                com.google.api.gax.grpc.GrpcTransportChannel.create(ch));
                    } else {
                        tcp = InstantiatingGrpcChannelProvider.newBuilder()
                                .setInterceptorProvider(() -> List.of(REQUEST_REASON_INTERCEPTOR))
                                .build();
                    }
                }
                try {
                    if (tac == null) {
                        TopicAdminSettings.Builder tb = TopicAdminSettings.newBuilder()
                                .setCredentialsProvider(
                                        credentials != null
                                                ? FixedCredentialsProvider.create(credentials)
                                                : NoCredentialsProvider.create())
                                .setTransportChannelProvider(tcp);
                        if (retrySettings != null) {
                            tb.publishSettings().setRetrySettings(retrySettings);
                        }
                        tac = TopicAdminClient.create(tb.build());
                        ownsClients = true;
                    }
                    if (sub == null) {
                        SubscriberStubSettings.Builder sb = SubscriberStubSettings.newBuilder()
                                .setCredentialsProvider(
                                        credentials != null
                                                ? FixedCredentialsProvider.create(credentials)
                                                : NoCredentialsProvider.create())
                                .setTransportChannelProvider(tcp);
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
                if (credsProvider == null) {
                    throw new IllegalStateException("Unreachable");
                }
            }
            return new GcpSqsClient(
                    tac,
                    sub,
                    ch,
                    ownsClients,
                    ownsChannel,
                    projectId,
                    schemaMode,
                    boundAuditActor,
                    new ReceiptCodec(receiptSecret),
                    endpointBaseUrl,
                    new ConcurrentHashMap<>());
        }
    }

    private final SubscriberStub subscriberStub;
    private final ManagedChannel managedChannel;
    private final boolean ownsClients;
    private final boolean ownsChannel;
    private final String projectId;
    private final ReceiptCodec codec;
    private final String endpointBaseUrl;
    private final Map<String, Long> purgeTimestamps;

    private GcpSqsClient(
            TopicAdminClient nativeClient,
            SubscriberStub subscriberStub,
            ManagedChannel managedChannel,
            boolean ownsClients,
            boolean ownsChannel,
            String projectId,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            ReceiptCodec codec,
            String endpointBaseUrl,
            Map<String, Long> purgeTimestamps) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.subscriberStub = Objects.requireNonNull(subscriberStub);
        this.managedChannel = managedChannel;
        this.ownsClients = ownsClients;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.codec = codec;
        this.endpointBaseUrl = endpointBaseUrl.replaceAll("/+$", "");
        this.purgeTimestamps = purgeTimestamps;
    }

    public static Builder builder() {
        return new Builder();
    }

    public SubscriberStub nativeSubscriber() {
        return subscriberStub;
    }

    @Override
    public GcpSqsClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpSqsClient(
                nativeClient(),
                subscriberStub,
                managedChannel,
                false,
                false,
                projectId,
                schemaMode(),
                actor,
                codec,
                endpointBaseUrl,
                purgeTimestamps);
    }

    public String getQueueUrl(String queueName) {
        return endpointBaseUrl + "/" + extractQueueName(queueName);
    }

    public SendMessageResult sendMessage(
            String queueUrl,
            String messageBody,
            Map<String, MessageAttributeValue> messageAttributes,
            String messageGroupId,
            String messageDeduplicationId,
            int delaySeconds) {
        String qName = extractQueueName(queueUrl);
        boolean isFifo = qName.endsWith(".fifo");
        if (!isFifo && (hasText(messageGroupId) || hasText(messageDeduplicationId))) {
            throw new InvalidParameterValueException(
                    "MessageGroupId/MessageDeduplicationId only allowed for .fifo queues.");
        }
        if (isFifo && !hasText(messageGroupId)) {
            throw new InvalidParameterValueException("MessageGroupId is required for .fifo queues.");
        }
        if (delaySeconds < 0 || delaySeconds > 900) {
            throw new InvalidParameterValueException("DelaySeconds must be between 0 and 900.");
        }
        String body = messageBody == null ? "" : messageBody;
        int totalBytes = body.getBytes(StandardCharsets.UTF_8).length + attrByteSize(messageAttributes);
        if (totalBytes > MAX_MESSAGE_BYTES) {
            throw new InvalidParameterValueException(
                    "Message length " + totalBytes + " exceeds maximum " + MAX_MESSAGE_BYTES + " bytes.");
        }

        Map<String, String> encoded = encodeAttributes(messageAttributes);
        if (delaySeconds > 0) {
            encoded.put("_sqs_deliver_after_ms", String.valueOf(System.currentTimeMillis() + delaySeconds * 1000L));
        }
        if (hasText(messageDeduplicationId)) {
            encoded.put("_dedup_id", messageDeduplicationId);
        }
        Map<String, String> stamped = stampAuditAttributes(encoded, "SendMessage");

        PubsubMessage.Builder msgBuilder = PubsubMessage.newBuilder()
                .setData(ByteString.copyFromUtf8(body))
                .putAllAttributes(stamped);
        if (hasText(messageGroupId)) {
            msgBuilder.setOrderingKey(messageGroupId);
        }

        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("sqs.SendMessage").build());
        try {
            GrpcCallContext callCtx = callContextFor(headers);
            PublishResponse resp = runWithReason(
                    headers.requestReason(),
                    () -> nativeClient().publishCallable().call(
                            PublishRequest.newBuilder()
                                    .setTopic(topicPath(qName))
                                    .addMessages(msgBuilder.build())
                                    .build(),
                            callCtx));
            String msgId = resp.getMessageIdsCount() > 0 ? resp.getMessageIds(0) : UUID.randomUUID().toString();
            String attrMd5 = SqsMd5.md5OfMessageAttributes(messageAttributes);
            return new SendMessageResult(
                    msgId,
                    SqsMd5.md5OfMessageBody(body),
                    attrMd5.isEmpty() ? null : attrMd5,
                    isFifo ? String.valueOf(System.nanoTime()) : null);
        } catch (Throwable t) {
            throw SqsSnsBridgeException.mapPubSubException(t, false);
        }
    }

    public SendMessageBatchResult sendMessageBatch(String queueUrl, List<BatchEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            throw new EmptyBatchRequestException();
        }
        if (entries.size() > MAX_BATCH_ENTRIES) {
            throw new TooManyEntriesInBatchRequestException();
        }
        Set<String> seen = new HashSet<>();
        int totalBytes = 0;
        for (BatchEntry entry : entries) {
            String eid = entry.id() == null ? "" : entry.id();
            if (eid.isEmpty() || !seen.add(eid)) {
                throw new BatchEntryIdsNotDistinctException("Duplicate or empty batch Id: " + eid);
            }
            String body = entry.messageBody() == null ? "" : entry.messageBody();
            totalBytes += body.getBytes(StandardCharsets.UTF_8).length + attrByteSize(entry.messageAttributes());
        }
        if (totalBytes > MAX_MESSAGE_BYTES) {
            throw new BatchRequestTooLongException("Batch request exceeds 262144 bytes.");
        }

        List<BatchSuccess> successful = new ArrayList<>();
        List<BatchFailure> failed = new ArrayList<>();
        for (BatchEntry entry : entries) {
            try {
                SendMessageResult r = sendMessage(
                        queueUrl,
                        entry.messageBody(),
                        entry.messageAttributes(),
                        entry.messageGroupId(),
                        entry.messageDeduplicationId(),
                        entry.delaySeconds());
                successful.add(new BatchSuccess(
                        entry.id(),
                        r.messageId(),
                        r.md5OfMessageBody(),
                        r.md5OfMessageAttributes(),
                        r.sequenceNumber()));
            } catch (InvalidParameterValueException e) {
                failed.add(new BatchFailure(entry.id(), true, e.code(), e.getMessage()));
            }
        }
        return new SendMessageBatchResult(Collections.unmodifiableList(successful), Collections.unmodifiableList(failed));
    }

    public List<ReceivedSqsMessage> receiveMessage(
            String queueUrl,
            int maxNumberOfMessages,
            Integer visibilityTimeout,
            int waitTimeSeconds,
            List<String> messageAttributeNames,
            List<String> attributeNames) {
        if (maxNumberOfMessages < 1 || maxNumberOfMessages > MAX_BATCH_ENTRIES) {
            throw new InvalidParameterValueException("MaxNumberOfMessages must be between 1 and 10.");
        }
        int vis = visibilityTimeout == null ? 30 : visibilityTimeout;
        if (vis < 0 || vis > MAX_VISIBILITY_TIMEOUT_SECONDS) {
            throw new InvalidParameterValueException("VisibilityTimeout must be between 0 and 43200.");
        }
        if (waitTimeSeconds < 0 || waitTimeSeconds > MAX_WAIT_TIME_SECONDS) {
            throw new InvalidParameterValueException("WaitTimeSeconds must be between 0 and 20.");
        }

        String qName = extractQueueName(queueUrl);
        String subPath = subscriptionPath(qName);
        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("sqs.ReceiveMessage").build());
        try {
            GrpcCallContext callCtx = callContextFor(headers);
            PullResponse resp = runWithReason(
                    headers.requestReason(),
                    () -> subscriberStub.pullCallable().call(
                            PullRequest.newBuilder()
                                    .setSubscription(subPath)
                                    .setMaxMessages(maxNumberOfMessages)
                                    .build(),
                            callCtx));

            List<ReceivedSqsMessage> out = new ArrayList<>();
            boolean wantSys = attributeNames != null
                    && (attributeNames.contains("All") || attributeNames.contains("ApproximateReceiveCount"));
            for (ReceivedMessage rm : resp.getReceivedMessagesList()) {
                PubsubMessage msg = rm.getMessage();
                String body = msg.getData().toStringUtf8();
                Map<String, String> rawAttrs = msg.getAttributesMap();
                Map<String, MessageAttributeValue> userAttrs = decodeAttributes(rawAttrs, messageAttributeNames);
                String rh = codec.encode(new ReceiptCodec.Payload(
                        qName, UUID.randomUUID().toString(), System.currentTimeMillis() + vis * 1000L, rm.getAckId()));
                if (vis != 30) {
                    runWithReason(
                            headers.requestReason(),
                            () -> subscriberStub.modifyAckDeadlineCallable().call(
                                    ModifyAckDeadlineRequest.newBuilder()
                                            .setSubscription(subPath)
                                            .addAckIds(rm.getAckId())
                                            .setAckDeadlineSeconds(Math.min(vis, 600))
                                            .build(),
                                    callCtx));
                }
                String attrMd5 = SqsMd5.md5OfMessageAttributes(userAttrs);
                String actorSub = AuditSanitizer.extractPubSubActorSubject(rawAttrs);
                Map<String, String> sysAttrs = new LinkedHashMap<>();
                if (wantSys) {
                    sysAttrs.put("ApproximateReceiveCount", String.valueOf(Math.max(1, rm.getDeliveryAttempt())));
                    if (!actorSub.isEmpty()) {
                        sysAttrs.put("AWSTraceHeader", actorSub);
                    }
                }
                out.add(new ReceivedSqsMessage(
                        msg.getMessageId(),
                        rh,
                        body,
                        SqsMd5.md5OfMessageBody(body),
                        userAttrs.isEmpty() ? Map.of() : Collections.unmodifiableMap(userAttrs),
                        attrMd5.isEmpty() ? null : attrMd5,
                        Collections.unmodifiableMap(sysAttrs)));
            }
            return Collections.unmodifiableList(out);
        } catch (Throwable t) {
            throw SqsSnsBridgeException.mapPubSubException(t, false);
        }
    }

    public void deleteMessage(String queueUrl, String receiptHandle) {
        String qName = extractQueueName(queueUrl);
        ReceiptCodec.Payload payload = codec.decode(receiptHandle, qName);
        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("sqs.DeleteMessage").build());
        try {
            GrpcCallContext callCtx = callContextFor(headers);
            runWithReason(
                    headers.requestReason(),
                    () -> subscriberStub.acknowledgeCallable().call(
                            AcknowledgeRequest.newBuilder()
                                    .setSubscription(subscriptionPath(qName))
                                    .addAckIds(payload.ackId())
                                    .build(),
                            callCtx));
        } catch (Throwable t) {
            throw SqsSnsBridgeException.mapPubSubException(t, false);
        }
    }

    public void changeMessageVisibility(String queueUrl, String receiptHandle, int visibilityTimeout) {
        if (visibilityTimeout < 0 || visibilityTimeout > MAX_VISIBILITY_TIMEOUT_SECONDS) {
            throw new InvalidParameterValueException("VisibilityTimeout must be between 0 and 43200.");
        }
        String qName = extractQueueName(queueUrl);
        ReceiptCodec.Payload payload = codec.decode(receiptHandle, qName);
        AuditHeaders headers =
                buildAuditHeaders(AuditHeaderOptions.builder().srcOp("sqs.ChangeMessageVisibility").build());
        try {
            GrpcCallContext callCtx = callContextFor(headers);
            runWithReason(
                    headers.requestReason(),
                    () -> subscriberStub.modifyAckDeadlineCallable().call(
                            ModifyAckDeadlineRequest.newBuilder()
                                    .setSubscription(subscriptionPath(qName))
                                    .addAckIds(payload.ackId())
                                    .setAckDeadlineSeconds(Math.min(visibilityTimeout, 600))
                                    .build(),
                            callCtx));
        } catch (Throwable t) {
            throw SqsSnsBridgeException.mapPubSubException(t, false);
        }
    }

    public void purgeQueue(String queueUrl) {
        String qName = extractQueueName(queueUrl);
        long now = System.currentTimeMillis();
        Long last = purgeTimestamps.get(qName);
        if (last != null && (now - last) < PURGE_COOLDOWN_MS) {
            throw new PurgeQueueInProgressException();
        }
        purgeTimestamps.put(qName, now);
    }

    private Map<String, String> stampAuditAttributes(Map<String, String> attrs, String op) {
        AuditActor actor = effectiveAuditActor().orElse(null);
        if (actor != null && hasText(actor.actor())) {
            return AuditSanitizer.injectPubSubAuditAttributes(attrs, actor.actor());
        }
        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("sqs." + op).build());
        Map<String, String> out = new LinkedHashMap<>(attrs);
        out.putAll(headers.pubsubAttributes());
        return out;
    }

    private String topicPath(String queueName) {
        return "projects/" + projectId + "/topics/sqs-" + queueName.replace('.', '-');
    }

    private String subscriptionPath(String queueName) {
        return "projects/" + projectId + "/subscriptions/sqs-" + queueName.replace('.', '-');
    }

    private static String extractQueueName(String queueUrlOrName) {
        if (queueUrlOrName == null) return "";
        String trimmed = queueUrlOrName.trim().replaceAll("/+$", "");
        int idx = trimmed.lastIndexOf('/');
        return idx >= 0 ? trimmed.substring(idx + 1) : trimmed;
    }

    private static boolean hasText(String s) {
        return s != null && !s.isBlank();
    }

    private static Map<String, String> encodeAttributes(Map<String, MessageAttributeValue> attrs) {
        Map<String, String> out = new LinkedHashMap<>();
        if (attrs == null) return out;
        for (Map.Entry<String, MessageAttributeValue> e : attrs.entrySet()) {
            if (SqsMd5.isInternalSqsAttribute(e.getKey())) continue;
            MessageAttributeValue val = e.getValue();
            String dt = val.dataType().isEmpty() ? "String" : val.dataType();
            out.put("_t." + e.getKey(), dt);
            if (dt.startsWith("Binary")) {
                byte[] bin = val.binaryValue();
                out.put(e.getKey(), Base64.getEncoder().encodeToString(bin == null ? new byte[0] : bin));
            } else {
                out.put(e.getKey(), val.stringValue() == null ? "" : val.stringValue());
            }
        }
        return out;
    }

    private static Map<String, MessageAttributeValue> decodeAttributes(
            Map<String, String> attrs, List<String> requestedNames) {
        if (attrs == null || attrs.isEmpty()) return Map.of();
        Map<String, MessageAttributeValue> decoded = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : attrs.entrySet()) {
            if (SqsMd5.isInternalSqsAttribute(e.getKey())) continue;
            String dt = attrs.getOrDefault("_t." + e.getKey(), "String");
            if (dt.startsWith("Binary")) {
                decoded.put(e.getKey(), new MessageAttributeValue(dt, null, Base64.getDecoder().decode(e.getValue())));
            } else {
                decoded.put(e.getKey(), new MessageAttributeValue(dt, e.getValue(), null));
            }
        }
        if (requestedNames == null || requestedNames.isEmpty()
                || requestedNames.contains("All") || requestedNames.contains(".*")) {
            return decoded;
        }
        Map<String, MessageAttributeValue> out = new LinkedHashMap<>();
        for (Map.Entry<String, MessageAttributeValue> e : decoded.entrySet()) {
            for (String p : requestedNames) {
                if (p.equals(e.getKey()) || (p.endsWith(".*") && e.getKey().startsWith(p.substring(0, p.length() - 2)))) {
                    out.put(e.getKey(), e.getValue());
                    break;
                }
            }
        }
        return out;
    }

    private static int attrByteSize(Map<String, MessageAttributeValue> attrs) {
        if (attrs == null) return 0;
        int total = 0;
        for (Map.Entry<String, MessageAttributeValue> e : attrs.entrySet()) {
            total += e.getKey().getBytes(StandardCharsets.UTF_8).length;
            MessageAttributeValue v = e.getValue();
            total += v.dataType().getBytes(StandardCharsets.UTF_8).length;
            if (v.dataType().startsWith("Binary")) {
                byte[] bin = v.binaryValue();
                total += bin == null ? 0 : bin.length;
            } else if (v.stringValue() != null) {
                total += v.stringValue().getBytes(StandardCharsets.UTF_8).length;
            }
        }
        return total;
    }

    private static GrpcCallContext callContextFor(AuditHeaders headers) {
        if (headers == null || headers.requestReason().isEmpty()) {
            return GrpcCallContext.createDefault();
        }
        return GrpcCallContext.createDefault().withExtraHeaders(
                Map.of(AuditSanitizer.METADATA_REQUEST_REASON, List.of(headers.requestReason())));
    }

    private static String resolveReason() {
        String tl = REQUEST_REASON_TL.get();
        if (tl != null && !tl.isEmpty()) return tl;
        String ctx = REQUEST_REASON_CTX.get();
        return ctx == null ? "" : ctx;
    }

    private static <T> T runWithReason(String reason, java.util.concurrent.Callable<T> fn) throws Exception {
        String prev = REQUEST_REASON_TL.get();
        REQUEST_REASON_TL.set(reason);
        Context prevCtx = Context.current().withValue(REQUEST_REASON_CTX, reason).attach();
        try {
            return fn.call();
        } finally {
            Context.current().detach(prevCtx);
            if (prev == null) {
                REQUEST_REASON_TL.remove();
            } else {
                REQUEST_REASON_TL.set(prev);
            }
        }
    }

    @Override
    public void close() {
        if (ownsClients) {
            try {
                nativeClient().close();
            } catch (Exception ignored) {
            }
            try {
                subscriberStub.close();
            } catch (Exception ignored) {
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
}

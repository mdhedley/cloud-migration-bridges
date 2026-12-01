package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import com.google.api.gax.core.CredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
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
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import com.google.pubsub.v1.Subscription;
import com.google.pubsub.v1.TopicName;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaderOptions;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaders;
import io.github.mdhedley.cloudmigrationbridges.core.BridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 source-compatible Azure Queue Storage client backed by Cloud Pub/Sub.
 */
public final class GcpQueueClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final int MAX_MESSAGE_BYTES = 65_536;

    public record QueueMessage(String id, String content, String popReceipt, int dequeueCount) {}

    private record ReceiptEntry(String subscriptionPath, String ackId) {}

    private final SubscriberStub subscriberStub;
    private final ManagedChannel managedChannel;
    private final boolean ownsClients;
    private final boolean ownsChannel;
    private final String projectId;
    private final String accountName;
    private final String queueName;
    private final Map<String, ReceiptEntry> popReceipts;

    private GcpQueueClient(
            TopicAdminClient topicAdminClient,
            SubscriberStub subscriberStub,
            ManagedChannel managedChannel,
            boolean ownsClients,
            boolean ownsChannel,
            String projectId,
            String accountName,
            String queueName,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            Map<String, ReceiptEntry> popReceipts) {
        super(topicAdminClient, schemaMode, boundAuditActor);
        this.subscriberStub = Objects.requireNonNull(subscriberStub, "subscriberStub");
        this.managedChannel = managedChannel;
        this.ownsClients = ownsClients;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.accountName = accountName;
        this.queueName = queueName;
        this.popReceipts = popReceipts;
    }

    public static Builder builder() {
        return new Builder();
    }

    public SubscriberStub nativeSubscriber() {
        return subscriberStub;
    }

    @Override
    public GcpQueueClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpQueueClient(
                nativeClient(),
                subscriberStub,
                managedChannel,
                false,
                false,
                projectId,
                accountName,
                queueName,
                schemaMode(),
                actor,
                popReceipts);
    }

    private String topicPath() {
        return TopicName.of(
                        projectId,
                        "azq-" + GcpServiceBusClient.sanitizeId(accountName) + "-" + GcpServiceBusClient.sanitizeId(queueName))
                .toString();
    }

    private String subPath() {
        return "projects/"
                + projectId
                + "/subscriptions/azq-"
                + GcpServiceBusClient.sanitizeId(accountName)
                + "-"
                + GcpServiceBusClient.sanitizeId(queueName)
                + "-sub";
    }

    private GrpcCallContext auditCallContext(String op) {
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("storagequeue." + op).build());
        Map<String, List<String>> extra = new LinkedHashMap<>();
        headers.toGrpcMetadata(false).forEach((k, v) -> extra.put(k, List.of(v)));
        return GrpcCallContext.createDefault().withExtraHeaders(extra);
    }

    public void createQueue() {
        GrpcCallContext ctx = auditCallContext("CreateQueue");
        String tp = topicPath();
        try {
            nativeClient().createTopicCallable().call(
                    com.google.pubsub.v1.Topic.newBuilder().setName(tp).build(),
                    ctx);
        } catch (RuntimeException ex) {
            if (!ServiceBusBridgeException.isAlreadyExists(ex)) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }
        try {
            subscriberStub.createSubscriptionCallable().call(
                    Subscription.newBuilder().setName(subPath()).setTopic(tp).build(),
                    ctx);
        } catch (RuntimeException ex) {
            if (!ServiceBusBridgeException.isAlreadyExists(ex)) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }
    }

    public QueueMessage sendMessage(String content) {
        byte[] raw = Objects.requireNonNull(content, "content").getBytes(StandardCharsets.UTF_8);
        if (raw.length > MAX_MESSAGE_BYTES) {
            throw new ServiceBusBridgeException.MessageSizeExceededException(
                    "Queue message " + raw.length + " exceeds " + MAX_MESSAGE_BYTES + " bytes.");
        }
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("storagequeue.SendMessage").build());
        Map<String, String> attrs = new LinkedHashMap<>(headers.pubsubAttributes());
        attrs.put("_qs_queue", queueName);
        try {
            PublishResponse resp = nativeClient().publishCallable().call(
                    PublishRequest.newBuilder()
                            .setTopic(topicPath())
                            .addMessages(PubsubMessage.newBuilder()
                                    .setData(ByteString.copyFrom(raw))
                                    .putAllAttributes(attrs)
                                    .build())
                            .build(),
                    auditCallContext("SendMessage"));
            String id = resp.getMessageIdsCount() > 0 ? resp.getMessageIds(0) : UUID.randomUUID().toString();
            return new QueueMessage(id, content, "pop-" + UUID.randomUUID(), 0);
        } catch (RuntimeException ex) {
            throw ServiceBusBridgeException.mapPubSubException(ex);
        }
    }

    public List<QueueMessage> receiveMessages(int maxMessages, int visibilityTimeoutSeconds) {
        if (maxMessages < 1 || maxMessages > 32) {
            throw new ServiceBusBridgeException.InvalidArgumentException("maxMessages must be 1..32", null);
        }
        String sp = subPath();
        GrpcCallContext ctx = auditCallContext("ReceiveMessages");
        PullResponse resp;
        try {
            resp = subscriberStub.pullCallable().call(
                    PullRequest.newBuilder().setSubscription(sp).setMaxMessages(maxMessages).build(),
                    ctx);
        } catch (RuntimeException ex) {
            throw ServiceBusBridgeException.mapPubSubException(ex);
        }
        int clamped = GcpServiceBusClient.clampAckDeadline(visibilityTimeoutSeconds);
        List<QueueMessage> out = new ArrayList<>();
        for (ReceivedMessage rm : resp.getReceivedMessagesList()) {
            try {
                subscriberStub.modifyAckDeadlineCallable().call(
                        ModifyAckDeadlineRequest.newBuilder()
                                .setSubscription(sp)
                                .addAckIds(rm.getAckId())
                                .setAckDeadlineSeconds(clamped)
                                .build(),
                        ctx);
            } catch (RuntimeException ex) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
            String id = rm.getMessage().getMessageId();
            String pop = "pop-" + UUID.randomUUID();
            popReceipts.put(id + ":" + pop, new ReceiptEntry(sp, rm.getAckId()));
            out.add(new QueueMessage(
                    id,
                    rm.getMessage().getData().toStringUtf8(),
                    pop,
                    Math.max(1, rm.getDeliveryAttempt())));
        }
        return out;
    }

    public String updateMessage(String messageId, String popReceipt, int visibilityTimeoutSeconds) {
        ReceiptEntry entry = popReceipts.remove(messageId + ":" + popReceipt);
        if (entry == null) {
            throw new ServiceBusBridgeException.PopReceiptMismatchException("PopReceipt mismatch");
        }
        try {
            subscriberStub.modifyAckDeadlineCallable().call(
                    ModifyAckDeadlineRequest.newBuilder()
                            .setSubscription(entry.subscriptionPath())
                            .addAckIds(entry.ackId())
                            .setAckDeadlineSeconds(GcpServiceBusClient.clampAckDeadline(visibilityTimeoutSeconds))
                            .build(),
                    auditCallContext("UpdateMessage"));
        } catch (RuntimeException ex) {
            throw ServiceBusBridgeException.mapPubSubException(ex);
        }
        String nextPop = "pop-" + UUID.randomUUID();
        popReceipts.put(messageId + ":" + nextPop, entry);
        return nextPop;
    }

    public void deleteMessage(String messageId, String popReceipt) {
        ReceiptEntry entry = popReceipts.remove(messageId + ":" + popReceipt);
        if (entry == null) {
            throw new ServiceBusBridgeException.PopReceiptMismatchException("PopReceipt mismatch");
        }
        try {
            subscriberStub.acknowledgeCallable().call(
                    AcknowledgeRequest.newBuilder()
                            .setSubscription(entry.subscriptionPath())
                            .addAckIds(entry.ackId())
                            .build(),
                    auditCallContext("DeleteMessage"));
        } catch (RuntimeException ex) {
            throw ServiceBusBridgeException.mapPubSubException(ex);
        }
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

    public static final class Builder {
        private String projectId = "cloud-migration-bridges";
        private String accountName = "devstoreaccount1";
        private String queueName = "workitems";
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

        public Builder accountName(String accountName) {
            this.accountName = Objects.requireNonNull(accountName, "accountName");
            return this;
        }

        public Builder queueName(String queueName) {
            this.queueName = Objects.requireNonNull(queueName, "queueName");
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

        public GcpQueueClient build() {
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            TopicAdminClient tac = topicAdminClient;
            SubscriberStub sub = subscriberStub;
            ManagedChannel ch = channel;
            boolean ownsChannel = false;
            boolean ownsClients = false;

            if (tac == null || sub == null) {
                CredentialsProvider credsProvider =
                        GcpServiceBusClient.resolveOfflineSafeCredentials(credentials, endpointHost, ch);
                if (credsProvider == null) {
                    credsProvider = NoCredentialsProvider.create();
                }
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
                        ch = ManagedChannelBuilder.forTarget(emu).usePlaintext().build();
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
            return new GcpQueueClient(
                    tac,
                    sub,
                    ch,
                    ownsClients,
                    ownsChannel,
                    projectId,
                    accountName,
                    queueName,
                    mode,
                    boundAuditActor,
                    new ConcurrentHashMap<>());
        }
    }
}

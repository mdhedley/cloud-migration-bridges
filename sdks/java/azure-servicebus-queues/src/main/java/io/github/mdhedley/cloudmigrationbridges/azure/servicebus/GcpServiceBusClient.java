package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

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
import io.github.mdhedley.cloudmigrationbridges.core.wasm.BatchCodec;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 source-compatible Azure Service Bus client backed by Cloud Pub/Sub
 * with 4-layer audit attribution and mixed-endian .NET Guid lock tokens.
 */
public final class GcpServiceBusClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final int MAX_MESSAGE_BYTES = 1_048_576;
    public static final int MAX_PUBSUB_ACK_DEADLINE_SECONDS = 600;
    public static final int MAX_PUBSUB_ATTR_VALUE_BYTES = 1024;
    public static final int DEFAULT_LOCK_DURATION_SECONDS = 60;

    private record LockEntry(String subscriptionPath, String ackId) {}

    private record StrictEnvelope(byte[] body, Map<String, Object> properties, Map<String, Object> appProps) {}

    private static byte[] encodeStrictEnvelope(ServiceBusMessage msg, byte[] rawBody, String messageId) {
        Map<String, Object> props = new LinkedHashMap<>();
        props.put("MessageId", messageId);
        if (msg.subject() != null && !msg.subject().isEmpty()) {
            props.put("Subject", msg.subject());
            props.put("Label", msg.subject());
        }
        if (msg.contentType() != null && !msg.contentType().isEmpty()) {
            props.put("ContentType", msg.contentType());
        }
        if (msg.correlationId() != null && !msg.correlationId().isEmpty()) {
            props.put("CorrelationId", msg.correlationId());
        }
        if (msg.sessionId() != null && !msg.sessionId().isEmpty()) {
            props.put("SessionId", msg.sessionId());
        }
        if (msg.partitionKey() != null && !msg.partitionKey().isEmpty()) {
            props.put("PartitionKey", msg.partitionKey());
        }
        if (msg.replyTo() != null && !msg.replyTo().isEmpty()) {
            props.put("ReplyTo", msg.replyTo());
        }
        if (msg.to() != null && !msg.to().isEmpty()) {
            props.put("To", msg.to());
        }
        Map<String, Object> envelope = new LinkedHashMap<>();
        envelope.put("body_b64", Base64.getEncoder().encodeToString(rawBody));
        envelope.put("properties", props);
        envelope.put("app_props", msg.applicationProperties());
        StringBuilder sb = new StringBuilder(256);
        appendJsonValue(sb, envelope);
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    @SuppressWarnings("unchecked")
    private static StrictEnvelope decodeStrictEnvelope(byte[] rawData) {
        Object parsed;
        try {
            parsed = BatchCodec.decodeRawJsonLossless(rawData);
        } catch (RuntimeException ex) {
            throw new ServiceBusBridgeException.InvalidArgumentException(
                    "Invalid STRICT_ENVELOPE payload: " + ex.getMessage(), ex);
        }
        if (!(parsed instanceof Map<?, ?> map)) {
            throw new ServiceBusBridgeException.InvalidArgumentException(
                    "Invalid STRICT_ENVELOPE payload: expected JSON object.", null);
        }
        Object bodyB64Obj = map.get("body_b64");
        if (!(bodyB64Obj instanceof String bodyB64)) {
            throw new ServiceBusBridgeException.InvalidArgumentException(
                    "Invalid STRICT_ENVELOPE payload: missing or non-string body_b64.", null);
        }
        byte[] body;
        try {
            body = Base64.getDecoder().decode(bodyB64);
        } catch (IllegalArgumentException ex) {
            throw new ServiceBusBridgeException.InvalidArgumentException(
                    "Invalid STRICT_ENVELOPE payload: invalid base64 body_b64: " + ex.getMessage(), ex);
        }
        Map<String, Object> props = map.get("properties") instanceof Map<?, ?> pm
                ? (Map<String, Object>) pm
                : Map.of();
        Map<String, Object> appProps = map.get("app_props") instanceof Map<?, ?> am
                ? (Map<String, Object>) am
                : Map.of();
        return new StrictEnvelope(body, props, appProps);
    }

    private static void appendJsonValue(StringBuilder sb, Object value) {
        if (value == null) {
            sb.append("null");
        } else if (value instanceof Boolean || value instanceof Number) {
            sb.append(value);
        } else if (value instanceof String s) {
            appendJsonString(sb, s);
        } else if (value instanceof Map<?, ?> map) {
            sb.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                appendJsonString(sb, String.valueOf(e.getKey()));
                sb.append(':');
                appendJsonValue(sb, e.getValue());
            }
            sb.append('}');
        } else if (value instanceof Iterable<?> iter) {
            sb.append('[');
            boolean first = true;
            for (Object el : iter) {
                if (!first) {
                    sb.append(',');
                }
                first = false;
                appendJsonValue(sb, el);
            }
            sb.append(']');
        } else {
            appendJsonString(sb, String.valueOf(value));
        }
    }

    private static void appendJsonString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (c < 0x20) {
                        sb.append(String.format(Locale.ROOT, "\\u%04x", (int) c));
                    } else {
                        sb.append(c);
                    }
                }
            }
        }
        sb.append('"');
    }

    private static long parsePositiveLongOrDefault(String raw, long fallback) {
        if (raw == null || raw.isEmpty()) {
            return fallback;
        }
        long acc = 0L;
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            if (c < '0' || c > '9') {
                return fallback;
            }
            int digit = c - '0';
            if (acc > (Long.MAX_VALUE - digit) / 10L) {
                return fallback;
            }
            acc = acc * 10L + digit;
        }
        return acc > 0L ? acc : fallback;
    }

    private static String nonEmptyString(Object value) {
        if (value instanceof String s && !s.isEmpty()) {
            return s;
        }
        return null;
    }

    private static long positiveLongProp(Object value) {
        if (value instanceof Number n) {
            long lv = n.longValue();
            return lv > 0L ? lv : 0L;
        }
        if (value instanceof String s) {
            return parsePositiveLongOrDefault(s, 0L);
        }
        return 0L;
    }

    private final SubscriberStub subscriberStub;
    private final ManagedChannel managedChannel;
    private final boolean ownsClients;
    private final boolean ownsChannel;
    private final String projectId;
    private final Map<String, LockEntry> locks;

    private GcpServiceBusClient(
            TopicAdminClient topicAdminClient,
            SubscriberStub subscriberStub,
            ManagedChannel managedChannel,
            boolean ownsClients,
            boolean ownsChannel,
            String projectId,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            Map<String, LockEntry> locks) {
        super(topicAdminClient, schemaMode, boundAuditActor);
        this.subscriberStub = Objects.requireNonNull(subscriberStub, "subscriberStub");
        this.managedChannel = managedChannel;
        this.ownsClients = ownsClients;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.locks = locks;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String projectId() {
        return projectId;
    }

    public SubscriberStub nativeSubscriber() {
        return subscriberStub;
    }

    @Override
    public GcpServiceBusClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpServiceBusClient(
                nativeClient(),
                subscriberStub,
                managedChannel,
                false,
                false,
                projectId,
                schemaMode(),
                actor,
                locks);
    }

    public String ensureQueue(String queueName, boolean requiresSession) {
        String shortName = "sb-" + sanitizeId(queueName);
        String topicPath = TopicName.of(projectId, shortName).toString();
        String subPath = "projects/" + projectId + "/subscriptions/" + shortName + "-sub";
        GrpcCallContext ctx = auditCallContext("CreateQueue");
        try {
            nativeClient().createTopicCallable().call(
                    com.google.pubsub.v1.Topic.newBuilder().setName(topicPath).build(),
                    ctx);
        } catch (RuntimeException ex) {
            if (!ServiceBusBridgeException.isAlreadyExists(ex)) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }
        try {
            Subscription.Builder sb = Subscription.newBuilder()
                    .setName(subPath)
                    .setTopic(topicPath);
            if (requiresSession) {
                sb.setEnableMessageOrdering(true);
            }
            subscriberStub.createSubscriptionCallable().call(sb.build(), ctx);
        } catch (RuntimeException ex) {
            if (!ServiceBusBridgeException.isAlreadyExists(ex)) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }
        return topicPath;
    }

    public Sender createSender(String queueOrTopicName) {
        return new Sender(this, queueOrTopicName);
    }

    public Receiver createReceiver(String queueName) {
        return new Receiver(this, queueName, null, DEFAULT_LOCK_DURATION_SECONDS, null);
    }

    public Receiver createReceiver(String queueName, int lockDurationSeconds, String sessionId) {
        return new Receiver(this, queueName, null, lockDurationSeconds, sessionId);
    }

    public Receiver createReceiver(
            String topicName, String subscriptionName, int lockDurationSeconds, String sessionId) {
        return new Receiver(this, topicName, subscriptionName, lockDurationSeconds, sessionId);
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

    public static int clampAckDeadline(int seconds) {
        if (seconds < 10) {
            return 10;
        }
        return Math.min(seconds, MAX_PUBSUB_ACK_DEADLINE_SECONDS);
    }

    public static boolean isReservedApplicationProperty(String key) {
        if (key == null) {
            return false;
        }
        return key.startsWith("_sb_")
                || key.startsWith("_bridge_")
                || key.startsWith("googclient_")
                || key.startsWith("x-bridge-")
                || key.startsWith("_t.")
                || key.startsWith("_qs_")
                || key.equals("ce-actorsubject")
                || key.equals("ce-id")
                || key.equals("ce-subject")
                || key.equals("content-type")
                || key.equals("correlation-id");
    }

    static String sanitizeId(String name) {
        return name.trim()
                .toLowerCase(Locale.ROOT)
                .replace('.', '-')
                .replace('/', '-')
                .replace('$', '-');
    }

    GrpcCallContext auditCallContext(String op) {
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("servicebus." + op).build());
        Map<String, List<String>> extra = new LinkedHashMap<>();
        headers.toGrpcMetadata(false).forEach((k, v) -> extra.put(k, List.of(v)));
        return GrpcCallContext.createDefault().withExtraHeaders(extra);
    }

    Map<String, String> stampAttributes(Map<String, String> base, String op) {
        Map<String, String> out = new LinkedHashMap<>(base);
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("servicebus." + op).build());
        out.putAll(headers.pubsubAttributes());
        return out;
    }

    public static final class Sender {
        private final GcpServiceBusClient client;
        private final String entityName;

        Sender(GcpServiceBusClient client, String entityName) {
            this.client = client;
            this.entityName = entityName.replaceAll("^/+|/+$", "");
        }

        public List<String> sendMessages(List<ServiceBusMessage> messages) {
            Objects.requireNonNull(messages, "messages must not be null");
            int total = 0;
            for (ServiceBusMessage m : messages) {
                for (String k : m.applicationProperties().keySet()) {
                    if (isReservedApplicationProperty(k)) {
                        throw new ServiceBusBridgeException.InvalidArgumentException(
                                "ApplicationProperty '" + k + "' is reserved for internal bridge metadata.", null);
                    }
                }
                total += m.body().length;
            }
            if (total > MAX_MESSAGE_BYTES) {
                throw new ServiceBusBridgeException.MessageSizeExceededException(
                        "Batch payload " + total + " exceeds " + MAX_MESSAGE_BYTES + " bytes.");
            }
            String topicPath = TopicName.of(client.projectId, "sb-" + sanitizeId(entityName)).toString();
            GrpcCallContext ctx = client.auditCallContext("SendMessage");
            List<String> ids = new ArrayList<>(messages.size());
            for (ServiceBusMessage msg : messages) {
                byte[] body = msg.body();
                if (body.length > MAX_MESSAGE_BYTES) {
                    throw new ServiceBusBridgeException.MessageSizeExceededException(
                            "Message payload " + body.length + " exceeds " + MAX_MESSAGE_BYTES + " bytes.");
                }
                String mid = msg.messageId() != null ? msg.messageId() : UUID.randomUUID().toString();
                Map<String, String> attrs = new LinkedHashMap<>();
                attrs.put("ce-id", mid);
                attrs.put("_sb_id", mid);
                if (msg.subject() != null) {
                    attrs.put("ce-subject", msg.subject());
                    attrs.put("_sb_subject", msg.subject());
                }
                if (msg.contentType() != null) {
                    attrs.put("content-type", msg.contentType());
                }
                if (msg.correlationId() != null) {
                    attrs.put("correlation-id", msg.correlationId());
                }
                if (msg.sessionId() != null) {
                    attrs.put("_sb_session_id", msg.sessionId());
                }
                if (msg.replyTo() != null) {
                    attrs.put("_sb_reply_to", msg.replyTo());
                }
                if (msg.to() != null) {
                    attrs.put("_sb_to", msg.to());
                }
                boolean strictMode = client.schemaMode().isStrictEnvelope();
                msg.applicationProperties().forEach((k, v) -> {
                    String valStr = String.valueOf(v);
                    if (strictMode && valStr.getBytes(StandardCharsets.UTF_8).length > MAX_PUBSUB_ATTR_VALUE_BYTES) {
                        return;
                    }
                    attrs.put(k, valStr);
                });
                byte[] payload = body;
                if (strictMode) {
                    payload = encodeStrictEnvelope(msg, body, mid);
                    attrs.put("_bridge_envelope", "strict");
                }
                Map<String, String> stamped = client.stampAttributes(attrs, "SendMessage");

                PubsubMessage.Builder pb = PubsubMessage.newBuilder()
                        .setData(ByteString.copyFrom(payload))
                        .putAllAttributes(stamped);
                String ord = msg.sessionId() != null ? msg.sessionId() : msg.partitionKey();
                if (ord != null && !ord.isEmpty()) {
                    pb.setOrderingKey(ord);
                }
                try {
                    PublishResponse resp = client.nativeClient().publishCallable().call(
                            PublishRequest.newBuilder().setTopic(topicPath).addMessages(pb.build()).build(),
                            ctx);
                    ids.addAll(resp.getMessageIdsList());
                } catch (RuntimeException ex) {
                    throw ServiceBusBridgeException.mapPubSubException(ex);
                }
            }
            return ids;
        }
    }

    public static final class Receiver {
        private final GcpServiceBusClient client;
        private final String entityName;
        private final String subscriptionName;
        private final int lockDurationSeconds;
        private final String sessionId;

        Receiver(
                GcpServiceBusClient client,
                String entityName,
                String subscriptionName,
                int lockDurationSeconds,
                String sessionId) {
            this.client = client;
            this.entityName = entityName.replaceAll("^/+|/+$", "");
            this.subscriptionName = subscriptionName == null ? null : subscriptionName.replaceAll("^/+|/+$", "");
            this.lockDurationSeconds = lockDurationSeconds;
            this.sessionId = sessionId;
        }

        private String subPath(boolean dlq) {
            String base = "sb-" + sanitizeId(entityName);
            String name;
            if (subscriptionName != null) {
                name = base + "-sub-" + sanitizeId(subscriptionName) + (dlq ? "-dlq-sub" : "");
            } else {
                name = dlq ? base + "-dlq-sub" : base + "-sub";
            }
            return "projects/" + client.projectId + "/subscriptions/" + name;
        }

        private String dlqTopicPath() {
            String base = "sb-" + sanitizeId(entityName);
            String name = subscriptionName != null
                    ? base + "-sub-" + sanitizeId(subscriptionName) + "-dlq"
                    : base + "-dlq";
            return TopicName.of(client.projectId, name).toString();
        }

        public List<ServiceBusReceivedMessage> receiveMessages(int maxMessages) {
            if (maxMessages <= 0) {
                throw new ServiceBusBridgeException.InvalidArgumentException("maxMessages must be > 0", null);
            }
            String subPath = subPath(false);
            GrpcCallContext ctx = client.auditCallContext("ReceiveMessages");
            PullResponse resp;
            try {
                resp = client.subscriberStub.pullCallable().call(
                        PullRequest.newBuilder().setSubscription(subPath).setMaxMessages(maxMessages).build(),
                        ctx);
            } catch (RuntimeException ex) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }

            int clamped = clampAckDeadline(lockDurationSeconds);
            List<ServiceBusReceivedMessage> out = new ArrayList<>();
            for (ReceivedMessage rm : resp.getReceivedMessagesList()) {
                PubsubMessage msg = rm.getMessage();
                Map<String, String> attrs = msg.getAttributesMap();
                byte[] body = msg.getData().toByteArray();
                Map<String, Object> envProps = Map.of();
                Map<String, Object> envAppProps = Map.of();
                if ("strict".equals(attrs.get("_bridge_envelope"))) {
                    StrictEnvelope env = decodeStrictEnvelope(body);
                    body = env.body();
                    envProps = env.properties();
                    envAppProps = env.appProps();
                }
                String msgSession = attrs.get("_sb_session_id");
                if (msgSession == null || msgSession.isEmpty()) {
                    msgSession = nonEmptyString(envProps.get("SessionId"));
                }
                if (msgSession == null || msgSession.isEmpty()) {
                    msgSession = msg.getOrderingKey();
                }
                if (sessionId != null && !sessionId.equals(msgSession)) {
                    try {
                        client.subscriberStub.modifyAckDeadlineCallable().call(
                                ModifyAckDeadlineRequest.newBuilder()
                                        .setSubscription(subPath)
                                        .addAckIds(rm.getAckId())
                                        .setAckDeadlineSeconds(0)
                                        .build(),
                                ctx);
                    } catch (RuntimeException ex) {
                        throw ServiceBusBridgeException.mapPubSubException(ex);
                    }
                    continue;
                }
                try {
                    client.subscriberStub.modifyAckDeadlineCallable().call(
                            ModifyAckDeadlineRequest.newBuilder()
                                    .setSubscription(subPath)
                                    .addAckIds(rm.getAckId())
                                    .setAckDeadlineSeconds(clamped)
                                    .build(),
                            ctx);
                } catch (RuntimeException ex) {
                    throw ServiceBusBridgeException.mapPubSubException(ex);
                }
                UUID lockUuid = UUID.randomUUID();
                String lockToken = lockUuid.toString();
                byte[] deliveryTag = DotNetGuid.toBytes(lockUuid);
                client.locks.put(lockToken, new LockEntry(subPath, rm.getAckId()));

                Map<String, String> appProps = new LinkedHashMap<>();
                envAppProps.forEach((k, v) -> {
                    if (!isReservedApplicationProperty(k)) {
                        appProps.put(k, String.valueOf(v));
                    }
                });
                attrs.forEach((k, v) -> {
                    if (!isReservedApplicationProperty(k) && !appProps.containsKey(k)) {
                        appProps.put(k, v);
                    }
                });

                long seq = positiveLongProp(envProps.get("SequenceNumber"));
                if (seq <= 0L) {
                    seq = parsePositiveLongOrDefault(attrs.get("_sb_seq"), System.currentTimeMillis());
                }
                String resolvedMsgId = nonEmptyString(envProps.get("MessageId"));
                if (resolvedMsgId == null) {
                    resolvedMsgId = attrs.getOrDefault("_sb_id", attrs.getOrDefault("ce-id", msg.getMessageId()));
                }
                String resolvedSubject = nonEmptyString(envProps.get("Subject"));
                if (resolvedSubject == null) {
                    resolvedSubject = nonEmptyString(envProps.get("Label"));
                }
                if (resolvedSubject == null) {
                    resolvedSubject = attrs.getOrDefault("_sb_subject", attrs.get("ce-subject"));
                }
                String resolvedContentType = nonEmptyString(envProps.get("ContentType"));
                if (resolvedContentType == null) {
                    resolvedContentType = attrs.get("content-type");
                }
                String resolvedCorrelationId = nonEmptyString(envProps.get("CorrelationId"));
                if (resolvedCorrelationId == null) {
                    resolvedCorrelationId = attrs.get("correlation-id");
                }

                out.add(new ServiceBusReceivedMessage(
                        body,
                        resolvedMsgId,
                        lockToken,
                        deliveryTag,
                        seq,
                        Math.max(1, rm.getDeliveryAttempt()),
                        resolvedSubject,
                        resolvedContentType,
                        resolvedCorrelationId,
                        msgSession.isEmpty() ? null : msgSession,
                        appProps));
            }
            return out;
        }

        public void completeMessage(ServiceBusReceivedMessage message) {
            LockEntry entry = client.locks.remove(message.lockToken());
            if (entry == null) {
                throw new ServiceBusBridgeException.MessageLockLostException("The lock supplied is invalid.", null);
            }
            try {
                client.subscriberStub.acknowledgeCallable().call(
                        AcknowledgeRequest.newBuilder()
                                .setSubscription(entry.subscriptionPath())
                                .addAckIds(entry.ackId())
                                .build(),
                        client.auditCallContext("CompleteMessage"));
            } catch (RuntimeException ex) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }

        public void abandonMessage(ServiceBusReceivedMessage message) {
            LockEntry entry = client.locks.remove(message.lockToken());
            if (entry == null) {
                throw new ServiceBusBridgeException.MessageLockLostException("The lock supplied is invalid.", null);
            }
            try {
                client.subscriberStub.modifyAckDeadlineCallable().call(
                        ModifyAckDeadlineRequest.newBuilder()
                                .setSubscription(entry.subscriptionPath())
                                .addAckIds(entry.ackId())
                                .setAckDeadlineSeconds(0)
                                .build(),
                        client.auditCallContext("AbandonMessage"));
            } catch (RuntimeException ex) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }

        public void deadLetterMessage(
                ServiceBusReceivedMessage message, String reason, String errorDescription) {
            LockEntry entry = client.locks.remove(message.lockToken());
            if (entry == null) {
                throw new ServiceBusBridgeException.MessageLockLostException("The lock supplied is invalid.", null);
            }
            Map<String, String> attrs = new LinkedHashMap<>();
            attrs.put("_sb_id", message.messageId());
            if (reason != null) {
                attrs.put("DeadLetterReason", reason);
            }
            if (errorDescription != null) {
                attrs.put("DeadLetterErrorDescription", errorDescription);
            }
            GrpcCallContext ctx = client.auditCallContext("DeadLetterMessage");
            try {
                client.nativeClient().publishCallable().call(
                        PublishRequest.newBuilder()
                                .setTopic(dlqTopicPath())
                                .addMessages(PubsubMessage.newBuilder()
                                        .setData(ByteString.copyFrom(message.body()))
                                        .putAllAttributes(client.stampAttributes(attrs, "DeadLetterMessage"))
                                        .build())
                                .build(),
                        ctx);
                client.subscriberStub.acknowledgeCallable().call(
                        AcknowledgeRequest.newBuilder()
                                .setSubscription(entry.subscriptionPath())
                                .addAckIds(entry.ackId())
                                .build(),
                        ctx);
            } catch (RuntimeException ex) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }

        public void renewMessageLock(ServiceBusReceivedMessage message, int lockDurationSeconds) {
            LockEntry entry = client.locks.get(message.lockToken());
            if (entry == null) {
                throw new ServiceBusBridgeException.MessageLockLostException("The lock supplied is invalid.", null);
            }
            try {
                client.subscriberStub.modifyAckDeadlineCallable().call(
                        ModifyAckDeadlineRequest.newBuilder()
                                .setSubscription(entry.subscriptionPath())
                                .addAckIds(entry.ackId())
                                .setAckDeadlineSeconds(clampAckDeadline(lockDurationSeconds))
                                .build(),
                        client.auditCallContext("RenewMessageLock"));
            } catch (RuntimeException ex) {
                throw ServiceBusBridgeException.mapPubSubException(ex);
            }
        }
    }

    static CredentialsProvider resolveOfflineSafeCredentials(
            Credentials credentials, String endpointHost, ManagedChannel channel) {
        if (credentials != null) {
            return FixedCredentialsProvider.create(credentials);
        }
        String emu = System.getenv("PUBSUB_EMULATOR_HOST");
        if ((emu != null && !emu.isEmpty()) || endpointHost != null || channel != null) {
            return NoCredentialsProvider.create();
        }
        String noGce = System.getenv("NO_GCE_CHECK");
        String gac = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
        if ("true".equalsIgnoreCase(noGce) && (gac == null || gac.isEmpty() || !Files.exists(Path.of(gac)))) {
            return NoCredentialsProvider.create();
        }
        try {
            return FixedCredentialsProvider.create(GoogleCredentials.getApplicationDefault());
        } catch (IOException ignored) {
            return NoCredentialsProvider.create();
        }
    }

    public static final class Builder {
        private String projectId = "cloud-migration-bridges";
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

        public GcpServiceBusClient build() {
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
            return new GcpServiceBusClient(
                    tac,
                    sub,
                    ch,
                    ownsClients,
                    ownsChannel,
                    projectId,
                    mode,
                    boundAuditActor,
                    new ConcurrentHashMap<>());
        }
    }
}

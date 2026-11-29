package dev.gcpbridges.aws.kinesis;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcCallContext;
import com.google.api.gax.grpc.GrpcTransportChannel;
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
import com.google.protobuf.Timestamp;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import com.google.pubsub.v1.SeekRequest;
import dev.gcpbridges.aws.kinesis.KinesisBridgeException.ExpiredIteratorException;
import dev.gcpbridges.aws.kinesis.KinesisBridgeException.InvalidArgumentException;
import dev.gcpbridges.aws.kinesis.KinesisBridgeException.ValidationException;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.AuditSanitizer;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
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
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Stage 2 {@code GcpKinesisClient} backed by Cloud Pub/Sub ({@link TopicAdminClient} +
 * {@link SubscriberStub}) with {@link #nativeClient()} &amp; {@link #nativeSubscriber()} escape hatches.
 */
public final class GcpKinesisClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final int DEFAULT_VIRTUAL_SHARD_COUNT = 4;
    public static final int DEFAULT_MAX_RECORD_BYTES = 1_048_576;
    public static final int MAX_BATCH_RECORDS = 500;
    public static final int MAX_BATCH_BYTES = 5 * 1024 * 1024;
    private static final long ITERATOR_TTL_SECONDS = 300L;
    private static final String DEFAULT_SECRET = "gcp-migration-bridges-stage2-kinesis-iter-secret";
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    static final Context.Key<String> REQUEST_REASON_CTX = Context.key("gcp-bridges-kinesis-reason");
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

    private static String resolveReason() {
        String r = REQUEST_REASON_CTX.get();
        return r != null ? r : REQUEST_REASON_TL.get();
    }

    public record PutRecordResult(String shardId, String sequenceNumber, String encryptionType) {}

    public record PutRecordsEntry(String partitionKey, byte[] data, String explicitHashKey) {
        public PutRecordsEntry(String partitionKey, byte[] data) {
            this(partitionKey, data, null);
        }
    }

    public record PutRecordsResultEntry(
            String shardId, String sequenceNumber, String errorCode, String errorMessage) {}

    public record PutRecordsResult(
            int failedRecordCount, List<PutRecordsResultEntry> records, String encryptionType) {}

    public record KinesisRecord(
            String sequenceNumber,
            Instant approximateArrivalTimestamp,
            byte[] data,
            String partitionKey,
            String encryptionType) {}

    public record GetRecordsResult(
            List<KinesisRecord> records, String nextShardIterator, long millisBehindLatest) {}

    public record SubscribeToShardEvent(
            List<KinesisRecord> records, String continuationSequenceNumber, long millisBehindLatest) {}

    public record StreamDescriptionSummary(
            String streamName,
            String streamArn,
            String streamStatus,
            int retentionPeriodHours,
            int openShardCount,
            String encryptionType) {}

    private record AckBatch(String subPath, List<String> ackIds) {}

    private record PreparedRecord(
            int shardIdx, String shardId, String partitionKey, String explicitHashKey, byte[] data) {}

    public static final class Builder {
        private String projectId = "gcp-migration-bridges";
        private String awsRegion = "us-east-1";
        private String awsAccountId = "000000000000";
        private int virtualShardCount = DEFAULT_VIRTUAL_SHARD_COUNT;
        private int maxRecordBytes = DEFAULT_MAX_RECORD_BYTES;
        private String consumerName = "default";
        private String iteratorSecret = DEFAULT_SECRET;
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private AuditActor boundAuditActor;
        private TopicAdminClient topicAdminClient;
        private SubscriberStub subscriberStub;
        private ManagedChannel sharedChannel;
        private String endpointHost;
        private boolean plaintext;
        private Credentials credentials;
        private RetrySettings retrySettings;

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId);
            return this;
        }

        public Builder awsRegion(String awsRegion) {
            this.awsRegion = Objects.requireNonNull(awsRegion);
            return this;
        }

        public Builder awsAccountId(String awsAccountId) {
            this.awsAccountId = Objects.requireNonNull(awsAccountId);
            return this;
        }

        public Builder virtualShardCount(int virtualShardCount) {
            this.virtualShardCount = virtualShardCount;
            return this;
        }

        public Builder maxRecordBytes(int maxRecordBytes) {
            this.maxRecordBytes = maxRecordBytes;
            return this;
        }

        public Builder consumerName(String consumerName) {
            this.consumerName = Objects.requireNonNull(consumerName);
            return this;
        }

        public Builder iteratorSecret(String iteratorSecret) {
            this.iteratorSecret = Objects.requireNonNull(iteratorSecret);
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

        public GcpKinesisClient build() {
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
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else if (endpointHost != null && !endpointHost.isBlank()) {
                    ManagedChannelBuilder<?> mb = ManagedChannelBuilder.forTarget(endpointHost)
                            .intercept(REQUEST_REASON_INTERCEPTOR);
                    if (plaintext) {
                        mb.usePlaintext();
                    }
                    ch = mb.build();
                    ownsChannel = true;
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else {
                    String emu = System.getenv("PUBSUB_EMULATOR_HOST");
                    if (emu != null && !emu.isBlank()) {
                        ch = ManagedChannelBuilder.forTarget(emu)
                                .usePlaintext()
                                .intercept(REQUEST_REASON_INTERCEPTOR)
                                .build();
                        ownsChannel = true;
                        tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                    } else {
                        tcp = InstantiatingGrpcChannelProvider.newBuilder()
                                .setInterceptorProvider(() -> List.of(REQUEST_REASON_INTERCEPTOR))
                                .build();
                    }
                }
                try {
                    if (tac == null) {
                        TopicAdminSettings.Builder tb = TopicAdminSettings.newBuilder()
                                .setCredentialsProvider(credsProvider)
                                .setTransportChannelProvider(tcp);
                        if (retrySettings != null) {
                            tb.publishSettings().setRetrySettings(retrySettings);
                        }
                        tac = TopicAdminClient.create(tb.build());
                        ownsClients = true;
                    }
                    if (sub == null) {
                        SubscriberStubSettings.Builder sb = SubscriberStubSettings.newBuilder()
                                .setCredentialsProvider(credsProvider)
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
            }
            return new GcpKinesisClient(
                    tac,
                    sub,
                    ch,
                    ownsClients,
                    ownsChannel,
                    projectId,
                    awsRegion,
                    awsAccountId,
                    new ShardRing(virtualShardCount),
                    maxRecordBytes,
                    consumerName,
                    iteratorSecret.getBytes(StandardCharsets.UTF_8),
                    schemaMode,
                    boundAuditActor,
                    new ConcurrentHashMap<>(),
                    new AtomicLong(0L));
        }
    }

    private final SubscriberStub subscriberStub;
    private final ManagedChannel managedChannel;
    private final boolean ownsClients;
    private final boolean ownsChannel;
    private final String projectId;
    private final String awsRegion;
    private final String awsAccountId;
    private final ShardRing ring;
    private final int maxRecordBytes;
    private final String consumerName;
    private final byte[] iteratorSecret;
    private final Map<String, AckBatch> pendingAcks;
    private final AtomicLong seqCounter;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private GcpKinesisClient(
            TopicAdminClient nativeClient,
            SubscriberStub subscriberStub,
            ManagedChannel managedChannel,
            boolean ownsClients,
            boolean ownsChannel,
            String projectId,
            String awsRegion,
            String awsAccountId,
            ShardRing ring,
            int maxRecordBytes,
            String consumerName,
            byte[] iteratorSecret,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            Map<String, AckBatch> pendingAcks,
            AtomicLong seqCounter) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.subscriberStub = Objects.requireNonNull(subscriberStub);
        this.managedChannel = managedChannel;
        this.ownsClients = ownsClients;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.awsRegion = awsRegion;
        this.awsAccountId = awsAccountId;
        this.ring = ring;
        this.maxRecordBytes = maxRecordBytes;
        this.consumerName = consumerName;
        this.iteratorSecret = iteratorSecret;
        this.pendingAcks = pendingAcks;
        this.seqCounter = seqCounter;
    }

    public static Builder builder() {
        return new Builder();
    }

    public SubscriberStub nativeSubscriber() {
        return subscriberStub;
    }

    public ShardRing shardRing() {
        return ring;
    }

    @Override
    public GcpKinesisClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpKinesisClient(
                nativeClient(),
                subscriberStub,
                managedChannel,
                false,
                false,
                projectId,
                awsRegion,
                awsAccountId,
                ring,
                maxRecordBytes,
                consumerName,
                iteratorSecret,
                schemaMode(),
                actor,
                pendingAcks,
                seqCounter);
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
                // ignore close errors
            }
            try {
                subscriberStub.close();
            } catch (Exception ignored) {
                // ignore close errors
            }
        }
        if (ownsChannel && managedChannel != null) {
            managedChannel.shutdown();
            try {
                managedChannel.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public List<ShardRing.ShardDescriptor> listShards(String streamName) {
        requireStreamName(streamName);
        return ring.shards();
    }

    public StreamDescriptionSummary describeStreamSummary(String streamName) {
        String name = requireStreamName(streamName);
        return new StreamDescriptionSummary(
                name,
                String.format("arn:aws:kinesis:%s:%s:stream/%s", awsRegion, awsAccountId, name),
                "ACTIVE",
                24,
                ring.count(),
                "KMS");
    }

    public PutRecordResult putRecord(String streamName, String partitionKey, byte[] data) {
        return putRecord(streamName, partitionKey, data, null);
    }

    public PutRecordResult putRecord(
            String streamName, String partitionKey, byte[] data, String explicitHashKey) {
        String name = requireStreamName(streamName);
        List<PreparedRecord> prepared = validateAndPrepare(partitionKey, data, explicitHashKey);
        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kinesis.PutRecord").build());
        String topic = topicPath(name);

        String firstShard = "";
        String firstSeq = "";
        for (int i = 0; i < prepared.size(); i++) {
            PreparedRecord rec = prepared.get(i);
            String seq = ShardRing.formatSequenceNumber(
                    rec.shardIdx(), System.currentTimeMillis(), seqCounter.incrementAndGet());
            Map<String, String> attrs = new LinkedHashMap<>();
            attrs.put("_kin_shard", rec.shardId());
            attrs.put("_kin_seq", seq);
            if (!rec.explicitHashKey().isEmpty()) {
                attrs.put("_kin_ehk", rec.explicitHashKey());
            }
            attrs.putAll(headers.pubsubAttributes());

            PubsubMessage msg = PubsubMessage.newBuilder()
                    .setData(ByteString.copyFrom(rec.data()))
                    .setOrderingKey(rec.partitionKey())
                    .putAllAttributes(attrs)
                    .build();
            publishWithAudit(topic, List.of(msg), headers);
            if (i == 0) {
                firstShard = rec.shardId();
                firstSeq = seq;
            }
        }
        return new PutRecordResult(firstShard, firstSeq, "KMS");
    }

    public PutRecordsResult putRecords(String streamName, List<PutRecordsEntry> entries) {
        String name = requireStreamName(streamName);
        if (entries == null || entries.isEmpty() || entries.size() > MAX_BATCH_RECORDS) {
            throw new ValidationException("PutRecords requires 1..500 records.");
        }
        int totalBytes = 0;
        List<List<PreparedRecord>> preparedEntries = new ArrayList<>(entries.size());
        for (PutRecordsEntry entry : entries) {
            byte[] d = entry.data() != null ? entry.data() : new byte[0];
            String pk = entry.partitionKey() != null ? entry.partitionKey() : "";
            totalBytes += d.length + pk.getBytes(StandardCharsets.UTF_8).length;
            preparedEntries.add(validateAndPrepare(pk, d, entry.explicitHashKey()));
        }
        if (totalBytes > MAX_BATCH_BYTES) {
            throw new InvalidArgumentException("PutRecords total batch size exceeds 5 MiB limit.");
        }

        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kinesis.PutRecords").build());
        String topic = topicPath(name);
        List<PutRecordsResultEntry> results = new ArrayList<>(entries.size());
        int failed = 0;

        for (List<PreparedRecord> preps : preparedEntries) {
            try {
                String firstShard = "";
                String firstSeq = "";
                for (int i = 0; i < preps.size(); i++) {
                    PreparedRecord rec = preps.get(i);
                    String seq = ShardRing.formatSequenceNumber(
                            rec.shardIdx(), System.currentTimeMillis(), seqCounter.incrementAndGet());
                    Map<String, String> attrs = new LinkedHashMap<>();
                    attrs.put("_kin_shard", rec.shardId());
                    attrs.put("_kin_seq", seq);
                    if (!rec.explicitHashKey().isEmpty()) {
                        attrs.put("_kin_ehk", rec.explicitHashKey());
                    }
                    attrs.putAll(headers.pubsubAttributes());
                    PubsubMessage msg = PubsubMessage.newBuilder()
                            .setData(ByteString.copyFrom(rec.data()))
                            .setOrderingKey(rec.partitionKey())
                            .putAllAttributes(attrs)
                            .build();
                    publishWithAudit(topic, List.of(msg), headers);
                    if (i == 0) {
                        firstShard = rec.shardId();
                        firstSeq = seq;
                    }
                }
                results.add(new PutRecordsResultEntry(firstShard, firstSeq, null, null));
            } catch (RuntimeException ex) {
                KinesisBridgeException mapped = KinesisBridgeException.mapGcpException(ex);
                failed++;
                results.add(new PutRecordsResultEntry(null, null, mapped.code(), mapped.getMessage()));
            }
        }
        return new PutRecordsResult(failed, List.copyOf(results), "KMS");
    }

    public String getShardIterator(
            String streamName,
            String shardId,
            String iteratorType,
            String startingSequenceNumber,
            Instant timestamp) {
        return getShardIterator(
                streamName, shardId, iteratorType, startingSequenceNumber, timestamp, consumerName);
    }

    public String getShardIterator(
            String streamName,
            String shardId,
            String iteratorType,
            String startingSequenceNumber,
            Instant timestamp,
            String targetConsumer) {
        String name = requireStreamName(streamName);
        Integer shIdx = ShardRing.parseShardIndex(shardId);
        if (shIdx == null || shIdx >= ring.count()) {
            throw new InvalidArgumentException("Invalid ShardId: " + shardId);
        }
        String cname = (targetConsumer == null || targetConsumer.isBlank()) ? consumerName : targetConsumer;
        String sub = subscriptionPath(name, cname, shardId);

        Instant seekAt = null;
        switch (iteratorType) {
            case "LATEST" -> seekAt = Instant.now();
            case "TRIM_HORIZON" -> seekAt = Instant.now().minusSeconds(24 * 3600L);
            case "AT_TIMESTAMP" -> {
                if (timestamp == null) {
                    throw new InvalidArgumentException("Timestamp is required for AT_TIMESTAMP.");
                }
                seekAt = timestamp;
            }
            case "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER" -> {
                if (startingSequenceNumber == null || startingSequenceNumber.isEmpty()
                        || !startingSequenceNumber.chars().allMatch(Character::isDigit)) {
                    throw new InvalidArgumentException("StartingSequenceNumber must be numeric.");
                }
                ShardRing.ParsedSequence parsed = ShardRing.parseSequenceNumber(startingSequenceNumber);
                if (parsed != null && parsed.publishEpochMs() > 0) {
                    seekAt = Instant.ofEpochMilli(parsed.publishEpochMs() - 1000L);
                }
            }
            default -> throw new InvalidArgumentException("Unsupported ShardIteratorType: " + iteratorType);
        }

        if (seekAt != null) {
            final Instant targetSeekAt = seekAt;
            AuditHeaders headers = buildAuditHeaders(
                    AuditHeaderOptions.builder().srcOp("kinesis.GetShardIterator").build());
            try {
                runWithReason(headers, () -> subscriberStub.seekCallable().call(
                        SeekRequest.newBuilder()
                                .setSubscription(sub)
                                .setTime(Timestamp.newBuilder()
                                        .setSeconds(targetSeekAt.getEpochSecond())
                                        .setNanos(targetSeekAt.getNano())
                                        .build())
                                .build(),
                        auditCallContext(headers)));
            } catch (RuntimeException ignored) {
                // best effort seek
            }
        }

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("s", name);
        payload.put("sh", shardId);
        payload.put("c", cname);
        payload.put("t", iteratorType);
        payload.put("seq", startingSequenceNumber != null ? startingSequenceNumber : "");
        payload.put("ack", "");
        return sealIterator(payload);
    }

    public GetRecordsResult getRecords(String shardIterator, int limit) {
        if (limit < 1 || limit > 10_000) {
            throw new InvalidArgumentException("Limit must be between 1 and 10000.");
        }
        Map<String, Object> tok = unsealIterator(shardIterator);
        String streamName = String.valueOf(tok.get("s"));
        String shardId = String.valueOf(tok.get("sh"));
        String cname = String.valueOf(tok.getOrDefault("c", consumerName));
        String sub = subscriptionPath(streamName, cname, shardId);

        AuditHeaders headers = buildAuditHeaders(
                AuditHeaderOptions.builder().srcOp("kinesis.GetRecords").build());

        String prevAck = String.valueOf(tok.getOrDefault("ack", ""));
        if (!prevAck.isEmpty()) {
            AckBatch batch = pendingAcks.remove(prevAck);
            if (batch != null && !batch.ackIds().isEmpty()) {
                try {
                    runWithReason(headers, () -> subscriberStub.acknowledgeCallable().call(
                            AcknowledgeRequest.newBuilder()
                                    .setSubscription(batch.subPath())
                                    .addAllAckIds(batch.ackIds())
                                    .build(),
                            auditCallContext(headers)));
                } catch (RuntimeException ex) {
                    throw KinesisBridgeException.mapGcpException(ex);
                }
            }
        }

        PullResponse pullResp;
        try {
            pullResp = runWithReason(headers, () -> subscriberStub.pullCallable().call(
                    PullRequest.newBuilder()
                            .setSubscription(sub)
                            .setMaxMessages(limit)
                            .build(),
                    auditCallContext(headers)));
        } catch (RuntimeException ex) {
            KinesisBridgeException mapped = KinesisBridgeException.mapGcpException(ex);
            if (mapped.statusCode() == 503 && mapped.getMessage().toLowerCase().contains("deadline")) {
                pullResp = PullResponse.getDefaultInstance();
            } else {
                throw mapped;
            }
        }

        String itType = String.valueOf(tok.getOrDefault("t", "TRIM_HORIZON"));
        String lastSeq = String.valueOf(tok.getOrDefault("seq", ""));
        List<KinesisRecord> records = new ArrayList<>();
        List<String> ackIds = new ArrayList<>();

        for (ReceivedMessage rm : pullResp.getReceivedMessagesList()) {
            PubsubMessage msg = rm.getMessage();
            String seq = msg.getAttributesOrDefault("_kin_seq", msg.getMessageId());
            if ("AT_SEQUENCE_NUMBER".equals(itType) && !lastSeq.isEmpty() && seq.compareTo(lastSeq) < 0) {
                continue;
            }
            if ("AFTER_SEQUENCE_NUMBER".equals(itType) && !lastSeq.isEmpty() && seq.compareTo(lastSeq) <= 0) {
                continue;
            }
            Instant ts = msg.hasPublishTime()
                    ? Instant.ofEpochSecond(msg.getPublishTime().getSeconds(), msg.getPublishTime().getNanos())
                    : Instant.now();
            records.add(new KinesisRecord(
                    seq, ts, msg.getData().toByteArray(), msg.getOrderingKey(), "KMS"));
            if (!rm.getAckId().isEmpty()) {
                ackIds.add(rm.getAckId());
            }
            lastSeq = seq;
        }

        String nextAck = "";
        if (!ackIds.isEmpty()) {
            try {
                runWithReason(headers, () -> subscriberStub.modifyAckDeadlineCallable().call(
                        ModifyAckDeadlineRequest.newBuilder()
                                .setSubscription(sub)
                                .addAllAckIds(ackIds)
                                .setAckDeadlineSeconds(60)
                                .build(),
                        auditCallContext(headers)));
            } catch (RuntimeException ignored) {
                // best-effort lease extension
            }
            nextAck = UUID.randomUUID().toString();
            pendingAcks.put(nextAck, new AckBatch(sub, List.copyOf(ackIds)));
        }

        Map<String, Object> nextPayload = new LinkedHashMap<>();
        nextPayload.put("s", streamName);
        nextPayload.put("sh", shardId);
        nextPayload.put("c", cname);
        nextPayload.put("t", records.isEmpty() ? itType : "AFTER_SEQUENCE_NUMBER");
        nextPayload.put("seq", lastSeq);
        nextPayload.put("ack", nextAck);
        return new GetRecordsResult(List.copyOf(records), sealIterator(nextPayload), 0L);
    }

    public List<SubscribeToShardEvent> subscribeToShard(
            String consumerArn,
            String shardId,
            String startingPositionType,
            String startingSequenceNumber,
            Instant timestamp,
            int maxBatches) {
        if (consumerArn == null || !consumerArn.contains("/consumer/")) {
            throw new ValidationException("Invalid ConsumerARN");
        }
        int idx = consumerArn.indexOf("/consumer/");
        String streamPart = consumerArn.substring(0, idx);
        int sIdx = streamPart.indexOf(":stream/");
        if (sIdx < 0) {
            throw new ValidationException("Invalid ConsumerARN stream portion");
        }
        String streamName = streamPart.substring(sIdx + ":stream/".length());
        String rest = consumerArn.substring(idx + "/consumer/".length());
        int colon = rest.lastIndexOf(':');
        String cname = colon > 0 ? rest.substring(0, colon) : rest;

        String iterator = getShardIterator(
                streamName, shardId, startingPositionType, startingSequenceNumber, timestamp, cname);
        List<SubscribeToShardEvent> events = new ArrayList<>();
        for (int i = 0; i < Math.max(1, maxBatches); i++) {
            GetRecordsResult batch = getRecords(iterator, 100);
            iterator = batch.nextShardIterator();
            String contSeq = batch.records().isEmpty()
                    ? (startingSequenceNumber != null ? startingSequenceNumber : "0")
                    : batch.records().get(batch.records().size() - 1).sequenceNumber();
            events.add(new SubscribeToShardEvent(batch.records(), contSeq, batch.millisBehindLatest()));
        }
        return List.copyOf(events);
    }

    private void publishWithAudit(String topic, List<PubsubMessage> msgs, AuditHeaders headers) {
        try {
            runWithReason(headers, () -> nativeClient().publishCallable().call(
                    PublishRequest.newBuilder().setTopic(topic).addAllMessages(msgs).build(),
                    auditCallContext(headers)));
        } catch (RuntimeException ex) {
            throw KinesisBridgeException.mapGcpException(ex);
        }
    }

    private <T> T runWithReason(AuditHeaders headers, java.util.concurrent.Callable<T> fn) {
        String reason = headers.requestReason();
        String prevTL = REQUEST_REASON_TL.get();
        REQUEST_REASON_TL.set(reason);
        Context prev = Context.current().withValue(REQUEST_REASON_CTX, reason).attach();
        try {
            return fn.call();
        } catch (RuntimeException re) {
            throw re;
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            Context.current().detach(prev);
            if (prevTL == null) {
                REQUEST_REASON_TL.remove();
            } else {
                REQUEST_REASON_TL.set(prevTL);
            }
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

    private List<PreparedRecord> validateAndPrepare(
            String partitionKey, byte[] data, String explicitHashKey) {
        if (partitionKey == null || partitionKey.isEmpty() || partitionKey.length() > 256) {
            throw new ValidationException("PartitionKey must be between 1 and 256 characters.");
        }
        byte[] raw = data != null ? data : new byte[0];
        if (raw.length + partitionKey.getBytes(StandardCharsets.UTF_8).length > maxRecordBytes) {
            throw new ValidationException("Record size exceeds maximum " + maxRecordBytes + " bytes.");
        }
        if (explicitHashKey != null && !explicitHashKey.isEmpty()) {
            ring.route(partitionKey, explicitHashKey);
        }
        if (KplCodec.isAggregated(raw)) {
            List<KplCodec.InnerRecord> inner = KplCodec.deaggregate(raw);
            if (schemaMode() == SchemaMode.BILINGUAL_NATIVE) {
                List<PreparedRecord> out = new ArrayList<>(inner.size());
                for (KplCodec.InnerRecord rec : inner) {
                    if (rec.partitionKey().isEmpty() || rec.partitionKey().length() > 256) {
                        throw new ValidationException("Inner KPL PartitionKey invalid.");
                    }
                    if (rec.data().length + rec.partitionKey().getBytes(StandardCharsets.UTF_8).length
                            > maxRecordBytes) {
                        throw new ValidationException("Inner KPL record exceeds max size.");
                    }
                    String ehk = (rec.explicitHashKey() != null && !rec.explicitHashKey().isEmpty())
                            ? rec.explicitHashKey()
                            : (explicitHashKey != null ? explicitHashKey : "");
                    ShardRing.RoutedShard routed = ring.route(rec.partitionKey(), ehk);
                    out.add(new PreparedRecord(
                            routed.shardIdx(), routed.shardId(), rec.partitionKey(), ehk, rec.data()));
                }
                return out;
            }
        }
        ShardRing.RoutedShard routed = ring.route(partitionKey, explicitHashKey);
        return List.of(new PreparedRecord(
                routed.shardIdx(),
                routed.shardId(),
                partitionKey,
                explicitHashKey != null ? explicitHashKey : "",
                raw));
    }

    private String sealIterator(Map<String, Object> payload) {
        Map<String, Object> body = new LinkedHashMap<>(payload);
        body.put("v", 1);
        body.put("exp", Instant.now().getEpochSecond() + ITERATOR_TTL_SECONDS);
        try {
            byte[] raw = MAPPER.writeValueAsBytes(body);
            byte[] sig = hmacSha256(raw);
            return Base64.getUrlEncoder().withoutPadding().encodeToString(raw)
                    + "."
                    + Base64.getUrlEncoder().withoutPadding().encodeToString(sig);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private Map<String, Object> unsealIterator(String token) {
        if (token == null || token.isEmpty()) {
            throw new InvalidArgumentException("Invalid ShardIterator format.");
        }
        String[] parts = token.split("\\.");
        if (parts.length != 2 || parts[0].isEmpty() || parts[1].isEmpty()) {
            throw new InvalidArgumentException("Invalid ShardIterator format.");
        }
        byte[] raw;
        byte[] sig;
        try {
            raw = Base64.getUrlDecoder().decode(parts[0]);
            sig = Base64.getUrlDecoder().decode(parts[1]);
        } catch (IllegalArgumentException e) {
            throw new InvalidArgumentException("Malformed ShardIterator encoding.");
        }
        if (!MessageDigest.isEqual(sig, hmacSha256(raw))) {
            throw new InvalidArgumentException("Invalid ShardIterator signature.");
        }
        Map<String, Object> doc;
        try {
            doc = MAPPER.readValue(raw, MAP_TYPE);
        } catch (IOException e) {
            throw new InvalidArgumentException("Malformed ShardIterator payload.");
        }
        Object ver = doc.get("v");
        if (!(ver instanceof Number num) || num.intValue() != 1) {
            throw new InvalidArgumentException("Unsupported ShardIterator version.");
        }
        long exp = ((Number) doc.getOrDefault("exp", 0L)).longValue();
        if (Instant.now().getEpochSecond() > exp) {
            throw new ExpiredIteratorException("ShardIterator has expired.");
        }
        return doc;
    }

    private byte[] hmacSha256(byte[] data) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(iteratorSecret, "HmacSHA256"));
            return mac.doFinal(data);
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("HMAC-SHA256 unavailable", e);
        }
    }

    private static String requireStreamName(String streamName) {
        if (streamName == null || streamName.isBlank()) {
            throw new ValidationException("StreamName is required.");
        }
        return streamName.trim();
    }

    private String topicPath(String streamName) {
        return "projects/" + projectId + "/topics/kin-" + sanitizeId(streamName);
    }

    private String subscriptionPath(String streamName, String cname, String shardId) {
        Integer idx = ShardRing.parseShardIndex(shardId);
        if (idx == null) {
            throw new InvalidArgumentException("Invalid ShardId: " + shardId);
        }
        return String.format(
                "projects/%s/subscriptions/kin-%s-%s-shard-%012d",
                projectId, sanitizeId(streamName), sanitizeId(cname), idx);
    }

    private static String sanitizeId(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isLetterOrDigit(c) || c == '-' || c == '_' || c == '.') {
                sb.append(c);
            } else {
                sb.append('-');
            }
        }
        return sb.toString();
    }
}

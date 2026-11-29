package dev.gcpbridges.aws.eventbridge;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.GetTopicRequest;
import com.google.pubsub.v1.ListTopicsRequest;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.Topic;
import dev.gcpbridges.aws.eventbridge.EventBridgeBridgeException.ValidationException;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.AuditSanitizer;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.core.TraceContext;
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
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 {@code GcpEventBridgeClient} backed by Cloud Pub/Sub ({@link TopicAdminClient})
 * with {@link #nativeClient()} escape hatch, {@code io.grpc.Context} {@code x-goog-request-reason}
 * propagation, and 4-layer audit attribution.
 */
public final class GcpEventBridgeClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final int MAX_PUT_EVENTS_ENTRIES = 10;
    public static final int MAX_PUT_EVENTS_BYTES = 262_144;

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    static final Context.Key<String> REQUEST_REASON_CTX = Context.key("gcp-bridges-eb-reason");
    private static final Metadata.Key<String> REQUEST_REASON_META_KEY =
            Metadata.Key.of(AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final ClientInterceptor REQUEST_REASON_INTERCEPTOR = new ClientInterceptor() {
        @Override
        public <ReqT, RespT> ClientCall<ReqT, RespT> interceptCall(
                MethodDescriptor<ReqT, RespT> method, CallOptions callOptions, Channel next) {
            ClientCall<ReqT, RespT> delegate = next.newCall(method, callOptions);
            String reason = REQUEST_REASON_CTX.get();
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

    public record PutEventsRequestEntry(
            Instant time,
            String source,
            List<String> resources,
            String detailType,
            String detail,
            String eventBusName,
            String traceHeader) {
        public static PutEventsRequestEntry of(String source, String detailType, String detail) {
            return new PutEventsRequestEntry(null, source, List.of(), detailType, detail, "default", null);
        }
    }

    public record PutEventsResultEntry(String eventId, String errorCode, String errorMessage) {}

    public record PutEventsResult(int failedEntryCount, List<PutEventsResultEntry> entries) {}

    public record EventBusSummary(String name, String arn) {}

    public static final class Builder {
        private String projectId = "gcp-migration-bridges";
        private String awsRegion = "us-east-1";
        private String awsAccountId = "000000000000";
        private String topicPrefix = "eb-";
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private AuditActor boundAuditActor;
        private TopicAdminClient topicAdminClient;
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

        public Builder topicPrefix(String topicPrefix) {
            this.topicPrefix = Objects.requireNonNull(topicPrefix);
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

        public GcpEventBridgeClient build() {
            boolean ownsClient = false;
            boolean ownsChannel = false;
            ManagedChannel ch = this.sharedChannel;
            TopicAdminClient tac = this.topicAdminClient;
            if (tac == null) {
                TransportChannelProvider tcp;
                if (ch != null) {
                    tcp = FixedTransportChannelProvider.create(
                            com.google.api.gax.grpc.GrpcTransportChannel.create(ch));
                } else if (endpointHost != null && !endpointHost.isBlank()) {
                    ManagedChannelBuilder<?> mcb = ManagedChannelBuilder.forTarget(endpointHost)
                            .intercept(REQUEST_REASON_INTERCEPTOR);
                    if (plaintext) {
                        mcb.usePlaintext();
                    }
                    ch = mcb.build();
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
                        tcp = InstantiatingGrpcChannelProvider.newBuilder().build();
                    }
                }
                try {
                    TopicAdminSettings.Builder tb = TopicAdminSettings.newBuilder()
                            .setCredentialsProvider(
                                    credentials != null
                                            ? FixedCredentialsProvider.create(credentials)
                                            : NoCredentialsProvider.create())
                            .setTransportChannelProvider(tcp);
                    if (retrySettings != null) {
                        tb.publishSettings().setRetrySettings(retrySettings);
                        tb.getTopicSettings().setRetrySettings(retrySettings);
                    }
                    tac = TopicAdminClient.create(tb.build());
                    ownsClient = true;
                } catch (IOException e) {
                    if (ownsChannel && ch != null) {
                        ch.shutdownNow();
                    }
                    throw new UncheckedIOException("Failed to initialize TopicAdminClient", e);
                }
            }
            return new GcpEventBridgeClient(
                    tac,
                    ch,
                    ownsClient,
                    ownsChannel,
                    projectId,
                    awsRegion,
                    awsAccountId,
                    topicPrefix,
                    schemaMode,
                    boundAuditActor);
        }
    }

    private final ManagedChannel managedChannel;
    private final boolean ownsClient;
    private final boolean ownsChannel;
    private final String projectId;
    private final String awsRegion;
    private final String awsAccountId;
    private final String topicPrefix;

    private GcpEventBridgeClient(
            TopicAdminClient nativeClient,
            ManagedChannel managedChannel,
            boolean ownsClient,
            boolean ownsChannel,
            String projectId,
            String awsRegion,
            String awsAccountId,
            String topicPrefix,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.managedChannel = managedChannel;
        this.ownsClient = ownsClient;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.awsRegion = awsRegion;
        this.awsAccountId = awsAccountId;
        this.topicPrefix = topicPrefix;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public GcpEventBridgeClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpEventBridgeClient(
                nativeClient(),
                managedChannel,
                false,
                false,
                projectId,
                awsRegion,
                awsAccountId,
                topicPrefix,
                schemaMode(),
                actor);
    }

    public static int entryByteSize(PutEventsRequestEntry entry) {
        int size = entry.time() != null ? 14 : 0;
        size += utf8Len(entry.source());
        size += utf8Len(entry.detailType());
        size += utf8Len(entry.detail());
        size += utf8Len(entry.traceHeader());
        if (entry.resources() != null) {
            for (String r : entry.resources()) {
                size += utf8Len(r);
            }
        }
        return size;
    }

    public PutEventsResult putEvents(List<PutEventsRequestEntry> entries) {
        if (entries == null || entries.isEmpty()) {
            throw new ValidationException("Entries must contain at least 1 entry.");
        }
        if (entries.size() > MAX_PUT_EVENTS_ENTRIES) {
            throw new ValidationException("Entries must contain at most " + MAX_PUT_EVENTS_ENTRIES + " entries.");
        }
        int totalBytes = 0;
        for (PutEventsRequestEntry entry : entries) {
            totalBytes += entryByteSize(entry);
        }
        if (totalBytes > MAX_PUT_EVENTS_BYTES) {
            throw new ValidationException("Total size of the entries in the request is over the limit.");
        }

        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("events.PutEvents").build());
        AuditActor actor = effectiveAuditActor().orElse(null);

        List<PutEventsResultEntry> results = new ArrayList<>(entries.size());
        int failedCount = 0;
        Instant now = Instant.now();

        for (PutEventsRequestEntry entry : entries) {
            String src = entry.source() == null ? "" : entry.source().trim();
            String dt = entry.detailType() == null ? "" : entry.detailType().trim();
            String detailRaw = entry.detail();
            if (src.isEmpty() || dt.isEmpty() || detailRaw == null || detailRaw.isBlank()) {
                failedCount++;
                results.add(new PutEventsResultEntry(null, "InvalidArgument", "Source, DetailType, and Detail are required."));
                continue;
            }
            JsonNode detailNode;
            try {
                detailNode = MAPPER.readTree(detailRaw);
            } catch (Exception e) {
                detailNode = null;
            }
            if (detailNode == null || !detailNode.isObject()) {
                failedCount++;
                results.add(new PutEventsResultEntry(null, "MalformedDetail", "Detail is malformed: must be a valid JSON object."));
                continue;
            }

            String evId = UUID.randomUUID().toString();
            String busName = normalizeBusName(entry.eventBusName());
            Instant evTime = entry.time() != null ? entry.time() : now;
            List<String> resources = entry.resources() == null ? List.of() : entry.resources();

            Map<String, String> attrs = new LinkedHashMap<>();
            attrs.put("ce-specversion", "1.0");
            attrs.put("ce-id", evId);
            attrs.put("ce-source", src);
            attrs.put("ce-type", normalizeCeType(src, dt));
            attrs.put("ce-time", DateTimeFormatter.ISO_INSTANT.format(evTime));
            attrs.put("ce-datacontenttype", "application/json");
            attrs.put("ebdetailtype", dt);
            if (!resources.isEmpty()) {
                attrs.put("ce-subject", resources.get(0));
                try {
                    attrs.put("ebresources", MAPPER.writeValueAsString(resources));
                } catch (Exception ignored) {
                }
            }
            String tp = resolveTraceparent(entry.traceHeader());
            if (!tp.isEmpty()) {
                attrs.put("traceparent", tp);
            }
            if (entry.traceHeader() != null && !entry.traceHeader().isBlank()) {
                attrs.put("awstraceheader", entry.traceHeader().trim());
            }
            if (actor != null && actor.actor() != null && !actor.actor().isBlank()) {
                attrs = AuditSanitizer.injectPubSubAuditAttributes(attrs, actor.actor());
            } else if (!headers.pubsubAttributes().isEmpty()) {
                attrs.putAll(headers.pubsubAttributes());
            }

            final byte[] dataBytes;
            try {
                if (schemaMode() == SchemaMode.STRICT_ENVELOPE) {
                    ObjectNode outer = MAPPER.createObjectNode();
                    outer.put("version", "0");
                    outer.put("id", evId);
                    outer.put("detail-type", dt);
                    outer.put("source", src);
                    outer.put("account", awsAccountId);
                    outer.put("time", DateTimeFormatter.ISO_INSTANT.format(evTime));
                    outer.put("region", awsRegion);
                    ArrayNode resArr = outer.putArray("resources");
                    for (String r : resources) {
                        resArr.add(r);
                    }
                    outer.set("detail", detailNode);
                    dataBytes = MAPPER.writeValueAsBytes(outer);
                } else {
                    dataBytes = MAPPER.writeValueAsBytes(detailNode);
                }
            } catch (Exception e) {
                throw new ValidationException("Failed to serialize event payload: " + e.getMessage());
            }

            PubsubMessage msg = PubsubMessage.newBuilder()
                    .setData(ByteString.copyFrom(dataBytes))
                    .putAllAttributes(attrs)
                    .build();

            PublishRequest req = PublishRequest.newBuilder()
                    .setTopic(topicPath(busName))
                    .addMessages(msg)
                    .build();

            Context prev = Context.current().withValue(REQUEST_REASON_CTX, headers.requestReason()).attach();
            try {
                GrpcCallContext callCtx = callContextFor(headers);
                PublishResponse resp = nativeClient().publishCallable().call(req, callCtx);
                String publishedId = resp.getMessageIdsCount() > 0 ? resp.getMessageIds(0) : evId;
                results.add(new PutEventsResultEntry(publishedId, null, null));
            } catch (Throwable t) {
                throw EventBridgeBridgeException.mapPubSubException(t);
            } finally {
                Context.current().detach(prev);
            }
        }
        return new PutEventsResult(failedCount, results);
    }

    public boolean testEventPattern(String eventPattern, String eventJson) {
        return EventPatternMatcher.matches(eventPattern, eventJson);
    }

    public EventBusSummary describeEventBus(String nameOrArn) {
        String name = normalizeBusName(nameOrArn);
        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("events.DescribeEventBus").build());
        Context prev = Context.current().withValue(REQUEST_REASON_CTX, headers.requestReason()).attach();
        try {
            nativeClient().getTopicCallable().call(
                    GetTopicRequest.newBuilder().setTopic(topicPath(name)).build(),
                    callContextFor(headers));
            return new EventBusSummary(name, busArn(name));
        } catch (Throwable t) {
            throw EventBridgeBridgeException.mapPubSubException(t);
        } finally {
            Context.current().detach(prev);
        }
    }

    public List<EventBusSummary> listEventBuses(String namePrefix) {
        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("events.ListEventBuses").build());
        Context prev = Context.current().withValue(REQUEST_REASON_CTX, headers.requestReason()).attach();
        try {
            String parent = "projects/" + projectId;
            String prefixFull = parent + "/topics/" + topicPrefix;
            List<EventBusSummary> out = new ArrayList<>();
            for (Topic t : nativeClient().listTopics(ListTopicsRequest.newBuilder().setProject(parent).build()).iterateAll()) {
                if (!t.getName().startsWith(prefixFull)) {
                    continue;
                }
                String logical = t.getName().substring(prefixFull.length());
                if (namePrefix != null && !namePrefix.isEmpty() && !logical.startsWith(namePrefix)) {
                    continue;
                }
                out.add(new EventBusSummary(logical, busArn(logical)));
            }
            return out;
        } catch (Throwable t) {
            throw EventBridgeBridgeException.mapPubSubException(t);
        } finally {
            Context.current().detach(prev);
        }
    }

    private String topicPath(String busName) {
        String norm = normalizeBusName(busName).replace('.', '-').replace('_', '-');
        return "projects/" + projectId + "/topics/" + topicPrefix + norm;
    }

    private String busArn(String busName) {
        return "arn:aws:events:" + awsRegion + ":" + awsAccountId + ":event-bus/" + normalizeBusName(busName);
    }

    private static String normalizeBusName(String nameOrArn) {
        if (nameOrArn == null || nameOrArn.isBlank() || "default".equals(nameOrArn.trim())) {
            return "default";
        }
        String s = nameOrArn.trim();
        int idx = s.indexOf(":event-bus/");
        if (s.startsWith("arn:") && idx >= 0) {
            String rest = s.substring(idx + ":event-bus/".length());
            if (!rest.isEmpty()) {
                return rest;
            }
        }
        return s;
    }

    private static String sanitizeCeToken(String raw) {
        if (raw == null || raw.isBlank()) {
            return "unknown";
        }
        String trimmed = raw.trim();
        StringBuilder sb = new StringBuilder(trimmed.length());
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if ((c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || (c >= '0' && c <= '9')
                    || c == '.'
                    || c == '_'
                    || c == '-') {
                sb.append(c);
            } else {
                sb.append('_');
            }
        }
        return sb.toString();
    }

    private static String normalizeCeType(String source, String detailType) {
        return "eb." + sanitizeCeToken(source) + "." + sanitizeCeToken(detailType);
    }

    private static String resolveTraceparent(String traceHeader) {
        if (traceHeader == null || traceHeader.isBlank()) {
            return "";
        }
        try {
            return TraceContext.parseXRayTraceId(traceHeader).toW3CTraceparent();
        } catch (Exception ignored) {
            try {
                return TraceContext.parseW3CTraceparent(traceHeader).toW3CTraceparent();
            } catch (Exception ignored2) {
                return "";
            }
        }
    }

    private static int utf8Len(String s) {
        return s == null ? 0 : s.getBytes(StandardCharsets.UTF_8).length;
    }

    private static GrpcCallContext callContextFor(AuditHeaders headers) {
        if (headers == null || headers.requestReason().isEmpty()) {
            return GrpcCallContext.createDefault();
        }
        return GrpcCallContext.createDefault().withExtraHeaders(
                Map.of(AuditSanitizer.METADATA_REQUEST_REASON, List.of(headers.requestReason())));
    }

    @Override
    public void close() {
        if (ownsClient) {
            try {
                nativeClient().close();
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

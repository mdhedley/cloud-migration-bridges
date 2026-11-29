package dev.gcpbridges.azure.eventgrid;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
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
import com.google.cloud.eventarc.publishing.v1.PublishEventsRequest;
import com.google.cloud.eventarc.publishing.v1.PublisherClient;
import com.google.cloud.eventarc.publishing.v1.PublisherSettings;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.PayloadTooLargeException;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.ValidationException;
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
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 {@code GcpEventGridPublisherClient} backed by Eventarc Publishing {@link PublisherClient}
 * with {@link #nativeClient()} escape hatch, {@code io.grpc.Context} {@code x-goog-request-reason}
 * propagation, and 4-layer audit attribution.
 */
public final class GcpEventGridPublisherClient extends BridgeClient<PublisherClient> implements AutoCloseable {
    public static final int MAX_EVENT_BYTES = 1_048_576;

    static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    static final Context.Key<String> REQUEST_REASON_CTX = Context.key("gcp-bridges-eg-reason");
    static final Metadata.Key<String> REQUEST_REASON_META_KEY =
            Metadata.Key.of(AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    static final ClientInterceptor REQUEST_REASON_INTERCEPTOR = new ClientInterceptor() {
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

    public record EventGridEvent(
            String id,
            String subject,
            String eventType,
            String dataVersion,
            Object data,
            Instant eventTime,
            String topic) {
        public static EventGridEvent of(String subject, String eventType, String dataVersion, Object data) {
            return new EventGridEvent(
                    UUID.randomUUID().toString(), subject, eventType, dataVersion, data, Instant.now(), null);
        }
    }

    public record CloudEvent(
            String id,
            String source,
            String type,
            String subject,
            Object data,
            Instant time,
            Map<String, Object> extensions) {
        public static CloudEvent of(String source, String type, Object data) {
            return new CloudEvent(UUID.randomUUID().toString(), source, type, null, data, Instant.now(), Map.of());
        }
    }

    private final ManagedChannel managedChannel;
    private final boolean ownsClient;
    private final boolean ownsChannel;
    private final String projectId;
    private final String location;
    private final String topicName;
    private final String messageBus;

    private GcpEventGridPublisherClient(
            PublisherClient nativeClient,
            ManagedChannel managedChannel,
            boolean ownsClient,
            boolean ownsChannel,
            String projectId,
            String location,
            String topicName,
            String messageBus,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.managedChannel = managedChannel;
        this.ownsClient = ownsClient;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.location = location;
        this.topicName = topicName;
        this.messageBus = messageBus;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String messageBusPath() {
        return "projects/" + projectId + "/locations/" + location + "/messageBuses/" + messageBus;
    }

    @Override
    public GcpEventGridPublisherClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpEventGridPublisherClient(
                nativeClient(),
                managedChannel,
                false,
                false,
                projectId,
                location,
                topicName,
                messageBus,
                schemaMode(),
                actor);
    }

    public void sendEvents(List<EventGridEvent> events) {
        if (events == null || events.isEmpty()) {
            throw new ValidationException("Events batch must not be empty.");
        }
        AuditActor actor = effectiveAuditActor().orElse(null);
        String actorLabel = actor != null && !actor.actor().isEmpty() ? actor.actor() : null;
        List<ObjectNode> normalized = new ArrayList<>(events.size());
        for (EventGridEvent ev : events) {
            if (ev == null || isBlank(ev.eventType()) || isBlank(ev.subject()) || isBlank(ev.dataVersion())) {
                throw new ValidationException("EventGridEvent requires eventType, subject, and dataVersion.");
            }
            String id = isBlank(ev.id()) ? UUID.randomUUID().toString() : ev.id();
            Instant evTime = ev.eventTime() != null ? ev.eventTime() : Instant.now();
            String domainTopic = extractDomainTopic(ev.topic());
            String src = domainTopic.isEmpty()
                    ? "/topics/" + topicName
                    : "/topics/" + topicName + "/topics/" + domainTopic;

            ObjectNode ce = MAPPER.createObjectNode();
            ce.put("specversion", "1.0");
            ce.put("id", id);
            ce.put("source", src);
            ce.put("type", ev.eventType());
            ce.put("subject", ev.subject());
            ce.put("time", evTime.toString());
            ce.put("datacontenttype", "application/json");
            ce.put("egdataversion", ev.dataVersion());
            if (!domainTopic.isEmpty()) {
                ce.put("egdomaintopic", domainTopic);
            }
            if (actorLabel != null) {
                ce.put("actorsubject", actorLabel);
            }
            if (schemaMode() == SchemaMode.STRICT_ENVELOPE) {
                ObjectNode raw = MAPPER.createObjectNode();
                raw.put("id", id);
                raw.put("subject", ev.subject());
                raw.put("eventType", ev.eventType());
                raw.put("eventTime", evTime.toString());
                raw.put("dataVersion", ev.dataVersion());
                raw.set("data", MAPPER.valueToTree(ev.data()));
                ObjectNode env = MAPPER.createObjectNode();
                env.put("schema", "gcp-bridge.eventgrid.v1");
                env.put("format", "EventGridEvent");
                env.set("raw", raw);
                ce.set("data", env);
            } else {
                ce.set("data", MAPPER.valueToTree(ev.data()));
            }
            normalized.add(ce);
        }
        publishNormalized("Publish", normalized);
    }

    public void sendCloudEvents(List<CloudEvent> events) {
        if (events == null || events.isEmpty()) {
            throw new ValidationException("Events batch must not be empty.");
        }
        AuditActor actor = effectiveAuditActor().orElse(null);
        String actorLabel = actor != null && !actor.actor().isEmpty() ? actor.actor() : null;
        List<ObjectNode> normalized = new ArrayList<>(events.size());
        for (CloudEvent ev : events) {
            if (ev == null || isBlank(ev.source()) || isBlank(ev.type())) {
                throw new ValidationException("CloudEvent requires source and type.");
            }
            ObjectNode ce = MAPPER.createObjectNode();
            if (ev.extensions() != null) {
                for (Map.Entry<String, Object> e : ev.extensions().entrySet()) {
                    ce.set(e.getKey(), MAPPER.valueToTree(e.getValue()));
                }
            }
            ce.put("specversion", "1.0");
            ce.put("id", isBlank(ev.id()) ? UUID.randomUUID().toString() : ev.id());
            ce.put("source", ev.source());
            ce.put("type", ev.type());
            if (!isBlank(ev.subject())) {
                ce.put("subject", ev.subject());
            }
            ce.put("time", (ev.time() != null ? ev.time() : Instant.now()).toString());
            ce.put("datacontenttype", "application/json");
            if (actorLabel != null && !ce.has("actorsubject")) {
                ce.put("actorsubject", actorLabel);
            }
            if (ev.data() != null) {
                ce.set("data", MAPPER.valueToTree(ev.data()));
            }
            normalized.add(ce);
        }
        publishNormalized("Publish", normalized);
    }

    private void publishNormalized(String op, List<ObjectNode> normalized) {
        byte[] batchBytes;
        try {
            batchBytes = MAPPER.writeValueAsBytes(normalized);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to serialize CloudEvents batch", e);
        }
        if (batchBytes.length > MAX_EVENT_BYTES) {
            throw new PayloadTooLargeException(
                    "Event batch size " + batchBytes.length + " exceeds " + MAX_EVENT_BYTES + " bytes.");
        }

        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("eventgrid." + op).build());
        Map<String, List<String>> extra = new LinkedHashMap<>();
        headers.toGrpcMetadata(false).forEach((k, v) -> extra.put(k, List.of(v)));
        GrpcCallContext callCtx = GrpcCallContext.createDefault().withExtraHeaders(extra);
        Context prev = Context.current().withValue(REQUEST_REASON_CTX, headers.requestReason()).attach();
        try {
            List<String> jsonEvents = new ArrayList<>(normalized.size());
            for (ObjectNode ce : normalized) {
                jsonEvents.add(MAPPER.writeValueAsString(ce));
            }
            PublishEventsRequest req = PublishEventsRequest.newBuilder()
                    .setChannel(messageBusPath())
                    .addAllTextEvents(jsonEvents)
                    .build();
            nativeClient().publishEventsCallable().call(req, callCtx);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to serialize CloudEvent", e);
        } catch (RuntimeException ex) {
            throw EventGridBridgeException.mapGcpException(ex);
        } finally {
            Context.current().detach(prev);
        }
    }

    @Override
    public void close() {
        if (ownsClient) {
            nativeClient().close();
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

    static CredentialsProvider resolveOfflineSafeCredentials(
            Credentials credentials, String endpointHost, ManagedChannel channel) {
        if (credentials != null) {
            return FixedCredentialsProvider.create(credentials);
        }
        String psEmu = System.getenv("PUBSUB_EMULATOR_HOST");
        String eaEmu = System.getenv("EVENTARC_EMULATOR_HOST");
        if ((psEmu != null && !psEmu.isEmpty())
                || (eaEmu != null && !eaEmu.isEmpty())
                || (endpointHost != null && !endpointHost.isEmpty())
                || channel != null) {
            return NoCredentialsProvider.create();
        }
        String noGce = System.getenv("NO_GCE_CHECK");
        String gac = System.getenv("GOOGLE_APPLICATION_CREDENTIALS");
        boolean missingGac = gac != null && !gac.isEmpty() && !Files.exists(Path.of(gac));
        if (missingGac || ("true".equalsIgnoreCase(noGce) && (gac == null || gac.isEmpty()))) {
            return NoCredentialsProvider.create();
        }
        try {
            return FixedCredentialsProvider.create(GoogleCredentials.getApplicationDefault());
        } catch (IOException ignored) {
            return NoCredentialsProvider.create();
        }
    }

    static String sanitizeId(String name) {
        return name.trim()
                .toLowerCase(Locale.ROOT)
                .replace('.', '-')
                .replace('_', '-')
                .replace('/', '-')
                .replace('$', '-')
                .replace(':', '-')
                .replaceAll("^-+|-+$", "");
    }

    static String extractDomainTopic(String rawTopic) {
        if (rawTopic == null || rawTopic.isBlank()) {
            return "";
        }
        String t = rawTopic.trim();
        String lower = t.toLowerCase(Locale.ROOT);
        int idx = lower.lastIndexOf("/topics/");
        if (idx >= 0) {
            String rest = t.substring(idx + "/topics/".length()).replaceAll("^/+|/+$", "");
            if (!rest.isEmpty()) {
                return rest;
            }
        }
        return t.replaceAll("^/+|/+$", "");
    }

    static boolean isBlank(String s) {
        return s == null || s.trim().isEmpty();
    }

    public static final class Builder {
        private String projectId = "gcp-migration-bridges";
        private String location = "us-central1";
        private String topicName = "orders-topic";
        private String messageBus;
        private SchemaMode schemaMode;
        private AuditActor boundAuditActor;
        private PublisherClient publisherClient;
        private ManagedChannel channel;
        private String endpointHost;
        private boolean plaintext;
        private Credentials credentials;
        private RetrySettings retrySettings;

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId, "projectId");
            return this;
        }

        public Builder location(String location) {
            this.location = Objects.requireNonNull(location, "location");
            return this;
        }

        public Builder topicName(String topicName) {
            this.topicName = Objects.requireNonNull(topicName, "topicName");
            return this;
        }

        public Builder messageBus(String messageBus) {
            this.messageBus = messageBus;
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

        public Builder publisherClient(PublisherClient client) {
            this.publisherClient = client;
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

        public GcpEventGridPublisherClient build() {
            SchemaMode mode = schemaMode != null ? schemaMode : SchemaMode.fromEnv();
            String bus = (messageBus != null && !messageBus.isBlank())
                    ? messageBus
                    : "eg-" + sanitizeId(topicName);
            PublisherClient client = publisherClient;
            ManagedChannel ch = channel;
            boolean ownsChannel = false;
            boolean ownsClient = false;

            if (client == null) {
                CredentialsProvider credsProvider = resolveOfflineSafeCredentials(credentials, endpointHost, ch);
                TransportChannelProvider tcp = null;
                if (ch != null) {
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else if (endpointHost != null && !endpointHost.isEmpty()) {
                    ManagedChannelBuilder<?> mb = ManagedChannelBuilder.forTarget(endpointHost)
                            .intercept(REQUEST_REASON_INTERCEPTOR);
                    if (plaintext) {
                        mb.usePlaintext();
                    }
                    ch = mb.build();
                    ownsChannel = true;
                    tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                } else {
                    String emu = System.getenv("EVENTARC_EMULATOR_HOST");
                    if (emu != null && !emu.isEmpty()) {
                        ch = ManagedChannelBuilder.forTarget(emu)
                                .usePlaintext()
                                .intercept(REQUEST_REASON_INTERCEPTOR)
                                .build();
                        ownsChannel = true;
                        tcp = FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch));
                    }
                }
                try {
                    PublisherSettings.Builder sb = PublisherSettings.newBuilder()
                            .setCredentialsProvider(credsProvider);
                    if (tcp != null) {
                        sb.setTransportChannelProvider(tcp);
                    }
                    if (retrySettings != null) {
                        sb.publishEventsSettings().setRetrySettings(retrySettings);
                    }
                    client = PublisherClient.create(sb.build());
                    ownsClient = true;
                } catch (IOException e) {
                    if (ownsChannel && ch != null) {
                        ch.shutdownNow();
                    }
                    throw new UncheckedIOException("Failed to initialize Eventarc PublisherClient", e);
                }
            }
            return new GcpEventGridPublisherClient(
                    client, ch, ownsClient, ownsChannel, projectId, location, topicName, bus, mode, boundAuditActor);
        }
    }
}

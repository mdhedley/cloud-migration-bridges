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
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.InvalidParameterValueException;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaderOptions;
import io.github.mdhedley.cloudmigrationbridges.core.AuditHeaders;
import io.github.mdhedley.cloudmigrationbridges.core.AuditSanitizer;
import io.github.mdhedley.cloudmigrationbridges.core.BridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 GcpSnsClient backed by Cloud Pub/Sub ({@link TopicAdminClient}) with
 * {@link #nativeClient()} escape hatch and 4-layer audit attribution.
 */
public final class GcpSnsClient extends BridgeClient<TopicAdminClient> implements AutoCloseable {
    public static final class Builder {
        private String projectId = "cloud-migration-bridges";
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private AuditActor boundAuditActor;
        private TopicAdminClient topicAdminClient;
        private ManagedChannel sharedChannel;
        private String endpointHost;
        private Credentials credentials;
        private RetrySettings retrySettings;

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

        public Builder channel(ManagedChannel channel) {
            this.sharedChannel = Objects.requireNonNull(channel);
            return this;
        }

        public Builder endpointHost(String endpointHost) {
            this.endpointHost = Objects.requireNonNull(endpointHost);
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

        public GcpSnsClient build() {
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
                    ch = ManagedChannelBuilder.forTarget(endpointHost).usePlaintext().build();
                    ownsChannel = true;
                    tcp = FixedTransportChannelProvider.create(
                            com.google.api.gax.grpc.GrpcTransportChannel.create(ch));
                } else {
                    String emu = System.getenv("PUBSUB_EMULATOR_HOST");
                    if (emu != null && !emu.isBlank()) {
                        ch = ManagedChannelBuilder.forTarget(emu).usePlaintext().build();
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
            return new GcpSnsClient(tac, ch, ownsClient, ownsChannel, projectId, schemaMode, boundAuditActor);
        }
    }

    private final ManagedChannel managedChannel;
    private final boolean ownsClient;
    private final boolean ownsChannel;
    private final String projectId;

    private GcpSnsClient(
            TopicAdminClient nativeClient,
            ManagedChannel managedChannel,
            boolean ownsClient,
            boolean ownsChannel,
            String projectId,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.managedChannel = managedChannel;
        this.ownsClient = ownsClient;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public GcpSnsClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpSnsClient(
                nativeClient(), managedChannel, false, false, projectId, schemaMode(), actor);
    }

    public String publish(
            String topicArn,
            String message,
            String subject,
            Map<String, MessageAttributeValue> messageAttributes,
            String messageGroupId) {
        String topicName = extractTopicName(topicArn);
        if (topicName.isEmpty()) {
            throw new InvalidParameterValueException("TopicArn is required.");
        }
        Map<String, String> attrs = new LinkedHashMap<>();
        if (subject != null && !subject.isEmpty()) {
            attrs.put("Subject", subject);
        }
        if (messageAttributes != null) {
            for (Map.Entry<String, MessageAttributeValue> e : messageAttributes.entrySet()) {
                if (SqsMd5.isInternalSqsAttribute(e.getKey())) continue;
                MessageAttributeValue val = e.getValue();
                String dt = val.dataType().isEmpty() ? "String" : val.dataType();
                attrs.put("_t." + e.getKey(), dt);
                if (dt.startsWith("Binary")) {
                    byte[] bin = val.binaryValue();
                    attrs.put(e.getKey(), Base64.getEncoder().encodeToString(bin == null ? new byte[0] : bin));
                } else {
                    attrs.put(e.getKey(), val.stringValue() == null ? "" : val.stringValue());
                }
            }
        }
        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder().srcOp("sns.Publish").build());
        AuditActor actor = effectiveAuditActor().orElse(null);
        if (actor != null && actor.actor() != null && !actor.actor().isBlank()) {
            attrs = AuditSanitizer.injectPubSubAuditAttributes(attrs, actor.actor());
        } else {
            attrs.putAll(headers.pubsubAttributes());
        }

        PubsubMessage.Builder mb = PubsubMessage.newBuilder()
                .setData(ByteString.copyFromUtf8(message == null ? "" : message))
                .putAllAttributes(attrs);
        if (messageGroupId != null && !messageGroupId.isBlank()) {
            mb.setOrderingKey(messageGroupId);
        }
        try {
            GrpcCallContext callCtx = headers.requestReason().isEmpty()
                    ? GrpcCallContext.createDefault()
                    : GrpcCallContext.createDefault().withExtraHeaders(
                            Map.of(
                                    AuditSanitizer.METADATA_REQUEST_REASON,
                                    java.util.List.of(headers.requestReason())));
            PublishResponse resp = nativeClient().publishCallable().call(
                    PublishRequest.newBuilder()
                            .setTopic("projects/" + projectId + "/topics/sns-" + topicName.replace('.', '-'))
                            .addMessages(mb.build())
                            .build(),
                    callCtx);
            return resp.getMessageIdsCount() > 0 ? resp.getMessageIds(0) : UUID.randomUUID().toString();
        } catch (Throwable t) {
            throw SqsSnsBridgeException.mapPubSubException(t, true);
        }
    }

    private static String extractTopicName(String arnOrName) {
        if (arnOrName == null) return "";
        String t = arnOrName.trim();
        int c = t.lastIndexOf(':');
        if (c >= 0) return t.substring(c + 1);
        int s = t.lastIndexOf('/');
        return s >= 0 ? t.substring(s + 1) : t;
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

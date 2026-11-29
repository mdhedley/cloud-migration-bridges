package dev.gcpbridges.azure.eventgrid;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.eventarc.publishing.v1.PublishEventsRequest;
import com.google.cloud.eventarc.publishing.v1.PublishEventsResponse;
import com.google.cloud.eventarc.publishing.v1.PublisherClient;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.protobuf.Empty;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PublishResponse.Builder;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.PayloadTooLargeException;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.ResourceNotFoundException;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.TransientServiceException;
import dev.gcpbridges.azure.eventgrid.EventGridBridgeException.ValidationException;
import dev.gcpbridges.azure.eventgrid.GcpEventGridPublisherClient.CloudEvent;
import dev.gcpbridges.azure.eventgrid.GcpEventGridPublisherClient.EventGridEvent;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditSanitizer;
import dev.gcpbridges.core.AuthMode;
import dev.gcpbridges.core.SchemaMode;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class GcpEventGridClientTest {
    private static final Metadata.Key<String> REASON_KEY =
            Metadata.Key.of(AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final class FakeBackendServer implements AutoCloseable {
        final Server server;
        final int port;
        final List<PublishEventsRequest> eaPublishes = new CopyOnWriteArrayList<>();
        final List<com.google.pubsub.v1.PublishRequest> psPublishes = new CopyOnWriteArrayList<>();
        final List<String> acked = new CopyOnWriteArrayList<>();
        final List<Integer> modAcks = new CopyOnWriteArrayList<>();
        final List<String> reasons = new CopyOnWriteArrayList<>();
        final AtomicReference<Status> eaErr = new AtomicReference<>();
        final AtomicReference<Status> ackErr = new AtomicReference<>();

        FakeBackendServer() throws IOException {
            MethodDescriptor<PublishEventsRequest, PublishEventsResponse> eaPublish =
                    MethodDescriptor.<PublishEventsRequest, PublishEventsResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.cloud.eventarc.publishing.v1.Publisher/PublishEvents")
                            .setRequestMarshaller(ProtoUtils.marshaller(PublishEventsRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(PublishEventsResponse.getDefaultInstance()))
                            .build();
            MethodDescriptor<com.google.pubsub.v1.PublishRequest, com.google.pubsub.v1.PublishResponse> psPublish =
                    MethodDescriptor.<com.google.pubsub.v1.PublishRequest, com.google.pubsub.v1.PublishResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Publisher/Publish")
                            .setRequestMarshaller(ProtoUtils.marshaller(com.google.pubsub.v1.PublishRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(com.google.pubsub.v1.PublishResponse.getDefaultInstance()))
                            .build();
            MethodDescriptor<PullRequest, PullResponse> pull =
                    MethodDescriptor.<PullRequest, PullResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Subscriber/Pull")
                            .setRequestMarshaller(ProtoUtils.marshaller(PullRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(PullResponse.getDefaultInstance()))
                            .build();
            MethodDescriptor<AcknowledgeRequest, Empty> ack =
                    MethodDescriptor.<AcknowledgeRequest, Empty>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Subscriber/Acknowledge")
                            .setRequestMarshaller(ProtoUtils.marshaller(AcknowledgeRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
                            .build();
            MethodDescriptor<ModifyAckDeadlineRequest, Empty> modAck =
                    MethodDescriptor.<ModifyAckDeadlineRequest, Empty>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Subscriber/ModifyAckDeadline")
                            .setRequestMarshaller(ProtoUtils.marshaller(ModifyAckDeadlineRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
                            .build();

            ServerInterceptor interceptor = new ServerInterceptor() {
                @Override
                public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                    String r = headers.get(REASON_KEY);
                    if (r != null) {
                        reasons.add(r);
                    }
                    return next.startCall(call, headers);
                }
            };

            ServerServiceDefinition eaSvc = ServerServiceDefinition.builder("google.cloud.eventarc.publishing.v1.Publisher")
                    .addMethod(eaPublish, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = eaErr.get();
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        eaPublishes.add(req);
                        obs.onNext(PublishEventsResponse.getDefaultInstance());
                        obs.onCompleted();
                    }))
                    .build();

            ServerServiceDefinition psPubSvc = ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                    .addMethod(psPublish, ServerCalls.asyncUnaryCall((req, obs) -> {
                        psPublishes.add(req);
                        Builder b = com.google.pubsub.v1.PublishResponse.newBuilder();
                        for (int i = 0; i < req.getMessagesCount(); i++) {
                            b.addMessageIds("ps-j-" + (i + 1));
                        }
                        obs.onNext(b.build());
                        obs.onCompleted();
                    }))
                    .build();

            ServerServiceDefinition psSubSvc = ServerServiceDefinition.builder("google.pubsub.v1.Subscriber")
                    .addMethod(pull, ServerCalls.asyncUnaryCall((req, obs) -> {
                        PullResponse.Builder pr = PullResponse.newBuilder();
                        if (!psPublishes.isEmpty()) {
                            PubsubMessage m = psPublishes.get(0).getMessages(0);
                            pr.addReceivedMessages(ReceivedMessage.newBuilder()
                                    .setAckId("ack-eg-1")
                                    .setDeliveryAttempt(1)
                                    .setMessage(m)
                                    .build());
                        }
                        obs.onNext(pr.build());
                        obs.onCompleted();
                    }))
                    .addMethod(ack, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = ackErr.getAndSet(null);
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        acked.addAll(req.getAckIdsList());
                        obs.onNext(Empty.getDefaultInstance());
                        obs.onCompleted();
                    }))
                    .addMethod(modAck, ServerCalls.asyncUnaryCall((req, obs) -> {
                        modAcks.add(req.getAckDeadlineSeconds());
                        obs.onNext(Empty.getDefaultInstance());
                        obs.onCompleted();
                    }))
                    .build();

            this.server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                    .addService(ServerInterceptors.intercept(eaSvc, interceptor))
                    .addService(ServerInterceptors.intercept(psPubSvc, interceptor))
                    .addService(ServerInterceptors.intercept(psSubSvc, interceptor))
                    .build()
                    .start();
            this.port = this.server.getPort();
        }

        @Override
        public void close() {
            server.shutdown();
            try {
                if (!server.awaitTermination(2, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                server.shutdownNow();
            }
        }
    }

    @Test
    void zeroArgOfflineBuilderAndCloseProduceZeroSevereLogs() {
        List<LogRecord> severeLogs = new CopyOnWriteArrayList<>();
        Logger root = Logger.getLogger("");
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severeLogs.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        root.addHandler(capture);
        try (GcpEventGridPublisherClient pub = GcpEventGridPublisherClient.builder().build();
                GcpEventGridNamespaceClient ns = GcpEventGridNamespaceClient.builder().build()) {
            assertInstanceOf(PublisherClient.class, pub.nativeClient());
            assertInstanceOf(TopicAdminClient.class, ns.nativeClient());
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severeLogs.isEmpty(), () -> "Unexpected SEVERE logs: " + severeLogs);
    }

    @Test
    void offlineGrpcRoundTripAuditPropagationPullLifecycleAndErrors() throws Exception {
        RetrySettings fastRetry = RetrySettings.newBuilder()
                .setMaxAttempts(1)
                .setTotalTimeoutDuration(java.time.Duration.ofMillis(2000))
                .build();

        try (FakeBackendServer srv = new FakeBackendServer();
                GcpEventGridPublisherClient basePub = GcpEventGridPublisherClient.builder()
                        .projectId("proj-java")
                        .location("us-central1")
                        .topicName("orders-topic")
                        .endpointHost("127.0.0.1:" + srv.port, true)
                        .retrySettings(fastRetry)
                        .build();
                GcpEventGridNamespaceClient baseNs = GcpEventGridNamespaceClient.builder()
                        .projectId("proj-java")
                        .topicName("orders-ns")
                        .subscriptionName("orders-pull-sub")
                        .endpointHost("127.0.0.1:" + srv.port, true)
                        .retrySettings(fastRetry)
                        .build()) {

            AuditActor actor = AuditActor.builder()
                    .actor("alice@contoso.com")
                    .oidcToken("eyJhbGciOiJSUzI1NiJ9.java-eg-secret")
                    .authMode(AuthMode.FEDERATED_PRINCIPAL)
                    .reason("checkout")
                    .build();
            assertFalse(actor.toString().contains("java-eg-secret"));

            GcpEventGridPublisherClient scopedPub = basePub.forAuditActor(actor);
            assertNotSame(basePub, scopedPub);

            scopedPub.sendEvents(List.of(new EventGridEvent(
                    "eg-j-1",
                    "/orders/1",
                    "Acme.OrderCreated",
                    "1.0",
                    Map.of("amount", 150),
                    Instant.now(),
                    "/domains/orders-domain/topics/tenant-alpha")));
            assertEquals(1, srv.eaPublishes.size());
            String jsonMsg = srv.eaPublishes.get(0).getTextEvents(0);
            assertTrue(jsonMsg.contains("\"egdomaintopic\":\"tenant-alpha\""));
            assertTrue(jsonMsg.contains("\"actorsubject\":\"alice@contoso.com\""));
            assertTrue(srv.reasons.stream().anyMatch(r -> r.contains("actor=alice@contoso.com")));

            assertThrows(PayloadTooLargeException.class, () ->
                    scopedPub.sendCloudEvents(List.of(CloudEvent.of(
                            "/big", "com.acme.big", Map.of("b", "X".repeat(GcpEventGridPublisherClient.MAX_EVENT_BYTES + 128))))));
            assertThrows(ValidationException.class, () -> scopedPub.sendEvents(List.of()));

            srv.eaErr.set(Status.NOT_FOUND.withDescription("missing bus"));
            assertThrows(ResourceNotFoundException.class, () ->
                    scopedPub.sendCloudEvents(List.of(CloudEvent.of("/s", "t", Map.of()))));
            srv.eaErr.set(Status.UNAVAILABLE.withDescription("down"));
            assertThrows(TransientServiceException.class, () ->
                    scopedPub.sendCloudEvents(List.of(CloudEvent.of("/s", "t", Map.of()))));
            srv.eaErr.set(null);

            GcpEventGridNamespaceClient scopedNs = baseNs.forAuditActor(actor);
            List<String> msgIds = scopedNs.publishCloudEvents(List.of(
                    CloudEvent.of("/ns", "com.acme.ns", Map.of("order", 1))));
            assertEquals(List.of("ps-j-1"), msgIds);
            assertEquals("alice@contoso.com", srv.psPublishes.get(0).getMessages(0).getAttributesOrThrow(AuditSanitizer.ATTR_CE_ACTOR_SUBJECT));

            var recv = scopedNs.receiveCloudEvents(1);
            assertEquals(1, recv.value().size());
            String tok = recv.value().get(0).brokerProperties().lockToken();
            assertTrue(tok.startsWith("EgV1."));

            var ren = scopedNs.renewCloudEventLocks(List.of(tok));
            assertEquals(List.of(tok), ren.succeededLockTokens());

            var rel = scopedNs.releaseCloudEvents(List.of(tok), 10);
            assertEquals(List.of(tok), rel.succeededLockTokens());
            assertTrue(srv.modAcks.contains(10));

            var bogusAck = scopedNs.acknowledgeCloudEvents(List.of("EgV1.bogus"));
            assertTrue(bogusAck.succeededLockTokens().isEmpty());
            assertEquals("TokenLost", bogusAck.failedLockTokens().get(0).error().code());

            // Reject publishes to DLQ and acks primary
            var recv2 = scopedNs.receiveCloudEvents(1);
            String tok2 = recv2.value().get(0).brokerProperties().lockToken();
            var rej = scopedNs.rejectCloudEvents(List.of(tok2));
            assertEquals(List.of(tok2), rej.succeededLockTokens());
            assertTrue(srv.acked.contains("ack-eg-1"));
            assertEquals("true", srv.psPublishes.get(srv.psPublishes.size() - 1).getMessages(0).getAttributesOrThrow("_eg_rejected"));
        }
    }

    @Test
    void strictEnvelopeWrapsEventGridEvent() throws Exception {
        try (FakeBackendServer srv = new FakeBackendServer();
                GcpEventGridPublisherClient pub = GcpEventGridPublisherClient.builder()
                        .projectId("proj-java")
                        .endpointHost("127.0.0.1:" + srv.port, true)
                        .schemaMode(SchemaMode.STRICT_ENVELOPE)
                        .build()) {
            pub.sendEvents(List.of(EventGridEvent.of("/s", "Acme.Strict", "1.0", Map.of("ok", true))));
            String msg = srv.eaPublishes.get(0).getTextEvents(0);
            assertTrue(msg.contains("gcp-bridge.eventgrid.v1"));
        }
    }

    @Test
    void namespacePreservesExtensionsAndRetainsLockOnTransientAckFailure() throws Exception {
        RetrySettings fastRetry = RetrySettings.newBuilder()
                .setMaxAttempts(1)
                .setTotalTimeoutDuration(java.time.Duration.ofMillis(2000))
                .build();

        try (FakeBackendServer srv = new FakeBackendServer();
                GcpEventGridNamespaceClient ns = GcpEventGridNamespaceClient.builder()
                        .projectId("proj-java")
                        .topicName("orders-ns")
                        .subscriptionName("orders-pull-sub")
                        .endpointHost("127.0.0.1:" + srv.port, true)
                        .retrySettings(fastRetry)
                        .build()) {
            ns.publishCloudEvents(List.of(new CloudEvent(
                    "ext-j-1",
                    "/domains/orders-domain",
                    "com.acme.domain",
                    "/tenant",
                    Map.of("ok", true),
                    Instant.now(),
                    Map.of("egdomaintopic", "tenant-alpha", "customext", "abc"))));
            var published = srv.psPublishes.get(0).getMessages(0);
            assertEquals("tenant-alpha", published.getAttributesOrThrow("egdomaintopic"));
            String payloadJson = published.getData().toStringUtf8();
            assertTrue(payloadJson.contains("\"egdomaintopic\":\"tenant-alpha\""));
            assertTrue(payloadJson.contains("\"customext\":\"abc\""));

            var recv = ns.receiveCloudEvents(1);
            String tok = recv.value().get(0).brokerProperties().lockToken();

            srv.ackErr.set(Status.UNAVAILABLE.withDescription("transient"));
            var res1 = ns.acknowledgeCloudEvents(List.of(tok));
            assertTrue(res1.succeededLockTokens().isEmpty());
            assertEquals(1, res1.failedLockTokens().size());
            assertEquals("ServiceUnavailable", res1.failedLockTokens().get(0).error().code());

            var res2 = ns.acknowledgeCloudEvents(List.of(tok));
            assertEquals(List.of(tok), res2.succeededLockTokens());
            assertTrue(res2.failedLockTokens().isEmpty());
        }
    }
}

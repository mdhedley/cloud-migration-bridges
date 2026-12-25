package io.github.mdhedley.cloudmigrationbridges.azure.servicebus;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.ModifyAckDeadlineRequest;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import com.google.pubsub.v1.Subscription;
import com.google.pubsub.v1.Topic;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuthMode;
import io.github.mdhedley.cloudmigrationbridges.core.SchemaMode;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class ServiceBusBridgeClientTest {
    private static final Metadata.Key<String> REASON_KEY =
            Metadata.Key.of("x-goog-request-reason", Metadata.ASCII_STRING_MARSHALLER);

    private static final class FakePubSubServer implements AutoCloseable {
        final Server server;
        final int port;
        final List<PublishRequest> publishes = new CopyOnWriteArrayList<>();
        final List<String> ackedIds = new CopyOnWriteArrayList<>();
        final List<Integer> modAckDeadlines = new CopyOnWriteArrayList<>();
        final List<String> reasons = new CopyOnWriteArrayList<>();
        final AtomicReference<Status> createErr = new AtomicReference<>();
        final AtomicReference<Status> publishErr = new AtomicReference<>();
        final AtomicReference<Status> pullErr = new AtomicReference<>();
        final AtomicReference<Status> modAckErr = new AtomicReference<>();
        final AtomicReference<ReceivedMessage> nextPull = new AtomicReference<>();

        FakePubSubServer() throws IOException {
            MethodDescriptor<Topic, Topic> createTopic = MethodDescriptor.<Topic, Topic>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Publisher/CreateTopic")
                    .setRequestMarshaller(ProtoUtils.marshaller(Topic.getDefaultInstance()))
                    .setResponseMarshaller(ProtoUtils.marshaller(Topic.getDefaultInstance()))
                    .build();
            MethodDescriptor<PublishRequest, PublishResponse> publish =
                    MethodDescriptor.<PublishRequest, PublishResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Publisher/Publish")
                            .setRequestMarshaller(ProtoUtils.marshaller(PublishRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(PublishResponse.getDefaultInstance()))
                            .build();
            MethodDescriptor<Subscription, Subscription> createSub =
                    MethodDescriptor.<Subscription, Subscription>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Subscriber/CreateSubscription")
                            .setRequestMarshaller(ProtoUtils.marshaller(Subscription.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(Subscription.getDefaultInstance()))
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
                        ServerCall<ReqT, RespT> call,
                        Metadata headers,
                        ServerCallHandler<ReqT, RespT> next) {
                    String reason = headers.get(REASON_KEY);
                    if (reason != null) {
                        reasons.add(reason);
                    }
                    return next.startCall(call, headers);
                }
            };

            ServerServiceDefinition pubSvc = ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                    .addMethod(createTopic, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = createErr.get();
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        obs.onNext(req);
                        obs.onCompleted();
                    }))
                    .addMethod(publish, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = publishErr.get();
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        publishes.add(req);
                        obs.onNext(PublishResponse.newBuilder().addMessageIds("msg-j-1").build());
                        obs.onCompleted();
                    }))
                    .build();

            ServerServiceDefinition subSvc = ServerServiceDefinition.builder("google.pubsub.v1.Subscriber")
                    .addMethod(createSub, ServerCalls.asyncUnaryCall((req, obs) -> {
                        obs.onError(Status.ALREADY_EXISTS.withDescription("exists").asRuntimeException());
                    }))
                    .addMethod(pull, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = pullErr.get();
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        ReceivedMessage custom = nextPull.get();
                        if (custom != null) {
                            obs.onNext(PullResponse.newBuilder().addReceivedMessages(custom).build());
                            obs.onCompleted();
                            return;
                        }
                        obs.onNext(PullResponse.newBuilder()
                                .addReceivedMessages(ReceivedMessage.newBuilder()
                                        .setAckId("ack-j-1")
                                        .setDeliveryAttempt(2)
                                        .setMessage(PubsubMessage.newBuilder()
                                                .setMessageId("m-1")
                                                .setData(ByteString.copyFromUtf8("{\"order\":1}"))
                                                .putAttributes("_sb_id", "m-1")
                                                .putAttributes("ce-actorsubject", "alice")
                                                .putAttributes("order_kind", "rush")
                                                .build())
                                        .build())
                                .build());
                        obs.onCompleted();
                    }))
                    .addMethod(ack, ServerCalls.asyncUnaryCall((req, obs) -> {
                        ackedIds.addAll(req.getAckIdsList());
                        obs.onNext(Empty.getDefaultInstance());
                        obs.onCompleted();
                    }))
                    .addMethod(modAck, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = modAckErr.get();
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        modAckDeadlines.add(req.getAckDeadlineSeconds());
                        obs.onNext(Empty.getDefaultInstance());
                        obs.onCompleted();
                    }))
                    .build();

            this.server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                    .addService(ServerInterceptors.intercept(pubSvc, interceptor))
                    .addService(ServerInterceptors.intercept(subSvc, interceptor))
                    .build()
                    .start();
            this.port = server.getPort();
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
        try (GcpServiceBusClient sb = GcpServiceBusClient.builder().build();
                GcpQueueClient qc = GcpQueueClient.builder().build()) {
            assertInstanceOf(TopicAdminClient.class, sb.nativeClient());
            assertInstanceOf(SubscriberStub.class, sb.nativeSubscriber());
            assertInstanceOf(TopicAdminClient.class, qc.nativeClient());
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severeLogs.isEmpty(), () -> "Unexpected SEVERE logs: " + severeLogs);
    }

    @Test
    void mixedEndianGuidRoundTripMatchesDotNetWire() {
        UUID u = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        byte[] raw = DotNetGuid.toBytes(u);
        assertEquals("33221100554477668899aabbccddeeff", HexFormat.of().formatHex(raw));
        assertEquals(u, DotNetGuid.fromBytes(raw));
    }

    @Test
    void offlineGrpcRoundTripClampingLocksAndErrorPropagation() throws Exception {
        ManagedChannel ch = null;
        try (FakePubSubServer srv = new FakePubSubServer()) {
            ch = ManagedChannelBuilder.forAddress("127.0.0.1", srv.port)
                    .usePlaintext()
                    .build();
            RetrySettings fastRetry = RetrySettings.newBuilder()
                    .setMaxAttempts(1)
                    .setTotalTimeoutDuration(java.time.Duration.ofMillis(250))
                    .build();

            try (GcpServiceBusClient base = GcpServiceBusClient.builder()
                            .projectId("proj-java")
                            .channel(ch)
                            .retrySettings(fastRetry)
                            .build();
                    GcpQueueClient qc = GcpQueueClient.builder()
                            .projectId("proj-java")
                            .queueName("work")
                            .channel(ch)
                            .retrySettings(fastRetry)
                            .build()) {

                AuditActor actor = AuditActor.builder()
                        .actor("alice@contoso.com")
                        .oidcToken("eyJhbGciOiJSUzI1NiJ9.java-secret-jwt")
                        .authMode(AuthMode.FEDERATED_PRINCIPAL)
                        .reason("checkout")
                        .build();
                assertFalse(actor.toString().contains("java-secret-jwt"));

                GcpServiceBusClient scoped = base.forAuditActor(actor);
                assertNotSame(base, scoped);

                // AlreadyExists on subscription creation during ensureQueue is idempotent
                String topicPath = scoped.ensureQueue("orders", false);
                assertEquals("projects/proj-java/topics/sb-orders", topicPath);

                var sender = scoped.createSender("orders");
                var ids = sender.sendMessages(List.of(
                        ServiceBusMessage.builder("hello-sb")
                                .messageId("m-1")
                                .applicationProperty("region", "eastus")
                                .build()));
                assertEquals(List.of("msg-j-1"), ids);
                assertEquals("alice@contoso.com", srv.publishes.get(0).getMessages(0).getAttributesOrThrow("ce-actorsubject"));
                assertFalse(srv.reasons.isEmpty());

                // Write-side reserved ApplicationProperty guard rejects _sb_id and _bridge_envelope before publish
                int publishesBefore = srv.publishes.size();
                for (String reservedKey : List.of("_sb_id", "_bridge_envelope", "_bridge_meta", "ce-id")) {
                    assertThrows(
                            ServiceBusBridgeException.InvalidArgumentException.class,
                            () -> sender.sendMessages(List.of(
                                    ServiceBusMessage.builder("blocked")
                                            .applicationProperty(reservedKey, "spoof")
                                            .build())));
                }
                assertEquals(publishesBefore, srv.publishes.size());

                // Ack deadline clamped to 600s
                var receiver = scoped.createReceiver("orders", 1800, null);
                var msgs = receiver.receiveMessages(1);
                assertEquals(1, msgs.size());
                var rec = msgs.get(0);
                assertEquals(2, rec.deliveryCount());
                assertEquals("rush", rec.applicationProperties().get("order_kind"));
                assertArrayEquals(DotNetGuid.toBytes(UUID.fromString(rec.lockToken())), rec.deliveryTag());
                assertTrue(srv.modAckDeadlines.contains(600));

                receiver.renewMessageLock(rec, 1200);
                assertEquals(600, srv.modAckDeadlines.get(srv.modAckDeadlines.size() - 1));

                receiver.completeMessage(rec);
                assertEquals(List.of("ack-j-1"), srv.ackedIds);
                assertThrows(
                        ServiceBusBridgeException.MessageLockLostException.class,
                        () -> receiver.completeMessage(rec));

                // Never swallow PermissionDenied, Unavailable, or DeadlineExceeded
                srv.createErr.set(Status.PERMISSION_DENIED.withDescription("denied"));
                assertThrows(
                        ServiceBusBridgeException.UnauthorizedAccessException.class,
                        () -> scoped.ensureQueue("orders", false));
                srv.createErr.set(null);

                srv.publishErr.set(Status.UNAVAILABLE.withDescription("down"));
                assertThrows(
                        ServiceBusBridgeException.ServiceBusyException.class,
                        () -> sender.sendMessages(List.of(ServiceBusMessage.builder("x").build())));
                srv.publishErr.set(null);

                srv.pullErr.set(Status.DEADLINE_EXCEEDED.withDescription("timeout"));
                assertThrows(
                        ServiceBusBridgeException.ServiceTimeoutException.class,
                        () -> receiver.receiveMessages(1));
                srv.pullErr.set(null);

                // QueueClient 64KiB limit + pop receipt validation
                qc.createQueue();
                assertThrows(
                        ServiceBusBridgeException.MessageSizeExceededException.class,
                        () -> qc.sendMessage("x".repeat(65_537)));
                var qMsgs = qc.receiveMessages(1, 1000);
                assertEquals(1, qMsgs.size());
                String nextPop = qc.updateMessage(qMsgs.get(0).id(), qMsgs.get(0).popReceipt(), 900);
                assertThrows(
                        ServiceBusBridgeException.PopReceiptMismatchException.class,
                        () -> qc.deleteMessage(qMsgs.get(0).id(), qMsgs.get(0).popReceipt()));
                qc.deleteMessage(qMsgs.get(0).id(), nextPop);

                // modifyAckDeadline errors inside receiveMessages are mapped cleanly
                srv.modAckErr.set(Status.UNAVAILABLE.withDescription("modack down"));
                assertThrows(
                        ServiceBusBridgeException.ServiceBusyException.class,
                        () -> receiver.receiveMessages(1));
                srv.modAckErr.set(Status.PERMISSION_DENIED.withDescription("modack denied"));
                assertThrows(
                        ServiceBusBridgeException.UnauthorizedAccessException.class,
                        () -> qc.receiveMessages(1, 30));
                srv.modAckErr.set(null);
            }
        } finally {
            if (ch != null) {
                ch.shutdownNow();
            }
        }
    }

    @Test
    void strictEnvelopeRoundTripsBinaryBodyAndLargeHeaderAndFailsClosed() throws Exception {
        ManagedChannel ch = null;
        try (FakePubSubServer srv = new FakePubSubServer()) {
            ch = ManagedChannelBuilder.forAddress("127.0.0.1", srv.port)
                    .usePlaintext()
                    .build();
            RetrySettings fastRetry = RetrySettings.newBuilder()
                    .setMaxAttempts(1)
                    .setTotalTimeoutDuration(java.time.Duration.ofMillis(250))
                    .build();
            String largeVal = "x".repeat(1500);
            byte[] rawBody = new byte[] {0x00, 0x01, (byte) 0xfe, (byte) 0xff, 'o', 'k'};
            try (GcpServiceBusClient strictClient = GcpServiceBusClient.builder()
                    .projectId("proj-j")
                    .schemaMode(SchemaMode.STRICT_ENVELOPE)
                    .channel(ch)
                    .retrySettings(fastRetry)
                    .build()) {
                var sender = strictClient.createSender("orders");
                sender.sendMessages(List.of(ServiceBusMessage.builder(rawBody)
                        .messageId("mid-155")
                        .subject("order.created")
                        .contentType("application/octet-stream")
                        .correlationId("corr-155")
                        .sessionId("sess-155")
                        .partitionKey("pk-155")
                        .replyTo("replies")
                        .to("orders")
                        .applicationProperty("small", "ok")
                        .applicationProperty("big", largeVal)
                        .build()));

                PubsubMessage sent = srv.publishes.get(0).getMessages(0);
                assertEquals("strict", sent.getAttributesOrThrow("_bridge_envelope"));
                assertEquals("ok", sent.getAttributesOrThrow("small"));
                assertFalse(sent.containsAttributes("big"));

                // Receive transparently in both STRICT_ENVELOPE and BILINGUAL_NATIVE modes
                for (SchemaMode mode : List.of(SchemaMode.STRICT_ENVELOPE, SchemaMode.BILINGUAL_NATIVE)) {
                    srv.nextPull.set(ReceivedMessage.newBuilder()
                            .setAckId("ack-s1")
                            .setDeliveryAttempt(2)
                            .setMessage(PubsubMessage.newBuilder()
                                    .setMessageId("ps-s1")
                                    .setData(sent.getData())
                                    .putAttributes("_bridge_envelope", "strict")
                                    .putAttributes("extra", "attr")
                                    .build())
                            .build());
                    try (GcpServiceBusClient rc = GcpServiceBusClient.builder()
                            .projectId("proj-j")
                            .schemaMode(mode)
                            .channel(ch)
                            .retrySettings(fastRetry)
                            .build()) {
                        var got = rc.createReceiver("orders", 60, "sess-155").receiveMessages(1);
                        assertEquals(1, got.size());
                        var rec = got.get(0);
                        assertArrayEquals(rawBody, rec.body());
                        assertEquals("mid-155", rec.messageId());
                        assertEquals("order.created", rec.subject());
                        assertEquals("sess-155", rec.sessionId());
                        assertEquals(largeVal, rec.applicationProperties().get("big"));
                        assertEquals("attr", rec.applicationProperties().get("extra"));
                    }
                }

                // Corrupt envelope fails closed
                srv.nextPull.set(ReceivedMessage.newBuilder()
                        .setAckId("ack-bad")
                        .setMessage(PubsubMessage.newBuilder()
                                .setMessageId("ps-bad")
                                .setData(ByteString.copyFromUtf8("{bad-json"))
                                .putAttributes("_bridge_envelope", "strict")
                                .build())
                        .build());
                assertThrows(
                        ServiceBusBridgeException.InvalidArgumentException.class,
                        () -> strictClient.createReceiver("orders", 60, null).receiveMessages(1));
            }
        } finally {
            if (ch != null) {
                ch.shutdownNow();
            }
        }
    }
}

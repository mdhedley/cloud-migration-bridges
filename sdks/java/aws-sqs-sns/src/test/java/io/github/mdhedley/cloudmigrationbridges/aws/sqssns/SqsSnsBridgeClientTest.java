package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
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
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.BatchEntryIdsNotDistinctException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.BatchRequestTooLongException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.EmptyBatchRequestException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.InvalidParameterValueException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.PurgeQueueInProgressException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.QueueDoesNotExistException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.ReceiptHandleIsInvalidException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.TooManyEntriesInBatchRequestException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.TopicNotFoundException;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.TransientServiceException;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditSanitizer;
import io.github.mdhedley.cloudmigrationbridges.core.AuthMode;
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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class SqsSnsBridgeClientTest {
    private static final Metadata.Key<String> REASON_KEY = Metadata.Key.of(
            AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final MethodDescriptor<PublishRequest, PublishResponse> PUBLISH_METHOD =
            MethodDescriptor.<PublishRequest, PublishResponse>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Publisher/Publish")
                    .setRequestMarshaller(ProtoUtils.marshaller(PublishRequest.getDefaultInstance()))
                    .setResponseMarshaller(ProtoUtils.marshaller(PublishResponse.getDefaultInstance()))
                    .build();

    private static final MethodDescriptor<PullRequest, PullResponse> PULL_METHOD =
            MethodDescriptor.<PullRequest, PullResponse>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Subscriber/Pull")
                    .setRequestMarshaller(ProtoUtils.marshaller(PullRequest.getDefaultInstance()))
                    .setResponseMarshaller(ProtoUtils.marshaller(PullResponse.getDefaultInstance()))
                    .build();

    private static final MethodDescriptor<AcknowledgeRequest, Empty> ACK_METHOD =
            MethodDescriptor.<AcknowledgeRequest, Empty>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Subscriber/Acknowledge")
                    .setRequestMarshaller(ProtoUtils.marshaller(AcknowledgeRequest.getDefaultInstance()))
                    .setResponseMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
                    .build();

    private static final MethodDescriptor<ModifyAckDeadlineRequest, Empty> MOD_ACK_METHOD =
            MethodDescriptor.<ModifyAckDeadlineRequest, Empty>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Subscriber/ModifyAckDeadline")
                    .setRequestMarshaller(ProtoUtils.marshaller(ModifyAckDeadlineRequest.getDefaultInstance()))
                    .setResponseMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
                    .build();

    private static final class FakePubSubServer implements AutoCloseable {
        final List<PublishRequest> publishes = new CopyOnWriteArrayList<>();
        final List<String> reasons = new CopyOnWriteArrayList<>();
        final Queue<ReceivedMessage> pullQueue = new ConcurrentLinkedQueue<>();
        final List<String> ackedIds = new CopyOnWriteArrayList<>();
        final AtomicReference<Status> publishErr = new AtomicReference<>();
        final AtomicReference<Status> pullErr = new AtomicReference<>();
        final Server server;
        final int port;
        int seq = 0;

        FakePubSubServer() throws Exception {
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

            ServerServiceDefinition pubSvc = ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                    .addMethod(PUBLISH_METHOD, ServerCalls.asyncUnaryCall((request, responseObserver) -> {
                        Status err = publishErr.get();
                        if (err != null) {
                            responseObserver.onError(err.asRuntimeException());
                            return;
                        }
                        publishes.add(request);
                        PublishResponse.Builder b = PublishResponse.newBuilder();
                        for (int i = 0; i < request.getMessagesCount(); i++) {
                            b.addMessageIds("java-msg-" + (++seq));
                        }
                        responseObserver.onNext(b.build());
                        responseObserver.onCompleted();
                    }))
                    .build();

            ServerServiceDefinition subSvc = ServerServiceDefinition.builder("google.pubsub.v1.Subscriber")
                    .addMethod(PULL_METHOD, ServerCalls.asyncUnaryCall((request, responseObserver) -> {
                        Status err = pullErr.get();
                        if (err != null) {
                            responseObserver.onError(err.asRuntimeException());
                            return;
                        }
                        PullResponse.Builder b = PullResponse.newBuilder();
                        for (int i = 0; i < request.getMaxMessages(); i++) {
                            ReceivedMessage rm = pullQueue.poll();
                            if (rm == null) break;
                            b.addReceivedMessages(rm);
                        }
                        responseObserver.onNext(b.build());
                        responseObserver.onCompleted();
                    }))
                    .addMethod(ACK_METHOD, ServerCalls.asyncUnaryCall((request, responseObserver) -> {
                        ackedIds.addAll(request.getAckIdsList());
                        responseObserver.onNext(Empty.getDefaultInstance());
                        responseObserver.onCompleted();
                    }))
                    .addMethod(MOD_ACK_METHOD, ServerCalls.asyncUnaryCall((request, responseObserver) -> {
                        responseObserver.onNext(Empty.getDefaultInstance());
                        responseObserver.onCompleted();
                    }))
                    .build();

            this.server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                    .addService(ServerInterceptors.intercept(pubSvc, interceptor))
                    .addService(ServerInterceptors.intercept(subSvc, interceptor))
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
    void offlineGrpcRoundTripAuditStampingOidcRedactionAndZeroSevereLogs() throws Exception {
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
        ManagedChannel ch = null;
        try (FakePubSubServer srv = new FakePubSubServer()) {
            ch = ManagedChannelBuilder.forAddress("127.0.0.1", srv.port)
                    .usePlaintext()
                    .build();
            RetrySettings fastRetry = RetrySettings.newBuilder()
                    .setMaxAttempts(1)
                    .setTotalTimeoutDuration(java.time.Duration.ofMillis(250))
                    .build();
            try (GcpSqsClient base = GcpSqsClient.builder()
                            .projectId("proj-java")
                            .endpointHost("127.0.0.1:" + srv.port, true)
                            .retrySettings(fastRetry)
                            .build();
                    GcpSnsClient snsBase = GcpSnsClient.builder()
                            .projectId("proj-java")
                            .channel(ch)
                            .retrySettings(fastRetry)
                            .build()) {
                assertInstanceOf(TopicAdminClient.class, base.nativeClient());
                assertInstanceOf(SubscriberStub.class, base.nativeSubscriber());
                assertInstanceOf(TopicAdminClient.class, snsBase.nativeClient());

                AuditActor actor = AuditActor.builder()
                        .actor("arn:aws:sts::123456789012:assumed-role/app/s1")
                        .oidcToken("eyJhbGciOiJSUzI1NiJ9.java-secret-jwt")
                        .authMode(AuthMode.FEDERATED_PRINCIPAL)
                        .reason("checkout")
                        .build();

                GcpSqsClient scoped = base.forAuditActor(actor);
                assertNotSame(base, scoped);

                var sendRes = scoped.sendMessage(
                        "http://localhost:8083/000000000000/orders",
                        "{\"id\":\"1\"}",
                        Map.of("event_type", MessageAttributeValue.ofString("order.created")),
                        null,
                        null,
                        0);
                assertEquals(SqsMd5.md5OfMessageBody("{\"id\":\"1\"}"), sendRes.md5OfMessageBody());
                assertFalse(sendRes.md5OfMessageAttributes().isEmpty());

                PubsubMessage published = srv.publishes.get(0).getMessages(0);
                assertEquals(actor.actor(), published.getAttributesMap().get(AuditSanitizer.ATTR_CE_ACTOR_SUBJECT));
                assertFalse(published.getAttributesMap().toString().contains("java-secret-jwt"));
                assertFalse(actor.toString().contains("java-secret-jwt"));
                assertTrue(srv.reasons.stream().anyMatch(r -> r.contains("src=sqs.SendMessage")));

                GcpSnsClient snsScoped = snsBase.forAuditActor(actor);
                assertNotSame(snsBase, snsScoped);
                snsScoped.publish("arn:aws:sns:us-east-1:000000000000:order-events", "hi", null, Map.of(), null);
                assertEquals(
                        actor.actor(),
                        srv.publishes.get(1).getMessages(0).getAttributesMap().get(AuditSanitizer.ATTR_CE_ACTOR_SUBJECT));

                srv.pullQueue.add(ReceivedMessage.newBuilder()
                        .setAckId("ack-j-1")
                        .setDeliveryAttempt(1)
                        .setMessage(PubsubMessage.newBuilder()
                                .setMessageId("pm-1")
                                .setData(ByteString.copyFromUtf8("hello"))
                                .putAttributes("ce-actorsubject", "alice")
                                .putAttributes("googclient_bridge_audit_actor", "alice")
                                .putAttributes("_dlq_source_sub", "sub-1")
                                .build())
                        .build());
                var msgs = scoped.receiveMessage("orders", 1, 30, 0, List.of("All"), List.of("All"));
                assertEquals(1, msgs.size());
                assertTrue(msgs.get(0).messageAttributes().isEmpty());
                assertNull(msgs.get(0).md5OfMessageAttributes());
                assertEquals("alice", msgs.get(0).attributes().get("AWSTraceHeader"));

                scoped.deleteMessage("orders", msgs.get(0).receiptHandle());
                assertEquals(List.of("ack-j-1"), srv.ackedIds);

                srv.publishErr.set(Status.UNAVAILABLE.withDescription("transient down"));
                assertThrows(TransientServiceException.class, () ->
                        scoped.sendMessage("orders", "hi", Map.of(), null, null, 0));
                assertThrows(TransientServiceException.class, () ->
                        snsScoped.publish("order-events", "hi", null, Map.of(), null));

                srv.publishErr.set(Status.NOT_FOUND.withDescription("missing"));
                assertThrows(QueueDoesNotExistException.class, () ->
                        scoped.sendMessage("orders", "hi", Map.of(), null, null, 0));
                assertThrows(TopicNotFoundException.class, () ->
                        snsScoped.publish("order-events", "hi", null, Map.of(), null));
            }
        } finally {
            root.removeHandler(capture);
            if (ch != null) {
                ch.shutdownNow();
            }
        }
        assertTrue(severeLogs.isEmpty(), () -> "Unexpected SEVERE logs: " + severeLogs);
    }

    @Test
    void md5InternalExclusionsLimitsFifoReceiptsAndFilterPolicy() throws Exception {
        for (String key : List.of(
                "_bridge_meta",
                "googclient_bridge_audit_actor",
                "x-bridge-audit-actor",
                "_t.k",
                "_sqs_delay",
                "_dedup_id",
                "_dlq_source_sub",
                "ce-actorsubject")) {
            assertTrue(SqsMd5.isInternalSqsAttribute(key));
        }
        assertFalse(SqsMd5.isInternalSqsAttribute("event_type"));

        Map<String, MessageAttributeValue> onlyInternal = new LinkedHashMap<>();
        onlyInternal.put("_bridge_x", MessageAttributeValue.ofString("1"));
        onlyInternal.put("ce-actorsubject", MessageAttributeValue.ofString("alice"));
        onlyInternal.put("_dlq_source_sub", MessageAttributeValue.ofString("sub"));
        assertEquals("", SqsMd5.md5OfMessageAttributes(onlyInternal));

        ManagedChannel ch = null;
        try (FakePubSubServer srv = new FakePubSubServer()) {
            ch = ManagedChannelBuilder.forAddress("127.0.0.1", srv.port)
                    .usePlaintext()
                    .build();
            try (GcpSqsClient sqs = GcpSqsClient.builder()
                    .projectId("p")
                    .channel(ch)
                    .build()) {
                String maxBody = "a".repeat(GcpSqsClient.MAX_MESSAGE_BYTES);
                sqs.sendMessage("orders", maxBody, Map.of(), null, null, 0);
                assertThrows(InvalidParameterValueException.class, () ->
                        sqs.sendMessage("orders", maxBody + "x", Map.of(), null, null, 0));
                assertThrows(InvalidParameterValueException.class, () ->
                        sqs.sendMessage("orders", "x", Map.of(), "g1", null, 0));
                assertThrows(InvalidParameterValueException.class, () ->
                        sqs.sendMessage("orders.fifo", "x", Map.of(), null, null, 0));

                sqs.sendMessage("orders.fifo", "x", Map.of(), "grp-1", "d-1", 0);
                assertEquals("grp-1", srv.publishes.get(1).getMessages(0).getOrderingKey());

                assertThrows(EmptyBatchRequestException.class, () -> sqs.sendMessageBatch("orders", List.of()));
                List<GcpSqsClient.BatchEntry> eleven = new ArrayList<>();
                for (int i = 0; i < 11; i++) {
                    eleven.add(new GcpSqsClient.BatchEntry(String.valueOf(i), "x", Map.of(), null, null, 0));
                }
                assertThrows(TooManyEntriesInBatchRequestException.class, () -> sqs.sendMessageBatch("orders", eleven));
                assertThrows(BatchEntryIdsNotDistinctException.class, () -> sqs.sendMessageBatch("orders", List.of(
                        new GcpSqsClient.BatchEntry("a", "1", Map.of(), null, null, 0),
                        new GcpSqsClient.BatchEntry("a", "2", Map.of(), null, null, 0))));
                assertThrows(BatchRequestTooLongException.class, () -> sqs.sendMessageBatch("orders", List.of(
                        new GcpSqsClient.BatchEntry("1", "a".repeat(200_000), Map.of(), null, null, 0),
                        new GcpSqsClient.BatchEntry("2", "b".repeat(70_000), Map.of(), null, null, 0))));

                sqs.purgeQueue("purge-test");
                assertThrows(PurgeQueueInProgressException.class, () -> sqs.purgeQueue("purge-test"));
            }
        } finally {
            if (ch != null) {
                ch.shutdownNow();
            }
        }

        ReceiptCodec codec = new ReceiptCodec("secret".getBytes(StandardCharsets.UTF_8));
        String rh = codec.encode(new ReceiptCodec.Payload("orders", "l1", 1234L, "ack-9"));
        assertTrue(rh.startsWith("AQEBv1."));
        assertEquals("ack-9", codec.decode(rh, "orders").ackId());
        String tampered = rh.substring(0, rh.length() - 1) + (rh.endsWith("0") ? "1" : "0");
        assertThrows(ReceiptHandleIsInvalidException.class, () -> codec.decode(tampered, "orders"));
        assertThrows(ReceiptHandleIsInvalidException.class, () -> codec.decode(rh, "other-queue"));

        assertEquals(
                "(attributes.event_type = \"order.created\" OR attributes.event_type = \"order.paid\" OR attributes.\"_t.event_type\" = \"String.Array\")",
                SnsFilterPolicy.compilePubSubFilter(Map.of("event_type", List.of("order.created", "order.paid"))));
        assertTrue(SnsFilterPolicy.matchesFilterPolicy(
                Map.of(
                        "event_type", List.of(Map.of("prefix", "order.")),
                        "amount", List.of(Map.of("numeric", List.of(">=", 10, "<", 100))),
                        "ip", List.of(Map.of("cidr", "10.0.0.0/8"))),
                Map.of(
                        "event_type", MessageAttributeValue.ofString("order.created"),
                        "amount", MessageAttributeValue.ofNumber("42"),
                        "ip", MessageAttributeValue.ofString("10.1.2.3")),
                "",
                "MessageAttributes"));

        // Non-object / null JSON policy & body guards (New Blocking C)
        assertFalse(SnsFilterPolicy.matchesFilterPolicy(
                "null", Map.of("a", MessageAttributeValue.ofString("1")), "", "MessageAttributes"));
        assertFalse(SnsFilterPolicy.matchesFilterPolicy(
                "[1]", Map.of("a", MessageAttributeValue.ofString("1")), "", "MessageAttributes"));
        assertFalse(SnsFilterPolicy.matchesFilterPolicy(
                Map.of("a", List.of("1")), null, "null", "MessageBody"));
        assertFalse(SnsFilterPolicy.matchesFilterPolicy(
                Map.of("a", List.of("1")), null, "[1]", "MessageBody"));
        assertFalse(SnsFilterPolicy.matchesFilterPolicy(
                Map.of("a", List.of(Map.of("exists", "yes"))), Map.of(), "", "MessageAttributes"));
        assertEquals("", SnsFilterPolicy.compilePubSubFilter("null"));
        assertEquals("", SnsFilterPolicy.compilePubSubFilter("[1]"));
    }
}

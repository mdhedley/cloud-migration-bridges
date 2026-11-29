package dev.gcpbridges.azure.eventhubs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.cloud.pubsub.v1.stub.SubscriberStub;
import com.google.protobuf.Empty;
import com.google.pubsub.v1.AcknowledgeRequest;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import com.google.pubsub.v1.SeekRequest;
import com.google.pubsub.v1.SeekResponse;
import dev.gcpbridges.azure.eventhubs.EventHubsBridgeException.MessageSizeExceededException;
import dev.gcpbridges.azure.eventhubs.EventHubsBridgeException.MessagingEntityAlreadyExistsException;
import dev.gcpbridges.azure.eventhubs.EventHubsBridgeException.MessagingEntityNotFoundException;
import dev.gcpbridges.azure.eventhubs.EventHubsBridgeException.ServiceBusyException;
import dev.gcpbridges.azure.eventhubs.EventHubsBridgeException.ServiceTimeoutException;
import dev.gcpbridges.azure.eventhubs.GcpEventHubsClient.EventDataBatch;
import dev.gcpbridges.azure.eventhubs.GcpEventHubsClient.EventHubConsumerClient;
import dev.gcpbridges.azure.eventhubs.GcpEventHubsClient.EventHubProducerClient;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditSanitizer;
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
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

final class EventHubsBridgeClientTest {
    private static final Metadata.Key<String> REQUEST_REASON_KEY =
            Metadata.Key.of(AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final class FakePubSubServer implements AutoCloseable {
        final List<PublishRequest> publishes = new CopyOnWriteArrayList<>();
        final List<SeekRequest> seeks = new CopyOnWriteArrayList<>();
        final List<AcknowledgeRequest> acks = new CopyOnWriteArrayList<>();
        final List<String> capturedReasons = new CopyOnWriteArrayList<>();
        final AtomicInteger idSeq = new AtomicInteger();
        final Server server;
        final int port;

        FakePubSubServer() throws IOException {
            MethodDescriptor<PublishRequest, PublishResponse> publishMethod =
                    MethodDescriptor.<PublishRequest, PublishResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Publisher/Publish")
                            .setRequestMarshaller(ProtoUtils.marshaller(PublishRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(PublishResponse.getDefaultInstance()))
                            .build();
            MethodDescriptor<SeekRequest, SeekResponse> seekMethod =
                    MethodDescriptor.<SeekRequest, SeekResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Subscriber/Seek")
                            .setRequestMarshaller(ProtoUtils.marshaller(SeekRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(SeekResponse.getDefaultInstance()))
                            .build();
            MethodDescriptor<PullRequest, PullResponse> pullMethod =
                    MethodDescriptor.<PullRequest, PullResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Subscriber/Pull")
                            .setRequestMarshaller(ProtoUtils.marshaller(PullRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(PullResponse.getDefaultInstance()))
                            .build();
            MethodDescriptor<AcknowledgeRequest, Empty> ackMethod =
                    MethodDescriptor.<AcknowledgeRequest, Empty>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Subscriber/Acknowledge")
                            .setRequestMarshaller(ProtoUtils.marshaller(AcknowledgeRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(Empty.getDefaultInstance()))
                            .build();

            ServerInterceptor interceptor = new ServerInterceptor() {
                @Override
                public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                        ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
                    String r = headers.get(REQUEST_REASON_KEY);
                    if (r != null) {
                        capturedReasons.add(r);
                    }
                    return next.startCall(call, headers);
                }
            };

            ServerServiceDefinition pubSvc = ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                    .addMethod(
                            publishMethod,
                            ServerCalls.asyncUnaryCall((req, obs) -> {
                                publishes.add(req);
                                PublishResponse.Builder resp = PublishResponse.newBuilder();
                                for (int i = 0; i < req.getMessagesCount(); i++) {
                                    resp.addMessageIds("msg-" + idSeq.incrementAndGet());
                                }
                                obs.onNext(resp.build());
                                obs.onCompleted();
                            }))
                    .build();

            ServerServiceDefinition subSvc = ServerServiceDefinition.builder("google.pubsub.v1.Subscriber")
                    .addMethod(
                            seekMethod,
                            ServerCalls.asyncUnaryCall((req, obs) -> {
                                seeks.add(req);
                                obs.onNext(SeekResponse.getDefaultInstance());
                                obs.onCompleted();
                            }))
                    .addMethod(
                            pullMethod,
                            ServerCalls.asyncUnaryCall((req, obs) -> {
                                PullResponse.Builder resp = PullResponse.newBuilder();
                                int idx = 0;
                                for (PublishRequest pr : publishes) {
                                    for (PubsubMessage m : pr.getMessagesList()) {
                                        idx++;
                                        resp.addReceivedMessages(ReceivedMessage.newBuilder()
                                                .setAckId("ack-" + idx)
                                                .setMessage(m.toBuilder().setMessageId("mid-" + idx).build())
                                                .build());
                                    }
                                }
                                obs.onNext(resp.build());
                                obs.onCompleted();
                            }))
                    .addMethod(
                            ackMethod,
                            ServerCalls.asyncUnaryCall((req, obs) -> {
                                acks.add(req);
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
        GcpEventHubsClient eh = GcpEventHubsClient.builder().build();
        try {
            assertInstanceOf(TopicAdminClient.class, eh.nativeClient());
            assertInstanceOf(SubscriberStub.class, eh.nativeSubscriber());
        } finally {
            eh.close();
            eh.close();
            root.removeHandler(capture);
        }
        assertTrue(severeLogs.isEmpty(), () -> "Unexpected SEVERE logs: " + severeLogs);
    }

    @Test
    void producerConsumerRoundTripAuditSeekAndCheckpoint() throws Exception {
        try (FakePubSubServer fake = new FakePubSubServer()) {
            ManagedChannel ch = ManagedChannelBuilder.forAddress("127.0.0.1", fake.port)
                    .usePlaintext()
                    .build();
            try (GcpEventHubsClient base = GcpEventHubsClient.builder()
                    .projectId("proj-java-eh")
                    .channel(ch)
                    .build()) {
                GcpEventHubsClient scoped = base.forAuditActor(AuditActor.of("eh-java@corp.com"));
                try (EventHubProducerClient producer = scoped.createProducerClient("telemetry");
                        EventHubConsumerClient consumer = scoped.createConsumerClient("telemetry", "$Default")) {
                    assertEquals(List.of("0", "1", "2", "3"), producer.getPartitionIds());
                    assertEquals(
                            "projects/proj-java-eh/subscriptions/eh-telemetry-cg-default-p0",
                            scoped.subscriptionName("telemetry", "$Default", "0"));
                    assertEquals(
                            "projects/proj-java-eh/subscriptions/eh-telemetry-cg-custom-p2",
                            scoped.subscriptionName("telemetry", "$Custom", "2"));

                    EventDataBatch batch = producer.createBatch(null, "sensor-1", 1_048_576);
                    assertTrue(batch.tryAdd(EventData.builder()
                            .body("{\"temp\":71.5}")
                            .messageId("m-1")
                            .contentType("application/json")
                            .correlationId("c-1")
                            .property("site", "aus")
                            .build()));
                    assertFalse(batch.tryAdd(new EventData(new byte[GcpEventHubsClient.DEFAULT_MAX_BATCH_BYTES])));

                    List<String> ids = producer.send(batch);
                    assertEquals(List.of("msg-1"), ids);
                    assertEquals(1, fake.publishes.size());

                    PubsubMessage sent = fake.publishes.get(0).getMessages(0);
                    String assignedPart = sent.getAttributesOrThrow("_eh_part");
                    assertEquals("sensor-1", sent.getOrderingKey());
                    assertEquals("aus", sent.getAttributesOrThrow("site"));
                    assertFalse(sent.getAttributesMap().containsKey("_eh_prop_site"));
                    assertEquals("m-1", sent.getAttributesOrThrow("ce-id"));
                    assertEquals("eh-java@corp.com", sent.getAttributesOrThrow(AuditSanitizer.ATTR_CE_ACTOR_SUBJECT));
                    assertFalse(fake.capturedReasons.isEmpty());
                    assertTrue(fake.capturedReasons.stream().anyMatch(r -> r.contains("eh-java@corp.com")));

                    List<ReceivedEvent> rx = consumer.receiveFromPartition(
                            assignedPart, 10, EventPosition.earliest());
                    assertEquals(1, rx.size());
                    assertEquals("{\"temp\":71.5}", rx.get(0).bodyAsString());
                    assertEquals("aus", rx.get(0).properties().get("site"));
                    assertEquals("m-1", rx.get(0).messageId());
                    assertEquals("c-1", rx.get(0).correlationId());
                    assertEquals("application/json", rx.get(0).contentType());
                    assertEquals(1, fake.seeks.size());

                    // Verify server-side Seek for SequenceNumber and Offset: ((seq >> 19) + 1577836800000L) - 1L
                    long futureMs = System.currentTimeMillis() + 60_000L;
                    long testSeq = ((futureMs - 1_577_836_800_000L) << 19) | 7L;
                    long expectedMs = ((testSeq >> 19) + 1_577_836_800_000L) - 1L;
                    consumer.receiveFromPartition(assignedPart, 10, EventPosition.fromSequenceNumber(testSeq, false));
                    consumer.receiveFromPartition(assignedPart, 10, EventPosition.fromOffset(Long.toString(testSeq), false));
                    assertEquals(3, fake.seeks.size());
                    for (int si = 1; si <= 2; si++) {
                        com.google.protobuf.Timestamp seekTs = fake.seeks.get(si).getTime();
                        long gotMs = seekTs.getSeconds() * 1000L + seekTs.getNanos() / 1_000_000L;
                        assertEquals(expectedMs, gotMs);
                    }

                    // Verify legacy _eh_prop_ / _eh_mid / _eh_seq decode parity
                    fake.publishes.add(PublishRequest.newBuilder()
                            .setTopic(scoped.topicName("telemetry"))
                            .addMessages(PubsubMessage.newBuilder()
                                    .setData(com.google.protobuf.ByteString.copyFromUtf8("legacy"))
                                    .putAttributes("_eh_part", assignedPart)
                                    .putAttributes("_eh_seq", Long.toString(testSeq + 10L))
                                    .putAttributes("_eh_mid", "legacy-mid")
                                    .putAttributes("_eh_prop_region", "us-central")
                                    .build())
                            .build());
                    List<ReceivedEvent> legacyRx = consumer.receiveFromPartition(
                            assignedPart, 10, EventPosition.fromSequenceNumber(testSeq, false));
                    assertEquals(1, legacyRx.size());
                    assertEquals("legacy-mid", legacyRx.get(0).messageId());
                    assertEquals("us-central", legacyRx.get(0).properties().get("region"));
                    assertEquals(testSeq + 10L, legacyRx.get(0).sequenceNumber());

                    consumer.updateCheckpoint(rx.get(0));
                    assertEquals(1, fake.acks.size());
                    assertEquals(List.of("ack-1"), fake.acks.get(0).getAckIdsList());
                }
            } finally {
                ch.shutdownNow();
            }
        }
    }

    @Test
    void oversizeAndExceptionMapping() {
        try (GcpEventHubsClient eh = GcpEventHubsClient.builder().build()) {
            assertThrows(
                    MessageSizeExceededException.class,
                    () -> eh.send(
                            "telemetry",
                            List.of(new EventData(new byte[GcpEventHubsClient.DEFAULT_MAX_BATCH_BYTES + 1])),
                            "0",
                            null));
        }

        assertInstanceOf(
                MessagingEntityNotFoundException.class,
                EventHubsBridgeException.mapGcpException(new StatusRuntimeException(Status.NOT_FOUND)));
        assertInstanceOf(
                MessagingEntityAlreadyExistsException.class,
                EventHubsBridgeException.mapGcpException(new StatusRuntimeException(Status.ALREADY_EXISTS)));
        assertInstanceOf(
                ServiceBusyException.class,
                EventHubsBridgeException.mapGcpException(new StatusRuntimeException(Status.UNAVAILABLE)));
        assertInstanceOf(
                ServiceTimeoutException.class,
                EventHubsBridgeException.mapGcpException(new StatusRuntimeException(Status.DEADLINE_EXCEEDED)));
        assertEquals(
                "hello",
                new EventData("hello".getBytes(StandardCharsets.UTF_8)).bodyAsString());
    }
}

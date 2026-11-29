package dev.gcpbridges.aws.kinesis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.gax.retrying.RetrySettings;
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
import dev.gcpbridges.aws.kinesis.KinesisBridgeException.InvalidArgumentException;
import dev.gcpbridges.aws.kinesis.KinesisBridgeException.TransientServiceException;
import dev.gcpbridges.aws.kinesis.KinesisBridgeException.ValidationException;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditSanitizer;
import dev.gcpbridges.core.AuthMode;
import dev.gcpbridges.core.SchemaMode;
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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class GcpKinesisClientTest {
    private static final Metadata.Key<String> REASON_KEY = Metadata.Key.of(
            AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final class FakePubSubServer implements AutoCloseable {
        final Server server;
        final int port;
        final List<PublishRequest> publishes = new CopyOnWriteArrayList<>();
        final List<String> acked = new CopyOnWriteArrayList<>();
        final List<String> reasons = new CopyOnWriteArrayList<>();
        final AtomicReference<Status> publishErr = new AtomicReference<>();

        FakePubSubServer() throws Exception {
            MethodDescriptor<PublishRequest, PublishResponse> pubMethod =
                    MethodDescriptor.<PublishRequest, PublishResponse>newBuilder()
                            .setType(MethodDescriptor.MethodType.UNARY)
                            .setFullMethodName("google.pubsub.v1.Publisher/Publish")
                            .setRequestMarshaller(ProtoUtils.marshaller(PublishRequest.getDefaultInstance()))
                            .setResponseMarshaller(ProtoUtils.marshaller(PublishResponse.getDefaultInstance()))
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
            MethodDescriptor<ModifyAckDeadlineRequest, Empty> modAckMethod =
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

            ServerServiceDefinition pubSvc = ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                    .addMethod(pubMethod, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = publishErr.get();
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        publishes.add(req);
                        obs.onNext(PublishResponse.newBuilder().addMessageIds("j-1").build());
                        obs.onCompleted();
                    }))
                    .build();

            ServerServiceDefinition subSvc = ServerServiceDefinition.builder("google.pubsub.v1.Subscriber")
                    .addMethod(pullMethod, ServerCalls.asyncUnaryCall((req, obs) -> {
                        PullResponse.Builder pr = PullResponse.newBuilder();
                        int idx = 0;
                        for (PublishRequest p : publishes) {
                            for (PubsubMessage m : p.getMessagesList()) {
                                idx++;
                                pr.addReceivedMessages(ReceivedMessage.newBuilder()
                                        .setAckId("ack-j-" + idx)
                                        .setMessage(m)
                                        .build());
                            }
                        }
                        obs.onNext(pr.build());
                        obs.onCompleted();
                    }))
                    .addMethod(ackMethod, ServerCalls.asyncUnaryCall((req, obs) -> {
                        acked.addAll(req.getAckIdsList());
                        obs.onNext(Empty.getDefaultInstance());
                        obs.onCompleted();
                    }))
                    .addMethod(modAckMethod, ServerCalls.asyncUnaryCall((req, obs) -> {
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
            server.shutdownNow();
            try {
                server.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Test
    void offlineConstructorEmitsZeroSevereLogs() {
        Logger root = Logger.getLogger("");
        List<LogRecord> severe = new CopyOnWriteArrayList<>();
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severe.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        root.addHandler(capture);
        GcpKinesisClient client = GcpKinesisClient.builder().projectId("offline-proj").build();
        try {
            GcpKinesisClient.StreamDescriptionSummary summary = client.describeStreamSummary("e2e-stream");
            assertEquals("e2e-stream", summary.streamName());
            assertTrue(summary.streamArn().contains("e2e-stream"));
        } finally {
            client.close();
            client.close(); // idempotent double close
            root.removeHandler(capture);
        }
        assertEquals(0, severe.size(), "Expected 0 SEVERE JUL logs in offline construction");
    }

    @Test
    void kplDeaggregationAckOnAdvanceAuditAndErrors() throws Exception {
        try (FakePubSubServer srv = new FakePubSubServer()) {
            ManagedChannel ch = ManagedChannelBuilder.forAddress("127.0.0.1", srv.port)
                    .usePlaintext()
                    .build();
            try (GcpKinesisClient base = GcpKinesisClient.builder()
                    .projectId("proj-java")
                    .channel(ch)
                    .retrySettings(RetrySettings.newBuilder().setMaxAttempts(1).build())
                    .build()) {
                assertTrue(base.nativeClient() != null);
                assertTrue(base.nativeSubscriber() != null);

                GcpKinesisClient scoped = base.forAuditActor(
                        AuditActor.builder().actor("alice@corp.com").authMode(AuthMode.FEDERATED_PRINCIPAL).build());
                assertNotSame(base, scoped);

                byte[] kpl = KplCodec.encode(List.of(
                        new KplCodec.PlainEntry("pk-j", "one".getBytes(StandardCharsets.UTF_8)),
                        new KplCodec.PlainEntry("pk-j", "two".getBytes(StandardCharsets.UTF_8))));
                GcpKinesisClient.PutRecordResult putRes = scoped.putRecord("e2e-stream", "pk-j", kpl);
                assertTrue(putRes.shardId().startsWith("shardId-"));
                assertEquals(56, putRes.sequenceNumber().length());
                assertEquals(2, srv.publishes.size());
                assertTrue(srv.reasons.stream().anyMatch(r -> r.contains("alice@corp.com")));
                assertEquals(
                        "alice@corp.com",
                        srv.publishes.get(0).getMessages(0).getAttributesOrDefault("ce-actorsubject", ""));

                String it = scoped.getShardIterator(
                        "e2e-stream", putRes.shardId(), "AT_SEQUENCE_NUMBER", putRes.sequenceNumber(), null);
                GcpKinesisClient.GetRecordsResult gr1 = scoped.getRecords(it, 10);
                assertEquals(2, gr1.records().size());

                scoped.getRecords(gr1.nextShardIterator(), 10);
                assertEquals(List.of("ack-j-1", "ack-j-2"), srv.acked);

                List<GcpKinesisClient.SubscribeToShardEvent> efo = scoped.subscribeToShard(
                        "arn:aws:kinesis:us-east-1:000000000000:stream/e2e-stream/consumer/default-efo:1",
                        putRes.shardId(),
                        "TRIM_HORIZON",
                        null,
                        null,
                        1);
                assertEquals(1, efo.size());

                assertThrows(ValidationException.class, () -> base.putRecord("e2e-stream", "", new byte[] {1}));
                assertThrows(InvalidArgumentException.class, () -> base.getRecords("tampered", 10));

                srv.publishErr.set(Status.UNAVAILABLE.withDescription("backend down"));
                TransientServiceException tse = assertThrows(
                        TransientServiceException.class,
                        () -> base.putRecord("e2e-stream", "pk-j", "x".getBytes(StandardCharsets.UTF_8)));
                assertEquals(503, tse.statusCode());

                // STRICT_ENVELOPE preserves KPL blob intact
                try (GcpKinesisClient strict = GcpKinesisClient.builder()
                        .projectId("proj-java")
                        .channel(ch)
                        .schemaMode(SchemaMode.STRICT_ENVELOPE)
                        .build()) {
                    srv.publishErr.set(null);
                    int before = srv.publishes.size();
                    strict.putRecord("e2e-stream", "pk-s", kpl);
                    assertEquals(before + 1, srv.publishes.size());
                    assertEquals(
                            ByteString.copyFrom(kpl),
                            srv.publishes.get(before).getMessages(0).getData());
                }
            } finally {
                ch.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }
}

package dev.gcpbridges.aws.eventbridge;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.pubsub.v1.TopicAdminClient;
import com.google.pubsub.v1.GetTopicRequest;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.Topic;
import dev.gcpbridges.aws.eventbridge.EventBridgeBridgeException.InvalidEventPatternException;
import dev.gcpbridges.aws.eventbridge.EventBridgeBridgeException.ResourceNotFoundException;
import dev.gcpbridges.aws.eventbridge.EventBridgeBridgeException.TransientServiceException;
import dev.gcpbridges.aws.eventbridge.EventBridgeBridgeException.ValidationException;
import dev.gcpbridges.aws.eventbridge.GcpEventBridgeClient.PutEventsRequestEntry;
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class GcpEventBridgeClientTest {
    private static final Metadata.Key<String> REASON_KEY = Metadata.Key.of(
            AuditSanitizer.METADATA_REQUEST_REASON, Metadata.ASCII_STRING_MARSHALLER);

    private static final MethodDescriptor<PublishRequest, PublishResponse> PUBLISH_METHOD =
            MethodDescriptor.<PublishRequest, PublishResponse>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Publisher/Publish")
                    .setRequestMarshaller(ProtoUtils.marshaller(PublishRequest.getDefaultInstance()))
                    .setResponseMarshaller(ProtoUtils.marshaller(PublishResponse.getDefaultInstance()))
                    .build();

    private static final MethodDescriptor<GetTopicRequest, Topic> GET_TOPIC_METHOD =
            MethodDescriptor.<GetTopicRequest, Topic>newBuilder()
                    .setType(MethodDescriptor.MethodType.UNARY)
                    .setFullMethodName("google.pubsub.v1.Publisher/GetTopic")
                    .setRequestMarshaller(ProtoUtils.marshaller(GetTopicRequest.getDefaultInstance()))
                    .setResponseMarshaller(ProtoUtils.marshaller(Topic.getDefaultInstance()))
                    .build();

    private static final class FakePubSubServer implements AutoCloseable {
        final List<PublishRequest> publishes = new CopyOnWriteArrayList<>();
        final List<String> reasons = new CopyOnWriteArrayList<>();
        final AtomicReference<Status> nextErr = new AtomicReference<>();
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

            ServerServiceDefinition svc = ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                    .addMethod(PUBLISH_METHOD, ServerCalls.asyncUnaryCall((req, obs) -> {
                        Status err = nextErr.get();
                        if (err != null) {
                            obs.onError(err.asRuntimeException());
                            return;
                        }
                        publishes.add(req);
                        obs.onNext(PublishResponse.newBuilder().addMessageIds("java-eb-" + (++seq)).build());
                        obs.onCompleted();
                    }))
                    .addMethod(GET_TOPIC_METHOD, ServerCalls.asyncUnaryCall((req, obs) -> {
                        if (req.getTopic().endsWith("/eb-default")) {
                            obs.onNext(Topic.newBuilder().setName(req.getTopic()).build());
                            obs.onCompleted();
                            return;
                        }
                        obs.onError(Status.NOT_FOUND.withDescription("missing bus").asRuntimeException());
                    }))
                    .build();

            this.server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                    .addService(ServerInterceptors.intercept(svc, interceptor))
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
    void grpcRoundTripAuditPropagationAndZeroSevereLogs() throws Exception {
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

        try (FakePubSubServer srv = new FakePubSubServer()) {
            RetrySettings fastRetry = RetrySettings.newBuilder()
                    .setMaxAttempts(1)
                    .setTotalTimeoutDuration(java.time.Duration.ofMillis(2000))
                    .build();
            try (GcpEventBridgeClient base = GcpEventBridgeClient.builder()
                    .projectId("proj-java")
                    .endpointHost("127.0.0.1:" + srv.port, true)
                    .retrySettings(fastRetry)
                    .build()) {
                assertInstanceOf(TopicAdminClient.class, base.nativeClient());

                AuditActor actor = AuditActor.builder()
                        .actor("arn:aws:sts::123456789012:assumed-role/app/eb")
                        .oidcToken("eyJhbGciOiJSUzI1NiJ9.java-eb-secret")
                        .authMode(AuthMode.FEDERATED_PRINCIPAL)
                        .reason("checkout")
                        .build();

                GcpEventBridgeClient scoped = base.forAuditActor(actor);
                assertNotSame(base, scoped);

                var res = scoped.putEvents(List.of(
                        new PutEventsRequestEntry(
                                Instant.ofEpochSecond(1764266400),
                                "com.acme.checkout",
                                List.of("arn:aws:s3:::orders"),
                                "Order Completed",
                                "{\"orderId\":\"ord-1\"}",
                                "default",
                                "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7;Parent=53995c3f42cd8ad8;Sampled=1")));
                assertEquals(0, res.failedEntryCount());
                assertEquals(1, res.entries().size());
                assertEquals("java-eb-1", res.entries().get(0).eventId());

                PubsubMessage published = srv.publishes.get(0).getMessages(0);
                assertEquals(actor.actor(), published.getAttributesMap().get(AuditSanitizer.ATTR_CE_ACTOR_SUBJECT));
                assertEquals("eb.com.acme.checkout.Order_Completed", published.getAttributesMap().get("ce-type"));
                assertEquals("Order Completed", published.getAttributesMap().get("ebdetailtype"));
                assertTrue(published.getAttributesMap().get("traceparent").contains("67475e2012a4b8c9d0e1f2a3b4c5d6e7"));
                assertFalse(published.getAttributesMap().toString().contains("java-eb-secret"));
                assertFalse(actor.toString().contains("java-eb-secret"));
                assertTrue(srv.reasons.stream().anyMatch(r -> r.contains("src=events.PutEvents")));

                assertEquals("default", scoped.describeEventBus("default").name());
                assertThrows(ResourceNotFoundException.class, () -> scoped.describeEventBus("missing-bus"));

                srv.nextErr.set(Status.UNAVAILABLE.withDescription("transient"));
                assertThrows(TransientServiceException.class, () ->
                        scoped.putEvents(List.of(PutEventsRequestEntry.of("s", "t", "{\"k\":1}"))));
            }
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severeLogs.isEmpty(), () -> "Unexpected SEVERE logs: " + severeLogs);
    }

    @Test
    void limitsPartialFailureStrictEnvelopeAndPatternMatcher() throws Exception {
        try (FakePubSubServer srv = new FakePubSubServer();
                GcpEventBridgeClient client = GcpEventBridgeClient.builder()
                        .projectId("proj-java")
                        .endpointHost("127.0.0.1:" + srv.port, true)
                        .schemaMode(SchemaMode.STRICT_ENVELOPE)
                        .build()) {
            var base = new PutEventsRequestEntry(
                    Instant.ofEpochSecond(1764266400),
                    "com.acme.limit",
                    List.of("arn:aws:s3:::b"),
                    "SizeBoundary",
                    "{\"p\":\"\"}",
                    "default",
                    "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7");
            int pad = GcpEventBridgeClient.MAX_PUT_EVENTS_BYTES - GcpEventBridgeClient.entryByteSize(base);
            var exactOk = new PutEventsRequestEntry(
                    base.time(),
                    base.source(),
                    base.resources(),
                    base.detailType(),
                    "{\"p\":\"" + "A".repeat(pad) + "\"}",
                    "default",
                    base.traceHeader());
            assertEquals(262_144, GcpEventBridgeClient.entryByteSize(exactOk));
            var okOut = client.putEvents(List.of(exactOk));
            assertEquals(0, okOut.failedEntryCount());
            assertTrue(srv.publishes.get(0).getMessages(0).getData().toStringUtf8().contains("\"version\":\"0\""));

            var over = new PutEventsRequestEntry(
                    base.time(),
                    base.source(),
                    base.resources(),
                    base.detailType(),
                    "{\"p\":\"" + "A".repeat(pad + 1) + "\"}",
                    "default",
                    base.traceHeader());
            assertThrows(ValidationException.class, () -> client.putEvents(List.of(over)));
            assertThrows(ValidationException.class, () -> client.putEvents(List.of()));

            List<PutEventsRequestEntry> eleven = new ArrayList<>();
            for (int i = 0; i < 11; i++) {
                eleven.add(PutEventsRequestEntry.of("s", "t", "{}"));
            }
            assertThrows(ValidationException.class, () -> client.putEvents(eleven));

            var partial = client.putEvents(List.of(
                    PutEventsRequestEntry.of("com.acme.ok", "Good", "{\"ok\":true}"),
                    PutEventsRequestEntry.of("com.acme.bad", "Bad", "NOT_JSON"),
                    PutEventsRequestEntry.of("", "MissingSource", "{\"x\":1}"),
                    PutEventsRequestEntry.of("com.acme.trailing", "Trailing", "{\"a\":1} trailing")));
            assertEquals(3, partial.failedEntryCount());
            assertNull(partial.entries().get(0).errorCode());
            assertEquals("MalformedDetail", partial.entries().get(1).errorCode());
            assertEquals("InvalidArgument", partial.entries().get(2).errorCode());
            assertEquals("MalformedDetail", partial.entries().get(3).errorCode());

            assertTrue(client.testEventPattern(
                    "{\"$or\":[{\"detail\":{\"amount\":[{\"numeric\":[\">=\",10,\"<\",50]}],\"ip\":[{\"cidr\":\"10.0.0.0/8\"}],\"env\":[{\"anything-but\":[\"dev\"]}]}},{\"detail\":{\"vip\":[true]}}]}",
                    "{\"detail\":{\"amount\":25,\"ip\":\"10.1.2.3\",\"env\":\"prod\"}}"));
            assertFalse(client.testEventPattern(
                    "{\"detail\":{\"coupon\":[{\"exists\":false}]}}",
                    "{\"detail\":{\"coupon\":\"SAVE\"}}"));

            assertThrows(InvalidEventPatternException.class, () -> client.testEventPattern("{bad", "{}"));
            assertThrows(InvalidEventPatternException.class, () ->
                    client.testEventPattern("{\"detail\":{\"x\":[{\"bogus-op\":1}]}}", "{\"detail\":{\"x\":1}}"));
            assertThrows(InvalidEventPatternException.class, () ->
                    client.testEventPattern("{\"detail\":{\"x\":[{\"numeric\":[\"==\",\"bad\"]}]}}", "{\"detail\":{\"x\":1}}"));
            assertThrows(InvalidEventPatternException.class, () ->
                    client.testEventPattern("{\"detail\":{\"x\":[1]}} trailing", "{\"detail\":{\"x\":1}}"));
            assertThrows(ValidationException.class, () ->
                    client.testEventPattern("{\"detail\":{\"x\":[1]}}", "{\"detail\":{\"x\":1}} trailing"));
        }
    }

    @Test
    void ipv4MappedIpv6CidrAndUnicodeCaseFolding() {
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
                "{\"detail\":{\"ip\":\"::ffff:192.0.2.1\"}}"));
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
                "{\"detail\":{\"ip\":\"::ffff:c000:0201\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
                "{\"detail\":{\"ip\":\"::ffff:192.0.3.1\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
                "{\"detail\":{\"ip\":\"192.0.2.1\"}}"));

        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:0:0/96\"}]}}",
                "{\"detail\":{\"ip\":\"::ffff:192.0.2.1\"}}"));
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:0:0/96\"}]}}",
                "{\"detail\":{\"ip\":\"::ffff:c000:0201\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:0:0/96\"}]}}",
                "{\"detail\":{\"ip\":\"192.0.2.1\"}}"));

        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}}",
                "{\"detail\":{\"ip\":\"::ffff:10.1.2.3\"}}"));

        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::/0\"}]}}",
                "{\"detail\":{\"ip\":\"2001:db8::1\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"::/0\"}]}}",
                "{\"detail\":{\"ip\":\"10.0.0.1\"}}"));

        for (String badCidr : List.of(
                "::ffff:192.0.2.0/129",
                ":::/64",
                "1::2::3/64",
                "1:2:3:4:5:6:7::8/64",
                "fe80::1%eth0/64",
                "localhost/32",
                "10.0.0.0/08",
                "10.0.0.0/00",
                "192.0.2.1",
                "192.0.2.0/+24",
                "010.0.0.0/8",
                "12345/32",
                "10.1/16",
                "192.0.2.0/255.255.255.0")) {
            assertThrows(InvalidEventPatternException.class, () ->
                    EventPatternMatcher.validate("{\"detail\":{\"ip\":[{\"cidr\":\"" + badCidr + "\"}]}}"),
                    () -> "Expected InvalidEventPatternException for CIDR: " + badCidr);
        }

        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"fe80::/64\"}]}}",
                "{\"detail\":{\"ip\":\"fe80::1%eth0\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}}",
                "{\"detail\":{\"ip\":\"010.0.0.1\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}}",
                "{\"detail\":{\"ip\":\"10.1\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"ip\":[{\"cidr\":\"0.0.0.0/8\"}]}}",
                "{\"detail\":{\"ip\":\"12345\"}}"));

        // Kelvin sign U+212A <-> 'k' case-folding sanity
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"v\":[{\"prefix\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
                "{\"detail\":{\"v\":\"k12\"}}"));
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"v\":[{\"prefix\":{\"equals-ignore-case\":\"k\"}}]}}",
                "{\"detail\":{\"v\":\"\\u212A12\"}}"));
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"v\":[{\"suffix\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
                "{\"detail\":{\"v\":\"12k\"}}"));
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"v\":[{\"suffix\":{\"equals-ignore-case\":\"k\"}}]}}",
                "{\"detail\":{\"v\":\"12\\u212A\"}}"));
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"v\":[{\"equals-ignore-case\":\"\\u212A\"}]}}",
                "{\"detail\":{\"v\":\"k\"}}"));
        assertFalse(EventPatternMatcher.matches(
                "{\"detail\":{\"v\":[{\"anything-but\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
                "{\"detail\":{\"v\":\"k\"}}"));
        assertTrue(EventPatternMatcher.matches(
                "{\"detail\":{\"v\":[{\"anything-but\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
                "{\"detail\":{\"v\":\"x\"}}"));

        assertThrows(InvalidEventPatternException.class, () ->
                EventPatternMatcher.validate("{\"a\":[{\"numeric\":[\"=\",1e309]}]}"));
        assertThrows(InvalidEventPatternException.class, () ->
                EventPatternMatcher.validate("{\"a\":[{\"numeric\":[\">=\",0,\"<=\",1e309]}]}"));
    }
}

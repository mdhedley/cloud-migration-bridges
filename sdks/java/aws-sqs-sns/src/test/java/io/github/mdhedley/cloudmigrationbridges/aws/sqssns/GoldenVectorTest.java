package io.github.mdhedley.cloudmigrationbridges.aws.sqssns;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.retrying.RetrySettings;
import com.google.protobuf.ByteString;
import com.google.pubsub.v1.PublishRequest;
import com.google.pubsub.v1.PublishResponse;
import com.google.pubsub.v1.PubsubMessage;
import com.google.pubsub.v1.PullRequest;
import com.google.pubsub.v1.PullResponse;
import com.google.pubsub.v1.ReceivedMessage;
import io.github.mdhedley.cloudmigrationbridges.aws.sqssns.SqsSnsBridgeException.ReceiptHandleIsInvalidException;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

final class GoldenVectorTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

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

    private static JsonNode loadVectors() throws IOException {
        Path cur = Path.of("").toAbsolutePath();
        for (int i = 0; i < 10; i++) {
            Path candidate = cur.resolve("conformance/vectors/tier-a/aws-sqs-sns.golden.json");
            if (Files.isRegularFile(candidate)) {
                return MAPPER.readTree(candidate.toFile());
            }
            cur = cur.getParent();
            if (cur == null) {
                break;
            }
        }
        throw new IOException("aws-sqs-sns.golden.json not found");
    }

    private static Map<String, MessageAttributeValue> toSdkAttrs(JsonNode attrsNode) {
        Map<String, MessageAttributeValue> out = new LinkedHashMap<>();
        attrsNode.fields().forEachRemaining(e -> {
            JsonNode v = e.getValue();
            String dt = v.get("DataType").asText();
            if (v.has("StringValue")) {
                out.put(e.getKey(), new MessageAttributeValue(dt, v.get("StringValue").asText(), null));
            } else if (v.has("BinaryValueBase64")) {
                out.put(e.getKey(), new MessageAttributeValue(
                        dt, null, Base64.getDecoder().decode(v.get("BinaryValueBase64").asText())));
            } else {
                out.put(e.getKey(), new MessageAttributeValue(dt, "", null));
            }
        });
        return out;
    }

    @Test
    void tierAGoldenVectors() throws Exception {
        JsonNode vec = loadVectors();
        assertEquals("tier-a.vectors.v1", vec.get("schemaVersion").asText());
        assertEquals("aws-sqs-sns", vec.get("bridgeId").asText());

        for (JsonNode c : vec.get("bodyMd5")) {
            assertEquals(
                    c.get("expected").asText(),
                    SqsMd5.md5OfMessageBody(c.get("body").asText()),
                    c.get("name").asText());
        }

        for (JsonNode c : vec.get("messageAttributesMd5")) {
            Map<String, MessageAttributeValue> attrs = toSdkAttrs(c.get("attributes"));
            assertEquals(
                    c.get("expected").asText(),
                    SqsMd5.md5OfMessageAttributes(attrs),
                    c.get("name").asText());
        }

        JsonNode bp = vec.get("bilingualPubSubAttributes");
        Map<String, MessageAttributeValue> inAttrs = toSdkAttrs(bp.get("inputMessageAttributes"));
        List<PublishRequest> publishes = new CopyOnWriteArrayList<>();
        Queue<ReceivedMessage> pullQueue = new ConcurrentLinkedQueue<>();

        PubsubMessage.Builder inboundBuilder = PubsubMessage.newBuilder()
                .setMessageId("in-1")
                .setData(ByteString.copyFromUtf8("hi"));
        bp.get("inboundPubSubAttributes").fields()
                .forEachRemaining(e -> inboundBuilder.putAttributes(e.getKey(), e.getValue().asText()));
        pullQueue.add(ReceivedMessage.newBuilder()
                .setAckId("ack-in-1")
                .setDeliveryAttempt(1)
                .setMessage(inboundBuilder.build())
                .build());

        ServerServiceDefinition pubSvc = ServerServiceDefinition.builder("google.pubsub.v1.Publisher")
                .addMethod(PUBLISH_METHOD, ServerCalls.asyncUnaryCall((req, obs) -> {
                    publishes.add(req);
                    obs.onNext(PublishResponse.newBuilder().addMessageIds("pub-1").build());
                    obs.onCompleted();
                }))
                .build();
        ServerServiceDefinition subSvc = ServerServiceDefinition.builder("google.pubsub.v1.Subscriber")
                .addMethod(PULL_METHOD, ServerCalls.asyncUnaryCall((req, obs) -> {
                    PullResponse.Builder b = PullResponse.newBuilder();
                    ReceivedMessage rm = pullQueue.poll();
                    if (rm != null) {
                        b.addReceivedMessages(rm);
                    }
                    obs.onNext(b.build());
                    obs.onCompleted();
                }))
                .build();
        Server server = Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
                .addService(pubSvc)
                .addService(subSvc)
                .build()
                .start();
        try {
            RetrySettings fastRetry = RetrySettings.newBuilder()
                    .setMaxAttempts(1)
                    .setTotalTimeoutDuration(Duration.ofMillis(250))
                    .build();
            try (GcpSqsClient sqs = GcpSqsClient.builder()
                    .projectId("proj-golden")
                    .endpointHost("127.0.0.1:" + server.getPort(), true)
                    .retrySettings(fastRetry)
                    .receiptSecret(vec.get("receiptCodec").get("secret").asText())
                    .build()) {
                sqs.sendMessage("http://localhost:8083/000000000000/orders", "hi", inAttrs, null, null, 0);
                Map<String, String> sentAttrs = publishes.get(0).getMessages(0).getAttributesMap();
                bp.get("expectedStage1PubSubAttributes").fields().forEachRemaining(e ->
                        assertEquals(e.getValue().asText(), sentAttrs.get(e.getKey()), e.getKey()));

                List<GcpSqsClient.ReceivedSqsMessage> received =
                        sqs.receiveMessage("http://localhost:8083/000000000000/orders", 1, 30, 0, List.of("All"), List.of());
                assertFalse(received.isEmpty());
                assertEquals(
                        SqsMd5.md5OfMessageAttributes(inAttrs),
                        SqsMd5.md5OfMessageAttributes(received.get(0).messageAttributes()));
            }
        } finally {
            server.shutdownNow();
            server.awaitTermination(2, TimeUnit.SECONDS);
        }

        JsonNode rc = vec.get("receiptCodec");
        ReceiptCodec codec = new ReceiptCodec(rc.get("secret").asText());
        JsonNode p = rc.get("payload");
        ReceiptCodec.Payload payload = new ReceiptCodec.Payload(
                p.get("subShortId").asText(),
                p.get("leaseUuid").asText(),
                p.get("expiresEpochMs").asLong(),
                p.get("ackId").asText());
        String encoded = codec.encode(payload);
        List<String> validHandles = new java.util.ArrayList<>();
        rc.get("stage2VerifiedHandles").forEach(n -> validHandles.add(n.asText()));
        assertTrue(validHandles.contains(encoded), "encoded handle not in stage2VerifiedHandles: " + encoded);
        for (String h : validHandles) {
            assertEquals(payload, codec.decode(h, payload.subShortId()));
        }
        for (JsonNode c : rc.get("invalidHandles")) {
            String handle = c.get("handle").asText();
            String expectedSub = c.get("expectedSub").asText();
            assertThrows(ReceiptHandleIsInvalidException.class, () -> codec.decode(handle, expectedSub), c.get("name").asText());
        }
    }
}

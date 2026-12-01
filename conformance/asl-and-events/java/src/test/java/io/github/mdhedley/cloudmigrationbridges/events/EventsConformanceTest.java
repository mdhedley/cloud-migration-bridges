package io.github.mdhedley.cloudmigrationbridges.events;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.amazonaws.services.lambda.runtime.events.APIGatewayProxyRequestEvent;
import com.amazonaws.services.lambda.runtime.events.APIGatewayV2HTTPEvent;
import com.amazonaws.services.lambda.runtime.events.DynamodbEvent;
import com.amazonaws.services.lambda.runtime.events.S3Event;
import com.amazonaws.services.lambda.runtime.events.SNSEvent;
import com.amazonaws.services.lambda.runtime.events.SQSBatchResponse;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.amazonaws.services.lambda.runtime.events.ScheduledEvent;
import com.amazonaws.services.lambda.runtime.serialization.PojoSerializer;
import com.amazonaws.services.lambda.runtime.serialization.events.LambdaEventSerializers;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class EventsConformanceTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static <T> T deserializeOfficial(Class<T> clazz, JsonNode payloadNode) throws IOException {
        PojoSerializer<T> serializer = LambdaEventSerializers.serializerFor(
                clazz, EventsConformanceTest.class.getClassLoader());
        return serializer.fromJson(MAPPER.writeValueAsString(payloadNode));
    }

    private static void validateCase(String id, String eventType, JsonNode payload) throws IOException {
        if (eventType.startsWith("azure_")) {
            return;
        }
        switch (eventType) {
            case "apigw_v1" -> {
                APIGatewayProxyRequestEvent ev = deserializeOfficial(APIGatewayProxyRequestEvent.class, payload);
                assertNotNull(ev.getHttpMethod(), id + ": httpMethod");
                assertFalse(ev.getHttpMethod().isEmpty(), id + ": empty httpMethod");
                assertNotNull(ev.getPath(), id + ": path");
                assertNotNull(ev.getRequestContext(), id + ": requestContext");
            }
            case "apigw_v2" -> {
                APIGatewayV2HTTPEvent ev = deserializeOfficial(APIGatewayV2HTTPEvent.class, payload);
                assertEquals("2.0", ev.getVersion(), id + ": version");
                assertNotNull(ev.getRawPath(), id + ": rawPath");
                assertNotNull(ev.getRequestContext(), id + ": requestContext");
                assertNotNull(ev.getRequestContext().getHttp(), id + ": requestContext.http");
                assertFalse(ev.getRequestContext().getHttp().getMethod().isEmpty(), id + ": method");
            }
            case "sqs" -> {
                SQSEvent ev = deserializeOfficial(SQSEvent.class, payload);
                assertNotNull(ev.getRecords(), id + ": records");
                assertFalse(ev.getRecords().isEmpty(), id + ": empty SQS records");
                assertNotNull(ev.getRecords().get(0).getMessageId(), id + ": messageId");
                assertNotNull(ev.getRecords().get(0).getBody(), id + ": body");
            }
            case "sns" -> {
                SNSEvent ev = deserializeOfficial(SNSEvent.class, payload);
                assertNotNull(ev.getRecords(), id + ": records");
                assertFalse(ev.getRecords().isEmpty(), id + ": empty SNS records");
                assertNotNull(ev.getRecords().get(0).getSNS(), id + ": sns");
                assertNotNull(ev.getRecords().get(0).getSNS().getMessageId(), id + ": messageId");
                assertNotNull(ev.getRecords().get(0).getSNS().getMessage(), id + ": message");
            }
            case "s3" -> {
                S3Event ev = deserializeOfficial(S3Event.class, payload);
                assertNotNull(ev.getRecords(), id + ": records");
                assertFalse(ev.getRecords().isEmpty(), id + ": empty S3 records");
                assertNotNull(ev.getRecords().get(0).getS3().getBucket().getName(), id + ": bucket");
                assertNotNull(ev.getRecords().get(0).getS3().getObject().getKey(), id + ": key");
            }
            case "dynamodb" -> {
                DynamodbEvent ev = deserializeOfficial(DynamodbEvent.class, payload);
                assertNotNull(ev.getRecords(), id + ": records");
                assertFalse(ev.getRecords().isEmpty(), id + ": empty DDB records");
                assertEquals("aws:dynamodb", ev.getRecords().get(0).getEventSource(), id + ": eventSource");
                assertNotNull(ev.getRecords().get(0).getDynamodb(), id + ": dynamodb");
            }
            case "eventbridge" -> {
                ScheduledEvent ev = deserializeOfficial(ScheduledEvent.class, payload);
                assertNotNull(ev.getDetailType(), id + ": detail-type");
                assertFalse(ev.getDetailType().isEmpty(), id + ": empty detail-type");
                assertNotNull(ev.getSource(), id + ": source");
                assertNotNull(ev.getDetail(), id + ": detail");
            }
            case "sqs_batch_response" -> {
                SQSBatchResponse resp = deserializeOfficial(SQSBatchResponse.class, payload);
                int expectedCount = payload.path("batchItemFailures").size();
                int actualCount = resp.getBatchItemFailures() == null ? 0 : resp.getBatchItemFailures().size();
                assertEquals(expectedCount, actualCount, id + ": batchItemFailures count");
            }
            default -> throw new IllegalArgumentException(id + ": unsupported eventType " + eventType);
        }
    }

    @Test
    void validateOfficialJavaLambdaEvents() throws IOException {
        String batchFile = System.getenv("ASL_EVENTS_BATCH_FILE");
        if (batchFile != null && !batchFile.isBlank()) {
            JsonNode root = MAPPER.readTree(Path.of(batchFile).toFile());
            JsonNode cases = root.path("cases");
            assertTrue(cases.isArray() && cases.size() > 0, "ASL_EVENTS_BATCH_FILE cases must be non-empty");
            for (JsonNode c : cases) {
                validateCase(c.path("id").asText("case"), c.path("eventType").asText(), c.path("payload"));
            }
            return;
        }

        String evType = System.getenv("ASL_EVENT_TYPE");
        if (evType != null && !evType.isBlank()) {
            String evFile = System.getenv("ASL_EVENT_FILE");
            JsonNode payload = (evFile == null || evFile.isBlank() || "-".equals(evFile))
                    ? MAPPER.readTree(System.in)
                    : MAPPER.readTree(Path.of(evFile).toFile());
            validateCase("single-" + evType, evType, payload);
            return;
        }

        Path eventsDir = Path.of("..", "events");
        List<Path> files;
        try (Stream<Path> s = Files.list(eventsDir)) {
            files = s.filter(p -> p.toString().endsWith(".json")).sorted().toList();
        }
        assertTrue(files.size() >= 8, "Expected at least 8 event fixture files, got " + files.size());

        int count = 0;
        for (Path f : files) {
            JsonNode doc = MAPPER.readTree(f.toFile());
            List<JsonNode> allCases = new ArrayList<>();
            doc.path("upstreamCases").forEach(allCases::add);
            doc.path("batchItemFailureCases").forEach(allCases::add);
            for (JsonNode c : allCases) {
                String evT = c.path("eventType").asText();
                if (evT.startsWith("azure_")) {
                    continue;
                }
                validateCase(f.getFileName() + "/" + c.path("id").asText(), evT, c.path("payload"));
                count++;
            }
        }
        assertTrue(count > 0, "Expected at least one AWS Lambda event case");
    }
}

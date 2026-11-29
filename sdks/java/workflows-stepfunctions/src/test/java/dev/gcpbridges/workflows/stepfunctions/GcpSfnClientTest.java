package dev.gcpbridges.workflows.stepfunctions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.cloud.workflows.executions.v1.ExecutionsClient;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.AccessDeniedException;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.ExecutionAlreadyExists;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.ExecutionDoesNotExist;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.InvalidExecutionInput;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.InvalidOutput;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.InvalidToken;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.StateMachineDoesNotExist;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.TaskTimedOut;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsBridgeException.ValidationException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import org.junit.jupiter.api.Test;

class GcpSfnClientTest {
    @Test
    @SuppressWarnings("unchecked")
    void offlineNativeClientZeroSevereLogsAuditActorAndOperations() {
        List<LogRecord> severeLogs = new CopyOnWriteArrayList<>();
        Logger root = Logger.getLogger("");
        Handler capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record != null && record.getLevel().intValue() >= Level.SEVERE.intValue()) {
                    severeLogs.add(record);
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        root.addHandler(capture);

        try {
            InMemoryWorkflowsTransport tr = new InMemoryWorkflowsTransport();
            tr.registerWorkflow(
                    "acme-prod",
                    "us-central1",
                    "orders",
                    "main:\n  steps:\n    - ok:\n        return: done\n",
                    "Order saga");

            try (GcpSfnClient client = GcpSfnClient.builder()
                    .projectId("acme-prod")
                    .region("us-central1")
                    .schemaMode(SchemaMode.STRICT_ENVELOPE)
                    .transport(tr)
                    .build()) {
                assertInstanceOf(ExecutionsClient.class, client.nativeClient());
                assertEquals(SchemaMode.STRICT_ENVELOPE, client.schemaMode());
                assertThrows(IllegalArgumentException.class, () -> SchemaMode.parse("INVALID"));

                AuditActor actor = AuditActor.builder()
                        .actor("alice@corp.com")
                        .oidcToken("eyJ.java-sfn-secret-jwt")
                        .reason("order-saga")
                        .build();
                assertFalse(actor.toString().contains("java-sfn-secret-jwt"));

                GcpSfnClient scoped = client.forAuditActor(actor);
                assertNotSame(client, scoped);

                String smArn = "arn:aws:states:us-east-1:123456789012:stateMachine:orders";
                assertThrows(InvalidExecutionInput.class, () -> scoped.startExecution(smArn, "bad", "{bad"));
                assertThrows(InvalidExecutionInput.class, () -> scoped.startExecution(smArn, "ws", "   "));
                assertThrows(InvalidExecutionInput.class, () -> scoped.startSyncExecution(smArn, "ws-sync", "   "));

                Map<String, Object> st1 = scoped.startExecution(smArn, "dup-java", "{\"b\":2,\"a\":1}");
                assertEquals(
                        "STRICT_ENVELOPE",
                        ((Map<String, Object>) st1.get("_bridgeMeta")).get("schemaMode"));

                Map<String, Object> st2 = scoped.startExecution(smArn, "dup-java", "{ \"a\": 1, \"b\": 2 }");
                assertEquals(st1.get("executionArn"), st2.get("executionArn"));
                assertEquals(
                        1,
                        tr.calls().stream().filter(c -> "createExecution".equals(c.op())).count());

                assertThrows(
                        ExecutionAlreadyExists.class,
                        () -> scoped.startExecution(smArn, "dup-java", "{\"a\":99}"));

                var startCall = tr.calls().stream()
                        .filter(c -> "createExecution".equals(c.op()))
                        .findFirst()
                        .orElseThrow();
                assertTrue(startCall.headers().get("X-Goog-Request-Reason").contains("alice@corp.com"));
                assertTrue(startCall.headers().get("X-Goog-Request-Reason").contains("src=sfn.StartExecution"));
                assertEquals("Bearer eyJ.java-sfn-secret-jwt", startCall.headers().get("Authorization"));

                Map<String, Object> syncOut = scoped.startSyncExecution(smArn, "sync-java", "{\"fast\":true}");
                assertEquals("SUCCEEDED", syncOut.get("status"));

                String execArn = String.valueOf(st1.get("executionArn"));
                Map<String, Object> desc = scoped.describeExecution(execArn);
                assertEquals("SUCCEEDED", desc.get("status"));

                Map<String, Object> hist = scoped.getExecutionHistory(execArn, 100, false, true);
                List<Map<String, Object>> events = (List<Map<String, Object>>) hist.get("events");
                assertEquals("ExecutionStarted", events.get(0).get("type"));
                assertEquals("ExecutionSucceeded", events.get(events.size() - 1).get("type"));

                Map<String, Object> listed = scoped.listExecutions(smArn, "SUCCEEDED", 100);
                assertEquals(2, ((List<?>) listed.get("executions")).size());
                assertEquals(
                        0,
                        ((List<?>) scoped.listExecutions(smArn, "RUNNING", 100).get("executions")).size());

                Map<String, Object> emptyIn = scoped.startExecution(smArn, "empty-in-java", "");
                assertTrue(String.valueOf(emptyIn.get("executionArn")).contains(":execution:orders:"));

                Map<String, Object> cbExec = scoped.startExecution(smArn, "cancel-java", "{\"waitForCallback\":true}");
                scoped.stopExecution(String.valueOf(cbExec.get("executionArn")), "ManualStop", "test");
                assertEquals("ABORTED", scoped.describeExecution(String.valueOf(cbExec.get("executionArn"))).get("status"));

                assertThrows(
                        ExecutionDoesNotExist.class,
                        () -> scoped.describeExecution("arn:aws:states:us-east-1:000000000000:execution:orders:missing"));

                Map<String, Object> sm = scoped.describeStateMachine(smArn);
                assertEquals("orders", sm.get("name"));

                AccessDeniedException denied = assertThrows(
                        AccessDeniedException.class,
                        () -> scoped.createStateMachine("blocked", "{}", "arn:aws:iam::0:role/r"));
                assertEquals("bridge-cpguard", denied.errorOrigin());
            }
        } finally {
            root.removeHandler(capture);
        }
        assertTrue(severeLogs.isEmpty(), () -> "Expected 0 SEVERE logs, got: " + severeLogs);
    }

    @Test
    void customTransportCallbacksHeartbeatAndDevProvisioning() {
        final String[] state = {"ACTIVE"};
        final String[] result = {""};
        WorkflowsTransport customTr = new WorkflowsTransport() {
            @Override
            public WorkflowExecutionRecord createExecution(
                    String parent, String argument, String callLogLevel, Map<String, String> headers) {
                return new WorkflowExecutionRecord(
                        parent + "/executions/custom-java-99",
                        state[0],
                        argument,
                        "",
                        "2026-11-29T10:00:00Z",
                        "",
                        callLogLevel,
                        "cb-java-99",
                        "https://example.invalid/cb/cb-java-99",
                        "",
                        "");
            }

            @Override
            public WorkflowExecutionRecord getExecution(String name, Map<String, String> headers) {
                return new WorkflowExecutionRecord(
                        name,
                        state[0],
                        "{\"orderId\":\"java-99\"}",
                        result[0],
                        "2026-11-29T10:00:00Z",
                        "ACTIVE".equals(state[0]) ? "" : "2026-11-29T10:01:00Z",
                        "CALL_LOG_LEVEL_UNSPECIFIED",
                        "cb-java-99",
                        "https://example.invalid/cb/cb-java-99",
                        "",
                        "");
            }

            @Override
            public List<WorkflowExecutionRecord> listExecutions(String parent, Map<String, String> headers) {
                return List.of();
            }

            @Override
            public WorkflowExecutionRecord cancelExecution(String name, Map<String, String> headers) {
                state[0] = "CANCELLED";
                return new WorkflowExecutionRecord(
                        name, "CANCELLED", "{}", "", "2026-11-29T10:00:00Z", "2026-11-29T10:01:00Z", "", "", "", "", "");
            }

            @Override
            public List<StepEntryRecord> listStepEntries(String parent, Map<String, String> headers) {
                return List.of();
            }

            @Override
            public WorkflowExecutionRecord sendCallback(
                    String callbackId, Map<String, Object> payload, Map<String, String> headers) {
                boolean ok = !Boolean.FALSE.equals(payload.get("ok"));
                state[0] = ok ? "SUCCEEDED" : "FAILED";
                result[0] = ok ? String.valueOf(payload.get("output")) : "";
                return getExecution("custom", headers);
            }

            @Override
            public Map<String, Object> sendHeartbeat(String executionName, Map<String, String> headers) {
                return Map.of("ok", true);
            }

            @Override
            public WorkflowDefinitionRecord getWorkflow(String name, Map<String, String> headers) {
                throw WorkflowsBridgeException.stateMachineDoesNotExist("missing");
            }

            @Override
            public WorkflowDefinitionRecord createWorkflow(
                    String parent,
                    String workflowId,
                    String sourceContents,
                    String description,
                    Map<String, String> headers) {
                return new WorkflowDefinitionRecord(
                        parent + "/workflows/" + workflowId,
                        "ACTIVE",
                        "000001-dev",
                        "2026-11-29T10:00:00Z",
                        "2026-11-29T10:00:00Z",
                        description,
                        sourceContents);
            }
        };

        try (GcpSfnClient customClient = GcpSfnClient.builder()
                .transport(customTr)
                .autoProvisionDev(true)
                .build()) {
            Map<String, Object> started = customClient.startExecution(
                    "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
                    null,
                    "{\"orderId\":\"java-99\"}");
            String execArn = String.valueOf(started.get("executionArn"));
            assertEquals("arn:aws:states:us-east-1:000000000000:execution:saga:custom-java-99", execArn);

            customClient.sendTaskHeartbeat(String.valueOf(started.get("taskToken")));
            String unpadded = Base64.getUrlEncoder()
                    .withoutPadding()
                    .encodeToString(execArn.getBytes(StandardCharsets.UTF_8));
            assertThrows(InvalidOutput.class, () -> customClient.sendTaskSuccess(unpadded, "{bad"));
            assertThrows(InvalidOutput.class, () -> customClient.sendTaskSuccess(unpadded, ""));
            assertThrows(InvalidOutput.class, () -> customClient.sendTaskSuccess(unpadded, "   "));
            assertThrows(InvalidOutput.class, () -> customClient.sendTaskSuccess(unpadded, null));
            customClient.sendTaskSuccess(unpadded, "{\"approved\":true}");

            Map<String, Object> desc = customClient.describeExecution(execArn);
            assertEquals("SUCCEEDED", desc.get("status"));
            assertEquals("{\"approved\":true}", desc.get("output"));

            assertThrows(TaskTimedOut.class, () -> customClient.sendTaskSuccess(unpadded, "{}"));
            assertThrows(StateMachineDoesNotExist.class, () -> customClient.describeStateMachine("missing"));

            assertThrows(
                    ValidationException.class,
                    () -> customClient.createStateMachine("blank-def", "", "arn:aws:iam::0:role/r"));
            assertThrows(
                    ValidationException.class,
                    () -> customClient.createStateMachine("blank-def", "   ", "arn:aws:iam::0:role/r"));
            assertThrows(
                    ValidationException.class,
                    () -> customClient.createStateMachine("blank-def", null, "arn:aws:iam::0:role/r"));

            Map<String, Object> created = customClient.createStateMachine(
                    "dev-wf",
                    "{\"StartAt\":\"Ok\",\"States\":{\"Ok\":{\"Type\":\"Pass\",\"End\":true}}}",
                    "arn:aws:iam::0:role/r");
            assertTrue(String.valueOf(created.get("stateMachineArn")).endsWith(":stateMachine:dev-wf"));
        }

        InMemoryWorkflowsTransport mem = new InMemoryWorkflowsTransport();
        try (GcpSfnClient c2 = GcpSfnClient.builder().transport(mem).build()) {
            Map<String, Object> fExec = c2.startExecution(
                    "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
                    "fail-java",
                    "{\"waitForCallback\":true}");
            String padded = Base64.getUrlEncoder()
                    .encodeToString(String.valueOf(fExec.get("executionArn")).getBytes(StandardCharsets.UTF_8));
            c2.sendTaskFailure(padded, "PaymentDeclined", "insufficient funds");
            Map<String, Object> fDesc = c2.describeExecution(String.valueOf(fExec.get("executionArn")));
            assertEquals("FAILED", fDesc.get("status"));
            assertEquals("PaymentDeclined", fDesc.get("error"));
            assertThrows(TaskTimedOut.class, () -> c2.sendTaskHeartbeat(padded));
            assertThrows(InvalidToken.class, () -> c2.sendTaskSuccess("bad!token!", "{}"));
            Map<String, Object> anonSync = c2.startSyncExecution(
                    "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
                    null,
                    "{\"anon\":true}");
            assertTrue(String.valueOf(anonSync.get("executionArn"))
                    .endsWith(":" + anonSync.get("name")));
        }
    }
}

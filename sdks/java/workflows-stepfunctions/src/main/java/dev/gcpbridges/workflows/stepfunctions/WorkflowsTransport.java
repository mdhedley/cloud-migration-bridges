package dev.gcpbridges.workflows.stepfunctions;

import java.util.List;
import java.util.Map;

public interface WorkflowsTransport {
    record WorkflowExecutionRecord(
            String name,
            String state,
            String argument,
            String result,
            String startTime,
            String endTime,
            String callLogLevel,
            String callbackId,
            String callbackUrl,
            String errorCode,
            String errorCause) {}

    record StepEntryRecord(
            String step,
            String routine,
            String state,
            String createTime,
            String updateTime) {}

    record WorkflowDefinitionRecord(
            String name,
            String state,
            String revisionId,
            String createTime,
            String updateTime,
            String description,
            String sourceContents) {}

    record RecordedCall(String op, String target, Map<String, String> headers) {}

    WorkflowExecutionRecord createExecution(
            String parent,
            String argument,
            String callLogLevel,
            Map<String, String> headers);

    WorkflowExecutionRecord getExecution(String name, Map<String, String> headers);

    List<WorkflowExecutionRecord> listExecutions(String parent, Map<String, String> headers);

    WorkflowExecutionRecord cancelExecution(String name, Map<String, String> headers);

    List<StepEntryRecord> listStepEntries(String parent, Map<String, String> headers);

    WorkflowExecutionRecord sendCallback(
            String callbackId,
            Map<String, Object> payload,
            Map<String, String> headers);

    Map<String, Object> sendHeartbeat(String executionName, Map<String, String> headers);

    WorkflowDefinitionRecord getWorkflow(String name, Map<String, String> headers);

    WorkflowDefinitionRecord createWorkflow(
            String parent,
            String workflowId,
            String sourceContents,
            String description,
            Map<String, String> headers);
}

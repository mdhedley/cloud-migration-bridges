package dev.gcpbridges.workflows.stepfunctions;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public final class InMemoryWorkflowsTransport implements WorkflowsTransport {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Object lock = new Object();
    private int seq = 0;
    private int cbSeq = 0;
    private final String defaultResult;
    private final List<RecordedCall> calls = new CopyOnWriteArrayList<>();
    private final Map<String, WorkflowDefinitionRecord> workflows = new ConcurrentHashMap<>();
    private final Map<String, WorkflowExecutionRecord> executions = new ConcurrentHashMap<>();
    private final Map<String, List<StepEntryRecord>> stepEntries = new ConcurrentHashMap<>();
    private final Map<String, String> callbacks = new ConcurrentHashMap<>();
    private final Map<String, String> heartbeats = new ConcurrentHashMap<>();
    private RuntimeException nextError;

    public InMemoryWorkflowsTransport() {
        this(null);
    }

    public InMemoryWorkflowsTransport(String defaultResult) {
        this.defaultResult = defaultResult;
    }

    public void setNextError(RuntimeException nextError) {
        synchronized (lock) {
            this.nextError = nextError;
        }
    }

    public List<RecordedCall> calls() {
        return List.copyOf(calls);
    }

    public Map<String, String> heartbeats() {
        return Map.copyOf(heartbeats);
    }

    public WorkflowDefinitionRecord registerWorkflow(
            String projectId, String region, String workflowId, String sourceContents, String description) {
        String name = "projects/" + projectId + "/locations/" + region + "/workflows/" + workflowId;
        String now = Instant.now().toString();
        WorkflowDefinitionRecord wf = new WorkflowDefinitionRecord(
                name,
                "ACTIVE",
                "000001-a1b",
                now,
                now,
                description == null ? "" : description,
                sourceContents == null ? "" : sourceContents);
        workflows.put(name, wf);
        return wf;
    }

    private void checkError() {
        if (nextError != null) {
            RuntimeException err = nextError;
            nextError = null;
            throw err;
        }
    }

    @Override
    public WorkflowExecutionRecord createExecution(
            String parent, String argument, String callLogLevel, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("createExecution", parent, Map.copyOf(headers)));
            checkError();
            seq++;
            String execId = "exec-" + seq;
            String execName = parent + "/executions/" + execId;
            String now = Instant.now().toString();
            boolean wantsCallback = argument.contains("waitForCallback")
                    || argument.contains("callback")
                    || argument.contains("waitForTaskToken");

            List<StepEntryRecord> steps = new ArrayList<>();
            steps.add(new StepEntryRecord("init_state", "main", "STATE_SUCCEEDED", now, now));

            WorkflowExecutionRecord rec;
            if (wantsCallback) {
                cbSeq++;
                String cbId = "cb-" + cbSeq;
                String cbUrl = "https://workflowexecutions.googleapis.com/v1/" + execName + "/callbacks/" + cbId;
                callbacks.put(cbId, execName);
                steps.add(new StepEntryRecord("await_task_callback", "main", "STATE_IN_PROGRESS", now, now));
                rec = new WorkflowExecutionRecord(
                        execName, "ACTIVE", argument, "", now, "", callLogLevel, cbId, cbUrl, "", "");
            } else {
                String resVal;
                if (defaultResult != null) {
                    resVal = defaultResult;
                } else {
                    try {
                        Object parsedArg = MAPPER.readValue(
                                argument == null || argument.isBlank() ? "{}" : argument, Object.class);
                        Map<String, Object> wrapper = new LinkedHashMap<>();
                        wrapper.put("status", "completed");
                        wrapper.put("input", parsedArg);
                        resVal = MAPPER.writeValueAsString(wrapper);
                    } catch (Exception e) {
                        resVal = "{\"status\":\"completed\"}";
                    }
                }
                steps.add(new StepEntryRecord("complete", "main", "STATE_SUCCEEDED", now, now));
                rec = new WorkflowExecutionRecord(
                        execName, "SUCCEEDED", argument, resVal, now, now, callLogLevel, "", "", "", "");
            }

            executions.put(execName, rec);
            stepEntries.put(execName, steps);
            return rec;
        }
    }

    @Override
    public WorkflowExecutionRecord getExecution(String name, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("getExecution", name, Map.copyOf(headers)));
            checkError();
            WorkflowExecutionRecord rec = executions.get(name);
            if (rec == null) {
                throw WorkflowsBridgeException.executionDoesNotExist("Execution not found: " + name);
            }
            return rec;
        }
    }

    @Override
    public List<WorkflowExecutionRecord> listExecutions(String parent, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("listExecutions", parent, Map.copyOf(headers)));
            checkError();
            String prefix = parent + "/executions/";
            List<WorkflowExecutionRecord> out = new ArrayList<>();
            for (Map.Entry<String, WorkflowExecutionRecord> e : executions.entrySet()) {
                if (e.getKey().startsWith(prefix)) {
                    out.add(e.getValue());
                }
            }
            return out;
        }
    }

    @Override
    public WorkflowExecutionRecord cancelExecution(String name, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("cancelExecution", name, Map.copyOf(headers)));
            checkError();
            WorkflowExecutionRecord rec = executions.get(name);
            if (rec == null) {
                throw WorkflowsBridgeException.executionDoesNotExist("Execution not found: " + name);
            }
            String now = Instant.now().toString();
            WorkflowExecutionRecord updated = new WorkflowExecutionRecord(
                    rec.name(),
                    "CANCELLED",
                    rec.argument(),
                    rec.result(),
                    rec.startTime(),
                    now,
                    rec.callLogLevel(),
                    rec.callbackId(),
                    rec.callbackUrl(),
                    rec.errorCode(),
                    rec.errorCause());
            executions.put(name, updated);
            List<StepEntryRecord> steps = stepEntries.computeIfAbsent(name, k -> new ArrayList<>());
            steps.add(new StepEntryRecord("cancelled", "main", "STATE_CANCELLED", now, now));
            return updated;
        }
    }

    @Override
    public List<StepEntryRecord> listStepEntries(String parent, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("listStepEntries", parent, Map.copyOf(headers)));
            checkError();
            if (!executions.containsKey(parent)) {
                throw WorkflowsBridgeException.executionDoesNotExist("Execution not found: " + parent);
            }
            return List.copyOf(stepEntries.getOrDefault(parent, List.of()));
        }
    }

    @Override
    public WorkflowExecutionRecord sendCallback(
            String callbackId, Map<String, Object> payload, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("sendCallback", callbackId, Map.copyOf(headers)));
            checkError();
            String execName = callbacks.get(callbackId);
            if (execName == null) {
                throw WorkflowsBridgeException.invalidToken("Unknown callback id: " + callbackId);
            }
            WorkflowExecutionRecord rec = executions.get(execName);
            if (rec == null) {
                throw WorkflowsBridgeException.executionDoesNotExist("Execution not found: " + execName);
            }
            if (!"ACTIVE".equals(rec.state())) {
                throw WorkflowsBridgeException.taskTimedOut("Execution " + execName + " is already " + rec.state());
            }
            String now = Instant.now().toString();
            boolean failed = Boolean.FALSE.equals(payload.get("ok"));
            WorkflowExecutionRecord updated;
            List<StepEntryRecord> steps = stepEntries.computeIfAbsent(execName, k -> new ArrayList<>());
            if (failed) {
                String errCode = payload.get("error") == null ? "TaskFailed" : String.valueOf(payload.get("error"));
                String cause = payload.get("cause") == null ? "" : String.valueOf(payload.get("cause"));
                updated = new WorkflowExecutionRecord(
                        rec.name(),
                        "FAILED",
                        rec.argument(),
                        "",
                        rec.startTime(),
                        now,
                        rec.callLogLevel(),
                        rec.callbackId(),
                        rec.callbackUrl(),
                        errCode,
                        cause);
                steps.add(new StepEntryRecord("await_task_callback", "main", "STATE_FAILED", now, now));
            } else {
                String outVal = payload.get("output") == null ? "{}" : String.valueOf(payload.get("output"));
                updated = new WorkflowExecutionRecord(
                        rec.name(),
                        "SUCCEEDED",
                        rec.argument(),
                        outVal,
                        rec.startTime(),
                        now,
                        rec.callLogLevel(),
                        rec.callbackId(),
                        rec.callbackUrl(),
                        "",
                        "");
                steps.add(new StepEntryRecord("await_task_callback", "main", "STATE_SUCCEEDED", now, now));
            }
            executions.put(execName, updated);
            return updated;
        }
    }

    @Override
    public Map<String, Object> sendHeartbeat(String executionName, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("sendHeartbeat", executionName, Map.copyOf(headers)));
            checkError();
            WorkflowExecutionRecord rec = executions.get(executionName);
            if (rec == null) {
                throw WorkflowsBridgeException.executionDoesNotExist("Execution not found: " + executionName);
            }
            if (!"ACTIVE".equals(rec.state())) {
                throw WorkflowsBridgeException.taskTimedOut(
                        "Execution " + executionName + " is not ACTIVE (" + rec.state() + ")");
            }
            String ts = Instant.now().toString();
            heartbeats.put(executionName, ts);
            return Map.of("execution", executionName, "heartbeatTime", ts);
        }
    }

    @Override
    public WorkflowDefinitionRecord getWorkflow(String name, Map<String, String> headers) {
        synchronized (lock) {
            calls.add(new RecordedCall("getWorkflow", name, Map.copyOf(headers)));
            checkError();
            WorkflowDefinitionRecord wf = workflows.get(name);
            if (wf == null) {
                throw WorkflowsBridgeException.stateMachineDoesNotExist("Workflow not found: " + name);
            }
            return wf;
        }
    }

    @Override
    public WorkflowDefinitionRecord createWorkflow(
            String parent,
            String workflowId,
            String sourceContents,
            String description,
            Map<String, String> headers) {
        synchronized (lock) {
            String name = parent + "/workflows/" + workflowId;
            calls.add(new RecordedCall("createWorkflow", name, Map.copyOf(headers)));
            checkError();
            String now = Instant.now().toString();
            WorkflowDefinitionRecord wf = new WorkflowDefinitionRecord(
                    name, "ACTIVE", "000001-dev", now, now, description, sourceContents);
            workflows.put(name, wf);
            return wf;
        }
    }
}

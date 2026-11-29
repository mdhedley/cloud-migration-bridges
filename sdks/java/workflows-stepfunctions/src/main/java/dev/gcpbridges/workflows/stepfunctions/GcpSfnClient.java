package dev.gcpbridges.workflows.stepfunctions;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.api.gax.core.NoCredentialsProvider;
import com.google.api.gax.grpc.GrpcTransportChannel;
import com.google.api.gax.rpc.FixedTransportChannelProvider;
import com.google.cloud.workflows.executions.v1.ExecutionsClient;
import com.google.cloud.workflows.executions.v1.ExecutionsSettings;
import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.AuditHeaderOptions;
import dev.gcpbridges.core.AuditHeaders;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsTransport.StepEntryRecord;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsTransport.WorkflowDefinitionRecord;
import dev.gcpbridges.workflows.stepfunctions.WorkflowsTransport.WorkflowExecutionRecord;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 {@code GcpSfnClient} backed by Cloud Workflows ({@link ExecutionsClient})
 * with {@link #nativeClient()} escape hatch and 4-layer audit attribution.
 */
public final class GcpSfnClient extends BridgeClient<ExecutionsClient> implements AutoCloseable {
    private static final Duration IDEMPOTENCY_TTL = Duration.ofDays(90);
    private static final Set<String> VALID_STATUS_FILTERS =
            Set.of("RUNNING", "SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED");
    private static final Map<String, String> GCP_TO_SFN_STATUS = Map.of(
            "ACTIVE", "RUNNING",
            "SUCCEEDED", "SUCCEEDED",
            "FAILED", "FAILED",
            "CANCELLED", "ABORTED");

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
            .build();

    private record IdempotencyEntry(
            String inputHash, String executionArn, double startDate, Instant createdAt) {}

    private record ParsedExecPath(String execPath, String wfId, String execId, String canonArn) {}

    private record DecodedToken(String execArn, String callbackId) {}

    public static final class Builder {
        private String projectId = "e2e-project";
        private String region = "us-central1";
        private String awsRegion = "us-east-1";
        private String awsAccountId = "000000000000";
        private boolean autoProvisionDev = false;
        private SchemaMode schemaMode = SchemaMode.fromEnv();
        private AuditActor boundAuditActor;
        private ExecutionsClient executionsClient;
        private ManagedChannel sharedChannel;
        private WorkflowsTransport transport;

        public Builder projectId(String projectId) {
            this.projectId = Objects.requireNonNull(projectId);
            return this;
        }

        public Builder region(String region) {
            this.region = Objects.requireNonNull(region);
            return this;
        }

        public Builder awsRegion(String awsRegion) {
            this.awsRegion = Objects.requireNonNull(awsRegion);
            return this;
        }

        public Builder awsAccountId(String awsAccountId) {
            this.awsAccountId = Objects.requireNonNull(awsAccountId);
            return this;
        }

        public Builder autoProvisionDev(boolean autoProvisionDev) {
            this.autoProvisionDev = autoProvisionDev;
            return this;
        }

        public Builder schemaMode(SchemaMode schemaMode) {
            this.schemaMode = Objects.requireNonNull(schemaMode);
            return this;
        }

        public Builder boundAuditActor(AuditActor actor) {
            this.boundAuditActor = actor;
            return this;
        }

        public Builder executionsClient(ExecutionsClient executionsClient) {
            this.executionsClient = Objects.requireNonNull(executionsClient);
            return this;
        }

        public Builder channel(ManagedChannel channel) {
            this.sharedChannel = Objects.requireNonNull(channel);
            return this;
        }

        public Builder transport(WorkflowsTransport transport) {
            this.transport = Objects.requireNonNull(transport);
            return this;
        }

        public GcpSfnClient build() {
            boolean ownsClient = false;
            boolean ownsChannel = false;
            ManagedChannel ch = this.sharedChannel;
            ExecutionsClient ec = this.executionsClient;
            if (ec == null) {
                if (ch == null) {
                    ch = ManagedChannelBuilder.forTarget("127.0.0.1:1").usePlaintext().build();
                    ownsChannel = true;
                }
                try {
                    ExecutionsSettings settings = ExecutionsSettings.newBuilder()
                            .setCredentialsProvider(NoCredentialsProvider.create())
                            .setTransportChannelProvider(
                                    FixedTransportChannelProvider.create(GrpcTransportChannel.create(ch)))
                            .build();
                    ec = ExecutionsClient.create(settings);
                    ownsClient = true;
                } catch (IOException e) {
                    if (ownsChannel && ch != null) {
                        ch.shutdownNow();
                    }
                    throw new UncheckedIOException("Failed to initialize ExecutionsClient", e);
                }
            }
            WorkflowsTransport tr =
                    this.transport != null ? this.transport : new InMemoryWorkflowsTransport();
            return new GcpSfnClient(
                    ec,
                    ch,
                    ownsClient,
                    ownsChannel,
                    projectId,
                    region,
                    awsRegion,
                    awsAccountId,
                    autoProvisionDev,
                    tr,
                    schemaMode,
                    boundAuditActor,
                    new ConcurrentHashMap<>());
        }
    }

    private final ManagedChannel managedChannel;
    private final boolean ownsClient;
    private final boolean ownsChannel;
    private final String projectId;
    private final String region;
    private final String awsRegion;
    private final String awsAccountId;
    private final boolean autoProvisionDev;
    private final WorkflowsTransport transport;
    private final Map<String, IdempotencyEntry> idempotency;

    private GcpSfnClient(
            ExecutionsClient nativeClient,
            ManagedChannel managedChannel,
            boolean ownsClient,
            boolean ownsChannel,
            String projectId,
            String region,
            String awsRegion,
            String awsAccountId,
            boolean autoProvisionDev,
            WorkflowsTransport transport,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            Map<String, IdempotencyEntry> idempotency) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.managedChannel = managedChannel;
        this.ownsClient = ownsClient;
        this.ownsChannel = ownsChannel;
        this.projectId = projectId;
        this.region = region;
        this.awsRegion = awsRegion;
        this.awsAccountId = awsAccountId;
        this.autoProvisionDev = autoProvisionDev;
        this.transport = transport;
        this.idempotency = idempotency;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public GcpSfnClient forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new GcpSfnClient(
                nativeClient(),
                managedChannel,
                false,
                false,
                projectId,
                region,
                awsRegion,
                awsAccountId,
                autoProvisionDev,
                transport,
                schemaMode(),
                actor,
                idempotency);
    }

    private Map<String, String> outgoingHeaders(String srcOp) {
        AuditHeaders audit = buildAuditHeaders(AuditHeaderOptions.builder().srcOp(srcOp).build());
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("X-Bridge-Schema-Mode", schemaMode().wireValue());
        if (!audit.requestReason().isEmpty()) {
            headers.put("X-Goog-Request-Reason", audit.requestReason());
        }
        effectiveAuditActor().ifPresent(actor -> {
            if (!actor.oidcToken().isEmpty()) {
                headers.put("Authorization", "Bearer " + actor.oidcToken());
            }
        });
        return headers;
    }

    private String workflowIdFromSmArn(String smArn) {
        String s = smArn == null ? "" : smArn.trim();
        if (s.isEmpty()) {
            throw WorkflowsBridgeException.validation("stateMachineArn must not be empty");
        }
        int idx = s.indexOf(":stateMachine:");
        if (s.startsWith("arn:") && idx >= 0) {
            return s.substring(idx + ":stateMachine:".length());
        }
        int wfIdx = s.lastIndexOf("/workflows/");
        if (wfIdx >= 0) {
            String tail = s.substring(wfIdx + "/workflows/".length());
            int slash = tail.indexOf('/');
            return slash >= 0 ? tail.substring(0, slash) : tail;
        }
        return s;
    }

    private String smArn(String workflowId) {
        return "arn:aws:states:" + awsRegion + ":" + awsAccountId + ":stateMachine:" + workflowId;
    }

    private String execArn(String workflowId, String execId) {
        return "arn:aws:states:" + awsRegion + ":" + awsAccountId + ":execution:" + workflowId + ":" + execId;
    }

    private String workflowPath(String workflowId) {
        return "projects/" + projectId + "/locations/" + region + "/workflows/" + workflowId;
    }

    private ParsedExecPath execPathFromArn(String executionArn) {
        String s = executionArn == null ? "" : executionArn.trim();
        if (s.isEmpty()) {
            throw WorkflowsBridgeException.executionDoesNotExist("executionArn must not be empty");
        }
        if (s.startsWith("projects/") && s.contains("/executions/")) {
            String[] parts = s.split("/");
            if (parts.length >= 8) {
                return new ParsedExecPath(s, parts[5], parts[7], execArn(parts[5], parts[7]));
            }
        }
        int idx = s.indexOf(":execution:");
        if (s.startsWith("arn:") && idx >= 0) {
            String tail = s.substring(idx + ":execution:".length());
            int colon = tail.indexOf(':');
            if (colon > 0 && colon < tail.length() - 1) {
                String wfId = tail.substring(0, colon);
                String execId = tail.substring(colon + 1);
                return new ParsedExecPath(workflowPath(wfId) + "/executions/" + execId, wfId, execId, s);
            }
        }
        throw WorkflowsBridgeException.executionDoesNotExist("Invalid executionArn: " + executionArn);
    }

    private static String canonicalJsonHash(String raw) {
        if (raw == null || raw.isBlank()) {
            throw WorkflowsBridgeException.invalidExecutionInput("Invalid State Machine Execution Input");
        }
        try {
            JsonNode tree = MAPPER.readTree(raw);
            if (tree == null || tree.isMissingNode()) {
                throw WorkflowsBridgeException.invalidExecutionInput("Invalid State Machine Execution Input");
            }
            Object canonicalObj = MAPPER.treeToValue(tree, Object.class);
            byte[] canonicalBytes = MAPPER.writeValueAsBytes(canonicalObj);
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonicalBytes);
            return HexFormat.of().formatHex(digest);
        } catch (WorkflowsBridgeException wbe) {
            throw wbe;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        } catch (Exception e) {
            throw WorkflowsBridgeException.invalidExecutionInput(
                    "Invalid State Machine Execution Input: " + e.getMessage());
        }
    }

    private static double parseIsoEpoch(String raw) {
        if (raw == null || raw.isBlank()) {
            return Instant.now().toEpochMilli() / 1000.0;
        }
        try {
            Instant inst = Instant.parse(raw.trim());
            return inst.toEpochMilli() / 1000.0;
        } catch (Exception e) {
            return Instant.now().toEpochMilli() / 1000.0;
        }
    }

    private static DecodedToken decodeTaskToken(String taskToken) {
        String raw = taskToken == null ? "" : taskToken.trim();
        if (raw.isEmpty()) {
            throw WorkflowsBridgeException.invalidToken("taskToken must not be empty");
        }
        if (raw.startsWith("{")) {
            try {
                Map<String, Object> obj = MAPPER.readValue(raw, new TypeReference<>() {});
                String cbId = obj.get("callbackId") == null ? "" : String.valueOf(obj.get("callbackId"));
                String execArn = obj.get("execArn") != null
                        ? String.valueOf(obj.get("execArn"))
                        : (obj.get("executionArn") == null ? "" : String.valueOf(obj.get("executionArn")));
                if (!cbId.isEmpty() || !execArn.isEmpty()) {
                    return new DecodedToken(execArn, cbId);
                }
            } catch (Exception e) {
                throw WorkflowsBridgeException.invalidToken("Malformed JSON taskToken: " + e.getMessage());
            }
        }
        final String decoded;
        try {
            byte[] bytes = Base64.getUrlDecoder().decode(raw);
            decoded = new String(bytes, StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw WorkflowsBridgeException.invalidToken("Malformed base64url taskToken");
        }
        if (decoded.startsWith("{")) {
            try {
                Map<String, Object> obj = MAPPER.readValue(decoded, new TypeReference<>() {});
                String cbId = obj.get("callbackId") == null ? "" : String.valueOf(obj.get("callbackId"));
                String execArn = obj.get("execArn") != null
                        ? String.valueOf(obj.get("execArn"))
                        : (obj.get("executionArn") == null ? "" : String.valueOf(obj.get("executionArn")));
                if (cbId.isEmpty() && execArn.isEmpty()) {
                    throw WorkflowsBridgeException.invalidToken("taskToken missing execArn and callbackId");
                }
                return new DecodedToken(execArn, cbId);
            } catch (WorkflowsBridgeException wbe) {
                throw wbe;
            } catch (Exception e) {
                throw WorkflowsBridgeException.invalidToken("Malformed taskToken JSON: " + e.getMessage());
            }
        }
        if ((decoded.startsWith("arn:aws:states:") && decoded.contains(":execution:"))
                || (decoded.startsWith("projects/") && decoded.contains("/executions/"))) {
            return new DecodedToken(decoded, "");
        }
        throw WorkflowsBridgeException.invalidToken("Unrecognized taskToken format");
    }

    public Map<String, Object> startExecution(String stateMachineArn, String name, String input) {
        String wfId = workflowIdFromSmArn(stateMachineArn);
        String rawInput = (input == null || input.isEmpty()) ? "{}" : input;
        String inputHash = canonicalJsonHash(rawInput);
        String execName = (name == null || name.isBlank())
                ? "exec-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12)
                : name.trim();
        Instant now = Instant.now();
        String idemKey = smArn(wfId) + "::" + execName;

        IdempotencyEntry prev = idempotency.get(idemKey);
        if (prev != null && Duration.between(prev.createdAt(), now).compareTo(IDEMPOTENCY_TTL) <= 0) {
            if (!prev.inputHash().equals(inputHash)) {
                throw WorkflowsBridgeException.executionAlreadyExists(
                        "Execution Already Exists: " + execName + " with different input");
            }
            Map<String, Object> dup = new LinkedHashMap<>();
            dup.put("executionArn", prev.executionArn());
            dup.put("startDate", prev.startDate());
            return dup;
        }

        Map<String, String> headers = outgoingHeaders("sfn.StartExecution");
        WorkflowExecutionRecord resp = transport.createExecution(
                workflowPath(wfId), rawInput, "CALL_LOG_LEVEL_UNSPECIFIED", headers);
        String execId = resp.name().contains("/executions/")
                ? resp.name().substring(resp.name().lastIndexOf("/executions/") + "/executions/".length())
                : execName;
        String executionArn = execArn(wfId, execId);
        double startDate = parseIsoEpoch(resp.startTime());

        idempotency.put(idemKey, new IdempotencyEntry(inputHash, executionArn, startDate, now));

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("executionArn", executionArn);
        out.put("startDate", startDate);
        if (resp.callbackId() != null && !resp.callbackId().isEmpty()) {
            try {
                Map<String, String> tokMap = new LinkedHashMap<>();
                tokMap.put("execArn", executionArn);
                tokMap.put("callbackId", resp.callbackId());
                tokMap.put("callbackUrl", resp.callbackUrl() == null ? "" : resp.callbackUrl());
                String tokJson = MAPPER.writeValueAsString(tokMap);
                out.put(
                        "taskToken",
                        Base64.getUrlEncoder()
                                .withoutPadding()
                                .encodeToString(tokJson.getBytes(StandardCharsets.UTF_8)));
            } catch (Exception ignored) {
            }
        }
        if (schemaMode() == SchemaMode.STRICT_ENVELOPE) {
            out.put("_bridgeMeta", Map.of("gcpExecutionName", resp.name(), "schemaMode", schemaMode().wireValue()));
        }
        return out;
    }

    public Map<String, Object> startSyncExecution(String stateMachineArn, String name, String input) {
        String wfId = workflowIdFromSmArn(stateMachineArn);
        String rawInput = (input == null || input.isEmpty()) ? "{}" : input;
        canonicalJsonHash(rawInput);
        String explicitName = name == null ? "" : name.trim();
        String execName = explicitName.isEmpty()
                ? "sync-" + UUID.randomUUID().toString().replace("-", "").substring(0, 12)
                : explicitName;

        Map<String, String> headers = outgoingHeaders("sfn.StartSyncExecution");
        WorkflowExecutionRecord resp = transport.createExecution(
                workflowPath(wfId), rawInput, "LOG_ERRORS_ONLY", headers);

        long deadlineMs = System.currentTimeMillis() + 30_000L;
        long backoffMs = 10L;
        while ("ACTIVE".equals(resp.state()) && System.currentTimeMillis() < deadlineMs) {
            try {
                Thread.sleep(Math.min(backoffMs, Math.max(1L, deadlineMs - System.currentTimeMillis())));
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
            }
            backoffMs = Math.min(backoffMs * 2L, 200L);
            resp = transport.getExecution(resp.name(), headers);
        }

        String execId = resp.name().contains("/executions/")
                ? resp.name().substring(resp.name().lastIndexOf("/executions/") + "/executions/".length())
                : execName;
        String status = "ACTIVE".equals(resp.state())
                ? "TIMED_OUT"
                : GCP_TO_SFN_STATUS.getOrDefault(resp.state(), "FAILED");

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("executionArn", execArn(wfId, execId));
        out.put("stateMachineArn", smArn(wfId));
        out.put("name", explicitName.isEmpty() ? execId : explicitName);
        out.put("status", status);
        out.put("startDate", parseIsoEpoch(resp.startTime()));
        out.put("stopDate", parseIsoEpoch(resp.endTime()));
        out.put("input", resp.argument() == null || resp.argument().isEmpty() ? rawInput : resp.argument());
        out.put("output", resp.result() == null ? "" : resp.result());
        if (resp.errorCode() != null && !resp.errorCode().isEmpty()) {
            out.put("error", resp.errorCode());
            out.put("cause", resp.errorCause() == null ? "" : resp.errorCause());
        }
        return out;
    }

    public Map<String, Object> describeExecution(String executionArn) {
        ParsedExecPath parsed = execPathFromArn(executionArn);
        Map<String, String> headers = outgoingHeaders("sfn.DescribeExecution");
        WorkflowExecutionRecord resp = transport.getExecution(parsed.execPath(), headers);
        String status = GCP_TO_SFN_STATUS.getOrDefault(resp.state(), "FAILED");
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("executionArn", parsed.canonArn());
        out.put("stateMachineArn", smArn(parsed.wfId()));
        out.put("name", parsed.execId());
        out.put("status", status);
        out.put("startDate", parseIsoEpoch(resp.startTime()));
        out.put("input", resp.argument() == null || resp.argument().isEmpty() ? "{}" : resp.argument());
        if (resp.endTime() != null && !resp.endTime().isEmpty()) {
            out.put("stopDate", parseIsoEpoch(resp.endTime()));
        }
        if (resp.result() != null && !resp.result().isEmpty()) {
            out.put("output", resp.result());
        }
        if (resp.errorCode() != null && !resp.errorCode().isEmpty()) {
            out.put("error", resp.errorCode());
            out.put("cause", resp.errorCause() == null ? "" : resp.errorCause());
        }
        if (schemaMode() == SchemaMode.STRICT_ENVELOPE) {
            out.put("_bridgeMeta", Map.of("gcpExecutionName", resp.name(), "gcpState", resp.state()));
        }
        return out;
    }

    public Map<String, Object> getExecutionHistory(
            String executionArn, int maxResults, boolean reverseOrder, boolean includeExecutionData) {
        ParsedExecPath parsed = execPathFromArn(executionArn);
        Map<String, String> headers = outgoingHeaders("sfn.GetExecutionHistory");
        WorkflowExecutionRecord execDoc = transport.getExecution(parsed.execPath(), headers);
        List<StepEntryRecord> steps = transport.listStepEntries(parsed.execPath(), headers);

        List<Map<String, Object>> events = new ArrayList<>();
        int evId = 1;
        events.add(Map.of(
                "id", evId,
                "previousEventId", 0,
                "type", "ExecutionStarted",
                "timestamp", parseIsoEpoch(execDoc.startTime()),
                "executionStartedEventDetails",
                includeExecutionData
                        ? Map.of("input", execDoc.argument() == null ? "{}" : execDoc.argument())
                        : Map.of()));

        for (StepEntryRecord step : steps) {
            evId++;
            events.add(Map.of(
                    "id", evId,
                    "previousEventId", evId - 1,
                    "type", "TaskStateEntered",
                    "timestamp", parseIsoEpoch(step.createTime()),
                    "stateEnteredEventDetails", Map.of("name", step.step())));
            if ("STATE_SUCCEEDED".equals(step.state())
                    || "STATE_FAILED".equals(step.state())
                    || "STATE_CANCELLED".equals(step.state())) {
                evId++;
                events.add(Map.of(
                        "id", evId,
                        "previousEventId", evId - 1,
                        "type", "TaskStateExited",
                        "timestamp", parseIsoEpoch(step.updateTime()),
                        "stateExitedEventDetails", Map.of("name", step.step())));
            }
        }

        if ("SUCCEEDED".equals(execDoc.state())) {
            evId++;
            events.add(Map.of(
                    "id", evId,
                    "previousEventId", evId - 1,
                    "type", "ExecutionSucceeded",
                    "timestamp", parseIsoEpoch(execDoc.endTime()),
                    "executionSucceededEventDetails",
                    includeExecutionData
                            ? Map.of("output", execDoc.result() == null ? "{}" : execDoc.result())
                            : Map.of()));
        } else if ("FAILED".equals(execDoc.state())) {
            evId++;
            events.add(Map.of(
                    "id", evId,
                    "previousEventId", evId - 1,
                    "type", "ExecutionFailed",
                    "timestamp", parseIsoEpoch(execDoc.endTime()),
                    "executionFailedEventDetails", Map.of(
                            "error", execDoc.errorCode() == null || execDoc.errorCode().isEmpty()
                                    ? "ExecutionFailed"
                                    : execDoc.errorCode(),
                            "cause", execDoc.errorCause() == null ? "" : execDoc.errorCause())));
        } else if ("CANCELLED".equals(execDoc.state())) {
            evId++;
            events.add(Map.of(
                    "id", evId,
                    "previousEventId", evId - 1,
                    "type", "ExecutionAborted",
                    "timestamp", parseIsoEpoch(execDoc.endTime()),
                    "executionAbortedEventDetails", Map.of()));
        }

        if (reverseOrder) {
            Collections.reverse(events);
        }
        if (maxResults > 0 && events.size() > maxResults) {
            events = events.subList(0, maxResults);
        }
        return Map.of("events", List.copyOf(events));
    }

    public Map<String, Object> listExecutions(String stateMachineArn, String statusFilter, int maxResults) {
        if (statusFilter != null && !statusFilter.isEmpty() && !VALID_STATUS_FILTERS.contains(statusFilter)) {
            throw WorkflowsBridgeException.validation("Invalid statusFilter: " + statusFilter);
        }
        String wfId = workflowIdFromSmArn(stateMachineArn);
        Map<String, String> headers = outgoingHeaders("sfn.ListExecutions");
        List<WorkflowExecutionRecord> raw = transport.listExecutions(workflowPath(wfId), headers);
        List<Map<String, Object>> items = new ArrayList<>();
        for (WorkflowExecutionRecord ex : raw) {
            String status = GCP_TO_SFN_STATUS.getOrDefault(ex.state(), "FAILED");
            if (statusFilter != null && !statusFilter.isEmpty() && !statusFilter.equals(status)) {
                continue;
            }
            String execId = ex.name().contains("/executions/")
                    ? ex.name().substring(ex.name().lastIndexOf("/executions/") + "/executions/".length())
                    : ex.name();
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("executionArn", execArn(wfId, execId));
            item.put("stateMachineArn", smArn(wfId));
            item.put("name", execId);
            item.put("status", status);
            item.put("startDate", parseIsoEpoch(ex.startTime()));
            if (ex.endTime() != null && !ex.endTime().isEmpty()) {
                item.put("stopDate", parseIsoEpoch(ex.endTime()));
            }
            items.add(item);
        }
        if (maxResults > 0 && items.size() > maxResults) {
            items = items.subList(0, maxResults);
        }
        return Map.of("executions", List.copyOf(items));
    }

    public Map<String, Object> stopExecution(String executionArn, String error, String cause) {
        ParsedExecPath parsed = execPathFromArn(executionArn);
        Map<String, String> headers = outgoingHeaders("sfn.StopExecution");
        WorkflowExecutionRecord resp = transport.cancelExecution(parsed.execPath(), headers);
        return Map.of("stopDate", parseIsoEpoch(resp.endTime()));
    }

    private String resolveCallbackId(String taskToken, Map<String, String> headers) {
        DecodedToken tok = decodeTaskToken(taskToken);
        if (!tok.callbackId().isEmpty()) {
            if (!tok.execArn().isEmpty()) {
                ParsedExecPath parsed = execPathFromArn(tok.execArn());
                WorkflowExecutionRecord ex = transport.getExecution(parsed.execPath(), headers);
                if (!"ACTIVE".equals(ex.state())) {
                    throw WorkflowsBridgeException.taskTimedOut("Execution is already " + ex.state());
                }
            }
            return tok.callbackId();
        }
        ParsedExecPath parsed = execPathFromArn(tok.execArn());
        WorkflowExecutionRecord ex = transport.getExecution(parsed.execPath(), headers);
        if (!"ACTIVE".equals(ex.state())) {
            throw WorkflowsBridgeException.taskTimedOut("Execution is already " + ex.state());
        }
        if (ex.callbackId() == null || ex.callbackId().isEmpty()) {
            throw WorkflowsBridgeException.invalidToken("Execution does not have an active callback");
        }
        return ex.callbackId();
    }

    public Map<String, Object> sendTaskSuccess(String taskToken, String output) {
        if (output == null || output.isBlank()) {
            throw WorkflowsBridgeException.invalidOutput("Invalid JSON output");
        }
        try {
            JsonNode tree = MAPPER.readTree(output);
            if (tree == null || tree.isMissingNode()) {
                throw WorkflowsBridgeException.invalidOutput("Invalid JSON output");
            }
        } catch (WorkflowsBridgeException wbe) {
            throw wbe;
        } catch (Exception e) {
            throw WorkflowsBridgeException.invalidOutput("Invalid JSON output: " + e.getMessage());
        }
        Map<String, String> headers = outgoingHeaders("sfn.SendTaskSuccess");
        String cbId = resolveCallbackId(taskToken, headers);
        transport.sendCallback(cbId, Map.of("ok", true, "output", output), headers);
        return Map.of();
    }

    public Map<String, Object> sendTaskFailure(String taskToken, String error, String cause) {
        Map<String, String> headers = outgoingHeaders("sfn.SendTaskFailure");
        String cbId = resolveCallbackId(taskToken, headers);
        transport.sendCallback(
                cbId,
                Map.of(
                        "ok", false,
                        "error", error == null || error.isEmpty() ? "TaskFailed" : error,
                        "cause", cause == null ? "" : cause),
                headers);
        return Map.of();
    }

    public Map<String, Object> sendTaskHeartbeat(String taskToken) {
        Map<String, String> headers = outgoingHeaders("sfn.SendTaskHeartbeat");
        DecodedToken tok = decodeTaskToken(taskToken);
        if (tok.execArn().isEmpty()) {
            throw WorkflowsBridgeException.invalidToken("taskToken missing execution reference");
        }
        ParsedExecPath parsed = execPathFromArn(tok.execArn());
        transport.sendHeartbeat(parsed.execPath(), headers);
        return Map.of();
    }

    public Map<String, Object> describeStateMachine(String stateMachineArn) {
        String wfId = workflowIdFromSmArn(stateMachineArn);
        Map<String, String> headers = outgoingHeaders("sfn.DescribeStateMachine");
        WorkflowDefinitionRecord wf = transport.getWorkflow(workflowPath(wfId), headers);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("stateMachineArn", smArn(wfId));
        out.put("name", wfId);
        out.put("status", wf.state() == null || wf.state().isEmpty() ? "ACTIVE" : wf.state());
        out.put("definition", wf.sourceContents() == null ? "" : wf.sourceContents());
        out.put("roleArn", "arn:aws:iam::" + awsAccountId + ":role/workflows-bridge-role");
        out.put("type", "STANDARD");
        out.put("creationDate", parseIsoEpoch(wf.createTime()));
        return out;
    }

    public Map<String, Object> createStateMachine(String name, String definition, String roleArn) {
        if (!autoProvisionDev) {
            throw WorkflowsBridgeException.accessDenied(
                    "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/workflows-stepfunctions");
        }
        String wfName = name == null ? "" : name.trim();
        if (wfName.isEmpty()) {
            throw WorkflowsBridgeException.validation("name must not be empty");
        }
        if (definition == null || definition.isBlank()) {
            throw WorkflowsBridgeException.validation("Invalid state machine definition JSON");
        }
        try {
            JsonNode tree = MAPPER.readTree(definition);
            if (tree == null || tree.isMissingNode()) {
                throw WorkflowsBridgeException.validation("Invalid state machine definition JSON");
            }
        } catch (WorkflowsBridgeException wbe) {
            throw wbe;
        } catch (Exception e) {
            throw WorkflowsBridgeException.validation("Invalid state machine definition JSON: " + e.getMessage());
        }
        Map<String, String> headers = outgoingHeaders("sfn.CreateStateMachine");
        WorkflowDefinitionRecord wf = transport.createWorkflow(
                "projects/" + projectId + "/locations/" + region,
                wfName,
                definition,
                "Dev-provisioned workflow",
                headers);
        return Map.of("stateMachineArn", smArn(wfName), "creationDate", parseIsoEpoch(wf.createTime()));
    }

    @Override
    public void close() {
        if (ownsClient) {
            try {
                nativeClient().close();
            } catch (Exception ignored) {
            }
        }
        if (ownsChannel && managedChannel != null) {
            managedChannel.shutdown();
            try {
                if (!managedChannel.awaitTermination(2, TimeUnit.SECONDS)) {
                    managedChannel.shutdownNow();
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                managedChannel.shutdownNow();
            }
        }
    }
}

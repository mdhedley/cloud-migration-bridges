package dev.gcpbridges.serverless.aws;

import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.core.TraceContext;
import dev.gcpbridges.serverless.ServerlessShimClient.NativeInvocation;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * AWS Lambda-compatible {@code Context} exposing {@link #nativeClient()} to the
 * underlying GCP HTTP / CloudEvent invocation.
 */
public final class LambdaContext extends BridgeClient<NativeInvocation> {
    private final String awsRequestId;
    private final String invokedFunctionArn;
    private final String functionName;
    private final String functionVersion;
    private final int memoryLimitInMb;
    private final long deadlineEpochMs;
    private final String xrayTraceId;

    public LambdaContext(
            NativeInvocation nativeInvocation,
            String awsRequestId,
            String invokedFunctionArn,
            String functionName,
            String functionVersion,
            int memoryLimitInMb,
            long timeoutSeconds,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        super(nativeInvocation, schemaMode, boundAuditActor);
        String reqId = awsRequestId;
        if (reqId == null || reqId.isBlank()) {
            String ceId = headerCI(nativeInvocation.headers(), "ce-id");
            reqId = ceId.isEmpty() ? UUID.randomUUID().toString() : ceId;
        }
        this.awsRequestId = reqId;
        this.invokedFunctionArn = invokedFunctionArn != null
                ? invokedFunctionArn
                : "arn:aws:lambda:us-east-1:000000000000:function:shim:$LATEST";
        this.functionName = functionName != null ? functionName : "shim";
        this.functionVersion = functionVersion != null ? functionVersion : "$LATEST";
        this.memoryLimitInMb = memoryLimitInMb > 0 ? memoryLimitInMb : 512;
        this.deadlineEpochMs = System.currentTimeMillis() + Math.max(1, timeoutSeconds) * 1000L;
        this.xrayTraceId = resolveXRayTrace(nativeInvocation.headers());
    }

    @Override
    public LambdaContext forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new LambdaContext(
                nativeClient(),
                awsRequestId,
                invokedFunctionArn,
                functionName,
                functionVersion,
                memoryLimitInMb,
                Math.max(1L, getRemainingTimeInMillis() / 1000L),
                schemaMode(),
                actor);
    }

    public String awsRequestId() {
        return awsRequestId;
    }

    public String invokedFunctionArn() {
        return invokedFunctionArn;
    }

    public String functionName() {
        return functionName;
    }

    public String functionVersion() {
        return functionVersion;
    }

    public int memoryLimitInMb() {
        return memoryLimitInMb;
    }

    public long getRemainingTimeInMillis() {
        return Math.max(0L, deadlineEpochMs - System.currentTimeMillis());
    }

    public String xrayTraceId() {
        return xrayTraceId;
    }

    private static String resolveXRayTrace(Map<String, String> headers) {
        String tp = headerCI(headers, "traceparent");
        if (!tp.isEmpty()) {
            try {
                return TraceContext.parseW3CTraceparent(tp).toXRayTraceId();
            } catch (Exception ignored) {
            }
        }
        String ct = headerCI(headers, "X-Cloud-Trace-Context");
        if (!ct.isEmpty()) {
            try {
                return TraceContext.parseCloudTraceContext(ct).toXRayTraceId();
            } catch (Exception ignored) {
            }
        }
        return headerCI(headers, "X-Amzn-Trace-Id");
    }

    public static String headerCI(Map<String, String> headers, String key) {
        if (headers == null || key == null) {
            return "";
        }
        for (Map.Entry<String, String> e : headers.entrySet()) {
            if (e.getKey() != null && e.getKey().equalsIgnoreCase(key)) {
                return e.getValue() == null ? "" : e.getValue();
            }
        }
        return "";
    }
}

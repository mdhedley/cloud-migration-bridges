package dev.gcpbridges.serverless.azure;

import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import dev.gcpbridges.serverless.ServerlessShimClient.NativeInvocation;
import dev.gcpbridges.serverless.aws.LambdaContext;
import java.util.Objects;
import java.util.UUID;

/**
 * Azure Functions-compatible context exposing {@link #nativeClient()} to the
 * underlying GCP HTTP / CloudEvent invocation.
 */
public final class AzureFunctionContext extends BridgeClient<NativeInvocation> {
    private final String invocationId;
    private final String functionName;
    private final String traceContext;

    public AzureFunctionContext(
            NativeInvocation nativeInvocation,
            String invocationId,
            String functionName,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        super(nativeInvocation, schemaMode, boundAuditActor);
        String ceId = LambdaContext.headerCI(nativeInvocation.headers(), "ce-id");
        this.invocationId = invocationId != null ? invocationId : (ceId.isEmpty() ? UUID.randomUUID().toString() : ceId);
        this.functionName = functionName != null ? functionName : "azure-function";
        String tp = LambdaContext.headerCI(nativeInvocation.headers(), "traceparent");
        this.traceContext = tp.isEmpty()
                ? LambdaContext.headerCI(nativeInvocation.headers(), "X-Cloud-Trace-Context")
                : tp;
    }

    @Override
    public AzureFunctionContext forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new AzureFunctionContext(nativeClient(), invocationId, functionName, schemaMode(), actor);
    }

    public String invocationId() {
        return invocationId;
    }

    public String functionName() {
        return functionName;
    }

    public String traceContext() {
        return traceContext;
    }
}

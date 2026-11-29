package dev.gcpbridges.serverless;

import dev.gcpbridges.core.AuditActor;
import dev.gcpbridges.core.BridgeClient;
import dev.gcpbridges.core.SchemaMode;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Stage 2 {@code ServerlessShimClient} wrapping a native HTTP server or invocation
 * object with {@link #nativeClient()} escape hatch and 4-layer audit attribution.
 */
public final class ServerlessShimClient<TNative> extends BridgeClient<TNative> implements AutoCloseable {
    public record NativeInvocation(
            String method,
            String path,
            String queryString,
            Map<String, String> headers,
            byte[] body) {}

    public record HttpShimResponse(
            int statusCode,
            Map<String, String> headers,
            byte[] body,
            List<String> cookies) {
        public HttpShimResponse {
            headers = headers == null ? Map.of() : Map.copyOf(headers);
            body = body == null ? new byte[0] : body;
            cookies = cookies == null ? List.of() : List.copyOf(cookies);
        }

        public HttpShimResponse(int statusCode, Map<String, String> headers, byte[] body) {
            this(statusCode, headers, body, List.of());
        }
    }

    private final String projectId;
    private final String region;
    private final String awsRegion;
    private final String awsAccountId;
    private final String functionName;
    private final Runnable closeHook;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public ServerlessShimClient(TNative nativeClient) {
        this(nativeClient, "gcp-migration-bridges", "us-central1", "us-east-1", "000000000000",
                "serverless-runtime-shims", SchemaMode.fromEnv(), null, null);
    }

    public ServerlessShimClient(
            TNative nativeClient,
            String projectId,
            String region,
            String awsRegion,
            String awsAccountId,
            String functionName,
            SchemaMode schemaMode,
            AuditActor boundAuditActor,
            Runnable closeHook) {
        super(nativeClient, schemaMode, boundAuditActor);
        this.projectId = Objects.requireNonNull(projectId, "projectId must not be null");
        this.region = Objects.requireNonNull(region, "region must not be null");
        this.awsRegion = Objects.requireNonNull(awsRegion, "awsRegion must not be null");
        this.awsAccountId = Objects.requireNonNull(awsAccountId, "awsAccountId must not be null");
        this.functionName = Objects.requireNonNull(functionName, "functionName must not be null");
        this.closeHook = closeHook;
    }

    @Override
    public ServerlessShimClient<TNative> forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new ServerlessShimClient<>(
                nativeClient(),
                projectId,
                region,
                awsRegion,
                awsAccountId,
                functionName,
                schemaMode(),
                actor,
                null);
    }

    public String projectId() {
        return projectId;
    }

    public String region() {
        return region;
    }

    public String awsRegion() {
        return awsRegion;
    }

    public String awsAccountId() {
        return awsAccountId;
    }

    public String functionName() {
        return functionName;
    }

    @Override
    public void close() {
        if (closeHook != null && closed.compareAndSet(false, true)) {
            closeHook.run();
        }
    }
}

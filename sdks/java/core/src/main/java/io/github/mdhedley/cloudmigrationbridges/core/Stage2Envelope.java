package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.Objects;
import java.util.function.BiFunction;

/**
 * Generic Stage 2 envelope combining {@link BridgeClient} ({@link #nativeClient()} + audit
 * propagation) with {@link Stage2SdkConfig}.
 */
public final class Stage2Envelope<TNative> extends BridgeClient<TNative> {
    private final Stage2SdkConfig config;

    public Stage2Envelope(TNative nativeClient) {
        this(nativeClient, Stage2SdkConfig.defaults(), null, null);
    }

    public Stage2Envelope(TNative nativeClient, Stage2SdkConfig config) {
        this(nativeClient, config, null, null);
    }

    public Stage2Envelope(TNative nativeClient, Stage2SdkConfig config, SchemaMode schemaMode) {
        this(nativeClient, config, schemaMode, null);
    }

    private Stage2Envelope(
            TNative nativeClient,
            Stage2SdkConfig config,
            SchemaMode schemaMode,
            AuditActor boundAuditActor) {
        super(
                nativeClient,
                schemaMode != null
                        ? schemaMode
                        : SchemaMode.parse((config == null ? Stage2SdkConfig.defaults() : config).schemaMode()),
                boundAuditActor);
        this.config = config == null ? Stage2SdkConfig.defaults() : config;
    }

    public Stage2SdkConfig config() {
        return config;
    }

    @Override
    public Stage2Envelope<TNative> forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new Stage2Envelope<>(nativeClient(), config, schemaMode(), actor);
    }

    public <R> R invoke(String operation, BiFunction<TNative, AuditHeaders, R> handler) {
        return invoke(operation, handler, "");
    }

    public <R> R invoke(String operation, BiFunction<TNative, AuditHeaders, R> handler, String traceId) {
        Objects.requireNonNull(operation, "operation must not be null");
        Objects.requireNonNull(handler, "handler must not be null");
        AuditHeaders headers = buildAuditHeaders(AuditHeaderOptions.builder()
                .srcOp(operation)
                .traceId(traceId == null ? "" : traceId)
                .build());
        return handler.apply(nativeClient(), headers);
    }
}

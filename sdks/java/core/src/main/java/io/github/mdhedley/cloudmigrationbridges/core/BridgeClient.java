package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * Base Stage 2 wrapper exposing {@link #nativeClient()}, {@link #schemaMode()},
 * and ThreadLocal / bound AuditActor propagation.
 */
public class BridgeClient<TNative> {
    private final TNative nativeClient;
    private final SchemaMode schemaMode;
    private final AuditActor boundAuditActor;

    public BridgeClient(TNative nativeClient) {
        this(nativeClient, SchemaMode.BILINGUAL_NATIVE, null);
    }

    public BridgeClient(TNative nativeClient, SchemaMode schemaMode) {
        this(nativeClient, schemaMode, null);
    }

    public BridgeClient(TNative nativeClient, String rawSchemaMode) {
        this(nativeClient, SchemaMode.parse(rawSchemaMode), null);
    }

    protected BridgeClient(TNative nativeClient, SchemaMode schemaMode, AuditActor boundAuditActor) {
        this.nativeClient = Objects.requireNonNull(nativeClient, "nativeClient must not be null");
        this.schemaMode = schemaMode == null ? SchemaMode.BILINGUAL_NATIVE : schemaMode;
        this.boundAuditActor = boundAuditActor;
    }

    public TNative nativeClient() {
        return nativeClient;
    }

    public <U> U nativeClient(Class<U> expectedType) {
        Objects.requireNonNull(expectedType, "expectedType must not be null");
        return expectedType.cast(nativeClient);
    }

    public SchemaMode schemaMode() {
        return schemaMode;
    }

    public Optional<AuditActor> boundAuditActor() {
        return Optional.ofNullable(boundAuditActor);
    }

    public static Optional<AuditActor> currentAuditActor() {
        return AuditContext.current();
    }

    public Optional<AuditActor> effectiveAuditActor() {
        return AuditContext.current().or(this::boundAuditActor);
    }

    public AuditScope withAuditActor(AuditActor actor) {
        return AuditContext.open(actor);
    }

    public <R> R withAuditActor(AuditActor actor, Supplier<R> action) {
        return AuditContext.callWith(actor, action);
    }

    public void withAuditActor(AuditActor actor, Runnable action) {
        AuditContext.runWith(actor, action);
    }

    public BridgeClient<TNative> forAuditActor(AuditActor actor) {
        Objects.requireNonNull(actor, "actor must not be null");
        return new BridgeClient<>(nativeClient, schemaMode, actor);
    }

    public AuditHeaders buildAuditHeaders(AuditHeaderOptions options) {
        AuditHeaderOptions base = options == null ? AuditHeaderOptions.builder().build() : options;
        if (base.actor() != null) {
            return AuditHeaders.build(base);
        }
        AuditActor eff = effectiveAuditActor().orElse(null);
        return AuditHeaders.build(new AuditHeaderOptions(
                eff,
                base.srcOp(),
                base.gcsSrcOp(),
                base.traceId(),
                base.table(),
                base.collection(),
                base.maxReasonLen()));
    }
}

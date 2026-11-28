package dev.gcpbridges.core;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Idempotent, non-throwing AutoCloseable handle for a ThreadLocal AuditActor scope.
 */
public final class AuditScope implements AutoCloseable {
    private final AuditActor actor;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    AuditScope(AuditActor actor) {
        this.actor = Objects.requireNonNull(actor, "actor must not be null");
    }

    public AuditActor actor() {
        return actor;
    }

    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            AuditContext.pop(this);
        }
    }
}

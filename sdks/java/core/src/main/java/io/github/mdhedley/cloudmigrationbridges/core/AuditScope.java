package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Idempotent, non-throwing AutoCloseable handle for a ThreadLocal AuditActor scope.
 */
public final class AuditScope implements AutoCloseable {
    private final AuditActor actor;
    private final Runnable onClose;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    AuditScope(AuditActor actor) {
        this(actor, null);
    }

    AuditScope(AuditActor actor, Runnable onClose) {
        this.actor = Objects.requireNonNull(actor, "actor must not be null");
        this.onClose = onClose;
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
            try {
                AuditContext.pop(this);
            } finally {
                if (onClose != null) {
                    onClose.run();
                }
            }
        }
    }
}

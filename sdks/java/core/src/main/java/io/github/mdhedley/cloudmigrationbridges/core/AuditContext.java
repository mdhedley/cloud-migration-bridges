package io.github.mdhedley.cloudmigrationbridges.core;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * ThreadLocal stack manager for scoped AuditActor propagation.
 * Removes the ThreadLocal entry completely when empty to prevent thread-pool leaks.
 */
public final class AuditContext {
    private static final ThreadLocal<Deque<AuditScope>> SCOPES = new ThreadLocal<>();

    private AuditContext() {}

    public static AuditScope open(AuditActor actor) {
        return open(actor, null);
    }

    public static AuditScope open(AuditActor actor, Runnable onClose) {
        Objects.requireNonNull(actor, "actor must not be null");
        Deque<AuditScope> stack = SCOPES.get();
        if (stack == null) {
            stack = new ArrayDeque<>();
            SCOPES.set(stack);
        }
        AuditScope scope = new AuditScope(actor, onClose);
        stack.push(scope);
        return scope;
    }

    public static Optional<AuditActor> current() {
        Deque<AuditScope> stack = SCOPES.get();
        if (stack == null || stack.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(stack.peek().actor());
    }

    public static void runWith(AuditActor actor, Runnable action) {
        Objects.requireNonNull(action, "action must not be null");
        AuditScope scope = open(actor);
        try {
            action.run();
        } finally {
            scope.close();
        }
    }

    public static <R> R callWith(AuditActor actor, Supplier<R> action) {
        Objects.requireNonNull(action, "action must not be null");
        AuditScope scope = open(actor);
        try {
            return action.get();
        } finally {
            scope.close();
        }
    }

    static boolean isThreadLocalCleared() {
        return SCOPES.get() == null;
    }

    static void pop(AuditScope scope) {
        Deque<AuditScope> stack = SCOPES.get();
        if (stack == null) {
            return;
        }
        if (stack.peek() == scope) {
            stack.pop();
        } else {
            stack.removeFirstOccurrence(scope);
        }
        if (stack.isEmpty()) {
            SCOPES.remove();
        }
    }
}

package core

import "context"

type auditActorContextKey struct{}
type traceContextKey struct{}

// WithAuditActor returns a derived context carrying actor.
// If ctx is nil, context.Background() is used.
func WithAuditActor(ctx context.Context, actor AuditActor) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, auditActorContextKey{}, actor)
}

// AuditActorFromContext retrieves the scoped AuditActor from ctx, if present.
// Safe to call with a nil context.
func AuditActorFromContext(ctx context.Context) (AuditActor, bool) {
	if ctx == nil {
		return AuditActor{}, false
	}
	actor, ok := ctx.Value(auditActorContextKey{}).(AuditActor)
	return actor, ok
}

// WithTraceContext returns a derived context carrying tc.
// If ctx is nil, context.Background() is used.
func WithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, traceContextKey{}, tc)
}

// TraceContextFromContext retrieves the TraceContext from ctx, if present and valid.
// Safe to call with a nil context.
func TraceContextFromContext(ctx context.Context) (TraceContext, bool) {
	if ctx == nil {
		return TraceContext{}, false
	}
	tc, ok := ctx.Value(traceContextKey{}).(TraceContext)
	if !ok || !tc.IsValid() {
		return TraceContext{}, false
	}
	return tc, true
}

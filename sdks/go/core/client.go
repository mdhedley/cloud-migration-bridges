package core

import "context"

// ClientOption configures a BridgeClient.
type ClientOption func(*clientConfig) error

type clientConfig struct {
	schemaMode SchemaMode
	boundActor *AuditActor
}

// WithSchemaMode sets the SchemaMode on a BridgeClient (validated fail-closed).
func WithSchemaMode(mode SchemaMode) ClientOption {
	return func(cfg *clientConfig) error {
		parsed, err := ParseSchemaMode(string(mode))
		if err != nil {
			return err
		}
		cfg.schemaMode = parsed
		return nil
	}
}

// WithSchemaModeString parses and sets the SchemaMode from a raw string (fail-closed).
func WithSchemaModeString(raw string) ClientOption {
	return func(cfg *clientConfig) error {
		parsed, err := ParseSchemaMode(raw)
		if err != nil {
			return err
		}
		cfg.schemaMode = parsed
		return nil
	}
}

// WithBoundAuditActor binds a default AuditActor onto a BridgeClient.
func WithBoundAuditActor(actor AuditActor) ClientOption {
	return func(cfg *clientConfig) error {
		copyActor := actor
		cfg.boundActor = &copyActor
		return nil
	}
}

// BridgeClient wraps a typed native GCP client with Stage 2 SchemaMode and
// scoped audit actor propagation, exposing the underlying native client via Native().
type BridgeClient[TNative any] struct {
	native     TNative
	schemaMode SchemaMode
	boundActor *AuditActor
}

// NewBridgeClient constructs a BridgeClient wrapping native with optional ClientOptions.
// Defaults to SchemaMode BilingualNative.
func NewBridgeClient[TNative any](native TNative, opts ...ClientOption) (*BridgeClient[TNative], error) {
	cfg := clientConfig{
		schemaMode: BilingualNative,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}
	return &BridgeClient[TNative]{
		native:     native,
		schemaMode: cfg.schemaMode,
		boundActor: cfg.boundActor,
	}, nil
}

// Native returns the underlying first-party GCP client (Stage 3 escape hatch).
func (c *BridgeClient[TNative]) Native() TNative {
	return c.native
}

// SchemaMode returns the active SchemaMode for this client.
func (c *BridgeClient[TNative]) SchemaMode() SchemaMode {
	if c.schemaMode == "" {
		return BilingualNative
	}
	return c.schemaMode
}

// BoundAuditActor returns the client-bound AuditActor, if one was configured.
func (c *BridgeClient[TNative]) BoundAuditActor() (AuditActor, bool) {
	if c.boundActor == nil {
		return AuditActor{}, false
	}
	return *c.boundActor, true
}

// WithBoundAuditActor returns a lightweight immutable view sharing the same
// native client and SchemaMode with actor pinned as its bound AuditActor.
// The original client is never mutated.
func (c *BridgeClient[TNative]) WithBoundAuditActor(actor AuditActor) *BridgeClient[TNative] {
	copyActor := actor
	return &BridgeClient[TNative]{
		native:     c.native,
		schemaMode: c.SchemaMode(),
		boundActor: &copyActor,
	}
}

// EffectiveAuditActor resolves the active AuditActor for ctx: an ambient actor
// attached via WithAuditActor(ctx, ...) takes precedence over the client's
// bound actor. Safe to call with a nil context.
func (c *BridgeClient[TNative]) EffectiveAuditActor(ctx context.Context) (AuditActor, bool) {
	if actor, ok := AuditActorFromContext(ctx); ok {
		return actor, true
	}
	return c.BoundAuditActor()
}

// AuditHeaders builds Layers 2–3 GCP audit metadata using ctx's ambient actor
// (or bound actor fallback) and ambient TraceContext (if opts.TraceID is empty).
func (c *BridgeClient[TNative]) AuditHeaders(ctx context.Context, opts AuditHeaderOptions) AuditHeaders {
	if opts.Actor == nil {
		if actor, ok := c.EffectiveAuditActor(ctx); ok {
			opts.Actor = &actor
		}
	}
	if opts.TraceID == "" {
		if tc, ok := TraceContextFromContext(ctx); ok {
			opts.TraceID = tc.TraceID
		}
	}
	return BuildAuditHeaders(opts)
}

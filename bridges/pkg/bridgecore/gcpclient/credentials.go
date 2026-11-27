package gcpclient

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc/credentials"
)

// ErrMissingBearerToken is returned by BearerTokenCredentials.GetRequestMetadata
// when no bearer token is available and WithAllowEmptyToken(true) is not set.
var ErrMissingBearerToken = errors.New("gcpclient: bearer token missing")

// TokenProvider dynamically resolves a GCP OAuth2/STS bearer token for an RPC.
type TokenProvider func(ctx context.Context) (string, error)

type bearerTokenContextKey struct{}
type requestReasonContextKey struct{}

// WithBearerToken attaches a per-RPC bearer token to ctx (used by bridgecore/auth).
func WithBearerToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, bearerTokenContextKey{}, token)
}

// BearerTokenFromContext extracts the per-RPC bearer token from ctx, if present.
func BearerTokenFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	tok, ok := ctx.Value(bearerTokenContextKey{}).(string)
	tok = strings.TrimSpace(tok)
	if !ok || tok == "" {
		return "", false
	}
	return tok, true
}

// WithRequestReason attaches a Layer-2 Cloud Audit X-Goog-Request-Reason value to ctx.
func WithRequestReason(ctx context.Context, reason string) context.Context {
	return context.WithValue(ctx, requestReasonContextKey{}, reason)
}

// RequestReasonFromContext extracts the X-Goog-Request-Reason string from ctx, if present.
func RequestReasonFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	r, ok := ctx.Value(requestReasonContextKey{}).(string)
	r = strings.TrimSpace(r)
	if !ok || r == "" {
		return "", false
	}
	return r, true
}

type bearerConfig struct {
	allowInsecure bool
	allowEmpty    bool
}

// BearerOption configures BearerTokenCredentials.
type BearerOption func(*bearerConfig)

// WithAllowInsecureTransport permits sending bearer tokens over plaintext gRPC
// connections (e.g., local emulator / bufconn tests). Default is false (TLS required).
func WithAllowInsecureTransport(allow bool) BearerOption {
	return func(c *bearerConfig) { c.allowInsecure = allow }
}

// WithAllowEmptyToken allows RPCs without a bearer token to proceed without an
// authorization header instead of failing closed. Default is false.
func WithAllowEmptyToken(allow bool) BearerOption {
	return func(c *bearerConfig) { c.allowEmpty = allow }
}

// BearerTokenCredentials implements google.golang.org/grpc/credentials.PerRPCCredentials
// for per-RPC principal multiplexing (Layer 1 IAM + Layer 2 X-Goog-Request-Reason).
type BearerTokenCredentials struct {
	provider TokenProvider
	cfg      bearerConfig
}

var _ credentials.PerRPCCredentials = (*BearerTokenCredentials)(nil)

// NewBearerTokenCredentials constructs PerRPCCredentials backed by provider.
// If a bearer token is explicitly attached to ctx via WithBearerToken, the
// context token takes precedence over provider.
func NewBearerTokenCredentials(provider TokenProvider, opts ...BearerOption) *BearerTokenCredentials {
	var cfg bearerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &BearerTokenCredentials{
		provider: provider,
		cfg:      cfg,
	}
}

// NewContextBearerCredentials constructs PerRPCCredentials that reads the bearer
// token solely from the RPC context via WithBearerToken.
func NewContextBearerCredentials(opts ...BearerOption) *BearerTokenCredentials {
	return NewBearerTokenCredentials(nil, opts...)
}

// GetRequestMetadata builds a fresh per-RPC metadata map with normalized
// "authorization": "Bearer <token>" and optional "x-goog-request-reason".
// Raw token values are never included in returned error messages.
func (c *BearerTokenCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	var token string
	if ctxTok, ok := BearerTokenFromContext(ctx); ok {
		token = ctxTok
	} else if c.provider != nil {
		provided, err := c.provider(ctx)
		if err != nil {
			// Do not interpolate any raw token value; return provider error cleanly.
			return nil, errors.New("gcpclient: token provider failed: " + sanitizeTokenError(err, provided))
		}
		token = strings.TrimSpace(provided)
	}

	token = stripBearerPrefix(token)

	md := make(map[string]string, 2)
	if token == "" {
		if !c.cfg.allowEmpty {
			return nil, ErrMissingBearerToken
		}
	} else {
		md["authorization"] = "Bearer " + token
	}

	if reason, ok := RequestReasonFromContext(ctx); ok {
		md["x-goog-request-reason"] = reason
	}
	return md, nil
}

// RequireTransportSecurity reports whether TLS is required before transmitting credentials.
// Defaults to true unless WithAllowInsecureTransport(true) was explicitly configured.
func (c *BearerTokenCredentials) RequireTransportSecurity() bool {
	return !c.cfg.allowInsecure
}

func stripBearerPrefix(tok string) string {
	tok = strings.TrimSpace(tok)
	for {
		if strings.EqualFold(tok, "bearer") {
			return ""
		}
		if len(tok) >= 7 && strings.EqualFold(tok[:7], "bearer ") {
			tok = strings.TrimSpace(tok[7:])
			continue
		}
		if len(tok) > 6 && strings.EqualFold(tok[:6], "bearer") && (tok[6] == '\t' || tok[6] == '\r' || tok[6] == '\n') {
			tok = strings.TrimSpace(tok[6:])
			continue
		}
		return tok
	}
}

func sanitizeTokenError(err error, maybeToken string) string {
	msg := err.Error()
	trimmed := strings.TrimSpace(maybeToken)
	if trimmed != "" && strings.Contains(msg, trimmed) {
		return "[redacted]"
	}
	stripped := stripBearerPrefix(maybeToken)
	if stripped != "" && strings.Contains(msg, stripped) {
		return "[redacted]"
	}
	return msg
}

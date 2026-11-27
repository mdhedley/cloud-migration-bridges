package codec

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// SchemaMode controls whether bridge payloads are stored as clean native GCP
// documents/messages with optional companion metadata (BILINGUAL_NATIVE, default)
// or wrapped in strict lossless wire envelopes (STRICT_ENVELOPE).
type SchemaMode string

const (
	SchemaModeBilingualNative SchemaMode = "BILINGUAL_NATIVE"
	SchemaModeStrictEnvelope  SchemaMode = "STRICT_ENVELOPE"
)

// Environment variable names consulted for SchemaMode resolution in strict precedence order.
const (
	EnvSchemaMode  = "SCHEMA_MODE"
	EnvDataMode    = "DATA_MODE"
	EnvMessageMode = "MESSAGE_MODE"
)

// Companion metadata field and header constants shared across all bridges.
const (
	MetaBridgeMeta       = "_bridge_meta"
	MetaBridgeTypes      = "_bridge_types"
	MetaHeaderPrefix     = "x-bridge-"
	MetaHeaderSchemaMode = "x-bridge-schema-mode"
	MetaHeaderActorToken = "X-Bridge-Actor-Token"
	MetaHeaderAuditActor = "x-bridge-audit-actor"
	MetaHeaderSourceOp   = "x-bridge-source-op"
	MetaHeaderEncoding   = "x-bridge-encoding"
	MetaHeaderVersion    = "x-bridge-version"
)

// ParseSchemaMode parses a case-insensitive schema mode string.
// Empty/whitespace input defaults to SchemaModeBilingualNative; invalid values return an error.
func ParseSchemaMode(raw string) (SchemaMode, error) {
	trimmed := strings.ToUpper(strings.TrimSpace(raw))
	if trimmed == "" {
		return SchemaModeBilingualNative, nil
	}
	switch SchemaMode(trimmed) {
	case SchemaModeBilingualNative:
		return SchemaModeBilingualNative, nil
	case SchemaModeStrictEnvelope:
		return SchemaModeStrictEnvelope, nil
	default:
		return "", fmt.Errorf("codec: invalid schema mode %q (expected %s or %s)", raw, SchemaModeBilingualNative, SchemaModeStrictEnvelope)
	}
}

// SchemaModeFromEnv resolves SchemaMode from process environment variables with
// precedence SCHEMA_MODE -> DATA_MODE -> MESSAGE_MODE -> BILINGUAL_NATIVE.
func SchemaModeFromEnv() (SchemaMode, error) {
	return SchemaModeFromLookup(os.LookupEnv)
}

// SchemaModeFromLookup resolves SchemaMode via lookup with strict precedence:
// SCHEMA_MODE -> DATA_MODE -> MESSAGE_MODE -> default BILINGUAL_NATIVE.
// If the highest-precedence non-empty variable holds an invalid value, an error
// is returned rather than silently falling through.
func SchemaModeFromLookup(lookup func(string) (string, bool)) (SchemaMode, error) {
	if lookup == nil {
		return SchemaModeBilingualNative, nil
	}
	for _, envKey := range []string{EnvSchemaMode, EnvDataMode, EnvMessageMode} {
		if raw, ok := lookup(envKey); ok && strings.TrimSpace(raw) != "" {
			mode, err := ParseSchemaMode(raw)
			if err != nil {
				return "", fmt.Errorf("codec: %s: %w", envKey, err)
			}
			return mode, nil
		}
	}
	return SchemaModeBilingualNative, nil
}

// IsBilingualNative reports whether m is SchemaModeBilingualNative (or empty default).
func (m SchemaMode) IsBilingualNative() bool {
	return m == "" || m == SchemaModeBilingualNative
}

// IsStrictEnvelope reports whether m is SchemaModeStrictEnvelope.
func (m SchemaMode) IsStrictEnvelope() bool {
	return m == SchemaModeStrictEnvelope
}

// String returns the canonical string representation of m.
func (m SchemaMode) String() string {
	if m == "" {
		return string(SchemaModeBilingualNative)
	}
	return string(m)
}

// MarshalText implements encoding.TextMarshaler.
func (m SchemaMode) MarshalText() ([]byte, error) {
	parsed, err := ParseSchemaMode(string(m))
	if err != nil {
		return nil, err
	}
	return []byte(parsed), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (m *SchemaMode) UnmarshalText(text []byte) error {
	parsed, err := ParseSchemaMode(string(text))
	if err != nil {
		return err
	}
	*m = parsed
	return nil
}

// IsBridgeMetadataKey reports whether key is an internal bridge companion
// metadata key (_bridge_meta, _bridge_types, or case-insensitive prefix x-bridge-).
func IsBridgeMetadataKey(key string) bool {
	if key == MetaBridgeMeta || key == MetaBridgeTypes {
		return true
	}
	return strings.HasPrefix(strings.ToLower(key), MetaHeaderPrefix)
}

// FormatBridgeHeader normalizes name into lowercase "x-bridge-<suffix>" without
// duplicating the "x-bridge-" prefix.
func FormatBridgeHeader(name string) string {
	lower := strings.ToLower(strings.TrimSpace(name))
	lower = strings.TrimPrefix(lower, MetaHeaderPrefix)
	return MetaHeaderPrefix + lower
}

// StripBridgeMetadata returns a shallow copy of in with all internal bridge
// metadata keys removed. The input map is never mutated.
func StripBridgeMetadata[V any](in map[string]V) map[string]V {
	if in == nil {
		return nil
	}
	out := make(map[string]V, len(in))
	for k, v := range in {
		if !IsBridgeMetadataKey(k) {
			out[k] = v
		}
	}
	return out
}

// UnmappedFeatureReporter records encounters with source-cloud features that are
// degraded or unmapped on the target GCP backend.
//
// *telemetry.Metrics structurally satisfies this interface without introducing
// a package import cycle.
type UnmappedFeatureReporter interface {
	ReportUnmappedFeature(ctx context.Context, bridge, feature, detail string)
}

// NopUnmappedFeatureReporter discards all unmapped feature warnings.
type NopUnmappedFeatureReporter struct{}

// ReportUnmappedFeature is a no-op.
func (NopUnmappedFeatureReporter) ReportUnmappedFeature(context.Context, string, string, string) {}

// FuncUnmappedFeatureReporter adapts a plain function to UnmappedFeatureReporter.
type FuncUnmappedFeatureReporter func(ctx context.Context, bridge, feature, detail string)

// ReportUnmappedFeature invokes f if non-nil.
func (f FuncUnmappedFeatureReporter) ReportUnmappedFeature(ctx context.Context, bridge, feature, detail string) {
	if f != nil {
		f(ctx, bridge, feature, detail)
	}
}

// CompositeUnmappedFeatureReporter logs unmapped features as structured slog
// warnings and invokes an optional metrics callback (such as telemetry.Metrics.RecordUnmappedFeature).
type CompositeUnmappedFeatureReporter struct {
	Logger  *slog.Logger
	OnCount func(bridge, feature string)
}

// ReportUnmappedFeature emits a WARN log entry (if Logger != nil) and increments
// the counter callback (if OnCount != nil).
func (c *CompositeUnmappedFeatureReporter) ReportUnmappedFeature(ctx context.Context, bridge, feature, detail string) {
	if c == nil {
		return
	}
	if c.OnCount != nil {
		c.OnCount(bridge, feature)
	}
	if c.Logger != nil {
		c.Logger.WarnContext(ctx, "unmapped feature encountered",
			slog.String("bridge", bridge),
			slog.String("feature", feature),
			slog.String("detail", detail),
		)
	}
}

type unmappedReporterContextKey struct{}

// WithUnmappedFeatureReporter attaches r to ctx.
func WithUnmappedFeatureReporter(ctx context.Context, r UnmappedFeatureReporter) context.Context {
	return context.WithValue(ctx, unmappedReporterContextKey{}, r)
}

// UnmappedFeatureReporterFromContext extracts an UnmappedFeatureReporter from
// ctx, returning NopUnmappedFeatureReporter{} if none is attached.
func UnmappedFeatureReporterFromContext(ctx context.Context) UnmappedFeatureReporter {
	if ctx != nil {
		if r, ok := ctx.Value(unmappedReporterContextKey{}).(UnmappedFeatureReporter); ok && r != nil {
			return r
		}
	}
	return NopUnmappedFeatureReporter{}
}

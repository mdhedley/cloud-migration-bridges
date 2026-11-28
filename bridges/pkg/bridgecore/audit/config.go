package audit

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// EnvAuditProfile selects the Layer 4 audit logging profile.
	EnvAuditProfile = "AUDIT_PROFILE"
	// EnvAuditLogRawKeys enables logging unhashed raw resource keys when "true" (default: false).
	EnvAuditLogRawKeys = "AUDIT_LOG_RAW_KEYS"
	// EnvAuditReadSampleRate sets optional [0.0, 1.0] DATA_READ sampling under mutations_and_denials.
	EnvAuditReadSampleRate = "AUDIT_READ_SAMPLE_RATE"
	// SchemaVersionV1 is the canonical Layer 4 structured audit log schema version.
	SchemaVersionV1 = "bridge.audit.v1"
)

// Profile controls Layer 4 bridge.audit.v1 emission volume while always
// preserving 100% of DENY and admin activity records.
type Profile string

const (
	// ProfileMutationsAndDenials is the default production profile: emits 100%
	// of DENY, ADMIN_READ, ADMIN_WRITE, DATA_WRITE, and AUTH records, and
	// samples DATA_READ via Config.DataReadSampleRate.
	ProfileMutationsAndDenials Profile = "mutations_and_denials"
	// ProfileComplianceStrict emits 100% of all categories (including DATA_READ).
	ProfileComplianceStrict Profile = "compliance_strict"
	// ProfileMinimal emits 100% of DENY and ADMIN_READ/ADMIN_WRITE only.
	ProfileMinimal Profile = "minimal"
)

// Valid reports whether p is one of the three canonical AUDIT_PROFILE values.
func (p Profile) Valid() bool {
	switch p {
	case ProfileMutationsAndDenials, ProfileComplianceStrict, ProfileMinimal:
		return true
	default:
		return false
	}
}

// ParseProfile parses raw case-insensitively. Empty input defaults to
// ProfileMutationsAndDenials; invalid values fail closed with an error.
func ParseProfile(raw string) (Profile, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		return ProfileMutationsAndDenials, nil
	}
	p := Profile(trimmed)
	if !p.Valid() {
		return "", fmt.Errorf("audit: invalid AUDIT_PROFILE %q (expected %s, %s, or %s)",
			raw, ProfileMutationsAndDenials, ProfileComplianceStrict, ProfileMinimal)
	}
	return p, nil
}

// Config configures a Layer 4 audit Emitter.
type Config struct {
	// Profile selects AUDIT_PROFILE (default: ProfileMutationsAndDenials).
	Profile Profile
	// LogRawKeys enables emitting rawKey alongside keyHash when true (default: false).
	LogRawKeys bool
	// KeyHashSalt optionally sets a shared HMAC-SHA256 salt for keyHash.
	// If empty, a 32-byte CSPRNG salt is generated via crypto/rand at NewEmitter.
	KeyHashSalt []byte
	// DataReadSampleRate controls [0.0, 1.0] DATA_READ sampling under
	// ProfileMutationsAndDenials (default 0.0).
	DataReadSampleRate float64
	// MaxRequestReason bounds Layer 2 X-Goog-Request-Reason length
	// (default 256, hard-capped at HardMaxRequestReasonLen = 512).
	MaxRequestReason int
	// Sink receives emitted Layer 4 records (default: JSONWriterSink(os.Stdout)).
	Sink Sink
	// Clock overrides timestamp generation for deterministic tests (default UTC now).
	Clock func() time.Time
	// RandFloat64 overrides [0.0, 1.0) sampling RNG for deterministic tests.
	RandFloat64 func() float64
}

// Validate checks Config invariants and fails closed on invalid settings.
func (c Config) Validate() error {
	if c.Profile != "" && !c.Profile.Valid() {
		return fmt.Errorf("audit: invalid profile %q", c.Profile)
	}
	if math.IsNaN(c.DataReadSampleRate) || c.DataReadSampleRate < 0 || c.DataReadSampleRate > 1 {
		return fmt.Errorf("audit: DataReadSampleRate must be in [0.0, 1.0], got %v", c.DataReadSampleRate)
	}
	if c.MaxRequestReason < 0 {
		return fmt.Errorf("audit: MaxRequestReason must be >= 0, got %d", c.MaxRequestReason)
	}
	return nil
}

// ConfigFromEnv parses audit configuration from process environment variables.
func ConfigFromEnv() (Config, error) {
	return ConfigFromLookup(os.LookupEnv)
}

// ConfigFromLookup parses AUDIT_PROFILE, AUDIT_LOG_RAW_KEYS, and optional
// AUDIT_READ_SAMPLE_RATE via lookup, failing closed on malformed values.
func ConfigFromLookup(lookup func(string) (string, bool)) (Config, error) {
	cfg := Config{
		Profile:          ProfileMutationsAndDenials,
		MaxRequestReason: DefaultMaxRequestReasonLen,
	}
	if lookup == nil {
		return cfg, nil
	}
	if raw, ok := lookup(EnvAuditProfile); ok && strings.TrimSpace(raw) != "" {
		p, err := ParseProfile(raw)
		if err != nil {
			return Config{}, err
		}
		cfg.Profile = p
	}
	if raw, ok := lookup(EnvAuditLogRawKeys); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("audit: invalid boolean for %s=%q: %w", EnvAuditLogRawKeys, raw, err)
		}
		cfg.LogRawKeys = v
	}
	if raw, ok := lookup(EnvAuditReadSampleRate); ok && strings.TrimSpace(raw) != "" {
		f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
		if err != nil || math.IsNaN(f) || f < 0 || f > 1 {
			return Config{}, fmt.Errorf("audit: invalid float in [0.0, 1.0] for %s=%q", EnvAuditReadSampleRate, raw)
		}
		cfg.DataReadSampleRate = f
	}
	return cfg, nil
}

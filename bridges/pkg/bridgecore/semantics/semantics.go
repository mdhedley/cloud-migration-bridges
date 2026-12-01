// Package semantics implements fail-loudly semantic fidelity guards across
// migration bridges (F34).
package semantics

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

const (
	EnvSemanticMode          = "BRIDGE_SEMANTIC_MODE"
	EnvAllowRelaxedSemantics = "BRIDGE_ALLOW_RELAXED_SEMANTICS"
	EnvMaxLeaseDuration      = "BRIDGE_MAX_LEASE_DURATION"
	EnvBridgeCPUIdle         = "BRIDGE_CPU_IDLE"
	EnvCloudRunCPUIdle       = "CLOUD_RUN_CPU_IDLE"

	HeaderErrorOrigin         = errmap.HeaderBridgeErrorOrigin
	ErrorOriginSemanticStrict = string(errmap.OriginBridgeSemanticStrict)

	ModeStrict     = "strict"
	ModeRelaxedAll = "relaxed_all"

	MetricModeStrictRejected = "strict_rejected"
	MetricModeRelaxedAllowed = "relaxed_allowed"

	DefaultMaxLeaseDuration = 12 * time.Hour
)

// Canonical semantic guard IDs defined by docs/architecture/08-*.md §5.1.
const (
	GuardDDBGSIConsistentRead             = "ddb.gsi_consistent_read"
	GuardDDBTransactLimitExceeded         = "ddb.transact_limit_exceeded"
	GuardCosmosUnsupportedSQLBuiltin      = "cosmos.unsupported_sql_builtin"
	GuardCosmosConsistencyLevelMismatch   = "cosmos.consistency_level_mismatch"
	GuardSQSVisibilityExceedsMaxHeartbeat = "sqs.visibility_exceeds_max_heartbeat"
	GuardS3NonUniformACLGrant             = "s3.non_uniform_acl_grant"
	GuardAzBlobPageBlobUnsupported        = "azblob.pageblob_unaligned_or_unsupported"
	GuardNoSQLResidualScanLimitExceeded   = "nosql.residual_scan_limit_exceeded"
)

// GuardDef describes a canonical semantic guard and its relaxability policy.
type GuardDef struct {
	ID                string
	Relaxable         bool
	DefaultHTTPStatus int
	DefaultCode       string
	DefaultSubStatus  int
	HasSubStatus      bool
}

var canonicalGuards = map[string]GuardDef{
	GuardDDBGSIConsistentRead: {
		ID:                GuardDDBGSIConsistentRead,
		Relaxable:         true,
		DefaultHTTPStatus: 400,
		DefaultCode:       "ValidationException",
	},
	GuardDDBTransactLimitExceeded: {
		ID:                GuardDDBTransactLimitExceeded,
		Relaxable:         false,
		DefaultHTTPStatus: 400,
		DefaultCode:       "ValidationException",
	},
	GuardCosmosUnsupportedSQLBuiltin: {
		ID:                GuardCosmosUnsupportedSQLBuiltin,
		Relaxable:         false,
		DefaultHTTPStatus: 400,
		DefaultCode:       "BadRequest",
		DefaultSubStatus:  1001,
		HasSubStatus:      true,
	},
	GuardCosmosConsistencyLevelMismatch: {
		ID:                GuardCosmosConsistencyLevelMismatch,
		Relaxable:         true,
		DefaultHTTPStatus: 400,
		DefaultCode:       "BadRequest",
	},
	GuardSQSVisibilityExceedsMaxHeartbeat: {
		ID:                GuardSQSVisibilityExceedsMaxHeartbeat,
		Relaxable:         true,
		DefaultHTTPStatus: 400,
		DefaultCode:       "InvalidParameterValue",
	},
	GuardS3NonUniformACLGrant: {
		ID:                GuardS3NonUniformACLGrant,
		Relaxable:         true,
		DefaultHTTPStatus: 400,
		DefaultCode:       "AccessControlListNotSupported",
	},
	GuardAzBlobPageBlobUnsupported: {
		ID:                GuardAzBlobPageBlobUnsupported,
		Relaxable:         false,
		DefaultHTTPStatus: 400,
		DefaultCode:       "InvalidBlobType",
	},
	GuardNoSQLResidualScanLimitExceeded: {
		ID:                GuardNoSQLResidualScanLimitExceeded,
		Relaxable:         false,
		DefaultHTTPStatus: 400,
		DefaultCode:       "ValidationException",
	},
}

// LookupGuard returns the canonical GuardDef for id when registered.
func LookupGuard(id string) (GuardDef, bool) {
	def, ok := canonicalGuards[strings.TrimSpace(id)]
	return def, ok
}

// Catalog returns a deterministic slice of all canonical guard definitions.
func Catalog() []GuardDef {
	order := []string{
		GuardDDBGSIConsistentRead,
		GuardDDBTransactLimitExceeded,
		GuardCosmosUnsupportedSQLBuiltin,
		GuardCosmosConsistencyLevelMismatch,
		GuardSQSVisibilityExceedsMaxHeartbeat,
		GuardS3NonUniformACLGrant,
		GuardAzBlobPageBlobUnsupported,
		GuardNoSQLResidualScanLimitExceeded,
	}
	out := make([]GuardDef, 0, len(order))
	for _, id := range order {
		out = append(out, canonicalGuards[id])
	}
	return out
}

// Config configures strict semantic fidelity guards.
type Config struct {
	Mode             string
	AllowRelaxed     []string
	MaxLeaseDuration time.Duration
	CPUIdle          bool
}

// DefaultConfig returns the production-safe default strict semantics configuration.
func DefaultConfig() Config {
	return Config{
		Mode:             ModeStrict,
		MaxLeaseDuration: DefaultMaxLeaseDuration,
	}
}

// ConfigFromLookup parses strict semantic configuration from lookup, failing
// closed on invalid modes, non-positive durations, or malformed booleans.
func ConfigFromLookup(lookup func(string) (string, bool)) (Config, error) {
	cfg := DefaultConfig()
	if lookup == nil {
		return cfg, nil
	}
	if raw, ok := lookup(EnvSemanticMode); ok && strings.TrimSpace(raw) != "" {
		cfg.Mode = strings.ToLower(strings.TrimSpace(raw))
	}
	if raw, ok := lookup(EnvAllowRelaxedSemantics); ok && strings.TrimSpace(raw) != "" {
		for _, part := range strings.Split(raw, ",") {
			if p := strings.TrimSpace(part); p != "" {
				cfg.AllowRelaxed = append(cfg.AllowRelaxed, p)
			}
		}
	}
	if raw, ok := lookup(EnvMaxLeaseDuration); ok && strings.TrimSpace(raw) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil || d <= 0 {
			return Config{}, fmt.Errorf("semantics: invalid %s=%q (must be a positive Go duration): %w", EnvMaxLeaseDuration, raw, err)
		}
		cfg.MaxLeaseDuration = d
	}
	if raw, ok := lookup(EnvBridgeCPUIdle); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("semantics: invalid boolean for %s=%q: %w", EnvBridgeCPUIdle, raw, err)
		}
		cfg.CPUIdle = v
	} else if raw, ok := lookup(EnvCloudRunCPUIdle); ok && strings.TrimSpace(raw) != "" {
		v, err := strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return Config{}, fmt.Errorf("semantics: invalid boolean for %s=%q: %w", EnvCloudRunCPUIdle, raw, err)
		}
		cfg.CPUIdle = v
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks Config invariants. Zero values for Mode and MaxLeaseDuration
// are treated as defaults so Go struct literals remain backward-compatible.
func (c Config) Validate() error {
	mode := strings.ToLower(strings.TrimSpace(c.Mode))
	if mode == "" {
		mode = ModeStrict
	}
	if mode != ModeStrict && mode != ModeRelaxedAll {
		return fmt.Errorf("semantics: invalid %s=%q (expected %q or %q)", EnvSemanticMode, c.Mode, ModeStrict, ModeRelaxedAll)
	}
	if c.MaxLeaseDuration < 0 {
		return fmt.Errorf("semantics: MaxLeaseDuration must be positive, got %v", c.MaxLeaseDuration)
	}
	return nil
}

// Evaluator evaluates semantic fidelity guards, records telemetry/logs, and
// tags request contexts for passive observe correlation.
type Evaluator struct {
	bridgeName       string
	mode             string
	allowSet         map[string]bool
	maxLeaseDuration time.Duration
	cpuIdle          bool
	metrics          *telemetry.Metrics
	logger           *slog.Logger
}

// NewEvaluator validates cfg and constructs an Evaluator. Non-relaxable guards
// are never added to the effective relax allowlist even if listed in cfg.AllowRelaxed.
func NewEvaluator(cfg Config, bridgeName string, metrics *telemetry.Metrics, logger *slog.Logger) (*Evaluator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	mode := strings.ToLower(strings.TrimSpace(cfg.Mode))
	if mode == "" {
		mode = ModeStrict
	}
	maxLease := cfg.MaxLeaseDuration
	if maxLease == 0 {
		maxLease = DefaultMaxLeaseDuration
	}
	if strings.TrimSpace(bridgeName) == "" {
		bridgeName = "gcp-migration-bridge"
	}
	if logger == nil {
		logger = slog.Default()
	}

	allowSet := make(map[string]bool)
	for _, raw := range cfg.AllowRelaxed {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		def, ok := LookupGuard(id)
		if !ok {
			logger.Warn("ignoring unknown semantic guard in BRIDGE_ALLOW_RELAXED_SEMANTICS", slog.String("guard_id", id))
			continue
		}
		if !def.Relaxable {
			logger.Warn("refusing to relax non-relaxable semantic guard", slog.String("guard_id", id))
			continue
		}
		allowSet[id] = true
	}

	if mode == ModeRelaxedAll {
		logger.Warn("BRIDGE_SEMANTIC_MODE=relaxed_all active; relaxable guards downgraded to warnings while non-relaxable guards remain strict")
	}

	return &Evaluator{
		bridgeName:       bridgeName,
		mode:             mode,
		allowSet:         allowSet,
		maxLeaseDuration: maxLease,
		cpuIdle:          cfg.CPUIdle,
		metrics:          metrics,
		logger:           logger,
	}, nil
}

// Mode returns the effective semantic mode ("strict" or "relaxed_all").
func (e *Evaluator) Mode() string {
	if e == nil || e.mode == "" {
		return ModeStrict
	}
	return e.mode
}

// MaxLeaseDuration returns the configured max SQS/lease heartbeat duration.
func (e *Evaluator) MaxLeaseDuration() time.Duration {
	if e == nil || e.maxLeaseDuration <= 0 {
		return DefaultMaxLeaseDuration
	}
	return e.maxLeaseDuration
}

// CPUIdle reports whether Cloud Run / bridge cpu_idle mode is active.
func (e *Evaluator) CPUIdle() bool {
	if e == nil {
		return false
	}
	return e.cpuIdle
}

// IsRelaxed reports whether guardID is effectively relaxed. Non-relaxable and
// unknown guards always return false even under BRIDGE_SEMANTIC_MODE=relaxed_all.
func (e *Evaluator) IsRelaxed(guardID string) bool {
	if e == nil {
		return false
	}
	def, ok := LookupGuard(guardID)
	if !ok || !def.Relaxable {
		return false
	}
	return e.mode == ModeRelaxedAll || e.allowSet[def.ID]
}

// RecordRelaxed records a relaxed semantic guard execution (both Prometheus
// counters, structured warning log, and observe context tagging).
func (e *Evaluator) RecordRelaxed(ctx context.Context, guardID, sourceOp, reason string) {
	if e == nil {
		return
	}
	if sourceOp == "" {
		sourceOp = "unknown"
	}
	e.metrics.RecordSemanticRejection(e.bridgeName, sourceOp, guardID, MetricModeRelaxedAllowed)
	e.metrics.RecordUnmappedFeature(e.bridgeName, guardID)
	RecordContextGuard(ctx, guardID, MetricModeRelaxedAllowed)
	RecordContextUnmappedFeature(ctx, guardID)
	telemetry.LoggerWithContext(ctx, e.logger).Warn(
		"semantic guard relaxed",
		slog.String("bridge", e.bridgeName),
		slog.String("sourceOp", sourceOp),
		slog.String("semantic_guard", guardID),
		slog.String("mode", MetricModeRelaxedAllowed),
		slog.String("reason", reason),
	)
}

// Check enforces guardID for sourceOp. When relaxed (and guardID is relaxable),
// it records relaxed telemetry and returns nil. Otherwise it increments the
// strict_rejected metric, tags observe context, and returns a *errmap.DomainError
// with Origin=OriginBridgeSemanticStrict and X-Bridge-Error-Origin stamped.
func (e *Evaluator) Check(ctx context.Context, guardID, sourceOp, message string, customErr *errmap.DomainError) error {
	if e.IsRelaxed(guardID) {
		e.RecordRelaxed(ctx, guardID, sourceOp, message)
		return nil
	}

	bridgeName := "gcp-migration-bridge"
	if e != nil {
		bridgeName = e.bridgeName
	}
	if sourceOp == "" {
		sourceOp = "unknown"
	}
	if e != nil {
		e.metrics.RecordSemanticRejection(bridgeName, sourceOp, guardID, MetricModeStrictRejected)
	}
	RecordContextGuard(ctx, guardID, MetricModeStrictRejected)

	def, ok := LookupGuard(guardID)
	if !ok {
		def = GuardDef{
			ID:                guardID,
			Relaxable:         false,
			DefaultHTTPStatus: 400,
			DefaultCode:       "ValidationException",
		}
	}

	var de *errmap.DomainError
	if customErr != nil {
		cp := *customErr
		if customErr.ExtraHeaders != nil {
			cp.ExtraHeaders = maps.Clone(customErr.ExtraHeaders)
		}
		de = &cp
	} else {
		de = &errmap.DomainError{
			Kind:         errmap.KindInvalidArgument,
			Code:         def.DefaultCode,
			HTTPStatus:   def.DefaultHTTPStatus,
			SubStatus:    def.DefaultSubStatus,
			HasSubStatus: def.HasSubStatus,
		}
	}

	if de.Kind == "" {
		de.Kind = errmap.KindInvalidArgument
	}
	if de.HTTPStatus == 0 {
		de.HTTPStatus = def.DefaultHTTPStatus
	}
	if de.Code == "" {
		de.Code = def.DefaultCode
	}
	if !de.HasSubStatus && def.HasSubStatus {
		de.SubStatus = def.DefaultSubStatus
		de.HasSubStatus = true
	}
	if message != "" {
		de.Message = message
	}
	de.Origin = errmap.OriginBridgeSemanticStrict
	if de.ExtraHeaders == nil {
		de.ExtraHeaders = make(map[string]string, 1)
	}
	de.ExtraHeaders[HeaderErrorOrigin] = ErrorOriginSemanticStrict
	return de
}

// TriggeredEvent captures semantic guard and unmapped feature signals recorded
// on a request context for passive observe correlation.
type TriggeredEvent struct {
	SemanticGuard   string
	UnmappedFeature string
	Mode            string
}

type eventTrackerKey struct{}

// EventTracker collects semantic guard / unmapped feature signals during a single HTTP request.
type EventTracker struct {
	mu              sync.Mutex
	semanticGuard   string
	unmappedFeature string
	mode            string
}

// WithEventTracker attaches a fresh EventTracker to ctx.
func WithEventTracker(ctx context.Context) (context.Context, *EventTracker) {
	if ctx == nil {
		ctx = context.Background()
	}
	t := &EventTracker{}
	return context.WithValue(ctx, eventTrackerKey{}, t), t
}

// EventTrackerFromContext retrieves the EventTracker from ctx, if present.
func EventTrackerFromContext(ctx context.Context) *EventTracker {
	if ctx == nil {
		return nil
	}
	t, _ := ctx.Value(eventTrackerKey{}).(*EventTracker)
	return t
}

// RecordContextGuard tags ctx's EventTracker with guardID and mode (no-op if no tracker).
func RecordContextGuard(ctx context.Context, guardID, mode string) {
	t := EventTrackerFromContext(ctx)
	if t == nil {
		return
	}
	t.mu.Lock()
	t.semanticGuard = guardID
	t.mode = mode
	t.mu.Unlock()
}

// RecordContextUnmappedFeature tags ctx's EventTracker with an unmapped feature (no-op if no tracker).
func RecordContextUnmappedFeature(ctx context.Context, feature string) {
	t := EventTrackerFromContext(ctx)
	if t == nil {
		return
	}
	t.mu.Lock()
	t.unmappedFeature = feature
	t.mu.Unlock()
}

// Snapshot returns the recorded semantic guard and unmapped feature on t.
func (t *EventTracker) Snapshot() TriggeredEvent {
	if t == nil {
		return TriggeredEvent{}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return TriggeredEvent{
		SemanticGuard:   t.semanticGuard,
		UnmappedFeature: t.unmappedFeature,
		Mode:            t.mode,
	}
}

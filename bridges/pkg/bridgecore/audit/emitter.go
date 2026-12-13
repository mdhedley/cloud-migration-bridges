package audit

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"os"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
)

// Decision indicates whether an audited operation was allowed or denied.
type Decision string

const (
	DecisionAllow Decision = "ALLOW"
	DecisionDeny  Decision = "DENY"
	DecisionError Decision = "ERROR"
)

// OperationCategory classifies audited operations for AUDIT_PROFILE filtering.
type OperationCategory string

const (
	CategoryDataRead   OperationCategory = "DATA_READ"
	CategoryDataWrite  OperationCategory = "DATA_WRITE"
	CategoryAdminRead  OperationCategory = "ADMIN_READ"
	CategoryAdminWrite OperationCategory = "ADMIN_WRITE"
	CategoryAuth       OperationCategory = "AUTH"
	CategoryDeny       OperationCategory = "DENY"
)

// TargetInfo carries optional per-request resource and GCP target metadata
// supplied to the top-level middleware audit hook.
type TargetInfo struct {
	Resource    string
	RawKey      string
	GCPService  string
	GCPResource string
	Category    OperationCategory
}

// SourcePrincipal describes the caller identity in Layer 4 bridge.audit.v1 logs.
type SourcePrincipal struct {
	Cloud            string `json:"cloud,omitempty"`
	ARN              string `json:"arn,omitempty"`
	AccessKeyID      string `json:"accessKeyId,omitempty"`
	ObjectID         string `json:"oid,omitempty"`
	FederatedSubject string `json:"federatedSubject,omitempty"`
	TenantID         string `json:"tenantId,omitempty"`
}

// SourceOperation describes the translated source-cloud API call.
type SourceOperation struct {
	Service  string `json:"service"`
	Action   string `json:"action"`
	Resource string `json:"resource,omitempty"`
	KeyHash  string `json:"keyHash,omitempty"`
	RawKey   string `json:"rawKey,omitempty"`
}

// GCPTarget identifies the backing GCP service and resource.
type GCPTarget struct {
	Service  string `json:"service,omitempty"`
	Resource string `json:"resource,omitempty"`
}

// Record is the canonical Layer 4 Cloud Logging JSON schema ("bridge.audit.v1").
type Record struct {
	SchemaVersion   string            `json:"schemaVersion"`
	Timestamp       string            `json:"timestamp"`
	Severity        string            `json:"severity"`
	Decision        Decision          `json:"decision"`
	Category        OperationCategory `json:"category,omitempty"`
	AuthMode        string            `json:"authMode"`
	ActorVerified   bool              `json:"actorVerified"`
	SourcePrincipal SourcePrincipal   `json:"sourcePrincipal"`
	GCPIdentity     GCPIdentity       `json:"gcpIdentity"`
	SourceOperation SourceOperation   `json:"sourceOperation"`
	GCPTarget       GCPTarget         `json:"gcpTarget,omitempty"`
	TraceID         string            `json:"traceId,omitempty"`
	Reason          string            `json:"reason,omitempty"`
	ErrorCode       string            `json:"errorCode,omitempty"`
	CacheHit        bool              `json:"cacheHit,omitempty"`
	ForceEmit       bool              `json:"-"`
}

// Sink receives finalized Layer 4 audit records.
type Sink interface {
	Emit(ctx context.Context, rec Record) error
}

// JSONWriterSink writes compact single-line NDJSON records to an io.Writer
// safely across concurrent goroutines.
type JSONWriterSink struct {
	mu sync.Mutex
	w  io.Writer
}

// NewJSONWriterSink constructs a JSONWriterSink targeting w (defaults to os.Stdout).
func NewJSONWriterSink(w io.Writer) *JSONWriterSink {
	if w == nil {
		w = os.Stdout
	}
	return &JSONWriterSink{w: w}
}

// Emit marshals rec as a single compact JSON line and writes it atomically.
func (s *JSONWriterSink) Emit(_ context.Context, rec Record) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err = s.w.Write(raw)
	return err
}

// MemorySink captures emitted audit records in memory for deterministic testing.
type MemorySink struct {
	mu      sync.Mutex
	records []Record
}

// NewMemorySink constructs an empty MemorySink.
func NewMemorySink() *MemorySink {
	return &MemorySink{}
}

// Emit appends rec to the in-memory slice.
func (s *MemorySink) Emit(_ context.Context, rec Record) error {
	s.mu.Lock()
	s.records = append(s.records, rec)
	s.mu.Unlock()
	return nil
}

// Records returns a snapshot copy of all recorded audit records.
func (s *MemorySink) Records() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Record, len(s.records))
	copy(out, s.records)
	return out
}

// Len returns the number of captured audit records.
func (s *MemorySink) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.records)
}

// Reset clears all captured records.
func (s *MemorySink) Reset() {
	s.mu.Lock()
	s.records = nil
	s.mu.Unlock()
}

// MultiSink fans out emitted records to every non-nil sink.
type MultiSink struct {
	sinks []Sink
}

// NewMultiSink constructs a MultiSink from sinks.
func NewMultiSink(sinks ...Sink) *MultiSink {
	kept := make([]Sink, 0, len(sinks))
	for _, s := range sinks {
		if s != nil {
			kept = append(kept, s)
		}
	}
	return &MultiSink{sinks: kept}
}

// Emit delivers rec to all configured sinks, joining any errors.
func (m *MultiSink) Emit(ctx context.Context, rec Record) error {
	var errs []error
	for _, s := range m.sinks {
		if err := s.Emit(ctx, rec); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Emitter emits Layer 4 bridge.audit.v1 records enforcing AUDIT_PROFILE,
// unconditional DENY logging, and salted HMAC-SHA256 keyHash redaction.
type Emitter struct {
	cfg         Config
	salt        []byte
	sink        Sink
	clock       func() time.Time
	randFloat64 func() float64
}

// NewEmitter validates cfg and creates a ready-to-use Emitter.
func NewEmitter(cfg Config) (*Emitter, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Profile == "" {
		cfg.Profile = ProfileMutationsAndDenials
	}
	if cfg.MaxRequestReason == 0 {
		cfg.MaxRequestReason = DefaultMaxRequestReasonLen
	}
	var salt []byte
	if len(cfg.KeyHashSalt) > 0 {
		salt = bytes.Clone(cfg.KeyHashSalt)
	} else {
		salt = make([]byte, 32)
		if _, err := rand.Read(salt); err != nil {
			return nil, fmt.Errorf("audit: generating keyHash salt: %w", err)
		}
	}
	sink := cfg.Sink
	if sink == nil {
		sink = NewJSONWriterSink(os.Stdout)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	rng := cfg.RandFloat64
	if rng == nil {
		rng = mathrand.Float64
	}
	return &Emitter{
		cfg:         cfg,
		salt:        salt,
		sink:        sink,
		clock:       clock,
		randFloat64: rng,
	}, nil
}

// Profile returns the active AUDIT_PROFILE.
func (e *Emitter) Profile() Profile {
	return e.cfg.Profile
}

// HashKey returns "sha256:<64-hex>" computed via salted HMAC-SHA256, or "" if rawKey is empty.
func (e *Emitter) HashKey(rawKey string) string {
	if rawKey == "" {
		return ""
	}
	mac := hmac.New(sha256.New, e.salt)
	_, _ = mac.Write([]byte(rawKey))
	return "sha256:" + hex.EncodeToString(mac.Sum(nil))
}

// ShouldEmit decides whether an audit record should be emitted under the active
// AUDIT_PROFILE. DENY records ALWAYS return true under every profile.
func (e *Emitter) ShouldEmit(decision Decision, category OperationCategory, forceEmit bool) bool {
	// Security invariant: DENY is NEVER suppressed or sampled away under ANY profile.
	if decision == DecisionDeny {
		return true
	}
	if forceEmit {
		return true
	}
	switch e.cfg.Profile {
	case ProfileComplianceStrict:
		return true
	case ProfileMinimal:
		return category == CategoryAdminRead || category == CategoryAdminWrite
	default: // ProfileMutationsAndDenials
		switch category {
		case CategoryAdminRead, CategoryAdminWrite, CategoryDataWrite, CategoryAuth, CategoryDeny:
			return true
		case CategoryDataRead:
			if e.cfg.DataReadSampleRate <= 0 {
				return false
			}
			if e.cfg.DataReadSampleRate >= 1 {
				return true
			}
			return e.randFloat64() < e.cfg.DataReadSampleRate
		default:
			return true
		}
	}
}

// Emit normalizes and conditionally emits rec according to AUDIT_PROFILE.
// Returns (true, err) if emitted to the sink, or (false, nil) if filtered out.
func (e *Emitter) Emit(ctx context.Context, rec Record) (bool, error) {
	if e == nil {
		return false, nil
	}
	if rec.Decision == "" {
		rec.Decision = DecisionAllow
	}
	if !e.ShouldEmit(rec.Decision, rec.Category, rec.ForceEmit) {
		return false, nil
	}

	rec.SchemaVersion = SchemaVersionV1
	if rec.Timestamp == "" {
		rec.Timestamp = e.clock().UTC().Format(time.RFC3339Nano)
	}
	if rec.Decision == DecisionDeny {
		rec.Severity = "WARNING"
	} else if rec.Decision == DecisionError && rec.Severity == "" {
		rec.Severity = "WARNING"
	} else if rec.Severity == "" {
		rec.Severity = "NOTICE"
	}
	if rec.TraceID == "" {
		rec.TraceID = TraceIDFromContext(ctx)
	}
	if rec.GCPIdentity.Type == "" {
		rec.GCPIdentity.Type = GCPIdentityNone
	}

	// Salted keyHash derivation and rawKey PII stripping.
	if rec.SourceOperation.RawKey != "" {
		if rec.SourceOperation.KeyHash == "" {
			rec.SourceOperation.KeyHash = e.HashKey(rec.SourceOperation.RawKey)
		}
		if !e.cfg.LogRawKeys {
			rec.SourceOperation.RawKey = ""
		}
	}

	if err := e.sink.Emit(ctx, rec); err != nil {
		return true, err
	}
	return true, nil
}

// EmitAllow stamps Decision=ALLOW and delegates to Emit.
func (e *Emitter) EmitAllow(ctx context.Context, rec Record) (bool, error) {
	rec.Decision = DecisionAllow
	return e.Emit(ctx, rec)
}

// EmitError stamps Decision=ERROR for authorized operations whose handler or
// backend failed (e.g. failed conditional writes or HTTP 4xx/5xx responses)
// and delegates to Emit.
func (e *Emitter) EmitError(ctx context.Context, rec Record) (bool, error) {
	rec.Decision = DecisionError
	return e.Emit(ctx, rec)
}

// EmitDeny stamps Decision=DENY and unconditionally emits the record under ALL profiles.
func (e *Emitter) EmitDeny(ctx context.Context, rec Record) error {
	rec.Decision = DecisionDeny
	if rec.Category == "" {
		rec.Category = CategoryDeny
	}
	_, err := e.Emit(ctx, rec)
	return err
}

// EmitCPGuardDeny builds and unconditionally emits a Layer 4 DENY record for a cpguard rejection.
func (e *Emitter) EmitCPGuardDeny(
	ctx context.Context,
	res cpguard.Result,
	authMode string,
	sp SourcePrincipal,
	gcpID GCPIdentity,
	service string,
) error {
	return e.EmitDeny(ctx, Record{
		Decision:        DecisionDeny,
		Category:        CategoryDeny,
		AuthMode:        authMode,
		ActorVerified:   sp.FederatedSubject != "" || sp.ObjectID != "" || sp.AccessKeyID != "",
		SourcePrincipal: sp,
		GCPIdentity:     gcpID,
		SourceOperation: SourceOperation{
			Service:  service,
			Action:   res.Operation,
			Resource: res.Resource,
		},
		Reason:    res.Reason,
		ErrorCode: "AccessDenied",
	})
}

type emitterContextKey struct{}

// WithEmitter attaches e to ctx.
func WithEmitter(ctx context.Context, e *Emitter) context.Context {
	return context.WithValue(ctx, emitterContextKey{}, e)
}

// EmitterFromContext retrieves *Emitter from ctx, or nil if absent.
func EmitterFromContext(ctx context.Context) *Emitter {
	if ctx == nil {
		return nil
	}
	e, _ := ctx.Value(emitterContextKey{}).(*Emitter)
	return e
}

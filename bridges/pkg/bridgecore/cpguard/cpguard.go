package cpguard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
)

const (
	// EnvAutoProvisionDev enables dev-only runtime DDL provisioning when "true".
	EnvAutoProvisionDev = "AUTO_PROVISION_DEV"
	// EnvAllowDestructiveDev enables dev-only destructive DDL when BOTH
	// AUTO_PROVISION_DEV=true AND ALLOW_DESTRUCTIVE_DEV=true.
	EnvAllowDestructiveDev = "ALLOW_DESTRUCTIVE_DEV"
)

// OperationClass categorizes an inbound cloud API operation for control-plane gating.
type OperationClass string

const (
	ClassData               OperationClass = "data"
	ClassControlRead        OperationClass = "control_read"
	ClassControlWrite       OperationClass = "control_write"
	ClassControlDestructive OperationClass = "control_destructive"
)

// Valid reports whether c is one of the four canonical OperationClass values.
func (c OperationClass) Valid() bool {
	switch c {
	case ClassData, ClassControlRead, ClassControlWrite, ClassControlDestructive:
		return true
	default:
		return false
	}
}

// ParseOperationClass parses a case-insensitive operation class string.
func ParseOperationClass(raw string) (OperationClass, error) {
	c := OperationClass(strings.ToLower(strings.TrimSpace(raw)))
	if !c.Valid() {
		return "", fmt.Errorf("cpguard: invalid operation class %q", raw)
	}
	return c, nil
}

// Decision represents the outcome of evaluating a request against Guard.
type Decision string

const (
	DecisionAllow           Decision = "allow"
	DecisionAllowIdempotent Decision = "allow_idempotent"
	DecisionDeny            Decision = "deny"
)

// Config controls control-plane guard policy.
type Config struct {
	AutoProvisionDev    bool   // env: AUTO_PROVISION_DEV (default: false)
	AllowDestructiveDev bool   // env: ALLOW_DESTRUCTIVE_DEV (default: false)
	BridgeName          string // optional, for diagnostics
	TerraformModule     string // optional, e.g. "//terraform/modules/aws-dynamodb"
}

// ConfigFromEnv parses AUTO_PROVISION_DEV and ALLOW_DESTRUCTIVE_DEV from the
// process environment. Invalid non-empty values return an error.
func ConfigFromEnv() (Config, error) {
	return ConfigFromLookup(os.LookupEnv)
}

// ConfigFromLookup parses AUTO_PROVISION_DEV and ALLOW_DESTRUCTIVE_DEV via lookup.
// Empty/unset values default to false; malformed non-empty strings fail closed with an error.
func ConfigFromLookup(lookup func(string) (string, bool)) (Config, error) {
	var cfg Config
	var err error
	if cfg.AutoProvisionDev, err = parseEnvBool(lookup, EnvAutoProvisionDev); err != nil {
		return Config{}, err
	}
	if cfg.AllowDestructiveDev, err = parseEnvBool(lookup, EnvAllowDestructiveDev); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func parseEnvBool(lookup func(string) (string, bool), key string) (bool, error) {
	if lookup == nil {
		return false, nil
	}
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, fmt.Errorf("cpguard: invalid boolean for %s=%q: %w", key, raw, err)
	}
	return v, nil
}

// ExistenceChecker returns (true, nil) iff the Terraform-managed GCP backing
// resource already exists. Errors fail closed.
type ExistenceChecker func(ctx context.Context, resource string) (exists bool, err error)

// EvalRequest describes a single operation to evaluate against Guard.
type EvalRequest struct {
	Operation string
	Class     OperationClass
	Resource  string
	// Checker is invoked ONLY for ClassControlWrite when AutoProvisionDev == false.
	Checker ExistenceChecker
}

// Result describes the Guard evaluation outcome.
type Result struct {
	Decision    Decision
	Operation   string
	Class       OperationClass
	Resource    string
	Reason      string
	Remediation string
}

// ErrControlPlaneDenied is the sentinel error wrapped by every *DeniedError.
var ErrControlPlaneDenied = errors.New("cpguard: control-plane operation denied")

// DeniedError is returned whenever Guard.Evaluate denies an operation.
type DeniedError struct {
	Result Result
	Cause  error
}

// Error returns a descriptive denial message citing Terraform ownership.
func (e *DeniedError) Error() string {
	if e == nil {
		return ErrControlPlaneDenied.Error()
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %s (cause: %v)", ErrControlPlaneDenied.Error(), e.Result.Reason, e.Cause)
	}
	if e.Result.Reason != "" {
		return e.Result.Reason
	}
	return ErrControlPlaneDenied.Error()
}

// Unwrap supports errors.Is(err, ErrControlPlaneDenied) as well as unwrapping
// any underlying ExistenceChecker error.
func (e *DeniedError) Unwrap() []error {
	if e == nil {
		return nil
	}
	if e.Cause != nil {
		return []error{ErrControlPlaneDenied, e.Cause}
	}
	return []error{ErrControlPlaneDenied}
}

// Guard enforces control-plane policy safely across concurrent goroutines.
type Guard struct {
	cfg Config
}

// New constructs an immutable Guard with cfg.
func New(cfg Config) *Guard {
	return &Guard{cfg: cfg}
}

// Config returns a copy of the Guard's configuration.
func (g *Guard) Config() Config {
	return g.cfg
}

// Evaluate checks whether req is allowed under g.cfg.
// A non-nil *DeniedError is returned iff Result.Decision == DecisionDeny.
func (g *Guard) Evaluate(ctx context.Context, req EvalRequest) (Result, error) {
	base := Result{
		Operation: req.Operation,
		Class:     req.Class,
		Resource:  req.Resource,
	}

	switch req.Class {
	case ClassData, ClassControlRead:
		base.Decision = DecisionAllow
		base.Reason = fmt.Sprintf("%s operation %q allowed", req.Class, req.Operation)
		return base, nil

	case ClassControlWrite:
		if g.cfg.AutoProvisionDev {
			base.Decision = DecisionAllow
			base.Reason = fmt.Sprintf("control-plane write operation %q allowed under AUTO_PROVISION_DEV=true", req.Operation)
			return base, nil
		}
		if req.Checker == nil {
			base.Decision = DecisionDeny
			base.Remediation = g.remediationForWrite()
			base.Reason = fmt.Sprintf(
				"control-plane write operation %q for resource %q is denied because AUTO_PROVISION_DEV=false and no existence checker is configured; Terraform owns resource DDL and lifecycle (%s)",
				req.Operation, req.Resource, base.Remediation,
			)
			return base, &DeniedError{Result: base}
		}
		exists, err := req.Checker(ctx, req.Resource)
		if err != nil {
			base.Decision = DecisionDeny
			base.Remediation = g.remediationForWrite()
			base.Reason = fmt.Sprintf(
				"control-plane write operation %q for resource %q is denied (fail-closed) because existence verification failed under AUTO_PROVISION_DEV=false; Terraform owns resource DDL and lifecycle (%s)",
				req.Operation, req.Resource, base.Remediation,
			)
			return base, &DeniedError{Result: base, Cause: err}
		}
		if exists {
			base.Decision = DecisionAllowIdempotent
			base.Reason = fmt.Sprintf("control-plane write operation %q allowed idempotently because Terraform-managed resource %q already exists", req.Operation, req.Resource)
			return base, nil
		}
		base.Decision = DecisionDeny
		base.Remediation = g.remediationForWrite()
		base.Reason = fmt.Sprintf(
			"control-plane write operation %q for resource %q is denied because AUTO_PROVISION_DEV=false and the resource does not exist; Terraform owns resource DDL and lifecycle (%s)",
			req.Operation, req.Resource, base.Remediation,
		)
		return base, &DeniedError{Result: base}

	case ClassControlDestructive:
		// CRITICAL: ALLOW_DESTRUCTIVE_DEV=true MUST NOT permit destructive ops when AUTO_PROVISION_DEV=false.
		if g.cfg.AutoProvisionDev && g.cfg.AllowDestructiveDev {
			base.Decision = DecisionAllow
			base.Reason = fmt.Sprintf("control-plane destructive operation %q allowed under AUTO_PROVISION_DEV=true and ALLOW_DESTRUCTIVE_DEV=true", req.Operation)
			return base, nil
		}
		base.Decision = DecisionDeny
		base.Remediation = g.remediationForDestructive()
		base.Reason = fmt.Sprintf(
			"control-plane destructive operation %q for resource %q is denied; Terraform owns resource lifecycle (%s)",
			req.Operation, req.Resource, base.Remediation,
		)
		return base, &DeniedError{Result: base}

	default:
		// Unknown or empty class fails closed.
		base.Decision = DecisionDeny
		base.Remediation = "classify the operation explicitly as data, control_read, control_write, or control_destructive; Terraform owns resource lifecycle"
		base.Reason = fmt.Sprintf(
			"operation %q with unrecognized operation class %q is denied (fail-closed); Terraform owns resource lifecycle",
			req.Operation, req.Class,
		)
		return base, &DeniedError{Result: base}
	}
}

func (g *Guard) remediationForWrite() string {
	if g.cfg.TerraformModule != "" {
		return fmt.Sprintf("provision via Terraform module %s, or set AUTO_PROVISION_DEV=true for local/dev only", g.cfg.TerraformModule)
	}
	return "provision via Terraform, or set AUTO_PROVISION_DEV=true for local/dev only"
}

func (g *Guard) remediationForDestructive() string {
	if g.cfg.TerraformModule != "" {
		return fmt.Sprintf("manage destruction via Terraform module %s, or set both AUTO_PROVISION_DEV=true and ALLOW_DESTRUCTIVE_DEV=true for local/dev only", g.cfg.TerraformModule)
	}
	return "manage destruction via Terraform, or set both AUTO_PROVISION_DEV=true and ALLOW_DESTRUCTIVE_DEV=true for local/dev only"
}

type resultContextKey struct{}

// WithResult attaches a Guard evaluation Result to ctx.
func WithResult(ctx context.Context, res Result) context.Context {
	return context.WithValue(ctx, resultContextKey{}, res)
}

// ResultFromContext extracts the Guard evaluation Result from ctx, if present.
func ResultFromContext(ctx context.Context) (Result, bool) {
	if ctx == nil {
		return Result{}, false
	}
	res, ok := ctx.Value(resultContextKey{}).(Result)
	return res, ok
}

// Middleware classifies inbound HTTP requests via classify and enforces Guard
// decisions. If classify returns ok=false (e.g. /healthz/*, /metrics), the
// request passes through unmodified.
//
// When a request is denied and onDeny is nil, Middleware writes HTTP 403 JSON:
// {"error":"AccessDenied","message":"..."}.
func (g *Guard) Middleware(
	classify func(r *http.Request) (req EvalRequest, ok bool),
	onDeny func(w http.ResponseWriter, r *http.Request, res Result, err error),
) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if classify == nil {
				next.ServeHTTP(w, r)
				return
			}
			evalReq, ok := classify(r)
			if !ok {
				next.ServeHTTP(w, r)
				return
			}
			res, err := g.Evaluate(r.Context(), evalReq)
			if err != nil {
				if onDeny != nil {
					onDeny(w, r, res, err)
					return
				}
				writeDefaultDeny(w, WithLoopbackHint(r, err))
				return
			}
			next.ServeHTTP(w, r.WithContext(WithResult(r.Context(), res)))
		})
	}
}

const (
	loopbackWriteHint       = "Hint (127.0.0.1 loopback dev): for local testing, set AUTH_MODE=WORKLOAD_PASSTHROUGH AUTO_PROVISION_DEV=true; see examples/quickstart-dynamodb/ or examples/quickstart-cosmos/."
	loopbackDestructiveHint = "Hint (127.0.0.1 loopback dev): for local testing, set AUTH_MODE=WORKLOAD_PASSTHROUGH AUTO_PROVISION_DEV=true ALLOW_DESTRUCTIVE_DEV=true; see examples/quickstart-dynamodb/ or examples/quickstart-cosmos/."
)

// WithLoopbackHint appends a concise single-line 127.0.0.1 local-dev
// remediation hint to *DeniedError when r originates strictly from a loopback
// RemoteAddr without a non-loopback X-Forwarded-For hop.
func WithLoopbackHint(r *http.Request, err error) error {
	if err == nil || !isLoopbackRequest(r) {
		return err
	}
	var de *DeniedError
	if !errors.As(err, &de) {
		return err
	}
	hint := loopbackWriteHint
	if de.Result.Class == ClassControlDestructive {
		hint = loopbackDestructiveHint
	}
	cp := *de
	if !strings.Contains(cp.Result.Reason, "127.0.0.1 loopback dev") {
		if strings.TrimSpace(cp.Result.Reason) == "" {
			cp.Result.Reason = hint
		} else {
			cp.Result.Reason = cp.Result.Reason + " " + hint
		}
	}
	return &cp
}

func isLoopbackRequest(r *http.Request) bool {
	if r == nil || strings.TrimSpace(r.RemoteAddr) == "" {
		return false
	}
	for _, rawXFF := range r.Header.Values("X-Forwarded-For") {
		for _, part := range strings.Split(rawXFF, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			if !isLoopbackIPOnly(trimmed) {
				return false
			}
		}
	}
	return isLoopbackHostOrAddr(r.RemoteAddr)
}

func isLoopbackIPOnly(raw string) bool {
	host := strings.TrimSpace(raw)
	if host == "" {
		return false
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return false
	}
	return ip.Unmap().IsLoopback()
}

func isLoopbackHostOrAddr(addr string) bool {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return false
	}
	host := trimmed
	if h, _, err := net.SplitHostPort(trimmed); err == nil {
		host = h
	} else if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
		host = trimmed[1 : len(trimmed)-1]
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return false
	}
	return ip.Unmap().IsLoopback()
}

func writeDefaultDeny(w http.ResponseWriter, err error) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Bridge-Error-Origin", "bridge-cpguard")
	w.WriteHeader(http.StatusForbidden)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":   "AccessDenied",
		"message": err.Error(),
	})
}

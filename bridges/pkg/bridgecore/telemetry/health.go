package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
)

// ReadinessCheckFunc validates a single bridge dependency (e.g. JWKS cache, backend reachability).
type ReadinessCheckFunc func(ctx context.Context) error

// LivenessHandler returns the HTTP handler for /healthz/live.
// Always responds 200 OK with JSON {"status":"alive"}.
func LivenessHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"alive"}`))
	})
}

// ReadinessRegistry manages dynamic dependency checks and graceful drain state
// for /healthz/ready. Safe for concurrent use across goroutines.
type ReadinessRegistry struct {
	mu       sync.RWMutex
	checks   map[string]ReadinessCheckFunc
	draining atomic.Bool
}

// NewReadinessRegistry creates an empty ReadinessRegistry.
func NewReadinessRegistry() *ReadinessRegistry {
	return &ReadinessRegistry{
		checks: make(map[string]ReadinessCheckFunc),
	}
}

// Register adds or replaces a named readiness check.
func (r *ReadinessRegistry) Register(name string, fn ReadinessCheckFunc) {
	if name == "" || fn == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks[name] = fn
}

// Unregister removes a named readiness check.
func (r *ReadinessRegistry) Unregister(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.checks, name)
}

// SetDraining toggles graceful shutdown drain mode. While draining, /healthz/ready returns 503.
func (r *ReadinessRegistry) SetDraining(draining bool) {
	r.draining.Store(draining)
}

// IsDraining reports whether the registry is currently in graceful drain mode.
func (r *ReadinessRegistry) IsDraining() bool {
	return r.draining.Load()
}

// Evaluate runs all registered checks (with panic recovery and strict context
// deadline/cancellation enforcement) and returns overall readiness alongside
// per-check status strings.
func (r *ReadinessRegistry) Evaluate(ctx context.Context) (ready bool, results map[string]string) {
	if ctx == nil {
		ctx = context.Background()
	}

	r.mu.RLock()
	snapshot := make(map[string]ReadinessCheckFunc, len(r.checks))
	for name, fn := range r.checks {
		snapshot[name] = fn
	}
	r.mu.RUnlock()

	results = make(map[string]string, len(snapshot)+1)
	if r.draining.Load() {
		results["drain"] = "draining"
		return false, results
	}

	if err := ctx.Err(); err != nil {
		if len(snapshot) == 0 {
			results["context"] = "error: " + err.Error()
		} else {
			for name := range snapshot {
				results[name] = "error: " + err.Error()
			}
		}
		return false, results
	}

	ready = true
	for name, fn := range snapshot {
		if err := ctx.Err(); err != nil {
			ready = false
			results[name] = "error: " + err.Error()
			continue
		}
		if err := runCheckWithContext(ctx, fn); err != nil {
			ready = false
			results[name] = "error: " + err.Error()
		} else {
			results[name] = "ok"
		}
	}
	return ready, results
}

func runCheckWithContext(ctx context.Context, fn ReadinessCheckFunc) error {
	done := make(chan error, 1)
	go func() {
		done <- runCheckSafely(ctx, fn)
	}()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func runCheckSafely(ctx context.Context, fn ReadinessCheckFunc) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("panic: %v", rec)
		}
	}()
	return fn(ctx)
}

// Handler returns the HTTP handler for /healthz/ready, responding 200 OK JSON
// when ready and 503 Service Unavailable JSON when draining or any check fails.
func (r *ReadinessRegistry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		ready, checks := r.Evaluate(req.Context())
		statusStr := "ready"
		code := http.StatusOK
		if !ready {
			statusStr = "not_ready"
			code = http.StatusServiceUnavailable
		}

		payload := struct {
			Status string            `json:"status"`
			Checks map[string]string `json:"checks"`
		}{
			Status: statusStr,
			Checks: checks,
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(payload)
	})
}

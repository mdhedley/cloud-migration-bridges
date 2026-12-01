package bridgeboot

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

// FaultRule mirrors conformance/mockgcp's /_debug/faults JSON schema.
type FaultRule struct {
	Code       string `json:"code"`
	HTTPStatus int    `json:"httpStatus,omitempty"`
	Service    string `json:"service,omitempty"`
	DelayMs    int    `json:"delayMs,omitempty"`
	Count      int    `json:"count,omitempty"`
	Message    string `json:"message,omitempty"`
}

// FaultChecker polls MOCKGCP_ENDPOINT/_debug/faults when configured so bridges
// operating against local emulators or MemoryStore faithfully propagate faults.
type FaultChecker struct {
	faultsURL string
	client    *http.Client
}

// NewFaultChecker returns a FaultChecker targeting baseEndpoint (no-op if empty).
func NewFaultChecker(baseEndpoint string) *FaultChecker {
	trimmed := strings.TrimRight(strings.TrimSpace(baseEndpoint), "/")
	if trimmed == "" {
		return &FaultChecker{}
	}
	if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
		trimmed = "http://" + trimmed
	}
	return &FaultChecker{
		faultsURL: trimmed + "/_debug/faults",
		client: &http.Client{
			Timeout: 200 * time.Millisecond,
			Transport: &http.Transport{
				MaxIdleConns:        16,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     60 * time.Second,
			},
		},
	}
}

// Enabled reports whether fault polling is active.
func (f *FaultChecker) Enabled() bool {
	return f != nil && f.faultsURL != ""
}

// Check queries mockgcp for an active fault matching any of services (or "*").
// If matched, it waits Rule.DelayMs (respecting ctx) and returns the mapped gRPC status error.
func (f *FaultChecker) Check(ctx context.Context, services ...string) error {
	if !f.Enabled() {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, f.faultsURL, nil)
	if err != nil {
		return nil
	}
	resp, err := f.client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if err != nil {
		return nil
	}
	var rules []FaultRule
	if err := json.Unmarshal(raw, &rules); err != nil {
		return nil
	}

	// Evaluate newest-added fault rule first so sequential fault overrides take effect immediately.
	for i := len(rules) - 1; i >= 0; i-- {
		rule := rules[i]
		if !matchesFaultService(rule.Service, services) {
			continue
		}
		if rule.DelayMs > 0 {
			timer := time.NewTimer(time.Duration(rule.DelayMs) * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return status.Error(codes.DeadlineExceeded, "request deadline exceeded")
			}
		}
		msg := strings.TrimSpace(rule.Message)
		if msg == "" {
			msg = "injected backend fault: " + rule.Code
		}
		return status.Error(grpcCodeForFault(rule.Code), msg)
	}
	return nil
}

func matchesFaultService(target string, services []string) bool {
	t := strings.ToLower(strings.TrimSpace(target))
	if t == "" || t == "*" {
		return true
	}
	for _, s := range services {
		if strings.EqualFold(t, strings.TrimSpace(s)) {
			return true
		}
	}
	return false
}

func grpcCodeForFault(code string) codes.Code {
	switch strings.ToUpper(strings.TrimSpace(code)) {
	case "RESOURCE_EXHAUSTED":
		return codes.ResourceExhausted
	case "ABORTED":
		return codes.Aborted
	case "UNAVAILABLE":
		return codes.Unavailable
	case "DEADLINE_EXCEEDED":
		return codes.DeadlineExceeded
	case "PERMISSION_DENIED":
		return codes.PermissionDenied
	case "UNAUTHENTICATED":
		return codes.Unauthenticated
	case "INVALID_ARGUMENT":
		return codes.InvalidArgument
	case "FAILED_PRECONDITION":
		return codes.FailedPrecondition
	case "NOT_FOUND":
		return codes.NotFound
	case "ALREADY_EXISTS":
		return codes.AlreadyExists
	default:
		return codes.Internal
	}
}

// RegisterReadinessChecks wires backend emulator and mockgcp reachability probes
// onto reg with sub-500ms deadlines so /healthz/ready fails closed (503) when
// configured backing dependencies are unreachable.
func RegisterReadinessChecks(
	reg *telemetry.ReadinessRegistry,
	cfg bridgecore.Config,
	primaryEmulator gcpclient.TargetService,
	backendCheck telemetry.ReadinessCheckFunc,
) {
	if reg == nil {
		return
	}
	if backendCheck != nil {
		reg.Register("backend", backendCheck)
	} else if primaryEmulator != "" {
		if target, ok := cfg.Emulators.GRPCTarget(primaryEmulator); ok {
			reg.Register("backend", TCPReadinessCheck(target))
		}
	}
	if mockURL, ok := cfg.Emulators.HTTPEndpoint(gcpclient.ServiceMockGCP); ok {
		reg.Register("mockgcp", HTTPReadinessCheck(mockURL+"/healthz/ready"))
	}
}

// TCPReadinessCheck returns a ReadinessCheckFunc that performs a fast TCP dial.
func TCPReadinessCheck(addr string) telemetry.ReadinessCheckFunc {
	return func(ctx context.Context) error {
		d := net.Dialer{Timeout: 250 * time.Millisecond}
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return fmt.Errorf("dial %s: %w", addr, err)
		}
		_ = conn.Close()
		return nil
	}
}

// HTTPReadinessCheck returns a ReadinessCheckFunc that checks HTTP 200 on url.
func HTTPReadinessCheck(targetURL string) telemetry.ReadinessCheckFunc {
	client := &http.Client{Timeout: 250 * time.Millisecond}
	return func(ctx context.Context) error {
		reqCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("HTTP %d from %s", resp.StatusCode, targetURL)
		}
		return nil
	}
}

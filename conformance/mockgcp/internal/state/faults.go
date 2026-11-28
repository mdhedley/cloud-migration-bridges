package state

import (
	"net/http"
	"strings"
	"sync"
)

// FaultRule configures an injected HTTP/gRPC fault on mockgcp.
type FaultRule struct {
	Code       string `json:"code"`
	HTTPStatus int    `json:"httpStatus,omitempty"`
	Service    string `json:"service,omitempty"`
	DelayMs    int    `json:"delayMs,omitempty"`
	Count      int    `json:"count,omitempty"` // 0 means persistent until DELETE
	Message    string `json:"message,omitempty"`
}

// FaultStore holds active fault injection rules.
type FaultStore struct {
	mu    sync.Mutex
	rules []FaultRule
}

// NewFaultStore initializes an empty FaultStore.
func NewFaultStore() *FaultStore {
	return &FaultStore{rules: make([]FaultRule, 0)}
}

// Add registers a fault rule, defaulting missing fields sensibly.
func (f *FaultStore) Add(rule FaultRule) FaultRule {
	if strings.TrimSpace(rule.Service) == "" {
		rule.Service = "*"
	}
	if strings.TrimSpace(rule.Code) == "" {
		rule.Code = "UNAVAILABLE"
	}
	if rule.HTTPStatus == 0 {
		rule.HTTPStatus = DefaultHTTPStatusForCode(rule.Code)
	}
	if strings.TrimSpace(rule.Message) == "" {
		rule.Message = "injected fault: " + rule.Code
	}
	f.mu.Lock()
	f.rules = append(f.rules, rule)
	f.mu.Unlock()
	return rule
}

// List returns all currently active fault rules.
func (f *FaultStore) List() []FaultRule {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]FaultRule, len(f.rules))
	copy(out, f.rules)
	return out
}

// Clear removes all active fault rules.
func (f *FaultStore) Clear() {
	f.mu.Lock()
	f.rules = f.rules[:0]
	f.mu.Unlock()
}

// Match returns the first active fault rule matching service (or "*").
// If the matched rule has a finite Count, it decrements and removes it once exhausted.
func (f *FaultStore) Match(service string) (FaultRule, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	svc := strings.ToLower(strings.TrimSpace(service))
	for i, rule := range f.rules {
		target := strings.ToLower(strings.TrimSpace(rule.Service))
		if target == "*" || target == "" || target == svc {
			matched := rule
			if rule.Count > 0 {
				if rule.Count == 1 {
					f.rules = append(f.rules[:i], f.rules[i+1:]...)
				} else {
					f.rules[i].Count--
				}
			}
			return matched, true
		}
	}
	return FaultRule{}, false
}

// DefaultHTTPStatusForCode maps canonical Google RPC / gRPC status names to HTTP status codes.
func DefaultHTTPStatusForCode(code string) int {
	switch strings.ToUpper(strings.TrimSpace(code)) {
	case "RESOURCE_EXHAUSTED":
		return http.StatusTooManyRequests
	case "ABORTED", "ALREADY_EXISTS":
		return http.StatusConflict
	case "DEADLINE_EXCEEDED":
		return http.StatusGatewayTimeout
	case "INVALID_ARGUMENT", "FAILED_PRECONDITION", "OUT_OF_RANGE":
		return http.StatusBadRequest
	case "UNAUTHENTICATED":
		return http.StatusUnauthorized
	case "PERMISSION_DENIED":
		return http.StatusForbidden
	case "NOT_FOUND":
		return http.StatusNotFound
	case "UNIMPLEMENTED":
		return http.StatusNotImplemented
	case "INTERNAL", "DATA_LOSS", "UNKNOWN":
		return http.StatusInternalServerError
	case "UNAVAILABLE":
		return http.StatusServiceUnavailable
	default:
		return http.StatusServiceUnavailable
	}
}

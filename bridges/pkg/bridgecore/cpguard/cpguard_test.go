package cpguard

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestGuardFullPolicyMatrix(t *testing.T) {
	existsTrue := func(context.Context, string) (bool, error) { return true, nil }
	existsFalse := func(context.Context, string) (bool, error) { return false, nil }
	errBackend := errors.New("gcp rpc timeout")
	existsErr := func(context.Context, string) (bool, error) { return false, errBackend }

	tests := []struct {
		name           string
		autoProv       bool
		allowDestruct  bool
		class          OperationClass
		checker        ExistenceChecker
		wantDecision   Decision
		wantDenied     bool
		wantCause      error
		wantMsgContain []string
	}{
		// Prod default (false, false)
		{"prod_data", false, false, ClassData, nil, DecisionAllow, false, nil, nil},
		{"prod_read", false, false, ClassControlRead, nil, DecisionAllow, false, nil, nil},
		{"prod_write_nil_checker", false, false, ClassControlWrite, nil, DecisionDeny, true, nil, []string{"AUTO_PROVISION_DEV=false", "Terraform"}},
		{"prod_write_exists", false, false, ClassControlWrite, existsTrue, DecisionAllowIdempotent, false, nil, nil},
		{"prod_write_missing", false, false, ClassControlWrite, existsFalse, DecisionDeny, true, nil, []string{"CreateTable", "Orders", "AUTO_PROVISION_DEV=false", "Terraform", "//terraform/modules/aws-dynamodb"}},
		{"prod_write_checker_err", false, false, ClassControlWrite, existsErr, DecisionDeny, true, errBackend, []string{"fail-closed", "Terraform"}},
		{"prod_destructive", false, false, ClassControlDestructive, nil, DecisionDeny, true, nil, []string{"Terraform", "ALLOW_DESTRUCTIVE_DEV=true"}},

		// CRITICAL: (AUTO_PROVISION_DEV=false, ALLOW_DESTRUCTIVE_DEV=true) MUST STILL DENY destructive ops!
		{"prod_allow_destruct_only_data", false, true, ClassData, nil, DecisionAllow, false, nil, nil},
		{"prod_allow_destruct_only_read", false, true, ClassControlRead, nil, DecisionAllow, false, nil, nil},
		{"prod_allow_destruct_only_write_exists", false, true, ClassControlWrite, existsTrue, DecisionAllowIdempotent, false, nil, nil},
		{"prod_allow_destruct_only_write_missing", false, true, ClassControlWrite, existsFalse, DecisionDeny, true, nil, []string{"Terraform"}},
		{"prod_allow_destruct_only_destructive_DENIED", false, true, ClassControlDestructive, nil, DecisionDeny, true, nil, []string{"Terraform", "AUTO_PROVISION_DEV=true", "ALLOW_DESTRUCTIVE_DEV=true"}},

		// Dev (true, false)
		{"dev_data", true, false, ClassData, nil, DecisionAllow, false, nil, nil},
		{"dev_read", true, false, ClassControlRead, nil, DecisionAllow, false, nil, nil},
		{"dev_write_allows_without_checker", true, false, ClassControlWrite, existsErr, DecisionAllow, false, nil, nil},
		{"dev_destructive_denied", true, false, ClassControlDestructive, nil, DecisionDeny, true, nil, []string{"ALLOW_DESTRUCTIVE_DEV=true", "Terraform"}},

		// Dev Destructive (true, true)
		{"dev_destruct_data", true, true, ClassData, nil, DecisionAllow, false, nil, nil},
		{"dev_destruct_read", true, true, ClassControlRead, nil, DecisionAllow, false, nil, nil},
		{"dev_destruct_write", true, true, ClassControlWrite, nil, DecisionAllow, false, nil, nil},
		{"dev_destruct_destructive_allowed", true, true, ClassControlDestructive, nil, DecisionAllow, false, nil, nil},

		// Unknown / empty class fails closed under ALL flag combinations
		{"unknown_class_prod", false, false, OperationClass(""), nil, DecisionDeny, true, nil, []string{"fail-closed", "Terraform"}},
		{"unknown_class_dev_destruct", true, true, OperationClass("bogus"), nil, DecisionDeny, true, nil, []string{"fail-closed", "Terraform"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := New(Config{
				AutoProvisionDev:    tc.autoProv,
				AllowDestructiveDev: tc.allowDestruct,
				BridgeName:          "aws-dynamodb",
				TerraformModule:     "//terraform/modules/aws-dynamodb",
			})
			res, err := g.Evaluate(context.Background(), EvalRequest{
				Operation: "CreateTable",
				Class:     tc.class,
				Resource:  "Orders",
				Checker:   tc.checker,
			})
			if res.Decision != tc.wantDecision {
				t.Fatalf("Decision = %q, want %q (err=%v)", res.Decision, tc.wantDecision, err)
			}
			if tc.wantDenied {
				if err == nil {
					t.Fatalf("expected non-nil *DeniedError, got nil")
				}
				if !errors.Is(err, ErrControlPlaneDenied) {
					t.Errorf("errors.Is(err, ErrControlPlaneDenied) = false for %v", err)
				}
				var de *DeniedError
				if !errors.As(err, &de) {
					t.Errorf("errors.As(err, &DeniedError) = false")
				}
				if tc.wantCause != nil && !errors.Is(err, tc.wantCause) {
					t.Errorf("errors.Is(err, cause) = false; err=%v", err)
				}
				for _, sub := range tc.wantMsgContain {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("error %q missing expected substring %q", err.Error(), sub)
					}
				}
			} else if err != nil {
				t.Fatalf("expected nil error, got %v", err)
			}
		})
	}
}

func TestConfigFromLookupAndParseOperationClass(t *testing.T) {
	// Default unset => false, false
	cfg, err := ConfigFromLookup(func(string) (string, bool) { return "", false })
	if err != nil || cfg.AutoProvisionDev || cfg.AllowDestructiveDev {
		t.Fatalf("unset ConfigFromLookup = (%+v, %v)", cfg, err)
	}

	// Valid truthy values
	env := map[string]string{
		EnvAutoProvisionDev:    "TRUE",
		EnvAllowDestructiveDev: "1",
	}
	cfg, err = ConfigFromLookup(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil || !cfg.AutoProvisionDev || !cfg.AllowDestructiveDev {
		t.Fatalf("truthy ConfigFromLookup = (%+v, %v)", cfg, err)
	}

	// Invalid string must error
	badEnv := map[string]string{EnvAutoProvisionDev: "banana"}
	if _, err := ConfigFromLookup(func(k string) (string, bool) { v, ok := badEnv[k]; return v, ok }); err == nil {
		t.Fatalf("expected error for AUTO_PROVISION_DEV=banana")
	}

	// ParseOperationClass
	if c, err := ParseOperationClass(" CONTROL_WRITE "); err != nil || c != ClassControlWrite {
		t.Fatalf("ParseOperationClass = (%q, %v)", c, err)
	}
	if _, err := ParseOperationClass("invalid"); err == nil {
		t.Fatalf("expected error for invalid operation class")
	}
}

func TestGuardMiddlewareAndConcurrency(t *testing.T) {
	g := New(Config{
		AutoProvisionDev: false,
		TerraformModule:  "//terraform/modules/aws-dynamodb",
	})

	mw := g.Middleware(
		func(r *http.Request) (EvalRequest, bool) {
			switch r.URL.Path {
			case "/healthz/live":
				return EvalRequest{}, false
			case "/create-existing":
				return EvalRequest{
					Operation: "CreateTable",
					Class:     ClassControlWrite,
					Resource:  "Orders",
					Checker:   func(context.Context, string) (bool, error) { return true, nil },
				}, true
			case "/delete":
				return EvalRequest{
					Operation: "DeleteTable",
					Class:     ClassControlDestructive,
					Resource:  "Orders",
				}, true
			default:
				return EvalRequest{Operation: "GetItem", Class: ClassData, Resource: "Orders"}, true
			}
		},
		nil, // exercise default HTTP 403 JSON deny handler
	)

	h := mw(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if res, ok := ResultFromContext(r.Context()); ok {
			w.Header().Set("X-Decision", string(res.Decision))
		}
		w.WriteHeader(http.StatusOK)
	}))

	// Bypass check
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz/live", nil))
	if rec.Code != http.StatusOK || rec.Header().Get("X-Decision") != "" {
		t.Fatalf("bypass failed: code=%d decision=%q", rec.Code, rec.Header().Get("X-Decision"))
	}

	// Default 403 JSON check
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/delete", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("delete status = %d, want 403", rec.Code)
	}
	var denyBody map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &denyBody); err != nil {
		t.Fatalf("unmarshal 403 json: %v", err)
	}
	if denyBody["error"] != "AccessDenied" || !strings.Contains(denyBody["message"], "Terraform") {
		t.Fatalf("unexpected 403 body: %+v", denyBody)
	}

	// Concurrency stress under -race (64 goroutines)
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			r := httptest.NewRecorder()
			switch idx % 3 {
			case 0:
				h.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/create-existing", nil))
				if r.Code != http.StatusOK || r.Header().Get("X-Decision") != string(DecisionAllowIdempotent) {
					t.Errorf("create-existing got (%d, %q)", r.Code, r.Header().Get("X-Decision"))
				}
			case 1:
				h.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/data", nil))
				if r.Code != http.StatusOK || r.Header().Get("X-Decision") != string(DecisionAllow) {
					t.Errorf("data got (%d, %q)", r.Code, r.Header().Get("X-Decision"))
				}
			default:
				h.ServeHTTP(r, httptest.NewRequest(http.MethodPost, "/delete", nil))
				if r.Code != http.StatusForbidden {
					t.Errorf("delete got %d, want 403", r.Code)
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestLoopbackHintMiddlewareAndDefaults(t *testing.T) {
	// Strict default remains AUTO_PROVISION_DEV=false.
	cfg, err := ConfigFromLookup(nil)
	if err != nil {
		t.Fatalf("ConfigFromLookup(nil): %v", err)
	}
	if cfg.AutoProvisionDev || cfg.AllowDestructiveDev {
		t.Fatalf("expected strict defaults false, got %+v", cfg)
	}

	g := New(cfg)
	mw := g.Middleware(
		func(r *http.Request) (EvalRequest, bool) {
			if r.URL.Path == "/delete" {
				return EvalRequest{Operation: "DeleteTable", Class: ClassControlDestructive, Resource: "Orders"}, true
			}
			return EvalRequest{Operation: "CreateTable", Class: ClassControlWrite, Resource: "Orders"}, true
		},
		nil,
	)
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	// 1. Loopback RemoteAddr gets single-line remediation hint and X-Bridge-Error-Origin.
	reqWrite := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/create", nil)
	reqWrite.RemoteAddr = "127.0.0.1:50000"
	recWrite := httptest.NewRecorder()
	h.ServeHTTP(recWrite, reqWrite)
	if recWrite.Code != http.StatusForbidden {
		t.Fatalf("write status = %d, want 403", recWrite.Code)
	}
	if got := recWrite.Header().Get("X-Bridge-Error-Origin"); got != "bridge-cpguard" {
		t.Fatalf("X-Bridge-Error-Origin = %q, want bridge-cpguard", got)
	}
	var writeBody map[string]string
	if err := json.Unmarshal(recWrite.Body.Bytes(), &writeBody); err != nil {
		t.Fatalf("unmarshal write json: %v", err)
	}
	if !strings.Contains(writeBody["message"], "127.0.0.1 loopback dev") ||
		!strings.Contains(writeBody["message"], "AUTH_MODE=WORKLOAD_PASSTHROUGH AUTO_PROVISION_DEV=true") {
		t.Fatalf("write loopback message missing hint: %q", writeBody["message"])
	}
	if strings.ContainsAny(writeBody["message"], "\r\n") {
		t.Fatalf("loopback hint must be single-line: %q", writeBody["message"])
	}

	// 2. Destructive loopback mentions ALLOW_DESTRUCTIVE_DEV=true.
	reqDel := httptest.NewRequest(http.MethodPost, "http://[::1]:8081/delete", nil)
	reqDel.RemoteAddr = "[::1]:50001"
	recDel := httptest.NewRecorder()
	h.ServeHTTP(recDel, reqDel)
	if !strings.Contains(recDel.Body.String(), "ALLOW_DESTRUCTIVE_DEV=true") ||
		!strings.Contains(recDel.Body.String(), "127.0.0.1 loopback dev") {
		t.Fatalf("destructive loopback missing ALLOW_DESTRUCTIVE_DEV hint: %s", recDel.Body.String())
	}

	// 3. Non-loopback RemoteAddr (even with Host: localhost) and non-loopback X-Forwarded-For do NOT get hint.
	for _, tc := range []struct {
		name       string
		remoteAddr string
		host       string
		xff        string
	}{
		{"remote_ip_spoofed_host", "203.0.113.5:443", "localhost", ""},
		{"loopback_with_remote_xff", "127.0.0.1:50002", "127.0.0.1", "203.0.113.9"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://"+tc.host+"/create", nil)
			req.RemoteAddr = tc.remoteAddr
			req.Host = tc.host
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if strings.Contains(rec.Body.String(), "127.0.0.1 loopback dev") {
				t.Fatalf("%s unexpectedly leaked loopback hint: %s", tc.name, rec.Body.String())
			}
		})
	}

	// 4. WithLoopbackHint preserves ErrControlPlaneDenied and Cause unwrap.
	cause := errors.New("backend check failed")
	orig := &DeniedError{
		Result: Result{Decision: DecisionDeny, Class: ClassControlWrite, Reason: "denied"},
		Cause:  cause,
	}
	wrapped := WithLoopbackHint(reqWrite, orig)
	if !errors.Is(wrapped, ErrControlPlaneDenied) || !errors.Is(wrapped, cause) {
		t.Fatalf("WithLoopbackHint broke errors.Is unwrap: %v", wrapped)
	}
}

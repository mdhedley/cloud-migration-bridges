package bridgecore

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

func TestPipelineExtraReadinessPathsBypassInFederatedPrincipalMode(t *testing.T) {
	var initFailed atomic.Bool

	p, err := NewPipeline(context.Background(), PipelineOptions{
		Config: Config{
			BridgeName: "serverless-runtime-shims",
			ListenAddr: "127.0.0.1:8080",
			AuthMode:   auth.AuthModeFederatedPrincipal,
		},
		ExtraReadinessPaths: []string{"/_shim/readyz"},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer func() { _ = p.Telemetry.Shutdown(context.Background()) }()

	p.Telemetry.Readiness.Register("shim", func(context.Context) error {
		if initFailed.Load() {
			return errors.New("fatal init error")
		}
		return nil
	})

	// Unauthenticated GET /_shim/readyz must bypass Authenticator in FEDERATED_PRINCIPAL mode and return 200.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/_shim/readyz", nil)
	p.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /_shim/readyz healthy = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}

	// After init failure, GET /_shim/readyz must return 503.
	initFailed.Store(true)
	recFail := httptest.NewRecorder()
	p.ServeHTTP(recFail, httptest.NewRequest(http.MethodGet, "/_shim/readyz", nil))
	if recFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /_shim/readyz unhealthy = %d, want 503 (%s)", recFail.Code, recFail.Body.String())
	}

	// Non-readyz paths still require authentication in FEDERATED_PRINCIPAL mode.
	recAuth := httptest.NewRecorder()
	p.ServeHTTP(recAuth, httptest.NewRequest(http.MethodGet, "/hello", nil))
	if recAuth.Code != http.StatusUnauthorized && recAuth.Code != http.StatusForbidden {
		t.Fatalf("GET /hello unauthenticated = %d, want 401 or 403", recAuth.Code)
	}

	// Protocol-carrying requests to /_shim/readyz must NOT bypass auth (bucket/header collision guard),
	// including bare Bearer and Bearer<HTAB> forms consistent with auth.ParseBearerToken.
	for _, hdr := range []string{"Bearer invalid-token", "Bearer", "Bearer\t", "Bearer\tinvalid-token", "bEaReR\tinvalid-token"} {
		recProto := httptest.NewRecorder()
		protoReq := httptest.NewRequest(http.MethodGet, "/_shim/readyz", nil)
		protoReq.Header.Set("Authorization", hdr)
		p.ServeHTTP(recProto, protoReq)
		if recProto.Code != http.StatusUnauthorized && recProto.Code != http.StatusForbidden {
			t.Fatalf("GET /_shim/readyz with Authorization=%q = %d, want 401 or 403", hdr, recProto.Code)
		}
	}
	for _, path := range []string{"/healthz/live", "/healthz/ready", "/metrics"} {
		for _, hdr := range []string{"Bearer", "Bearer\t", "bEaReR\tinvalid-token"} {
			recProto := httptest.NewRecorder()
			protoReq := httptest.NewRequest(http.MethodGet, path, nil)
			protoReq.Header.Set("Authorization", hdr)
			p.ServeHTTP(recProto, protoReq)
			if recProto.Code != http.StatusUnauthorized && recProto.Code != http.StatusForbidden {
				t.Fatalf("GET %s with Authorization=%q = %d, want 401 or 403", path, hdr, recProto.Code)
			}
		}
	}
}

func TestPipelineExtraReadinessPathsEdgeCasesAndSiblingIsolation(t *testing.T) {
	pShim, err := NewPipeline(context.Background(), PipelineOptions{
		Config: Config{
			BridgeName: "serverless-runtime-shims",
			ListenAddr: "127.0.0.1:8080",
			AuthMode:   auth.AuthModeFederatedPrincipal,
		},
		ExtraReadinessPaths: []string{"/_shim/readyz"},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline(shim): %v", err)
	}
	defer func() { _ = pShim.Telemetry.Shutdown(context.Background()) }()

	// 1. Sibling pipeline with empty ExtraReadinessPaths must reject unauthenticated GET /_shim/readyz.
	pSibling, err := NewPipeline(context.Background(), PipelineOptions{
		Config: Config{
			BridgeName: "aws-dynamodb",
			ListenAddr: "127.0.0.1:8081",
			AuthMode:   auth.AuthModeFederatedPrincipal,
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline(sibling): %v", err)
	}
	defer func() { _ = pSibling.Telemetry.Shutdown(context.Background()) }()

	recSib := httptest.NewRecorder()
	pSibling.ServeHTTP(recSib, httptest.NewRequest(http.MethodGet, "/_shim/readyz", nil))
	if recSib.Code != http.StatusUnauthorized && recSib.Code != http.StatusForbidden {
		t.Fatalf("sibling GET /_shim/readyz unauthenticated = %d, want 401 or 403", recSib.Code)
	}

	// 2. Prefix and path-traversal attempts must NOT bypass auth.
	for _, target := range []string{"/_shim/readyz/evil", "/_shim/readyz/../admin"} {
		rec := httptest.NewRecorder()
		pShim.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusUnauthorized && rec.Code != http.StatusForbidden {
			t.Fatalf("GET %s unauthenticated = %d, want 401 or 403", target, rec.Code)
		}
	}

	// 3. Non-GET/HEAD method (POST /_shim/readyz) must NOT bypass auth.
	recPost := httptest.NewRecorder()
	pShim.ServeHTTP(recPost, httptest.NewRequest(http.MethodPost, "/_shim/readyz", nil))
	if recPost.Code != http.StatusUnauthorized && recPost.Code != http.StatusForbidden {
		t.Fatalf("POST /_shim/readyz unauthenticated = %d, want 401 or 403", recPost.Code)
	}
}

package bridgeboot

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func TestFaultCheckerAndReadiness(t *testing.T) {
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz/ready":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ready"}`))
		case "/_debug/faults":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]FaultRule{
				{Code: "RESOURCE_EXHAUSTED", Service: "firestore", Message: "quota exceeded"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer mockSrv.Close()

	fc := NewFaultChecker(mockSrv.URL)
	if err := fc.Check(context.Background(), "pubsub"); err != nil {
		t.Fatalf("expected nil for non-matching service, got %v", err)
	}
	err := fc.Check(context.Background(), "firestore")
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.ResourceExhausted || st.Message() != "quota exceeded" {
		t.Fatalf("unexpected fault status: %v", err)
	}

	// Sequential fault rules: newest matching rule must win.
	seqSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_debug/faults" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]FaultRule{
				{Code: "ABORTED", Service: "*"},
				{Code: "RESOURCE_EXHAUSTED", Service: "*"},
			})
		}
	}))
	defer seqSrv.Close()
	if st2, ok2 := status.FromError(NewFaultChecker(seqSrv.URL).Check(context.Background(), "firestore")); !ok2 || st2.Code() != codes.ResourceExhausted {
		t.Fatalf("expected newest fault RESOURCE_EXHAUSTED, got %v", st2)
	}

	cfg := bridgecore.Config{
		BridgeName: "test-bridge",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		Emulators: gcpclient.EmulatorEndpoints{
			MockGCP: mockSrv.URL,
		},
	}
	rt, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName:      "test-bridge",
		EnableSTSBroker: true,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	if rt.JWKSVerifier == nil || rt.STSBroker == nil {
		t.Fatal("expected JWKSVerifier and STSBroker to be initialized")
	}

	ready, checks := rt.Telemetry.Readiness.Evaluate(context.Background())
	if !ready || checks["mockgcp"] != "ok" {
		t.Fatalf("readiness = (%v, %v), want ready with mockgcp=ok", ready, checks)
	}
}

func TestTestHMACSecretGatedOnNoJWKSURI(t *testing.T) {
	cfg := bridgecore.Config{
		BridgeName: "test-jwks",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeFederatedPrincipal,
		OIDC: bridgecore.OIDCConfig{
			JWKSURI: "https://idp.example.com/.well-known/jwks.json",
		},
		Emulators: gcpclient.EmulatorEndpoints{
			MockGCP: "http://127.0.0.1:8099",
		},
	}
	rt, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName: "test-jwks",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	// Even when MOCKGCP_ENDPOINT is set, OIDC_JWKS_URI != "" must keep TestHMACSecret disabled.
	// Attempting to verify an HS256 token must fail with ErrUnsupportedAlgorithm.
	_, err = rt.JWKSVerifier.Verify(context.Background(), "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCIsImtpZCI6ImUyZS10ZXN0LWtleSJ9.eyJzdWIiOiJhIiwiZXhwIjo0MTAyNDQ0ODAwfQ.AAAA")
	if err == nil {
		t.Fatal("expected HS256 to be rejected when OIDC_JWKS_URI is set")
	}
}

func TestE2ETestJWTSecretIgnoredWithoutMockGCPEndpoint(t *testing.T) {
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", E2ETestHMACSecret)
	cfg := bridgecore.Config{
		BridgeName: "test-no-mockgcp",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeFederatedPrincipal,
	}
	rt, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName: "test-no-mockgcp",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	if rt.JWKSVerifier != nil {
		t.Fatal("expected JWKSVerifier to remain nil when MOCKGCP_ENDPOINT and OIDC_JWKS_URI are empty, even if BRIDGE_E2E_TEST_JWT_SECRET is set")
	}
}

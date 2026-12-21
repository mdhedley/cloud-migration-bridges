//go:build e2etest

package bridgeboot

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

func TestHS256AndJWKSCoexistenceInE2ETestBuild(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	const rsaKid = "e2e-rsa-kid"
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]any{
				{
					"kty": "RSA",
					"use": "sig",
					"alg": "RS256",
					"kid": rsaKid,
					"n":   base64.RawURLEncoding.EncodeToString(priv.N.Bytes()),
					"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.E)).Bytes()),
				},
			},
		})
	}))
	defer jwksSrv.Close()

	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", E2ETestHMACSecret)
	cfg := bridgecore.Config{
		BridgeName: "test-coexist-e2etest",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeFederatedPrincipal,
		OIDC: bridgecore.OIDCConfig{
			JWKSURI: jwksSrv.URL,
		},
		Emulators: gcpclient.EmulatorEndpoints{
			MockGCP: "http://127.0.0.1:8099",
		},
	}
	rt, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName: "test-coexist-e2etest",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	hsTok := signHS256TestToken(t, E2ETestHMACKeyID, E2ETestHMACSecret, "alice-hs", "cloud-migration-bridges")
	hsClaims, err := rt.JWKSVerifier.Verify(context.Background(), hsTok)
	if err != nil {
		t.Fatalf("expected HS256 token to verify in e2etest build, got: %v", err)
	}
	if hsClaims.AuthMode != "test-hmac" {
		t.Fatalf("HS256 AuthMode = %q, want test-hmac", hsClaims.AuthMode)
	}

	rsTok := signRS256TestToken(t, rsaKid, priv, "alice-rs", "e2e-client-id")
	rsClaims, err := rt.JWKSVerifier.Verify(context.Background(), rsTok)
	if err != nil {
		t.Fatalf("expected RS256 token to verify in e2etest build, got: %v", err)
	}
	if rsClaims.AuthMode != "jwks" {
		t.Fatalf("RS256 AuthMode = %q, want jwks", rsClaims.AuthMode)
	}

	// Non-loopback bind must still be refused even under -tags e2etest.
	badCfg := cfg
	badCfg.ListenAddr = "0.0.0.0:8080"
	if _, err := NewRuntime(context.Background(), badCfg, Options{
		BridgeName: "test-coexist-nonloopback",
		Handler:    http.NotFoundHandler(),
	}); err == nil {
		t.Fatal("expected non-loopback BRIDGE_E2E_TEST_JWT_SECRET to be rejected even in e2etest build")
	}

	// Short (<32 byte) secret must still be refused even under -tags e2etest.
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "too-short")
	if _, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName: "test-coexist-short",
		Handler:    http.NotFoundHandler(),
	}); err == nil {
		t.Fatal("expected short BRIDGE_E2E_TEST_JWT_SECRET to be rejected even in e2etest build")
	}
}

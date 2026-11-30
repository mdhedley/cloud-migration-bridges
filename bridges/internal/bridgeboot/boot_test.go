package bridgeboot

import (
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/observe"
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

func signHS256TestToken(t *testing.T, kid, secret, sub, aud string) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT", "kid": kid})
	claims, _ := json.Marshal(map[string]any{
		"sub": sub,
		"aud": aud,
		"iss": "https://issuer.e2e.local",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func signRS256TestToken(t *testing.T, kid string, priv *rsa.PrivateKey, sub, aud string) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": "RS256", "typ": "JWT", "kid": kid})
	claims, _ := json.Marshal(map[string]any{
		"sub": sub,
		"aud": aud,
		"iss": "http://127.0.0.1:8094",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	sum := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, sum[:])
	if err != nil {
		t.Fatalf("rsa.SignPKCS1v15: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestHS256AndJWKSCoexistenceWithExplicitSecret(t *testing.T) {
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
		BridgeName: "test-coexist",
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
		BridgeName: "test-coexist",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	hsTok := signHS256TestToken(t, E2ETestHMACKeyID, E2ETestHMACSecret, "alice-hs", "gcp-migration-bridges")
	hsClaims, err := rt.JWKSVerifier.Verify(context.Background(), hsTok)
	if err != nil {
		t.Fatalf("expected HS256 token to verify in coexistence mode, got: %v", err)
	}
	if hsClaims.PrimarySubject() != "alice-hs" {
		t.Fatalf("HS256 subject = %q, want alice-hs", hsClaims.PrimarySubject())
	}

	rsTok := signRS256TestToken(t, rsaKid, priv, "alice-rs", "e2e-client-id")
	rsClaims, err := rt.JWKSVerifier.Verify(context.Background(), rsTok)
	if err != nil {
		t.Fatalf("expected RS256 token to verify in coexistence mode, got: %v", err)
	}
	if rsClaims.PrimarySubject() != "alice-rs" {
		t.Fatalf("RS256 subject = %q, want alice-rs", rsClaims.PrimarySubject())
	}

	// Forged tokens must still fail closed.
	badHSTok := signHS256TestToken(t, E2ETestHMACKeyID, "wrong-secret", "mallory", "gcp-migration-bridges")
	if _, err := rt.JWKSVerifier.Verify(context.Background(), badHSTok); err == nil {
		t.Fatal("expected forged HS256 token to fail verification")
	}
	if _, err := rt.JWKSVerifier.Verify(context.Background(), "forged.bad.jwt"); err == nil {
		t.Fatal("expected malformed JWT to fail verification")
	}
}

func TestDrainDelayAndObserveRecorderWiring(t *testing.T) {
	tmpDir := t.TempDir()
	obsOut := filepath.Join(tmpDir, "observe.ndjson")

	// Find an available loopback port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	cfg := bridgecore.Config{
		BridgeName:         "test-drain-observe",
		ListenAddr:         addr,
		AuthMode:           auth.AuthModeWorkloadPassthrough,
		ShutdownDrainDelay: 250 * time.Millisecond,
		ShutdownTimeout:    5 * time.Second,
		Observe: observe.Config{
			Mode:          observe.ModePassive,
			OutPath:       obsOut,
			SampleRate:    1.0,
			FlushInterval: time.Hour,
		},
	}

	rt, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName: "test-drain-observe",
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	if rt.Observer == nil {
		t.Fatal("expected rt.Observer to be initialized for ModePassive")
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- rt.Server.Start(ctx)
	}()

	// Wait for /healthz/ready == 200.
	client := &http.Client{
		Timeout: 2 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
		},
	}
	readyURL := "http://" + addr + "/healthz/ready"
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, gerr := client.Get(readyURL)
		if gerr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Cancel context to trigger Server.Shutdown with DrainDelay=250ms.
	cancel()

	// Poll briefly until /healthz/ready flips to 503 during DrainDelay.
	saw503 := false
	for i := 0; i < 30; i++ {
		resp, gerr := client.Get(readyURL)
		if gerr == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable {
				saw503 = true
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !saw503 {
		t.Fatal("expected /healthz/ready to transition to 503 during DrainDelay")
	}

	// Loopback application traffic must still be served 200 OK during DrainDelay.
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr+"/", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	appResp, err := client.Do(req)
	if err != nil {
		t.Fatalf("loopback request during DrainDelay failed: %v", err)
	}
	_, _ = io.Copy(io.Discard, appResp.Body)
	_ = appResp.Body.Close()
	if appResp.StatusCode != http.StatusOK {
		t.Fatalf("loopback request during DrainDelay status = %d, want 200", appResp.StatusCode)
	}

	if startErr := <-errCh; startErr != nil {
		t.Fatalf("Server.Start returned error: %v", startErr)
	}

	// Shutdown hook must have flushed the passive observe summary line to disk.
	raw, err := os.ReadFile(obsOut)
	if err != nil {
		t.Fatalf("read observe output: %v", err)
	}
	if !strings.Contains(string(raw), `"schema":"bridge.observe.summary.v1"`) || !strings.Contains(string(raw), `"sourceOp":"dynamodb.ListTables"`) {
		t.Fatalf("unexpected observe output: %s", string(raw))
	}
}

func TestObserveRecorderOffAndErrorHandling(t *testing.T) {
	// ModeOff leaves Observer nil.
	cfgOff := bridgecore.Config{
		BridgeName: "test-off",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		Observe:    observe.DefaultConfig(),
	}
	rtOff, err := NewRuntime(context.Background(), cfgOff, Options{
		BridgeName: "test-off",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime ModeOff: %v", err)
	}
	defer rtOff.Server.Shutdown(context.Background())
	if rtOff.Observer != nil {
		t.Fatal("expected nil Observer in ModeOff")
	}

	// Invalid observe output path fails NewRuntime cleanly without panic.
	blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockerFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgBad := bridgecore.Config{
		BridgeName: "test-bad-obs",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		Observe: observe.Config{
			Mode:       observe.ModePassive,
			OutPath:    filepath.Join(blockerFile, "child.ndjson"),
			SampleRate: 1.0,
		},
	}
	if _, err := NewRuntime(context.Background(), cfgBad, Options{
		BridgeName: "test-bad-obs",
		Handler:    http.NotFoundHandler(),
	}); err == nil || !strings.Contains(err.Error(), "observe recorder") {
		t.Fatalf("expected clean observe recorder init error, got %v", err)
	}
}

package bridgeboot

import (
	"bytes"
	"context"
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/observe"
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

func TestFederatedPrincipalRejectsMissingJWKSAndSecret(t *testing.T) {
	t.Setenv("OIDC_JWKS_URI", "")
	t.Setenv("OIDC_JWKS_JSON", "")
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")

	cfg := bridgecore.Config{
		BridgeName: "test-no-jwks",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeFederatedPrincipal,
	}
	rt, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName: "test-no-jwks",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	if rt.JWKSVerifier != nil {
		t.Fatal("expected JWKSVerifier to remain nil when OIDC_JWKS_URI, OIDC_JWKS_JSON, BRIDGE_E2E_TEST_JWT_SECRET, and MOCKGCP_ENDPOINT are all empty")
	}

	// FEDERATED_PRINCIPAL must reject Bearer JWTs (signed or unsigned) and unauthenticated calls.
	for _, hdr := range []string{
		"",
		"Bearer " + signHS256TestToken(t, E2ETestHMACKeyID, E2ETestHMACSecret, "alice", "cloud-migration-bridges"),
		"Bearer " + base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." + base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"alice","exp":4102444800}`)) + ".",
	} {
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
		if hdr != "" {
			req.Header.Set("Authorization", hdr)
		}
		if _, _, err := rt.Authenticator.Authenticate(context.Background(), req); err == nil {
			t.Fatalf("expected FEDERATED_PRINCIPAL to reject Authorization=%q when no JWKS/secret is configured", hdr)
		}
	}
}

func TestOIDCJWKSJSONAndExplicitTestSecretWithoutMockGCP(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	const rsaKid = "inline-rsa-kid"
	jwksBytes, _ := json.Marshal(map[string]any{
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

	t.Run("OIDC_JWKS_JSON_valid_and_rejects_invalid", func(t *testing.T) {
		t.Setenv("OIDC_JWKS_JSON", string(jwksBytes))
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
		t.Setenv("MOCKGCP_ENDPOINT", "")

		cfg := bridgecore.Config{
			BridgeName: "test-jwks-json",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				Audiences: []string{"cohort-aud"},
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "test-jwks-json",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime: %v", err)
		}
		defer rt.Server.Shutdown(context.Background())

		if rt.JWKSVerifier == nil {
			t.Fatal("expected JWKSVerifier to be initialized from OIDC_JWKS_JSON without MOCKGCP_ENDPOINT")
		}
		goodTok := signRS256TestToken(t, rsaKid, priv, "alice-jwks-json", "cohort-aud")
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
		req.Header.Set("Authorization", "Bearer "+goodTok)
		p, _, err := rt.Authenticator.Authenticate(context.Background(), req)
		if err != nil || p.FederatedSubject != "alice-jwks-json" {
			t.Fatalf("expected valid RS256 token to authenticate, got (%+v, %v)", p, err)
		}

		// Reject HS256, unsigned alg=none, wrong audience, and tampered RS256.
		unsignedTok := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`)) + "." +
			base64.RawURLEncoding.EncodeToString([]byte(`{"sub":"mallory","aud":"cohort-aud","exp":4102444800}`)) + "."
		for _, badTok := range []string{
			signHS256TestToken(t, E2ETestHMACKeyID, E2ETestHMACSecret, "mallory", "cohort-aud"),
			unsignedTok,
			signRS256TestToken(t, rsaKid, priv, "alice", "wrong-aud"),
			goodTok[:len(goodTok)-4] + "AAAA",
		} {
			badReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
			badReq.Header.Set("Authorization", "Bearer "+badTok)
			if _, _, err := rt.Authenticator.Authenticate(context.Background(), badReq); err == nil {
				t.Fatalf("expected invalid/unsigned token %q to be rejected", badTok)
			}
		}
	})

	t.Run("OIDC_JWKS_JSON_malformed_fails_closed", func(t *testing.T) {
		t.Setenv("OIDC_JWKS_JSON", `{"keys":[]}`)
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
		cfg := bridgecore.Config{
			BridgeName: "test-bad-jwks-json",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
		}
		if _, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "test-bad-jwks-json",
			Handler:    http.NotFoundHandler(),
		}); err == nil {
			t.Fatal("expected empty/malformed OIDC_JWKS_JSON to fail NewRuntime")
		}
	})

	t.Run("BRIDGE_E2E_TEST_JWT_SECRET_without_mockgcp", func(t *testing.T) {
		t.Setenv("OIDC_JWKS_JSON", "")
		const explicitSec = "ci-explicit-test-secret-0123456789abcdef"
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", explicitSec)
		t.Setenv("MOCKGCP_ENDPOINT", "")

		cfg := bridgecore.Config{
			BridgeName: "test-ci-secret",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "test-ci-secret",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime: %v", err)
		}
		defer rt.Server.Shutdown(context.Background())

		if rt.JWKSVerifier == nil {
			t.Fatal("expected JWKSVerifier to be initialized when BRIDGE_E2E_TEST_JWT_SECRET is explicitly set")
		}
		goodHS := signHS256TestToken(t, E2ETestHMACKeyID, explicitSec, "ci-runner@corp.com", "cloud-migration-bridges")
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
		req.Header.Set("Authorization", "Bearer "+goodHS)
		p, _, err := rt.Authenticator.Authenticate(context.Background(), req)
		if err != nil || p.FederatedSubject != "ci-runner@corp.com" || p.TokenAuthMode != "test-hmac" {
			t.Fatalf("expected valid HS256 token to authenticate with test-hmac mode, got (%+v, %v)", p, err)
		}

		// Non-loopback bind and short secret must fail closed.
		nonLoop := cfg
		nonLoop.ListenAddr = "0.0.0.0:8080"
		if _, err := NewRuntime(context.Background(), nonLoop, Options{
			BridgeName: "test-ci-secret-nonloop",
			Handler:    http.NotFoundHandler(),
		}); err == nil {
			t.Fatal("expected non-loopback BRIDGE_E2E_TEST_JWT_SECRET to fail NewRuntime")
		}
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "too-short")
		if _, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "test-ci-secret-short",
			Handler:    http.NotFoundHandler(),
		}); err == nil {
			t.Fatal("expected short BRIDGE_E2E_TEST_JWT_SECRET to fail NewRuntime")
		}
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", explicitSec)

		// Reject wrong secret (including default E2ETestHMACSecret) and unsigned token.
		for _, badTok := range []string{
			signHS256TestToken(t, E2ETestHMACKeyID, E2ETestHMACSecret, "mallory", "cloud-migration-bridges"),
			"eyJhbGciOiJub25lIn0.eyJzdWIiOiJtYWxsb3J5IiwiZXhwIjo0MTAyNDQ0ODAwfQ.",
		} {
			badReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
			badReq.Header.Set("Authorization", "Bearer "+badTok)
			if _, _, err := rt.Authenticator.Authenticate(context.Background(), badReq); err == nil {
				t.Fatalf("expected forged/unsigned token to be rejected")
			}
		}
	})
}

func TestSTSSessionKMSKeyCrossBridgeSealUnseal(t *testing.T) {
	// Mock GCE metadata server for ADC bearer tokens used by CloudKMSClient.
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			http.Error(w, "missing Metadata-Flavor", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "ya29.boot-kms-adc",
			"expires_in":   3600,
		})
	}))
	defer metaSrv.Close()

	const kmsKeyID = "projects/cohort-ci/locations/us-central1/keyRings/ring/cryptoKeys/sts-session"
	kmsRoot := sha256.Sum256([]byte("boot-test-cloud-kms-root-key"))
	var encryptHits, decryptHits atomic.Int32

	kmsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ya29.boot-kms-adc" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		block, _ := aes.NewCipher(kmsRoot[:])
		gcm, _ := cipher.NewGCM(block)

		switch r.URL.Path {
		case "/v1/" + kmsKeyID + ":encrypt":
			encryptHits.Add(1)
			var body struct {
				Plaintext                   string `json:"plaintext"`
				AdditionalAuthenticatedData string `json:"additionalAuthenticatedData"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			pt, _ := base64.StdEncoding.DecodeString(body.Plaintext)
			aad, _ := base64.StdEncoding.DecodeString(body.AdditionalAuthenticatedData)
			nonce := make([]byte, gcm.NonceSize())
			_, _ = rand.Read(nonce)
			ct := gcm.Seal(nonce, nonce, pt, aad)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"ciphertext": base64.StdEncoding.EncodeToString(ct),
			})
		case "/v1/" + kmsKeyID + ":decrypt":
			decryptHits.Add(1)
			var body struct {
				Ciphertext                  string `json:"ciphertext"`
				AdditionalAuthenticatedData string `json:"additionalAuthenticatedData"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			ct, _ := base64.StdEncoding.DecodeString(body.Ciphertext)
			aad, _ := base64.StdEncoding.DecodeString(body.AdditionalAuthenticatedData)
			pt, err := gcm.Open(nil, ct[:gcm.NonceSize()], ct[gcm.NonceSize():], aad)
			if err != nil {
				http.Error(w, "bad ciphertext", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"plaintext": base64.StdEncoding.EncodeToString(pt),
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer kmsSrv.Close()

	// Mock GCP STS token exchanger so AssumeRoleWithWebIdentity succeeds without live sts.googleapis.com.
	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "ya29.federated-user-tok",
			"token_type":   "Bearer",
			"expires_in":   3600,
		})
	}))
	defer stsSrv.Close()

	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(metaSrv.URL, "http://"))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")
	t.Setenv("CLOUD_KMS_ENDPOINT", kmsSrv.URL)
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "cross-bridge-ci-jwt-secret-0123456789")
	t.Setenv("OIDC_JWKS_JSON", "")

	newKMSBridge := func(name string, enableSTS bool) *Runtime {
		t.Helper()
		cfg := bridgecore.Config{
			BridgeName: name,
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				WorkloadIdentityPoolID: "projects/123/locations/global/workloadIdentityPools/p/providers/oidc",
			},
			STS: bridgecore.STSConfig{
				SessionKMSKeyID: kmsKeyID,
				GCPEndpoint:     stsSrv.URL,
				AWSAccountID:    "123456789012",
				DefaultDuration: time.Hour,
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName:      name,
			EnableSTSBroker: enableSTS,
			Handler:         http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = rt.Server.Shutdown(context.Background()) })
		return rt
	}

	bridgeA := newKMSBridge("aws-sts", true)
	bridgeB := newKMSBridge("aws-dynamodb", false)

	// Bridge A mints an STS session via AssumeRoleWithWebIdentity.
	webJWT := signHS256TestToken(t, E2ETestHMACKeyID, "cross-bridge-ci-jwt-secret-0123456789", "cohort-user@corp.com", "cloud-migration-bridges")
	form := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/CohortRW"},
		"RoleSessionName":  {"cohort-session"},
		"WebIdentityToken": {webJWT},
	}.Encode()
	stsReq := httptest.NewRequest(http.MethodPost, "http://sts.localhost/", strings.NewReader(form))
	stsReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	stsRec := httptest.NewRecorder()
	bridgeA.STSBroker.ServeHTTP(stsRec, stsReq)
	if stsRec.Code != http.StatusOK {
		t.Fatalf("AssumeRoleWithWebIdentity status=%d body=%s", stsRec.Code, stsRec.Body.String())
	}

	var arwi struct {
		Result struct {
			Credentials struct {
				AccessKeyId     string `xml:"AccessKeyId"`
				SecretAccessKey string `xml:"SecretAccessKey"`
				SessionToken    string `xml:"SessionToken"`
			} `xml:"Credentials"`
		} `xml:"AssumeRoleWithWebIdentityResult"`
	}
	if err := xml.Unmarshal(stsRec.Body.Bytes(), &arwi); err != nil {
		t.Fatalf("xml.Unmarshal: %v", err)
	}
	creds := arwi.Result.Credentials
	if !strings.HasPrefix(creds.AccessKeyId, "ASIA") || !strings.HasPrefix(creds.SessionToken, "v1.aead.kms.") {
		t.Fatalf("expected ASIA key and v1.aead.kms. token, got akid=%q tok=%q", creds.AccessKeyId, creds.SessionToken)
	}

	// Bridge B (separate bridge instance, separate memory) must decrypt and authenticate SigV4 request!
	ddbBody := []byte(`{}`)
	ddbReq := httptest.NewRequest(http.MethodPost, "http://ddb.localhost/", bytes.NewReader(ddbBody))
	ddbReq.Header.Set("Content-Type", "application/x-amz-json-1.0")
	ddbReq.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	auth.SignAWSV4Request(ddbReq, ddbBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-1", "dynamodb", time.Now().UTC())

	principal, _, err := bridgeB.Authenticator.Authenticate(context.Background(), ddbReq)
	if err != nil {
		t.Fatalf("Bridge B Authenticate failed for Bridge A STS token: %v", err)
	}
	if principal.FederatedSubject != "cohort-user@corp.com" || principal.AccessKeyID != creds.AccessKeyId {
		t.Fatalf("unexpected principal on Bridge B: %+v", principal)
	}
	if encryptHits.Load() != 1 || decryptHits.Load() != 1 {
		t.Fatalf("expected 1 Cloud KMS encrypt and 1 Cloud KMS decrypt, got encrypt=%d decrypt=%d", encryptHits.Load(), decryptHits.Load())
	}

	// Tampered KMS token must be rejected by Bridge B.
	tamperedBody := []byte(`{}`)
	tamperedReq := httptest.NewRequest(http.MethodPost, "http://ddb.localhost/", bytes.NewReader(tamperedBody))
	tamperedReq.Header.Set("Content-Type", "application/x-amz-json-1.0")
	tamperedReq.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	auth.SignAWSV4Request(tamperedReq, tamperedBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken+"AAAA", "us-east-1", "dynamodb", time.Now().UTC())
	if _, _, err := bridgeB.Authenticator.Authenticate(context.Background(), tamperedReq); err == nil {
		t.Fatal("expected Bridge B to reject tampered KMS session token")
	}

	// When MOCKGCP_ENDPOINT != "", SoftwareAEADSealer fallback must be used even if STS_SESSION_KMS_KEY_ID is set.
	mockCfg := bridgecore.Config{
		BridgeName: "mock-fallback",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeFederatedPrincipal,
		STS: bridgecore.STSConfig{
			SessionKMSKeyID: kmsKeyID,
		},
		Emulators: gcpclient.EmulatorEndpoints{
			MockGCP: "http://127.0.0.1:8099",
		},
	}
	mockRT, err := NewRuntime(context.Background(), mockCfg, Options{
		BridgeName: "mock-fallback",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime(mock-fallback): %v", err)
	}
	defer mockRT.Server.Shutdown(context.Background())
	if _, isSW := mockRT.Sealer.(*auth.SoftwareAEADSealer); !isSW {
		t.Fatalf("expected *auth.SoftwareAEADSealer fallback when MOCKGCP_ENDPOINT is set, got %T", mockRT.Sealer)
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
	if allowE2ETestHMACWithJWKS {
		t.Skip("default !e2etest rejection covered only without -tags e2etest")
	}
	if _, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName: "test-coexist",
		Handler:    http.NotFoundHandler(),
	}); err == nil {
		t.Fatal("expected BRIDGE_E2E_TEST_JWT_SECRET + OIDC_JWKS_URI coexistence to be rejected in default builds")
	}
	// Non-loopback MOCKGCP_ENDPOINT without JWKS must NOT enable compiled-in HMAC secret.
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
	nonLoopMock := bridgecore.Config{
		BridgeName: "test-mock-nonloop",
		ListenAddr: "0.0.0.0:8080",
		AuthMode:   auth.AuthModeFederatedPrincipal,
		Emulators: gcpclient.EmulatorEndpoints{
			MockGCP: "http://127.0.0.1:8099",
		},
	}
	rtMock, err := NewRuntime(context.Background(), nonLoopMock, Options{
		BridgeName: "test-mock-nonloop",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime(nonLoopMock): %v", err)
	}
	defer rtMock.Server.Shutdown(context.Background())
	if rtMock.JWKSVerifier != nil {
		t.Fatal("expected JWKSVerifier to remain nil on non-loopback bind with MOCKGCP_ENDPOINT and no JWKS")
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

func TestBridgeTrustForwardedHostEnv(t *testing.T) {
	now := time.Now().UTC()
	newProxiedReq := func(rt *Runtime, forwardedHost string, tamperSig bool) *http.Request {
		t.Helper()
		sess := auth.STSSession{
			AccessKeyID:      "ASIABOOTFWDTEST01",
			SecretAccessKey:  "boot-forwarded-host-secret",
			FederatedSubject: "cohort@example.com",
			ExpiresAt:        now.Add(time.Hour).Unix(),
		}
		raw, err := json.Marshal(sess)
		if err != nil {
			t.Fatalf("json.Marshal(STSSession): %v", err)
		}
		tok, err := rt.Sealer.Seal(context.Background(), raw, []byte("bridgecore:aws-sts-session:v1"))
		if err != nil {
			t.Fatalf("rt.Sealer.Seal: %v", err)
		}
		body := []byte(`{"TableName":"t"}`)
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:41234/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810.DescribeTable")
		auth.SignAWSV4Request(req, body, sess.AccessKeyID, sess.SecretAccessKey, tok, "us-east-1", "dynamodb", now)
		if tamperSig {
			hdr := req.Header.Get("Authorization")
			rep := "0"
			if hdr[len(hdr)-1] == '0' {
				rep = "1"
			}
			req.Header.Set("Authorization", hdr[:len(hdr)-1]+rep)
		}
		req.Host = "bridge-ci.a.run.app"
		req.URL.Host = "bridge-ci.a.run.app"
		if forwardedHost != "" {
			req.Header.Set(auth.HeaderBridgeForwardedHost, forwardedHost)
		}
		return req
	}

	baseCfg := bridgecore.Config{
		BridgeName: "test-fwd-host",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeFederatedPrincipal,
	}

	// 1. Default (unset) and explicit "false" must ignore X-Bridge-Forwarded-Host.
	for _, envVal := range []string{"", "false"} {
		t.Setenv(auth.EnvTrustForwardedHost, envVal)
		t.Setenv("MOCKGCP_ENDPOINT", "")
		rt, err := NewRuntime(context.Background(), baseCfg, Options{
			BridgeName: "test-fwd-host",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(%q): %v", envVal, err)
		}
		req := newProxiedReq(rt, "127.0.0.1:41234", false)
		_, _, authErr := rt.Authenticator.Authenticate(context.Background(), req)
		_ = rt.Server.Shutdown(context.Background())
		if !errors.Is(authErr, auth.ErrSignatureDoesNotMatch) {
			t.Fatalf("env=%q: Authenticate err = %v, want ErrSignatureDoesNotMatch", envVal, authErr)
		}
	}

	// 2. Explicit "true" allows valid signature over X-Bridge-Forwarded-Host, rejects tampering.
	t.Setenv(auth.EnvTrustForwardedHost, "true")
	t.Setenv("MOCKGCP_ENDPOINT", "")
	rtTrue, err := NewRuntime(context.Background(), baseCfg, Options{
		BridgeName: "test-fwd-host",
		Handler:    http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime(true): %v", err)
	}
	defer rtTrue.Server.Shutdown(context.Background())

	p, _, err := rtTrue.Authenticator.Authenticate(context.Background(), newProxiedReq(rtTrue, "127.0.0.1:41234", false))
	if err != nil || p.FederatedSubject != "cohort@example.com" {
		t.Fatalf("env=true valid forwarded host failed: p=%+v err=%v", p, err)
	}
	if _, _, err := rtTrue.Authenticator.Authenticate(context.Background(), newProxiedReq(rtTrue, "127.0.0.1:41234", true)); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
		t.Fatalf("env=true tampered sig err = %v, want ErrSignatureDoesNotMatch", err)
	}
	if _, _, err := rtTrue.Authenticator.Authenticate(context.Background(), newProxiedReq(rtTrue, "127.0.0.1:49999", false)); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
		t.Fatalf("env=true tampered forwarded host err = %v, want ErrSignatureDoesNotMatch", err)
	}

	// 3. Invalid boolean fails closed.
	t.Setenv(auth.EnvTrustForwardedHost, "notabool")
	if _, err := NewRuntime(context.Background(), baseCfg, Options{
		BridgeName: "test-fwd-host",
		Handler:    http.NotFoundHandler(),
	}); err == nil || !strings.Contains(err.Error(), auth.EnvTrustForwardedHost) {
		t.Fatalf("expected invalid boolean error for %s, got %v", auth.EnvTrustForwardedHost, err)
	}
}

func TestPoolOnlyWorkloadIdentityPoolSkipsLiveSTSClient(t *testing.T) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	const rsaKid = "pool-only-kid"
	jwksBytes, _ := json.Marshal(map[string]any{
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

	t.Setenv("OIDC_JWKS_JSON", string(jwksBytes))
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")

	const poolOnlyID = "projects/000000000000/locations/global/workloadIdentityPools/bridge-federated-test-pool"

	// 1. Pool-only WORKLOAD_IDENTITY_POOL_ID with default GCPEndpoint and no MockGCP must NOT
	// wire GCPSTSClient (Bearer JWT and AssumeRoleWithWebIdentity succeed with pool attribution).
	t.Run("pool_only_skips_live_sts", func(t *testing.T) {
		cfg := bridgecore.Config{
			BridgeName: "test-pool-only",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				WorkloadIdentityPoolID: poolOnlyID,
				Audiences:              []string{"cloud-migration-bridges"},
			},
			STS: bridgecore.STSConfig{
				GCPEndpoint:     auth.DefaultGCPSTSEndpoint,
				AWSAccountID:    "000000000000",
				DefaultDuration: time.Hour,
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName:      "test-pool-only",
			EnableSTSBroker: true,
			Handler:         http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(pool-only): %v", err)
		}
		defer rt.Server.Shutdown(context.Background())

		jwtTok := signRS256TestToken(t, rsaKid, priv, "cohort-c01@corp.com", "cloud-migration-bridges")

		// Bearer JWT authentication succeeds locally without hitting sts.googleapis.com.
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
		req.Header.Set("Authorization", "Bearer "+jwtTok)
		p, _, err := rt.Authenticator.Authenticate(context.Background(), req)
		if err != nil {
			t.Fatalf("Authenticate Bearer JWT failed: %v", err)
		}
		if p.FederatedSubject != "cohort-c01@corp.com" || !strings.Contains(p.GCPPrincipal, poolOnlyID) {
			t.Fatalf("unexpected principal: %+v", p)
		}

		// AssumeRoleWithWebIdentity succeeds locally without hitting sts.googleapis.com.
		form := url.Values{
			"Action":           {"AssumeRoleWithWebIdentity"},
			"Version":          {"2011-06-15"},
			"RoleArn":          {"arn:aws:iam::000000000000:role/cohort"},
			"RoleSessionName":  {"cohort"},
			"WebIdentityToken": {jwtTok},
		}.Encode()
		stsReq := httptest.NewRequest(http.MethodPost, "http://sts.localhost/", strings.NewReader(form))
		stsReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		stsRec := httptest.NewRecorder()
		rt.STSBroker.ServeHTTP(stsRec, stsReq)
		if stsRec.Code != http.StatusOK {
			t.Fatalf("AssumeRoleWithWebIdentity status=%d body=%s", stsRec.Code, stsRec.Body.String())
		}
	})

	// 2. Pool-only ID with explicit non-default GCPEndpoint DOES invoke STS TokenExchanger.
	t.Run("pool_only_with_explicit_sts_endpoint_uses_sts", func(t *testing.T) {
		var stsHits atomic.Int32
		stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			stsHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "ya29.explicit-sts",
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		}))
		defer stsSrv.Close()

		cfg := bridgecore.Config{
			BridgeName: "test-pool-explicit-sts",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				WorkloadIdentityPoolID: poolOnlyID,
				Audiences:              []string{"cloud-migration-bridges"},
			},
			STS: bridgecore.STSConfig{
				GCPEndpoint: stsSrv.URL,
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "test-pool-explicit-sts",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(explicit sts): %v", err)
		}
		defer rt.Server.Shutdown(context.Background())

		jwtTok := signRS256TestToken(t, rsaKid, priv, "cohort-sts@corp.com", "cloud-migration-bridges")
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
		req.Header.Set("Authorization", "Bearer "+jwtTok)
		if _, _, err := rt.Authenticator.Authenticate(context.Background(), req); err != nil {
			t.Fatalf("Authenticate with explicit STS failed: %v", err)
		}
		if stsHits.Load() != 1 {
			t.Fatalf("expected explicit STS endpoint to be called once, got %d", stsHits.Load())
		}
	})

	// 3. Full provider path (/providers/...) with explicit STS endpoint continues to work.
	t.Run("provider_path_preserves_sts_behavior", func(t *testing.T) {
		var stsHits atomic.Int32
		stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			stsHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "ya29.provider-sts",
				"token_type":   "Bearer",
				"expires_in":   3600,
			})
		}))
		defer stsSrv.Close()

		cfg := bridgecore.Config{
			BridgeName: "test-provider-sts",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				WorkloadIdentityPoolID: poolOnlyID + "/providers/github-oidc",
				Audiences:              []string{"cloud-migration-bridges"},
			},
			STS: bridgecore.STSConfig{
				GCPEndpoint: stsSrv.URL,
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "test-provider-sts",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(provider sts): %v", err)
		}
		defer rt.Server.Shutdown(context.Background())

		jwtTok := signRS256TestToken(t, rsaKid, priv, "cohort-prov@corp.com", "cloud-migration-bridges")
		req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1/", nil)
		req.Header.Set("Authorization", "Bearer "+jwtTok)
		if _, _, err := rt.Authenticator.Authenticate(context.Background(), req); err != nil {
			t.Fatalf("Authenticate with provider STS failed: %v", err)
		}
		if stsHits.Load() != 1 {
			t.Fatalf("expected provider STS endpoint to be called once, got %d", stsHits.Load())
		}
	})
}

func TestBridgebootAzureAccountNameCloudRunUDKSAS(t *testing.T) {
	t.Setenv("AZURE_STORAGE_ACCOUNT", "")
	t.Setenv("OIDC_JWKS_JSON", "")
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "boot-az-secret-0123456789abcdef012345")
	t.Setenv("MOCKGCP_ENDPOINT", "")

	deriver, err := auth.NewHMACUDKDeriver(bytes.Repeat([]byte{0x55}, 32))
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver: %v", err)
	}
	defer deriver.Close()

	cfg := bridgecore.Config{
		BridgeName: "azure-blob-storage",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeFederatedPrincipal,
	}
	rt, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName:          "azure-blob-storage",
		DefaultAzureSurface: "blob",
		UDKDeriver:          deriver,
		Handler:             http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	defer rt.Server.Shutdown(context.Background())

	now := time.Now().UTC()
	udk := auth.UserDelegationKey{
		SignedOid:     "oid-c13",
		SignedTid:     "tid-c13",
		SignedStart:   now.Add(-5 * time.Minute).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(1 * time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: "2024-11-04",
	}
	keyBytes, err := deriver.DeriveUDK(context.Background(), udk)
	if err != nil {
		t.Fatalf("DeriveUDK: %v", err)
	}
	udk.Value = base64.StdEncoding.EncodeToString(keyBytes)

	sasParams := map[string]string{
		"sv": "2024-11-04",
		"sr": "c",
		"sp": "racwdl",
		"st": now.Add(-1 * time.Minute).Format("2006-01-02T15:04:05Z"),
		"se": now.Add(1 * time.Hour).Format("2006-01-02T15:04:05Z"),
	}
	sig, err := auth.SignUserDelegationSAS(udk, "e2e", "mybucket", "", sasParams)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS: %v", err)
	}
	q := url.Values{
		"sv":    {"2024-11-04"},
		"sr":    {"c"},
		"sp":    {"racwdl"},
		"st":    {sasParams["st"]},
		"se":    {sasParams["se"]},
		"skoid": {udk.SignedOid},
		"sktid": {udk.SignedTid},
		"skt":   {udk.SignedStart},
		"ske":   {udk.SignedExpiry},
		"sks":   {udk.SignedService},
		"skv":   {udk.SignedVersion},
		"sig":   {sig},
	}.Encode()

	for _, target := range []string{
		"https://azure-blob-storage-xyz-uc.a.run.app/e2e/mybucket/cohort/run1/obj.txt?" + q,
		"https://azure-blob-storage-xyz-uc.a.run.app/e2e/mybucket/cohort%2Frun1%2Fobj.txt?" + q,
	} {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		p, _, err := rt.Authenticator.Authenticate(context.Background(), req)
		if err != nil {
			t.Fatalf("Authenticate Cloud Run UDK SAS (%s) failed: %v", target, err)
		}
		if p.AuthMethod != auth.AuthMethodAzureUserDelegationSAS || p.FederatedSubject != "oid-c13" {
			t.Fatalf("unexpected principal: %+v", p)
		}
	}

	// Arbitrary customer account on Cloud Run host path-style URL also works when AZURE_STORAGE_ACCOUNT is unset.
	custSigNoEnv, err := auth.SignUserDelegationSAS(udk, "custacct", "mybucket", "", sasParams)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS custacct: %v", err)
	}
	cnq := url.Values{
		"sv": {"2024-11-04"}, "sr": {"c"}, "sp": {"racwdl"},
		"st": {sasParams["st"]}, "se": {sasParams["se"]},
		"skoid": {udk.SignedOid}, "sktid": {udk.SignedTid},
		"skt": {udk.SignedStart}, "ske": {udk.SignedExpiry},
		"sks": {udk.SignedService}, "skv": {udk.SignedVersion},
		"sig": {custSigNoEnv},
	}.Encode()
	custNoEnvReq := httptest.NewRequest(http.MethodGet, "https://customer.example.com/custacct/mybucket/cohort/run1/obj.txt?"+cnq, nil)
	if pCust, _, err := rt.Authenticator.Authenticate(context.Background(), custNoEnvReq); err != nil {
		t.Fatalf("Authenticate non-.blob. customer host path-style UDK SAS with empty AZURE_STORAGE_ACCOUNT failed: %v", err)
	} else if pCust.FederatedSubject != "oid-c13" {
		t.Fatalf("unexpected principal for custacct: %+v", pCust)
	}

	// Verify AZURE_STORAGE_ACCOUNT env var sets explicit account and virtual-hosted .blob. URLs work cleanly.
	t.Setenv("AZURE_STORAGE_ACCOUNT", "customacct")
	rtCustom, err := NewRuntime(context.Background(), cfg, Options{
		BridgeName:          "azure-blob-storage",
		DefaultAzureSurface: "blob",
		UDKDeriver:          deriver,
		Handler:             http.NotFoundHandler(),
	})
	if err != nil {
		t.Fatalf("NewRuntime(custom acct): %v", err)
	}
	defer rtCustom.Server.Shutdown(context.Background())

	customSig, err := auth.SignUserDelegationSAS(udk, "customacct", "mybucket", "", sasParams)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS customacct: %v", err)
	}
	cq := url.Values{
		"sv": {"2024-11-04"}, "sr": {"c"}, "sp": {"racwdl"},
		"st": {sasParams["st"]}, "se": {sasParams["se"]},
		"skoid": {udk.SignedOid}, "sktid": {udk.SignedTid},
		"skt": {udk.SignedStart}, "ske": {udk.SignedExpiry},
		"sks": {udk.SignedService}, "skv": {udk.SignedVersion},
		"sig": {customSig},
	}.Encode()
	for _, target := range []string{
		"https://azure-blob-storage-xyz-uc.a.run.app/customacct/mybucket/cohort/run1/obj.txt?" + cq,
		"https://customacct.blob.core.windows.net/mybucket/cohort/run1/obj.txt?" + cq,
	} {
		customReq := httptest.NewRequest(http.MethodGet, target, nil)
		if _, _, err := rtCustom.Authenticator.Authenticate(context.Background(), customReq); err != nil {
			t.Fatalf("Authenticate UDK SAS (%s) with AZURE_STORAGE_ACCOUNT=customacct failed: %v", target, err)
		}
	}
}

func TestHandleCLIFlagsWithArgs(t *testing.T) {
	stdOpts := Options{
		BridgeName:        "aws-dynamodb",
		DefaultListenAddr: "127.0.0.1:8081",
		TerraformModule:   "//terraform/modules/aws-dynamodb",
		GCPBackendName:    "firestore",
	}

	t.Run("standard_help_flags", func(t *testing.T) {
		for _, flag := range []string{"--help", "-h", "-help"} {
			var out, errBuf bytes.Buffer
			handled, code := HandleCLIFlagsWithArgs(stdOpts, []string{flag}, &out, &errBuf)
			if !handled || code != 0 {
				t.Fatalf("flag %s: handled=%v code=%d, want (true, 0)", flag, handled, code)
			}
			if errBuf.Len() != 0 {
				t.Fatalf("flag %s: unexpected stderr %q", flag, errBuf.String())
			}
			for _, want := range []string{
				"aws-dynamodb",
				"127.0.0.1:8081",
				"//terraform/modules/aws-dynamodb",
				"firestore",
				"--help",
				"--version",
			} {
				if !strings.Contains(out.String(), want) {
					t.Fatalf("flag %s: stdout missing %q:\n%s", flag, want, out.String())
				}
			}
		}
	})

	t.Run("standard_version_flags_and_ldflags_normalization", func(t *testing.T) {
		origVer := Version
		defer func() { Version = origVer }()

		for _, flag := range []string{"--version", "-v", "-version"} {
			var out, errBuf bytes.Buffer
			handled, code := HandleCLIFlagsWithArgs(stdOpts, []string{flag}, &out, &errBuf)
			if !handled || code != 0 {
				t.Fatalf("flag %s: handled=%v code=%d, want (true, 0)", flag, handled, code)
			}
			if errBuf.Len() != 0 {
				t.Fatalf("flag %s: unexpected stderr %q", flag, errBuf.String())
			}
			if got, want := out.String(), "aws-dynamodb v"+strings.TrimPrefix(origVer, "v")+"\n"; got != want {
				t.Fatalf("flag %s: got %q, want %q", flag, got, want)
			}
		}

		for _, customVer := range []string{"0.6.1", "v0.6.1"} {
			Version = customVer
			var out, errBuf bytes.Buffer
			handled, code := HandleCLIFlagsWithArgs(stdOpts, []string{"--version"}, &out, &errBuf)
			if !handled || code != 0 {
				t.Fatalf("Version=%q: handled=%v code=%d, want (true, 0)", customVer, handled, code)
			}
			if got, want := out.String(), "aws-dynamodb v0.6.1\n"; got != want {
				t.Fatalf("Version=%q: got %q, want %q", customVer, got, want)
			}
		}

		Version = ""
		var out, errBuf bytes.Buffer
		handled, code := HandleCLIFlagsWithArgs(Options{}, []string{"--version"}, &out, &errBuf)
		if !handled || code != 0 {
			t.Fatalf("empty Version/BridgeName: handled=%v code=%d", handled, code)
		}
		if got, want := out.String(), "gcp-migration-bridge v0.0.0-dev\n"; got != want {
			t.Fatalf("empty Version/BridgeName: got %q, want %q", got, want)
		}
	})

	t.Run("standard_passthrough_and_errors", func(t *testing.T) {
		for _, args := range [][]string{nil, {}, {"--"}} {
			var out, errBuf bytes.Buffer
			handled, code := HandleCLIFlagsWithArgs(stdOpts, args, &out, &errBuf)
			if handled || code != 0 || out.Len() != 0 || errBuf.Len() != 0 {
				t.Fatalf("args %v: got (%v, %d, %q, %q), want (false, 0, '', '')", args, handled, code, out.String(), errBuf.String())
			}
		}

		var out, errBuf bytes.Buffer
		handled, code := HandleCLIFlagsWithArgs(stdOpts, []string{"--unknown"}, &out, &errBuf)
		if !handled || code != 2 || !strings.Contains(errBuf.String(), "unknown flag") || out.Len() != 0 {
			t.Fatalf("unknown flag: got (%v, %d, %q, %q)", handled, code, out.String(), errBuf.String())
		}

		out.Reset()
		errBuf.Reset()
		handled, code = HandleCLIFlagsWithArgs(stdOpts, []string{"extra"}, &out, &errBuf)
		if !handled || code != 2 || !strings.Contains(errBuf.String(), "unexpected argument") || out.Len() != 0 {
			t.Fatalf("unexpected argument: got (%v, %d, %q, %q)", handled, code, out.String(), errBuf.String())
		}

		for _, args := range [][]string{
			{"--", "--help"},
			{"--", "--unknown"},
			{"--", "foo"},
		} {
			out.Reset()
			errBuf.Reset()
			handled, code = HandleCLIFlagsWithArgs(stdOpts, args, &out, &errBuf)
			if !handled || code != 2 || !strings.Contains(errBuf.String(), "unexpected argument") || out.Len() != 0 {
				t.Fatalf("double-dash trailing args %v: got (%v, %d, %q, %q)", args, handled, code, out.String(), errBuf.String())
			}
		}
	})

	t.Run("serverless_shims_boundary", func(t *testing.T) {
		shimOpts := Options{
			BridgeName:           "serverless-runtime-shims",
			DefaultListenAddr:    "127.0.0.1:8080",
			TerraformModule:      "//terraform/modules/serverless-runtime-shims",
			GCPBackendName:       "cloudrun",
			PassThroughChildArgs: true,
		}

		// Flags targeting the shim itself (no child command or before "--"/child).
		shimHandledCases := []struct {
			args     []string
			wantCode int
			wantOut  string
			wantErr  string
		}{
			{args: []string{"--help"}, wantCode: 0, wantOut: "passed verbatim to the child entrypoint"},
			{args: []string{"-h"}, wantCode: 0, wantOut: "LAMBDA_RUNTIME_LISTEN_ADDR"},
			{args: []string{"--version"}, wantCode: 0, wantOut: "serverless-runtime-shims v" + strings.TrimPrefix(Version, "v") + "\n"},
			{args: []string{"-v"}, wantCode: 0, wantOut: "serverless-runtime-shims v" + strings.TrimPrefix(Version, "v") + "\n"},
			{args: []string{"-h", "--", "/lambda-entrypoint.sh"}, wantCode: 0, wantOut: "serverless-runtime-shims"},
			{args: []string{"--version", "--", "/app"}, wantCode: 0, wantOut: "serverless-runtime-shims v"},
			{args: []string{"--help", "/lambda-entrypoint.sh"}, wantCode: 0, wantOut: "serverless-runtime-shims"},
			{args: []string{"--unknown", "/app"}, wantCode: 2, wantErr: "unknown flag"},
		}
		for _, tc := range shimHandledCases {
			var out, errBuf bytes.Buffer
			handled, code := HandleCLIFlagsWithArgs(shimOpts, tc.args, &out, &errBuf)
			if !handled || code != tc.wantCode {
				t.Fatalf("shim args %v: got (%v, %d), want (true, %d)", tc.args, handled, code, tc.wantCode)
			}
			if tc.wantOut != "" && !strings.Contains(out.String(), tc.wantOut) {
				t.Fatalf("shim args %v: stdout %q missing %q", tc.args, out.String(), tc.wantOut)
			}
			if tc.wantErr != "" && !strings.Contains(errBuf.String(), tc.wantErr) {
				t.Fatalf("shim args %v: stderr %q missing %q", tc.args, errBuf.String(), tc.wantErr)
			}
		}

		// Flags belonging to the wrapped child entrypoint MUST NOT be intercepted.
		childPassThroughCases := [][]string{
			{"/lambda-entrypoint.sh", "--help"},
			{"/lambda-entrypoint.sh", "--version"},
			{"/lambda-entrypoint.sh", "-h"},
			{"/lambda-entrypoint.sh", "-v"},
			{"--", "/app", "--version"},
			{"--", "/app", "--help"},
			{"--", "--help"},
			{"--", "--version"},
			{"/app", "--unknown"},
			{"--", "/app", "--unknown"},
		}
		for _, args := range childPassThroughCases {
			var out, errBuf bytes.Buffer
			handled, code := HandleCLIFlagsWithArgs(shimOpts, args, &out, &errBuf)
			if handled || code != 0 || out.Len() != 0 || errBuf.Len() != 0 {
				t.Fatalf("child passthrough %v: got (%v, %d, %q, %q), want (false, 0, '', '')", args, handled, code, out.String(), errBuf.String())
			}
		}
	})
}

func TestAzureBlobPersistentUDKGuardsAndEnvInit(t *testing.T) {
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	clearUDK := func(t *testing.T) {
		t.Helper()
		for _, k := range []string{
			auth.EnvAzureUDKKMSKeyID,
			auth.EnvAzureUDKKMSPreviousKeyIDs,
			auth.EnvAzureUDKWrappedMasterKey,
			auth.EnvAzureUDKWrappedPreviousKeys,
			auth.EnvAzureUDKSecretName,
			auth.EnvAzureUDKPreviousSecretNames,
			auth.EnvAzureUDKMasterKey,
			auth.EnvAzureUDKPreviousKeys,
			"CLOUD_KMS_ENDPOINT",
			"SECRET_MANAGER_ENDPOINT",
		} {
			t.Setenv(k, "")
		}
	}

	t.Run("refuses ephemeral UDK on non-loopback bind", func(t *testing.T) {
		clearUDK(t)
		cfg := bridgecore.Config{
			BridgeName:                  "azure-blob-storage",
			ListenAddr:                  "0.0.0.0:8089",
			AuthMode:                    auth.AuthModeWorkloadPassthrough,
			AllowNonLoopbackPassthrough: true,
		}
		_, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName:           "azure-blob-storage",
			DefaultAzureSurface:  "blob",
			RequirePersistentUDK: true,
			Handler:              noop,
		})
		if !errors.Is(err, auth.ErrNonLoopbackEphemeralUDK) {
			t.Fatalf("expected ErrNonLoopbackEphemeralUDK, got %v", err)
		}
	})

	t.Run("allows ephemeral UDK on loopback bind", func(t *testing.T) {
		clearUDK(t)
		cfg := bridgecore.Config{
			BridgeName: "azure-blob-storage",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName:           "azure-blob-storage",
			DefaultAzureSurface:  "blob",
			RequirePersistentUDK: true,
			Handler:              noop,
		})
		if err != nil {
			t.Fatalf("unexpected error on loopback: %v", err)
		}
		defer rt.Server.Shutdown(context.Background())
		if rt.UDKDeriver == nil {
			t.Fatal("expected loopback UDKDeriver to be initialized")
		}
	})

	t.Run("allows non-loopback bind with shared master key", func(t *testing.T) {
		clearUDK(t)
		t.Setenv(auth.EnvAzureUDKMasterKey, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x7a}, 32)))
		cfg := bridgecore.Config{
			BridgeName:                  "azure-blob-storage",
			ListenAddr:                  "0.0.0.0:8089",
			AuthMode:                    auth.AuthModeWorkloadPassthrough,
			AllowNonLoopbackPassthrough: true,
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName:           "azure-blob-storage",
			DefaultAzureSurface:  "blob",
			RequirePersistentUDK: true,
			Handler:              noop,
		})
		if err != nil {
			t.Fatalf("unexpected error with AZURE_UDK_MASTER_KEY: %v", err)
		}
		defer rt.Server.Shutdown(context.Background())
		if rt.UDKDeriver == nil {
			t.Fatal("expected shared UDKDeriver to be initialized")
		}
	})
}

func TestRuntimeHasDelegatedTokenExchangerPoolOnlyVsProvider(t *testing.T) {
	t.Run("pool-only workload identity pool leaves HasDelegatedTokenExchanger false", func(t *testing.T) {
		t.Setenv("MOCKGCP_ENDPOINT", "")
		t.Setenv("OIDC_JWKS_JSON", "")
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
		cfg := bridgecore.Config{
			BridgeName: "secrets-config-kms",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				WorkloadIdentityPoolID: "projects/123456789/locations/global/workloadIdentityPools/pool-only",
			},
			STS: bridgecore.STSConfig{
				GCPEndpoint: auth.DefaultGCPSTSEndpoint,
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "secrets-config-kms",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(pool-only): %v", err)
		}
		defer rt.Server.Shutdown(context.Background())
		if rt.HasDelegatedTokenExchanger {
			t.Fatal("expected HasDelegatedTokenExchanger=false for pool-only WORKLOAD_IDENTITY_POOL_ID without MOCKGCP_ENDPOINT")
		}
	})

	t.Run("full provider path sets HasDelegatedTokenExchanger true", func(t *testing.T) {
		t.Setenv("MOCKGCP_ENDPOINT", "")
		t.Setenv("OIDC_JWKS_JSON", "")
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
		cfg := bridgecore.Config{
			BridgeName: "secrets-config-kms",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				WorkloadIdentityPoolID: "projects/123456789/locations/global/workloadIdentityPools/pool/providers/oidc",
			},
			STS: bridgecore.STSConfig{
				GCPEndpoint: auth.DefaultGCPSTSEndpoint,
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "secrets-config-kms",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(provider): %v", err)
		}
		defer rt.Server.Shutdown(context.Background())
		if !rt.HasDelegatedTokenExchanger {
			t.Fatal("expected HasDelegatedTokenExchanger=true when provider path is configured")
		}
	})

	t.Run("workforce identity pool sets HasDelegatedTokenExchanger true", func(t *testing.T) {
		t.Setenv("MOCKGCP_ENDPOINT", "")
		t.Setenv("OIDC_JWKS_JSON", "")
		t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", "")
		cfg := bridgecore.Config{
			BridgeName: "secrets-config-kms",
			ListenAddr: "127.0.0.1:0",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			OIDC: bridgecore.OIDCConfig{
				WorkforceIdentityPoolID: "locations/global/workforcePools/wf-pool/providers/oidc",
			},
			STS: bridgecore.STSConfig{
				GCPEndpoint: auth.DefaultGCPSTSEndpoint,
			},
		}
		rt, err := NewRuntime(context.Background(), cfg, Options{
			BridgeName: "secrets-config-kms",
			Handler:    http.NotFoundHandler(),
		})
		if err != nil {
			t.Fatalf("NewRuntime(workforce): %v", err)
		}
		defer rt.Server.Shutdown(context.Background())
		if !rt.HasDelegatedTokenExchanger {
			t.Fatal("expected HasDelegatedTokenExchanger=true when WORKFORCE_IDENTITY_POOL_ID is configured")
		}
	})
}

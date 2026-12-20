package auth_test

import (
	"bytes"
	"context"
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// --- Test crypto helpers (pure Go stdlib, genuine signing) ---

type testKeyPair struct {
	rsaKey *rsa.PrivateKey
	ecKey  *ecdsa.PrivateKey
	rsaKID string
	ecKID  string
}

func newTestKeyPair(t *testing.T) *testKeyPair {
	t.Helper()
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	ek, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey: %v", err)
	}
	return &testKeyPair{
		rsaKey: rk,
		ecKey:  ek,
		rsaKID: "rsa-k1",
		ecKID:  "ec-k1",
	}
}

func (kp *testKeyPair) jwksJSON(t *testing.T) []byte {
	t.Helper()
	eBytes := big.NewInt(int64(kp.rsaKey.PublicKey.E)).Bytes()
	coordLen := (kp.ecKey.Curve.Params().BitSize + 7) / 8
	xBytes := make([]byte, coordLen)
	yBytes := make([]byte, coordLen)
	kp.ecKey.PublicKey.X.FillBytes(xBytes)
	kp.ecKey.PublicKey.Y.FillBytes(yBytes)

	doc := map[string]any{
		"keys": []map[string]any{
			{
				"kty": "RSA",
				"use": "sig",
				"kid": kp.rsaKID,
				"n":   base64.RawURLEncoding.EncodeToString(kp.rsaKey.PublicKey.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(eBytes),
			},
			{
				"kty": "EC",
				"use": "sig",
				"kid": kp.ecKID,
				"crv": "P-256",
				"x":   base64.RawURLEncoding.EncodeToString(xBytes),
				"y":   base64.RawURLEncoding.EncodeToString(yBytes),
			},
		},
	}
	b, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal jwks: %v", err)
	}
	return b
}

func (kp *testKeyPair) signJWT(t *testing.T, alg, kid string, claims map[string]any) string {
	t.Helper()
	hdrBytes, _ := json.Marshal(map[string]any{"alg": alg, "typ": "JWT", "kid": kid})
	payBytes, _ := json.Marshal(claims)
	input := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(payBytes)
	sum := sha256.Sum256([]byte(input))

	var sig []byte
	var err error
	switch alg {
	case "RS256":
		sig, err = rsa.SignPKCS1v15(rand.Reader, kp.rsaKey, crypto.SHA256, sum[:])
	case "PS256":
		sig, err = rsa.SignPSS(rand.Reader, kp.rsaKey, crypto.SHA256, sum[:], &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
	case "ES256":
		r, s, signErr := ecdsa.Sign(rand.Reader, kp.ecKey, sum[:])
		err = signErr
		if err == nil {
			sig = make([]byte, 64)
			r.FillBytes(sig[:32])
			s.FillBytes(sig[32:])
		}
	case "none":
		sig = []byte("unsigned")
	case "HS256":
		mac := hmac.New(sha256.New, []byte("hmac-confusion-secret"))
		mac.Write([]byte(input))
		sig = mac.Sum(nil)
	default:
		t.Fatalf("unsupported test alg %s", alg)
	}
	if err != nil {
		t.Fatalf("sign %s: %v", alg, err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

type mockKMSClient struct {
	key          []byte
	encryptCalls atomic.Int32
	decryptCalls atomic.Int32
}

func newMockKMSClient() *mockKMSClient {
	k := make([]byte, 32)
	_, _ = rand.Read(k)
	return &mockKMSClient{key: k}
}

func (m *mockKMSClient) Encrypt(_ context.Context, _ string, plaintext, aad []byte) ([]byte, error) {
	m.encryptCalls.Add(1)
	block, _ := aes.NewCipher(m.key)
	gcm, _ := cipher.NewGCM(block)
	nonce := make([]byte, gcm.NonceSize())
	_, _ = rand.Read(nonce)
	return gcm.Seal(nonce, nonce, plaintext, aad), nil
}

func (m *mockKMSClient) Decrypt(_ context.Context, _ string, ciphertext, aad []byte) ([]byte, error) {
	m.decryptCalls.Add(1)
	block, _ := aes.NewCipher(m.key)
	gcm, _ := cipher.NewGCM(block)
	ns := gcm.NonceSize()
	if len(ciphertext) < ns+gcm.Overhead() {
		return nil, errors.New("short ciphertext")
	}
	return gcm.Open(nil, ciphertext[:ns], ciphertext[ns:], aad)
}

// --- 1. AuthMode & Loopback Startup Guard Tests ---

func TestLoopbackGuardAndModeParsing(t *testing.T) {
	loopbackCases := []string{
		"127.0.0.1:8081",
		"127.0.0.1",
		"127.0.0.2:8081",
		"[::1]:8081",
		"::1",
		"localhost:8081",
		"LOCALHOST:0",
		"[::ffff:127.0.0.1]:8081",
	}
	for _, addr := range loopbackCases {
		ok, err := auth.IsLoopbackListenAddr(addr)
		if err != nil || !ok {
			t.Errorf("IsLoopbackListenAddr(%q) = (%v, %v), want (true, nil)", addr, ok, err)
		}
		if err := auth.ValidateListenAddr(auth.AuthModeWorkloadPassthrough, addr, false); err != nil {
			t.Errorf("ValidateListenAddr(passthrough, %q, false) = %v, want nil", addr, err)
		}
	}

	nonLoopbackCases := []string{
		"",
		":8081",
		"0.0.0.0:8081",
		"0.0.0.0",
		"[::]:8081",
		"::",
		"10.0.0.5:8081",
		"192.168.1.10:8081",
		"localhost.evil.com:8081",
		"bridge.internal:8081",
	}
	for _, addr := range nonLoopbackCases {
		ok, err := auth.IsLoopbackListenAddr(addr)
		if err != nil || ok {
			t.Errorf("IsLoopbackListenAddr(%q) = (%v, %v), want (false, nil)", addr, ok, err)
		}
		err = auth.ValidateListenAddr(auth.AuthModeWorkloadPassthrough, addr, false)
		if !errors.Is(err, auth.ErrNonLoopbackPassthrough) {
			t.Errorf("ValidateListenAddr(passthrough, %q, false) = %v, want ErrNonLoopbackPassthrough", addr, err)
		}
		// Break-glass override permits non-loopback.
		if err := auth.ValidateListenAddr(auth.AuthModeWorkloadPassthrough, addr, true); err != nil {
			t.Errorf("ValidateListenAddr(passthrough, %q, true) = %v, want nil", addr, err)
		}
		// FEDERATED_PRINCIPAL permits non-loopback.
		if err := auth.ValidateListenAddr(auth.AuthModeFederatedPrincipal, addr, false); err != nil {
			t.Errorf("ValidateListenAddr(federated, %q, false) = %v, want nil", addr, err)
		}
	}

	if _, err := auth.ParseAuthMode("UNKNOWN_MODE"); !errors.Is(err, auth.ErrInvalidAuthMode) {
		t.Errorf("ParseAuthMode(UNKNOWN_MODE) = %v, want ErrInvalidAuthMode", err)
	}
	if m, err := auth.ParseAuthMode(""); err != nil || m != auth.AuthModeFederatedPrincipal {
		t.Errorf("ParseAuthMode('') = (%q, %v), want FEDERATED_PRINCIPAL", m, err)
	}
}

// --- 2. JWKS Verifier Tests (RS256/PS256/ES256, Confusion, 24h Stale, 1 req/10s Limiter) ---

func TestJWKSVerifierCryptoConfusionStaleAndRateLimiter(t *testing.T) {
	kp := newTestKeyPair(t)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)

	var fetchCount atomic.Int32
	var idpDown atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetchCount.Add(1)
		if idpDown.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(kp.jwksJSON(t))
	}))
	defer srv.Close()

	// Constructor rejects symmetric / none algorithms.
	if _, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		JWKSURI:           srv.URL,
		AllowedAlgorithms: []string{"HS256"},
	}); !errors.Is(err, auth.ErrUnsupportedAlgorithm) {
		t.Fatalf("expected ErrUnsupportedAlgorithm for HS256 config, got %v", err)
	}

	v, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		JWKSURI:            srv.URL,
		AllowedIssuers:     []string{"https://login.microsoftonline.com/tenant-1/v2.0"},
		AllowedAudiences:   []string{"api://gcp-bridge"},
		UnknownKIDCooldown: 10 * time.Second,
		MaxStaleAge:        24 * time.Hour,
		Clock:              func() time.Time { return now },
		DisableBackground:  true,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer v.Close()

	baseClaims := func() map[string]any {
		return map[string]any{
			"sub":   "user-sub-1",
			"email": "alice@corp.com",
			"oid":   "8f3b21c4-0000-4000-8000-000000000001",
			"tid":   "tenant-1",
			"iss":   "https://login.microsoftonline.com/tenant-1/v2.0",
			"aud":   "api://gcp-bridge",
			"exp":   now.Add(time.Hour).Unix(),
			"nbf":   now.Add(-time.Minute).Unix(),
		}
	}

	// Verify RS256, PS256, ES256.
	for _, tc := range []struct{ alg, kid string }{
		{"RS256", kp.rsaKID},
		{"PS256", kp.rsaKID},
		{"ES256", kp.ecKID},
	} {
		tok := kp.signJWT(t, tc.alg, tc.kid, baseClaims())
		claims, err := v.Verify(context.Background(), tok)
		if err != nil {
			t.Fatalf("Verify(%s): %v", tc.alg, err)
		}
		if claims.PrimarySubject() != "alice@corp.com" || claims.ObjectID != "8f3b21c4-0000-4000-8000-000000000001" {
			t.Fatalf("unexpected claims for %s: %+v", tc.alg, claims)
		}
	}

	// Reject alg:none and HS256 key confusion.
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "none", kp.rsaKID, baseClaims())); !errors.Is(err, auth.ErrUnsupportedAlgorithm) {
		t.Errorf("alg:none err = %v, want ErrUnsupportedAlgorithm", err)
	}
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "HS256", kp.rsaKID, baseClaims())); !errors.Is(err, auth.ErrUnsupportedAlgorithm) {
		t.Errorf("HS256 err = %v, want ErrUnsupportedAlgorithm", err)
	}

	// Missing exp, expired, wrong iss, wrong aud.
	noExp := baseClaims()
	delete(noExp, "exp")
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "RS256", kp.rsaKID, noExp)); !errors.Is(err, auth.ErrTokenMissingExpiry) {
		t.Errorf("missing exp err = %v, want ErrTokenMissingExpiry", err)
	}
	expClaims := baseClaims()
	expClaims["exp"] = now.Add(-5 * time.Minute).Unix()
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "RS256", kp.rsaKID, expClaims)); !errors.Is(err, auth.ErrExpiredToken) {
		t.Errorf("expired err = %v, want ErrExpiredToken", err)
	}
	badIss := baseClaims()
	badIss["iss"] = "https://evil.example.com"
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "RS256", kp.rsaKID, badIss)); !errors.Is(err, auth.ErrInvalidIssuer) {
		t.Errorf("bad iss err = %v, want ErrInvalidIssuer", err)
	}
	badAud := baseClaims()
	badAud["aud"] = "api://other"
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "RS256", kp.rsaKID, badAud)); !errors.Is(err, auth.ErrInvalidAudience) {
		t.Errorf("bad aud err = %v, want ErrInvalidAudience", err)
	}

	// Strict 1 req / 10s rate limiter on unknown kid DoS (advance past initial fetch cooldown).
	now = now.Add(11 * time.Second)
	beforeFetches := fetchCount.Load()
	for i := 0; i < 10; i++ {
		forged := kp.signJWT(t, "RS256", fmt.Sprintf("forged-kid-%d", i), baseClaims())
		if _, err := v.Verify(context.Background(), forged); !errors.Is(err, auth.ErrUnknownKeyID) {
			t.Fatalf("forged kid %d err = %v, want ErrUnknownKeyID", i, err)
		}
	}
	if delta := fetchCount.Load() - beforeFetches; delta != 1 {
		t.Fatalf("unknown-kid fetches = %d across 10 forged requests, want strictly 1", delta)
	}

	// Stale-while-revalidate during IdP outage up to 24h, fail-closed past 24h.
	idpDown.Store(true)
	now = now.Add(23 * time.Hour)
	validAt23h := baseClaims()
	validAt23h["exp"] = now.Add(time.Hour).Unix()
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "RS256", kp.rsaKID, validAt23h)); err != nil {
		t.Fatalf("Verify at 23h during outage failed (should serve stale-while-revalidate): %v", err)
	}
	now = now.Add(2 * time.Hour) // 25h > 24h MaxStaleAge
	validAt25h := baseClaims()
	validAt25h["exp"] = now.Add(time.Hour).Unix()
	if _, err := v.Verify(context.Background(), kp.signJWT(t, "RS256", kp.rsaKID, validAt25h)); !errors.Is(err, auth.ErrJWKSStale) {
		t.Fatalf("Verify at 25h during outage = %v, want ErrJWKSStale", err)
	}
}

// --- 3. EncryptedTokenCache & RFC 8693 GCP STS Tests ---

func TestEncryptedTokenCacheSingleflightAndProactiveRefresh(t *testing.T) {
	var mu sync.Mutex
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	tc, err := auth.NewEncryptedTokenCache(auth.TokenCacheConfig{
		ProactiveRefreshRatio: 0.80,
		SafetyMargin:          10 * time.Second,
		Clock:                 getNow,
	})
	if err != nil {
		t.Fatalf("NewEncryptedTokenCache: %v", err)
	}
	defer tc.Close()

	// 100 concurrent callers coalesce into 1 upstream fetch.
	var calls atomic.Int32
	gate := make(chan struct{})
	started := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := tc.GetOrFetch(context.Background(), "jwt-secret-1", func(context.Context) (auth.CachedToken, error) {
				if calls.Add(1) == 1 {
					close(started)
				}
				<-gate
				return auth.CachedToken{
					AccessToken: "ya29.v1",
					TokenType:   "Bearer",
					IssuedAt:    getNow(),
					ExpiresAt:   getNow().Add(110 * time.Second), // effective = 100s after 10s safety margin
				}, nil
			})
			if err != nil || tok.AccessToken != "ya29.v1" {
				t.Errorf("GetOrFetch got %+v err %v", tok, err)
			}
		}()
	}
	<-started
	time.Sleep(10 * time.Millisecond)
	close(gate)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("singleflight calls = %d, want 1", calls.Load())
	}

	// Advance past 80% of 100s effective TTL (to +85s): immediately returns v1 AND triggers async v2 refresh!
	mu.Lock()
	now = now.Add(85 * time.Second)
	mu.Unlock()

	refreshed := make(chan struct{}, 1)
	tok, err := tc.GetOrFetch(context.Background(), "jwt-secret-1", func(context.Context) (auth.CachedToken, error) {
		calls.Add(1)
		defer func() {
			select {
			case refreshed <- struct{}{}:
			default:
			}
		}()
		return auth.CachedToken{
			AccessToken: "ya29.v2",
			TokenType:   "Bearer",
			IssuedAt:    getNow(),
			ExpiresAt:   getNow().Add(110 * time.Second),
		}, nil
	})
	if err != nil || tok.AccessToken != "ya29.v1" {
		t.Fatalf("at 85%% TTL expected immediate ya29.v1, got %+v err %v", tok, err)
	}
	select {
	case <-refreshed:
	case <-time.After(time.Second):
		t.Fatalf("proactive background refresh did not fire at 80%% TTL")
	}

	// Wait briefly for store completion and verify next read gets ya29.v2 with zero extra calls.
	time.Sleep(10 * time.Millisecond)
	tok2, err := tc.GetOrFetch(context.Background(), "jwt-secret-1", func(context.Context) (auth.CachedToken, error) {
		t.Errorf("unexpected fetch after proactive refresh")
		return auth.CachedToken{}, nil
	})
	if err != nil || tok2.AccessToken != "ya29.v2" {
		t.Fatalf("post-refresh got %+v err %v, want ya29.v2", tok2, err)
	}
}

func TestGCPSTSClientFormJSONAndErrorSanitization(t *testing.T) {
	var sawForm, sawJSON atomic.Bool
	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ct := r.Header.Get("Content-Type")
		if strings.HasPrefix(ct, "application/json") {
			sawJSON.Store(true)
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["subjectToken"] == "bad-secret-jwt" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"bad-secret-jwt rejected"}`))
				return
			}
		} else {
			sawForm.Store(true)
			_ = r.ParseForm()
			if r.FormValue("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.federated-tok","issued_token_type":"urn:ietf:params:oauth:token-type:access_token","token_type":"Bearer","expires_in":3600}`))
	}))
	defer stsSrv.Close()

	// Form mode
	clientForm, err := auth.NewGCPSTSClient(auth.GCPSTSClientConfig{
		Endpoint: stsSrv.URL,
		Audience: "//iam.googleapis.com/locations/global/workforcePools/corp/providers/entra",
	})
	if err != nil {
		t.Fatalf("NewGCPSTSClient: %v", err)
	}
	defer clientForm.Close()

	tok, err := clientForm.ExchangeToken(context.Background(), auth.TokenExchangeRequest{
		SubjectToken:  "valid-jwt-1",
		SubjectExpiry: time.Now().Add(10 * time.Minute),
	})
	if err != nil || tok.AccessToken != "ya29.federated-tok" || !sawForm.Load() {
		t.Fatalf("ExchangeToken form got %+v err %v sawForm=%v", tok, err, sawForm.Load())
	}

	// JSON mode + error sanitization (must NEVER leak raw subject_token!).
	clientJSON, err := auth.NewGCPSTSClient(auth.GCPSTSClientConfig{
		Endpoint:       stsSrv.URL,
		Audience:       "//iam.googleapis.com/locations/global/workforcePools/corp/providers/entra",
		UseJSONRequest: true,
	})
	if err != nil {
		t.Fatalf("NewGCPSTSClient JSON: %v", err)
	}
	defer clientJSON.Close()

	_, err = clientJSON.ExchangeToken(context.Background(), auth.TokenExchangeRequest{
		SubjectToken: "bad-secret-jwt",
	})
	if err == nil || !sawJSON.Load() {
		t.Fatalf("expected error on rejected token")
	}
	if strings.Contains(err.Error(), "bad-secret-jwt") {
		t.Fatalf("error leaked raw subject_token: %v", err)
	}
}

// --- 4. AEAD Sealer Tests (Software Rotation, KMS, KMSEnvelope DEK Cache) ---

func TestSealersRotationAndKMSEnvelopeCaching(t *testing.T) {
	ctx := context.Background()
	k1 := bytes.Repeat([]byte{0x11}, 32)
	k2 := bytes.Repeat([]byte{0x22}, 32)
	sw, err := auth.NewSoftwareAEADSealer("k1", map[string][]byte{"k1": k1})
	if err != nil {
		t.Fatalf("NewSoftwareAEADSealer: %v", err)
	}
	aad := []byte("domain-aad")
	tok1, err := sw.Seal(ctx, []byte("payload-1"), aad)
	if err != nil {
		t.Fatalf("Seal k1: %v", err)
	}
	// Rotate to k2: tok1 MUST still open; new tokens seal under k2.
	if err := sw.Rotate("k2", k2); err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	pt1, err := sw.Open(ctx, tok1, aad)
	if err != nil || string(pt1) != "payload-1" {
		t.Fatalf("Open rotated k1 got %q err %v", string(pt1), err)
	}
	if _, err := sw.Open(ctx, tok1, []byte("wrong-aad")); !errors.Is(err, auth.ErrInvalidSealedToken) {
		t.Errorf("wrong AAD err = %v, want ErrInvalidSealedToken", err)
	}
	_ = sw.Close()
	if _, err := sw.Seal(ctx, []byte("x"), aad); !errors.Is(err, auth.ErrSealerClosed) {
		t.Errorf("Seal after Close err = %v, want ErrSealerClosed", err)
	}

	// KMSEnvelopeSealer: replica A seals, stateless replica B unwraps DEK ONCE for 50 Opens!
	kms := newMockKMSClient()
	envA, err := auth.NewKMSEnvelopeSealer(auth.KMSEnvelopeConfig{Client: kms, KeyName: "projects/p/locations/g/keyRings/r/cryptoKeys/k"})
	if err != nil {
		t.Fatalf("NewKMSEnvelopeSealer A: %v", err)
	}
	defer envA.Close()
	envB, err := auth.NewKMSEnvelopeSealer(auth.KMSEnvelopeConfig{Client: kms, KeyName: "projects/p/locations/g/keyRings/r/cryptoKeys/k"})
	if err != nil {
		t.Fatalf("NewKMSEnvelopeSealer B: %v", err)
	}
	defer envB.Close()

	sealed, err := envA.Seal(ctx, []byte("sts-session-json"), aad)
	if err != nil {
		t.Fatalf("envA.Seal: %v", err)
	}
	for i := 0; i < 50; i++ {
		pt, err := envB.Open(ctx, sealed, aad)
		if err != nil || string(pt) != "sts-session-json" {
			t.Fatalf("envB.Open[%d] got %q err %v", i, string(pt), err)
		}
	}
	if kms.encryptCalls.Load() != 1 || kms.decryptCalls.Load() != 1 {
		t.Fatalf("KMS RPC calls encrypt=%d decrypt=%d, want 1, 1", kms.encryptCalls.Load(), kms.decryptCalls.Load())
	}
}

// --- 5. Built-in AWS STS Broker + Full SigV4 + Streaming aws-chunked Tests ---

func TestSTSBrokerSigV4GoldenAndStreamingAWSChunked(t *testing.T) {
	kp := newTestKeyPair(t)
	now := time.Now().UTC().Truncate(time.Second)

	jwksVerifier, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		StaticJWKS:        kp.jwksJSON(t),
		AllowedIssuers:    []string{"https://idp.example.com"},
		AllowedAudiences:  []string{"sts.amazonaws.com"},
		Clock:             func() time.Time { return now },
		DisableBackground: true,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer jwksVerifier.Close()

	kms := newMockKMSClient()
	sealer, err := auth.NewKMSEnvelopeSealer(auth.KMSEnvelopeConfig{
		Client:  kms,
		KeyName: "projects/p/locations/g/keyRings/r/cryptoKeys/sts",
		Clock:   func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewKMSEnvelopeSealer: %v", err)
	}
	defer sealer.Close()

	stsMock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"ya29.alice-federated","token_type":"Bearer","expires_in":3600}`))
	}))
	defer stsMock.Close()

	exchanger, err := auth.NewGCPSTSClient(auth.GCPSTSClientConfig{
		Endpoint: stsMock.URL,
		Audience: "//iam.googleapis.com/locations/global/workforcePools/corp/providers/oidc",
		Clock:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewGCPSTSClient: %v", err)
	}
	defer exchanger.Close()

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:            auth.AuthModeFederatedPrincipal,
		AccountID:       "123456789012",
		WorkforcePoolID: "corp-pool",
		JWKSVerifier:    jwksVerifier,
		TokenExchanger:  exchanger,
		Sealer:          sealer,
		Clock:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	broker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:            auth.AuthModeFederatedPrincipal,
		AccountID:       "123456789012",
		WorkforcePoolID: "corp-pool",
		Sealer:          sealer,
		JWKSVerifier:    jwksVerifier,
		TokenExchanger:  exchanger,
		Authenticator:   authenticator,
		Clock:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSTSBroker: %v", err)
	}

	// Step 1: AssumeRoleWithWebIdentity
	webJWT := kp.signJWT(t, "RS256", kp.rsaKID, map[string]any{
		"sub":   "alice@corp.com",
		"email": "alice@corp.com",
		"iss":   "https://idp.example.com",
		"aud":   "sts.amazonaws.com",
		"exp":   now.Add(time.Hour).Unix(),
	})
	form := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/OrdersRW"},
		"RoleSessionName":  {"alice@corp.com"},
		"WebIdentityToken": {webJWT},
	}.Encode()
	req := httptest.NewRequest(http.MethodPost, "http://sts.localhost/", strings.NewReader(form))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	broker.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("AssumeRoleWithWebIdentity status=%d body=%s", rec.Code, rec.Body.String())
	}
	var arwi struct {
		XMLName xml.Name `xml:"AssumeRoleWithWebIdentityResponse"`
		Result  struct {
			Credentials struct {
				AccessKeyId     string `xml:"AccessKeyId"`
				SecretAccessKey string `xml:"SecretAccessKey"`
				SessionToken    string `xml:"SessionToken"`
			} `xml:"Credentials"`
		} `xml:"AssumeRoleWithWebIdentityResult"`
	}
	if err := xml.Unmarshal(rec.Body.Bytes(), &arwi); err != nil {
		t.Fatalf("unmarshal AssumeRoleWithWebIdentity: %v", err)
	}
	creds := arwi.Result.Credentials
	if !strings.HasPrefix(creds.AccessKeyId, "ASIA") || !strings.HasPrefix(creds.SessionToken, "v1.aead.kms.") {
		t.Fatalf("unexpected minted creds: akid=%q tok=%q", creds.AccessKeyId, creds.SessionToken)
	}

	// Step 2: Sign GetCallerIdentity with real SigV4 and verify live golden wire parity!
	gciBody := []byte("Action=GetCallerIdentity&Version=2011-06-15")
	gciReq := httptest.NewRequest(http.MethodPost, "http://sts.localhost/", bytes.NewReader(gciBody))
	gciReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	auth.SignAWSV4Request(gciReq, gciBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-2", "sts", now)

	gciRec := httptest.NewRecorder()
	broker.ServeHTTP(gciRec, gciReq)
	if gciRec.Code != http.StatusOK {
		t.Fatalf("GetCallerIdentity status=%d body=%s", gciRec.Code, gciRec.Body.String())
	}
	if gciRec.Header().Get("Content-Type") != "text/xml" ||
		gciRec.Header().Get("X-Amzn-RequestId") == "" ||
		gciRec.Header().Get("X-Amz-Sts-Extended-Request-Id") == "" {
		t.Fatalf("GetCallerIdentity headers mismatch: %v", gciRec.Header())
	}
	var gciResp struct {
		XMLName xml.Name `xml:"GetCallerIdentityResponse"`
		Result  struct {
			Account string `xml:"Account"`
			Arn     string `xml:"Arn"`
			UserId  string `xml:"UserId"`
		} `xml:"GetCallerIdentityResult"`
	}
	if err := xml.Unmarshal(gciRec.Body.Bytes(), &gciResp); err != nil {
		t.Fatalf("unmarshal GetCallerIdentity: %v", err)
	}
	if gciResp.Result.Account != "123456789012" || !strings.Contains(gciResp.Result.Arn, "OrdersRW/alice@corp.com") || gciResp.Result.UserId == "" {
		t.Fatalf("unexpected GetCallerIdentity result: %+v", gciResp.Result)
	}

	// Step 3: Verify AKID swap attack fails closed, and ±5m skew fails closed.
	swapReq := httptest.NewRequest(http.MethodPost, "http://sts.localhost/", bytes.NewReader(gciBody))
	swapReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	auth.SignAWSV4Request(swapReq, gciBody, "ASIAWRONGKEYID123456", creds.SecretAccessKey, creds.SessionToken, "us-east-2", "sts", now)
	if _, _, err := authenticator.Authenticate(context.Background(), swapReq); !errors.Is(err, auth.ErrInvalidClientTokenId) {
		t.Errorf("AKID swap err = %v, want ErrInvalidClientTokenId", err)
	}

	skewReq := httptest.NewRequest(http.MethodPost, "http://sts.localhost/", bytes.NewReader(gciBody))
	skewReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	auth.SignAWSV4Request(skewReq, gciBody, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-2", "sts", now.Add(-6*time.Minute))
	if _, _, err := authenticator.Authenticate(context.Background(), skewReq); !errors.Is(err, auth.ErrRequestTimeTooSkewed) {
		t.Errorf("skew > 5m err = %v, want ErrRequestTimeTooSkewed", err)
	}

	// Step 4: Presigned URL verification + S3 O(1) SHA-256 mismatch detection.
	preReq := httptest.NewRequest(http.MethodGet, "http://s3.localhost/my-bucket/folder/hello%20world.txt", nil)
	auth.PresignAWSV4Request(preReq, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-2", "s3", 300, now)
	if p, _, err := authenticator.Authenticate(context.Background(), preReq); err != nil || p.FederatedSubject != "alice@corp.com" {
		t.Fatalf("presigned S3 verify got p=%+v err=%v", p, err)
	}

	badBodyReq := httptest.NewRequest(http.MethodPut, "http://s3.localhost/my-bucket/obj.bin", strings.NewReader("tampered-payload"))
	goodSum := sha256.Sum256([]byte("original-payload"))
	badBodyReq.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(goodSum[:]))
	auth.SignAWSV4Request(badBodyReq, []byte("original-payload"), creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-2", "s3", now)
	if _, _, err := authenticator.Authenticate(context.Background(), badBodyReq); err != nil {
		t.Fatalf("header auth with deferred O(1) body check should pass initially, got %v", err)
	}
	if _, err := io.ReadAll(badBodyReq.Body); !errors.Is(err, auth.ErrContentSHA256Mismatch) {
		t.Fatalf("reading tampered body err = %v, want ErrContentSHA256Mismatch", err)
	}

	// Step 5: Streaming aws-chunked SigV4 + Trailer verification wired into protocol.AWSChunkedDecoder!
	chunk1 := []byte("first chunk data-")
	chunk2 := []byte("second chunk data")
	decodedAll := append(append([]byte(nil), chunk1...), chunk2...)
	crcTrailer := protocol.ChecksumCRC32CBase64(decodedAll)

	streamReq := httptest.NewRequest(http.MethodPut, "http://s3.localhost/my-bucket/stream.bin", nil)
	streamReq.Header.Set("Content-Encoding", "aws-chunked")
	streamReq.Header.Set("X-Amz-Content-Sha256", protocol.ContentSHA256StreamingHMACTrailer)
	streamReq.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprintf("%d", len(decodedAll)))
	streamReq.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32c")
	seedSig, signingKey := auth.SignAWSV4Request(streamReq, nil, creds.AccessKeyId, creds.SecretAccessKey, creds.SessionToken, "us-east-2", "s3", now)

	amzDate := now.UTC().Format("20060102T150405Z")
	scope := now.UTC().Format("20060102") + "/us-east-2/s3/aws4_request"
	sig1 := auth.ComputeChunkSignature(signingKey, amzDate, scope, seedSig, chunk1)
	sig2 := auth.ComputeChunkSignature(signingKey, amzDate, scope, sig1, chunk2)
	sig0 := auth.ComputeChunkSignature(signingKey, amzDate, scope, sig2, nil)
	trailerHdr := http.Header{"X-Amz-Checksum-Crc32c": []string{crcTrailer}}
	trailerSig := auth.ComputeTrailerSignature(signingKey, amzDate, scope, sig0, trailerHdr)

	var chunkedBuf bytes.Buffer
	fmt.Fprintf(&chunkedBuf, "%x;chunk-signature=%s\r\n%s\r\n", len(chunk1), sig1, chunk1)
	fmt.Fprintf(&chunkedBuf, "%x;chunk-signature=%s\r\n%s\r\n", len(chunk2), sig2, chunk2)
	fmt.Fprintf(&chunkedBuf, "0;chunk-signature=%s\r\n", sig0)
	fmt.Fprintf(&chunkedBuf, "x-amz-checksum-crc32c:%s\r\n", crcTrailer)
	fmt.Fprintf(&chunkedBuf, "x-amz-trailer-signature:%s\r\n\r\n", trailerSig)
	streamReq.Body = io.NopCloser(bytes.NewReader(chunkedBuf.Bytes()))

	_, streamingVerifier, err := authenticator.Authenticate(context.Background(), streamReq)
	if err != nil || streamingVerifier == nil {
		t.Fatalf("streaming Authenticate err=%v verifier=%v", err, streamingVerifier)
	}
	opts, err := protocol.AWSChunkedOptionsFromRequest(streamReq)
	if err != nil {
		t.Fatalf("AWSChunkedOptionsFromRequest: %v", err)
	}
	streamingVerifier.WireOptions(&opts)
	dec := protocol.NewAWSChunkedDecoder(streamReq.Body, opts)
	gotDecoded, err := io.ReadAll(dec)
	if err != nil {
		t.Fatalf("valid aws-chunked stream failed: %v", err)
	}
	if !bytes.Equal(gotDecoded, decodedAll) {
		t.Fatalf("decoded = %q, want %q", string(gotDecoded), string(decodedAll))
	}

	// Tampered trailer signature must fail BEFORE EOF commit!
	tamperedBytes := bytes.Replace(chunkedBuf.Bytes(), []byte(trailerSig), []byte(strings.Repeat("0", 64)), 1)
	tamperedReq := streamReq.Clone(context.Background())
	tamperedReq.Body = io.NopCloser(bytes.NewReader(tamperedBytes))
	_, sv2, err := authenticator.Authenticate(context.Background(), tamperedReq)
	if err != nil {
		t.Fatalf("tampered stream header auth err: %v", err)
	}
	opts2, _ := protocol.AWSChunkedOptionsFromRequest(tamperedReq)
	sv2.WireOptions(&opts2)
	if _, err := io.ReadAll(protocol.NewAWSChunkedDecoder(tamperedReq.Body, opts2)); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
		t.Fatalf("tampered trailer err = %v, want ErrSignatureDoesNotMatch", err)
	}
}

// --- 6. Azure User-Delegation Key & SAS Tests ---

func TestAzureUserDelegationKeyAndSASVerification(t *testing.T) {
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	oldMaster := bytes.Repeat([]byte{0xAA}, 32)
	newMaster := bytes.Repeat([]byte{0xBB}, 32)
	deriverA, err := auth.NewHMACUDKDeriver(oldMaster)
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver A: %v", err)
	}
	defer deriverA.Close()
	// Replica B rotated master key to newMaster while keeping oldMaster as previous key!
	deriverB, err := auth.NewHMACUDKDeriver(newMaster, oldMaster)
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver B: %v", err)
	}
	defer deriverB.Close()

	// Mint <UserDelegationKey> via HandleUserDelegationKey on Replica A.
	kiBody := `<KeyInfo><Start>2026-11-27T11:55:00Z</Start><Expiry>2026-11-27T14:00:00Z</Expiry></KeyInfo>`
	udkReq := httptest.NewRequest(http.MethodPost, "http://myacct.blob.core.windows.net/?restype=service&comp=userdelegationkey", strings.NewReader(kiBody))
	udkReq.Header.Set("x-ms-version", "2026-10-06")
	udkCtx := auth.ContextWithPrincipal(udkReq.Context(), &auth.CallerPrincipal{
		ObjectID: "8f3b21c4-0000-4000-8000-000000000001",
		TenantID: "72f988bf-86f1-41af-91ab-2d7cd011db47",
	})
	udkRec := httptest.NewRecorder()
	auth.HandleUserDelegationKey(udkRec, udkReq.WithContext(udkCtx), deriverA, func() time.Time { return now })
	if udkRec.Code != http.StatusOK || udkRec.Header().Get("X-Ms-Version") != "2026-10-06" {
		t.Fatalf("UDK status=%d hdrs=%v body=%s", udkRec.Code, udkRec.Header(), udkRec.Body.String())
	}
	var udk auth.UserDelegationKey
	if err := xml.Unmarshal(udkRec.Body.Bytes(), &udk); err != nil {
		t.Fatalf("unmarshal UDK: %v", err)
	}

	// Sign a blob-scoped (sr=b) User-Delegation SAS and verify on rotated Replica B!
	sasParams := map[string]string{
		"sv":    "2026-10-06",
		"sr":    "b",
		"sp":    "r",
		"st":    "2026-11-27T11:55:00Z",
		"se":    "2026-11-27T13:00:00Z",
		"skoid": udk.SignedOid,
		"sktid": udk.SignedTid,
		"skt":   udk.SignedStart,
		"ske":   udk.SignedExpiry,
		"sks":   udk.SignedService,
		"skv":   udk.SignedVersion,
	}
	sig, err := auth.SignUserDelegationSAS(udk, "myacct", "docs", "report.pdf", sasParams)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS: %v", err)
	}
	q := url.Values{}
	for k, v := range sasParams {
		q.Set(k, v)
	}
	q.Set("sig", sig)

	getReq := httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/docs/report.pdf?"+q.Encode(), nil)
	sasP, err := auth.VerifyUserDelegationSAS(context.Background(), getReq, "myacct", deriverB, func() time.Time { return now })
	if err != nil {
		t.Fatalf("VerifyUserDelegationSAS across rotation: %v", err)
	}
	if sasP.SignedOid != udk.SignedOid || !auth.HasSASPermission(sasP.Permissions, 'r') || auth.HasSASPermission(sasP.Permissions, 'w') {
		t.Fatalf("unexpected SASPrincipal: %+v", sasP)
	}

	// Cross-blob scope escape MUST fail!
	escapeReq := httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/docs/other-secret.pdf?"+q.Encode(), nil)
	if _, err := auth.VerifyUserDelegationSAS(context.Background(), escapeReq, "myacct", deriverB, func() time.Time { return now }); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Errorf("cross-blob escape err = %v, want ErrInvalidSAS", err)
	}
}

// --- 7. VERIFIED_HMAC_MAPPING + IAMCredentials Impersonation + X-Bridge-Actor-Token + PerRPCCredentials ---

func TestVerifiedHMACMappingImpersonationActorTokenAndPerRPCCredentials(t *testing.T) {
	kp := newTestKeyPair(t)
	now := time.Now().UTC().Truncate(time.Second)

	azureKey := bytes.Repeat([]byte{0x42}, 32)
	staticSecrets := auth.NewStaticSecretProvider(
		&auth.HMACKeyRecord{
			KeyID:                "AKIAIOSFODNN7EXAMPLE",
			Secret:               []byte("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
			TargetServiceAccount: "legacy-aws@prod.iam.gserviceaccount.com",
			Cloud:                auth.CloudAWS,
			PrincipalLabel:       "legacy-orders-job",
		},
		&auth.HMACKeyRecord{
			KeyID:                "mystorageacct",
			Secret:               azureKey,
			TargetServiceAccount: "legacy-azure@prod.iam.gserviceaccount.com",
			Cloud:                auth.CloudAzure,
		},
		&auth.HMACKeyRecord{
			KeyID:                "RootManageSharedAccessKey",
			Secret:               []byte("sb-shared-access-key-secret"),
			TargetServiceAccount: "legacy-sb@prod.iam.gserviceaccount.com",
			Cloud:                auth.CloudAzure,
		},
	)
	defer staticSecrets.Close()

	cachedSecrets, err := auth.NewCachedSecretProvider(staticSecrets, time.Minute, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewCachedSecretProvider: %v", err)
	}
	defer cachedSecrets.Close()

	var iamCalls atomic.Int32
	iamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		iamCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"accessToken":"ya29.impersonated-%d","expireTime":%q}`, iamCalls.Load(), now.Add(time.Hour).Format(time.RFC3339))
	}))
	defer iamSrv.Close()

	impersonator, err := auth.NewIAMCredentialsClient(auth.IAMCredentialsClientConfig{
		Endpoint: iamSrv.URL,
		Clock:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewIAMCredentialsClient: %v", err)
	}
	defer impersonator.Close()

	jwksVerifier, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		StaticJWKS:        kp.jwksJSON(t),
		Clock:             func() time.Time { return now },
		DisableBackground: true,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer jwksVerifier.Close()

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:           auth.AuthModeVerifiedHMACMapping,
		SecretProvider: cachedSecrets,
		Impersonator:   impersonator,
		JWKSVerifier:   jwksVerifier,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	// 1. Static AKIA SigV4 + valid X-Bridge-Actor-Token + PerRPCCredentials integration.
	actorJWT := kp.signJWT(t, "RS256", kp.rsaKID, map[string]any{
		"sub":   "bob@corp.com",
		"email": "bob@corp.com",
		"exp":   now.Add(time.Hour).Unix(),
	})
	awsBody := []byte(`{"TableName":"orders"}`)
	awsReq := httptest.NewRequest(http.MethodPost, "http://dynamodb.localhost/", bytes.NewReader(awsBody))
	awsReq.Header.Set("Content-Type", "application/x-amz-json-1.0")
	awsReq.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
	awsReq.Header.Set(auth.HeaderBridgeActorToken, actorJWT)
	auth.SignAWSV4Request(awsReq, awsBody, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "", "us-east-1", "dynamodb", now)

	p, _, err := authenticator.Authenticate(context.Background(), awsReq)
	if err != nil {
		t.Fatalf("AKIA Authenticate: %v", err)
	}
	if p.GCPPrincipal != "legacy-aws@prod.iam.gserviceaccount.com" || p.FederatedSubject != "bob@corp.com" || !strings.HasPrefix(p.GCPAccessToken(), "ya29.impersonated-") {
		t.Fatalf("unexpected HMAC principal: %+v tok=%q", p, p.GCPAccessToken())
	}

	// Verify gcpclient.PerRPCCredentials picks up the per-principal impersonated token automatically!
	rpcCtx := auth.ContextWithPrincipal(context.Background(), p)
	rpcCtx = gcpclient.WithRequestReason(rpcCtx, "actor=bob@corp.com;src=dynamodb.GetItem")
	creds := auth.NewPerRPCCredentials(nil, gcpclient.WithAllowInsecureTransport(true))
	md, err := creds.GetRequestMetadata(rpcCtx)
	if err != nil {
		t.Fatalf("GetRequestMetadata: %v", err)
	}
	if md["authorization"] != "Bearer "+p.GCPAccessToken() || md["x-goog-request-reason"] != "actor=bob@corp.com;src=dynamodb.GetItem" {
		t.Fatalf("unexpected gRPC metadata: %v", md)
	}

	// 2. Azure SharedKey (Content-Length: 0 -> empty line, x-ms-date -> empty Date line).
	azReq := httptest.NewRequest(http.MethodPut, "http://mystorageacct.blob.core.windows.net/c1/b1?comp=block&blockid=abc", nil)
	azReq.Header.Set("x-ms-date", now.Format(http.TimeFormat))
	azReq.Header.Set("x-ms-version", "2026-10-06")
	azReq.Header.Set("Content-Length", "0")
	sts := auth.BuildAzureSharedKeyStringToSign(azReq, "mystorageacct")
	mac := hmac.New(sha256.New, azureKey)
	mac.Write([]byte(sts))
	azReq.Header.Set("Authorization", "SharedKey mystorageacct:"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))

	azP, _, err := authenticator.Authenticate(context.Background(), azReq)
	if err != nil || azP.GCPPrincipal != "legacy-azure@prod.iam.gserviceaccount.com" {
		t.Fatalf("Azure SharedKey got p=%+v err=%v", azP, err)
	}

	// 3. Azure Service Bus SharedAccessSignature.
	sr := url.QueryEscape("https://mybus.servicebus.windows.net/orders")
	se := fmt.Sprintf("%d", now.Add(10*time.Minute).Unix())
	sbMac := hmac.New(sha256.New, []byte("sb-shared-access-key-secret"))
	sbMac.Write([]byte(sr + "\n" + se))
	sbSig := url.QueryEscape(base64.StdEncoding.EncodeToString(sbMac.Sum(nil)))
	sbReq := httptest.NewRequest(http.MethodPost, "http://mybus.servicebus.windows.net/orders/messages", nil)
	sbReq.Header.Set("Authorization", fmt.Sprintf("SharedAccessSignature sr=%s&sig=%s&se=%s&skn=RootManageSharedAccessKey", sr, sbSig, se))
	sbP, _, err := authenticator.Authenticate(context.Background(), sbReq)
	if err != nil || sbP.GCPPrincipal != "legacy-sb@prod.iam.gserviceaccount.com" {
		t.Fatalf("Service Bus SAS got p=%+v err=%v", sbP, err)
	}

	// 4. Forged X-Bridge-Actor-Token MUST fail closed even in WORKLOAD_PASSTHROUGH!
	passAuth, _ := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:         auth.AuthModeWorkloadPassthrough,
		JWKSVerifier: jwksVerifier,
	})
	forgedActorReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8081/", nil)
	forgedActorReq.Header.Set(auth.HeaderBridgeActorToken, "eyJhbGciOiJub25lIn0.eyJzdWIiOiJldmlsIn0.x")
	if _, _, err := passAuth.Authenticate(context.Background(), forgedActorReq); !errors.Is(err, auth.ErrInvalidActorToken) {
		t.Fatalf("forged X-Bridge-Actor-Token in passthrough = %v, want ErrInvalidActorToken", err)
	}

	// 5. Duplicate X-Bridge-Actor-Token headers (leading empty + forged, or conflicting values) MUST fail closed.
	dupEmptyReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8081/", nil)
	dupEmptyReq.Header.Add(auth.HeaderBridgeActorToken, "")
	dupEmptyReq.Header.Add(auth.HeaderBridgeActorToken, "eyJhbGciOiJub25lIn0.eyJzdWIiOiJldmlsIn0.x")
	if _, _, err := passAuth.Authenticate(context.Background(), dupEmptyReq); !errors.Is(err, auth.ErrInvalidActorToken) {
		t.Fatalf("leading empty + forged X-Bridge-Actor-Token = %v, want ErrInvalidActorToken", err)
	}

	validActor2 := kp.signJWT(t, "RS256", kp.rsaKID, map[string]any{
		"sub":   "carol@corp.com",
		"email": "carol@corp.com",
		"exp":   now.Add(time.Hour).Unix(),
	})
	dupConflictReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8081/", nil)
	dupConflictReq.Header.Add(auth.HeaderBridgeActorToken, actorJWT)
	dupConflictReq.Header.Add(auth.HeaderBridgeActorToken, validActor2)
	if _, _, err := passAuth.Authenticate(context.Background(), dupConflictReq); !errors.Is(err, auth.ErrInvalidActorToken) {
		t.Fatalf("conflicting X-Bridge-Actor-Token headers = %v, want ErrInvalidActorToken", err)
	}
}

// --- Round 2 Regression Tests ---

func TestEncryptedTokenCacheProactiveRefreshCloseRace(t *testing.T) {
	// Stress-test concurrent proactive refreshes racing with Close() under -race.
	for iter := 0; iter < 40; iter++ {
		var mu sync.Mutex
		now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
		getNow := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}

		tc, err := auth.NewEncryptedTokenCache(auth.TokenCacheConfig{
			ProactiveRefreshRatio: 0.80,
			Clock:                 getNow,
		})
		if err != nil {
			t.Fatalf("iter %d NewEncryptedTokenCache: %v", iter, err)
		}

		// Populate initial entry.
		_, err = tc.GetOrFetch(context.Background(), "race-key", func(context.Context) (auth.CachedToken, error) {
			return auth.CachedToken{
				AccessToken: "ya29.initial",
				IssuedAt:    getNow(),
				ExpiresAt:   getNow().Add(time.Hour),
			}, nil
		})
		if err != nil {
			t.Fatalf("iter %d initial GetOrFetch: %v", iter, err)
		}

		// Advance past 80% TTL so every GetOrFetch triggers triggerProactiveRefresh.
		mu.Lock()
		now = now.Add(50 * time.Minute)
		mu.Unlock()

		start := make(chan struct{})
		var wg sync.WaitGroup
		for g := 0; g < 16; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, _ = tc.GetOrFetch(context.Background(), "race-key", func(ctx context.Context) (auth.CachedToken, error) {
					select {
					case <-ctx.Done():
						return auth.CachedToken{}, ctx.Err()
					case <-time.After(time.Millisecond):
						return auth.CachedToken{
							AccessToken: "ya29.refreshed",
							IssuedAt:    getNow(),
							ExpiresAt:   getNow().Add(time.Hour),
						}, nil
					}
				})
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_ = tc.Close()
		}()
		close(start)
		wg.Wait()
	}
}

func TestAzureSASPathTraversalAndHeaderValidation(t *testing.T) {
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	deriver, err := auth.NewHMACUDKDeriver(bytes.Repeat([]byte{0x44}, 32))
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver: %v", err)
	}
	defer deriver.Close()

	udk := auth.UserDelegationKey{
		SignedOid:     "oid-alice",
		SignedTid:     "tid-corp",
		SignedStart:   now.Add(-5 * time.Minute).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(2 * time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: "2022-11-02",
	}
	derivedKey, err := deriver.DeriveUDK(context.Background(), udk)
	if err != nil {
		t.Fatalf("DeriveUDK: %v", err)
	}
	udk.Value = base64.StdEncoding.EncodeToString(derivedKey)

	// Mint a legitimate container-scoped User Delegation SAS (sr=c) for /docs.
	sasParams := map[string]string{
		"sv": "2022-11-02",
		"sr": "c",
		"sp": "rl",
		"st": now.Add(-1 * time.Minute).Format("2006-01-02T15:04:05Z"),
		"se": now.Add(1 * time.Hour).Format("2006-01-02T15:04:05Z"),
	}
	sig, err := auth.SignUserDelegationSAS(udk, "myacct", "docs", "", sasParams)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS: %v", err)
	}

	buildQuery := func(overrides map[string]string) string {
		q := url.Values{
			"sv":    {"2022-11-02"},
			"sr":    {"c"},
			"sp":    {"rl"},
			"st":    {sasParams["st"]},
			"se":    {sasParams["se"]},
			"skoid": {udk.SignedOid},
			"sktid": {udk.SignedTid},
			"skt":   {udk.SignedStart},
			"ske":   {udk.SignedExpiry},
			"sks":   {udk.SignedService},
			"skv":   {udk.SignedVersion},
			"sig":   {sig},
		}
		for k, v := range overrides {
			q.Set(k, v)
		}
		return q.Encode()
	}

	// Valid blobs inside /docs (including URL-encoded spaces and single-encoded '%2F' blob path separators) succeed.
	for _, validURL := range []string{
		"http://myacct.blob.core.windows.net/docs/readme.txt?" + buildQuery(nil),
		"http://myacct.blob.core.windows.net/docs/sub/file.txt?" + buildQuery(nil),
		"http://myacct.blob.core.windows.net/docs/my%20file.txt?" + buildQuery(nil),
		"http://myacct.blob.core.windows.net/docs/a%2Fb.txt?" + buildQuery(nil),
		"http://myacct.blob.core.windows.net/myacct/docs/cohort%2Frclone-1%2Ffile.txt?" + buildQuery(nil),
	} {
		okReq := httptest.NewRequest(http.MethodGet, validURL, nil)
		if _, err := auth.VerifyUserDelegationSAS(context.Background(), okReq, "myacct", deriver, clock); err != nil {
			t.Fatalf("valid sr=c blob %q failed: %v", validURL, err)
		}
	}

	// Path-style /e2e/docs/cohort%2Frclone-1%2Ffile.txt with single-encoded '%2F' in blob segments also succeeds (including Cloud Run Host).
	e2eSig, err := auth.SignUserDelegationSAS(udk, "e2e", "docs", "", sasParams)
	if err != nil {
		t.Fatalf("SignUserDelegationSAS e2e: %v", err)
	}
	e2eQuery := buildQuery(map[string]string{"sig": e2eSig})
	for _, validE2EURL := range []string{
		"http://127.0.0.1:8089/e2e/docs/cohort%2Frclone-1%2Ffile.txt?" + e2eQuery,
		"https://azure-blob-storage-xyz-uc.a.run.app/e2e/docs/cohort%2Frclone-1%2Ffile.txt?" + e2eQuery,
	} {
		okReq := httptest.NewRequest(http.MethodGet, validE2EURL, nil)
		if _, err := auth.VerifyUserDelegationSAS(context.Background(), okReq, "e2e", deriver, clock); err != nil {
			t.Fatalf("valid e2e sr=c blob %q failed: %v", validE2EURL, err)
		}
	}

	// Path traversal & obfuscation vectors MUST be rejected with ErrInvalidSAS!
	traversalCases := []struct {
		name    string
		rawURL  string // If non-empty, parsed via httptest.NewRequest to exercise Go's real URL parser.
		path    string
		rawPath string
		acct    string
	}{
		{name: "dotdot_path", path: "/docs/../secret-container/key.txt"},
		{name: "encoded_dotdot_rawpath", path: "/docs/../secret-container/key.txt", rawPath: "/docs/%2e%2e/secret-container/key.txt"},
		{name: "encoded_dotdot_only_rawpath", path: "/docs/safe/key.txt", rawPath: "/docs/%2e%2e/secret-container/key.txt"},
		{name: "double_encoded_dotdot_empty_rawpath", rawURL: "http://myacct.blob.core.windows.net/docs/%252e%252e/secret/key.txt?" + buildQuery(nil)},
		{name: "double_encoded_dotdot_explicit_rawpath", path: "/docs/%2e%2e/secret/key.txt", rawPath: "/docs/%252e%252e/secret/key.txt"},
		{name: "triple_encoded_dotdot", rawURL: "http://myacct.blob.core.windows.net/docs/%25252e%25252e/secret/key.txt?" + buildQuery(nil)},
		{name: "nested_encoding_obfuscation_bomb", path: "/docs/%252525252525252525252e%252525252525252525252e/secret/key.txt"},
		{name: "single_dot_segment", path: "/docs/./secret.txt"},
		{name: "backslash_in_path", path: `/docs/foo\..\secret.txt`},
		{name: "encoded_backslash_rawpath", path: "/docs/foo/bar.txt", rawPath: "/docs/foo%5c..%5csecret.txt"},
		{name: "double_encoded_backslash", rawURL: "http://myacct.blob.core.windows.net/docs/a%255c..%255csecret?" + buildQuery(nil)},
		{name: "double_encoded_nul_byte", rawURL: "http://myacct.blob.core.windows.net/docs/file%2500.txt?" + buildQuery(nil)},
		{name: "malformed_percent_escape", path: "/docs/bad%ZZ.txt"},
		{name: "encoded_slash_in_container", rawURL: "http://myacct.blob.core.windows.net/docs%2Fa/b.txt?" + buildQuery(nil)},
		{name: "encoded_slash_in_path_style_container", path: "/e2e/docs/a/b.txt", rawPath: "/e2e/docs%2Fa/b.txt", acct: "e2e"},
		{name: "encoded_slash_in_path_style_account", path: "/e2e/docs/b.txt", rawPath: "/e2e%2Fother/docs/b.txt", acct: "e2e"},
		{name: "double_encoded_slash_in_blob", rawURL: "http://myacct.blob.core.windows.net/docs/a%252Fb.txt?" + buildQuery(nil)},
		{name: "encoded_slash_with_dotdot", rawURL: "http://myacct.blob.core.windows.net/docs/a%2F..%2Fb.txt?" + buildQuery(nil)},
	}
	for _, tc := range traversalCases {
		t.Run("UDK_"+tc.name, func(t *testing.T) {
			acct := tc.acct
			if acct == "" {
				acct = "myacct"
			}
			var req *http.Request
			if tc.rawURL != "" {
				req = httptest.NewRequest(http.MethodGet, tc.rawURL, nil)
			} else {
				req = httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/docs/ok.txt?"+buildQuery(nil), nil)
				req.URL.Path = tc.path
				req.URL.RawPath = tc.rawPath
			}
			if _, err := auth.VerifyUserDelegationSAS(context.Background(), req, acct, deriver, clock); !errors.Is(err, auth.ErrInvalidSAS) {
				t.Fatalf("UDK traversal %s (Path=%q RawPath=%q): err = %v, want ErrInvalidSAS", tc.name, req.URL.Path, req.URL.RawPath, err)
			}
		})
	}

	// Invalid skv and CR/LF in skoid/sktid MUST be rejected with ErrInvalidSAS.
	for name, ov := range map[string]map[string]string{
		"invalid_skv": {"skv": "not-a-version"},
		"lf_in_skoid": {"skoid": "oid-alice\ninjected"},
		"cr_in_sktid": {"sktid": "tid-corp\rinjected"},
	} {
		req := httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/docs/readme.txt?"+buildQuery(ov), nil)
		if _, err := auth.VerifyUserDelegationSAS(context.Background(), req, "myacct", deriver, clock); !errors.Is(err, auth.ErrInvalidSAS) {
			t.Errorf("UDK %s: err = %v, want ErrInvalidSAS", name, err)
		}
	}

	// Account/Service SAS sr=c traversal & sv validation MUST also be rejected with ErrInvalidSAS.
	acctKey := bytes.Repeat([]byte{0x77}, 32)
	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:  "myacct",
		Secret: acctKey,
		Cloud:  auth.CloudAzure,
	})
	defer secrets.Close()

	signServiceSAS := func(sv string) url.Values {
		svcQ := url.Values{
			"sv": {sv},
			"sr": {"c"},
			"sp": {"rl"},
			"se": {now.Add(time.Hour).Format("2006-01-02T15:04:05Z")},
		}
		svcSTS := strings.Join([]string{
			svcQ.Get("sp"), "", svcQ.Get("se"), "/blob/myacct/docs",
			"", "", "", svcQ.Get("sv"), svcQ.Get("sr"), "", "", "", "", "", "", "",
		}, "\n")
		svcMac := hmac.New(sha256.New, acctKey)
		svcMac.Write([]byte(svcSTS))
		svcQ.Set("sig", base64.StdEncoding.EncodeToString(svcMac.Sum(nil)))
		return svcQ
	}

	svcQ := signServiceSAS("2022-11-02")
	for _, validPath := range []string{
		"/docs/ok.txt",
		"/docs/sub/file.txt",
		"/docs/my%20file.txt",
		"/docs/a%2Fb.txt",
		"/myacct/docs/cohort%2Frclone-1%2Ffile.txt",
	} {
		okSvcReq := httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net"+validPath+"?"+svcQ.Encode(), nil)
		if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), okSvcReq, "myacct", secrets, clock); err != nil {
			t.Fatalf("valid Service SAS %q failed: %v", validPath, err)
		}
	}

	e2eSecrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:  "e2e",
		Secret: acctKey,
		Cloud:  auth.CloudAzure,
	})
	defer e2eSecrets.Close()
	e2eSvcQ := url.Values{
		"sv": {"2022-11-02"},
		"sr": {"c"},
		"sp": {"rl"},
		"se": {now.Add(time.Hour).Format("2006-01-02T15:04:05Z")},
	}
	e2eSvcSTS := strings.Join([]string{
		e2eSvcQ.Get("sp"), "", e2eSvcQ.Get("se"), "/blob/e2e/docs",
		"", "", "", e2eSvcQ.Get("sv"), e2eSvcQ.Get("sr"), "", "", "", "", "", "", "",
	}, "\n")
	e2eSvcMac := hmac.New(sha256.New, acctKey)
	e2eSvcMac.Write([]byte(e2eSvcSTS))
	e2eSvcQ.Set("sig", base64.StdEncoding.EncodeToString(e2eSvcMac.Sum(nil)))
	okE2ESvcReq := httptest.NewRequest(http.MethodGet, "https://azure-blob-storage-xyz-uc.a.run.app/e2e/docs/cohort%2Frclone-1%2Ffile.txt?"+e2eSvcQ.Encode(), nil)
	if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), okE2ESvcReq, "e2e", e2eSecrets, clock); err != nil {
		t.Fatalf("valid e2e Service SAS with encoded slash failed: %v", err)
	}

	for _, tc := range traversalCases {
		t.Run("ServiceSAS_"+tc.name, func(t *testing.T) {
			acct := tc.acct
			sp := secrets
			qEnc := svcQ.Encode()
			if acct == "e2e" {
				sp = e2eSecrets
				qEnc = e2eSvcQ.Encode()
			} else {
				acct = "myacct"
			}
			var req *http.Request
			if tc.rawURL != "" {
				// Replace query string with valid Service SAS query.
				base := strings.SplitN(tc.rawURL, "?", 2)[0]
				req = httptest.NewRequest(http.MethodGet, base+"?"+qEnc, nil)
			} else {
				req = httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/docs/ok.txt?"+qEnc, nil)
				req.URL.Path = tc.path
				req.URL.RawPath = tc.rawPath
			}
			if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), req, acct, sp, clock); !errors.Is(err, auth.ErrInvalidSAS) {
				t.Fatalf("Service SAS traversal %s (Path=%q RawPath=%q): err = %v, want ErrInvalidSAS", tc.name, req.URL.Path, req.URL.RawPath, err)
			}
		})
	}

	// Invalid sv=9999-99-99 on VerifyAccountOrServiceSAS (even with valid HMAC!) MUST be rejected.
	badSVQ := signServiceSAS("9999-99-99")
	badSVReq := httptest.NewRequest(http.MethodGet, "http://myacct.blob.core.windows.net/docs/ok.txt?"+badSVQ.Encode(), nil)
	if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), badSVReq, "myacct", secrets, clock); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Fatalf("Service SAS invalid sv=9999-99-99 err = %v, want ErrInvalidSAS", err)
	}

	// Table and Queue SAS MUST keep strict encoded-slash rejection.
	for _, strictCase := range []struct {
		name   string
		rawURL string
	}{
		{name: "table_encoded_slash", rawURL: "http://127.0.0.1:8902/table/myacct/my%2Ftable?" + svcQ.Encode()},
		{name: "queue_encoded_slash", rawURL: "http://127.0.0.1:8901/queue/myacct/my%2Fqueue?" + svcQ.Encode()},
	} {
		req := httptest.NewRequest(http.MethodGet, strictCase.rawURL, nil)
		if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), req, "myacct", secrets, clock); !errors.Is(err, auth.ErrInvalidSAS) {
			t.Fatalf("%s err = %v, want ErrInvalidSAS", strictCase.name, err)
		}
	}
}

func TestVerifyUserDelegationSASCloudRunHost(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	deriver, err := auth.NewHMACUDKDeriver(bytes.Repeat([]byte{0x42}, 32))
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver: %v", err)
	}
	defer deriver.Close()

	udk := auth.UserDelegationKey{
		SignedOid:     "oid-cohort",
		SignedTid:     "tid-cohort",
		SignedStart:   now.Add(-5 * time.Minute).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(2 * time.Hour).Format("2006-01-02T15:04:05Z"),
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

	req := httptest.NewRequest(http.MethodGet, "https://azure-blob-storage-xyz-uc.a.run.app/e2e/mybucket/cohort/run1/obj.txt?"+q, nil)
	p, err := auth.VerifyUserDelegationSAS(context.Background(), req, "e2e", deriver, clock)
	if err != nil {
		t.Fatalf("VerifyUserDelegationSAS on Cloud Run host with AzureAccountName=e2e failed: %v", err)
	}
	if p.AccountName != "e2e" || p.SignedOid != "oid-cohort" {
		t.Fatalf("unexpected SASPrincipal: %+v", p)
	}

	// Without AzureAccountName, non-.blob. Cloud Run host uses path-style /e2e/mybucket/... and succeeds.
	pEmpty, err := auth.VerifyUserDelegationSAS(context.Background(), req, "", deriver, clock)
	if err != nil {
		t.Fatalf("VerifyUserDelegationSAS with empty accountName on Cloud Run host failed: %v", err)
	}
	if pEmpty.AccountName != "e2e" || pEmpty.SignedOid != "oid-cohort" {
		t.Fatalf("unexpected SASPrincipal with empty accountName: %+v", pEmpty)
	}

	// Genuine .blob. virtual host with mismatched account still overrides empty AzureAccountName and fails verification.
	wrongBlobReq := httptest.NewRequest(http.MethodGet, "https://wrongacct.blob.core.windows.net/mybucket/cohort/run1/obj.txt?"+q, nil)
	if _, err := auth.VerifyUserDelegationSAS(context.Background(), wrongBlobReq, "", deriver, clock); !errors.Is(err, auth.ErrInvalidSAS) {
		t.Fatalf("VerifyUserDelegationSAS on wrongacct.blob.core.windows.net err = %v, want ErrInvalidSAS", err)
	}
}

func TestVerifyCosmosMasterKeyBase64PlusRawAndEncoded(t *testing.T) {
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	masterKey := bytes.Repeat([]byte{0x5A}, 32)

	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:                "mycosmos",
		Secret:               masterKey,
		TargetServiceAccount: "cosmos@prod.iam.gserviceaccount.com",
		Cloud:                auth.CloudAzure,
	})
	defer secrets.Close()

	// Find a deterministic document ID whose valid HMAC-SHA256 Base64 signature contains '+', '/', AND '='!
	dateStr := now.Format(http.TimeFormat)
	var docPath, sigB64 string
	for i := 0; i < 10000; i++ {
		candPath := fmt.Sprintf("/dbs/ordersdb/colls/items/docs/item-%d", i)
		sts := "get\ndocs\ndbs/ordersdb/colls/items/docs/item-" + fmt.Sprintf("%d", i) + "\n" + strings.ToLower(dateStr) + "\n\n"
		mac := hmac.New(sha256.New, masterKey)
		mac.Write([]byte(sts))
		s := base64.StdEncoding.EncodeToString(mac.Sum(nil))
		if strings.Contains(s, "+") && strings.Contains(s, "/") && strings.Contains(s, "=") {
			docPath = candPath
			sigB64 = s
			break
		}
	}
	if docPath == "" {
		t.Fatalf("failed to find Cosmos test vector containing '+', '/', and '=' in Base64 signature")
	}

	// 1. Standard Azure Cosmos SDK URL-encoded Authorization header (type%3Dmaster%26ver%3D1.0%26sig%3D...).
	encodedAuth := url.QueryEscape("type=master&ver=1.0&sig=" + sigB64)
	reqEncoded := httptest.NewRequest(http.MethodGet, "https://mycosmos.documents.azure.com"+docPath, nil)
	reqEncoded.Header.Set("x-ms-date", dateStr)
	reqEncoded.Header.Set("Authorization", encodedAuth)
	rec, err := auth.VerifyCosmosMasterKey(context.Background(), reqEncoded, "mycosmos", secrets, 15*time.Minute, clock)
	if err != nil || rec.KeyID != "mycosmos" {
		t.Fatalf("URL-encoded Cosmos MasterKey with '+'/'/'/'=' (sig=%q) failed: rec=%+v err=%v", sigB64, rec, err)
	}

	// 2. Raw unencoded Authorization header (type=master&ver=1.0&sig=...+.../...=).
	rawAuth := "type=master&ver=1.0&sig=" + sigB64
	reqRaw := httptest.NewRequest(http.MethodGet, "https://mycosmos.documents.azure.com"+docPath, nil)
	reqRaw.Header.Set("x-ms-date", dateStr)
	reqRaw.Header.Set("Authorization", rawAuth)
	recRaw, err := auth.VerifyCosmosMasterKey(context.Background(), reqRaw, "mycosmos", secrets, 15*time.Minute, clock)
	if err != nil || recRaw.KeyID != "mycosmos" {
		t.Fatalf("raw Cosmos MasterKey with '+'/'/'/'=' (sig=%q) failed: rec=%+v err=%v", sigB64, recRaw, err)
	}

	// 3. Tampered signature MUST be rejected with ErrInvalidSharedKey.
	badSig := strings.Replace(sigB64, "+", "A", 1)
	reqBad := httptest.NewRequest(http.MethodGet, "https://mycosmos.documents.azure.com"+docPath, nil)
	reqBad.Header.Set("x-ms-date", dateStr)
	reqBad.Header.Set("Authorization", url.QueryEscape("type=master&ver=1.0&sig="+badSig))
	if _, err := auth.VerifyCosmosMasterKey(context.Background(), reqBad, "mycosmos", secrets, 15*time.Minute, clock); !errors.Is(err, auth.ErrInvalidSharedKey) {
		t.Fatalf("tampered Cosmos MasterKey err = %v, want ErrInvalidSharedKey", err)
	}

	// 4. Clock skew outside maxSkew MUST be rejected with ErrRequestTimeTooSkewed.
	reqSkew := httptest.NewRequest(http.MethodGet, "https://mycosmos.documents.azure.com"+docPath, nil)
	reqSkew.Header.Set("x-ms-date", now.Add(-20*time.Minute).Format(http.TimeFormat))
	reqSkew.Header.Set("Authorization", encodedAuth)
	if _, err := auth.VerifyCosmosMasterKey(context.Background(), reqSkew, "mycosmos", secrets, 15*time.Minute, clock); !errors.Is(err, auth.ErrRequestTimeTooSkewed) {
		t.Fatalf("skewed Cosmos MasterKey err = %v, want ErrRequestTimeTooSkewed", err)
	}
}

func TestHMACKeyRecordExpiresAtAllFiveVerifiers(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	clock := func() time.Time { return now }
	expiredAt := now.Add(-time.Minute)

	sharedKey := bytes.Repeat([]byte{0x22}, 32)
	sbKey := []byte("sb-expired-key-secret")
	cosmosKey := bytes.Repeat([]byte{0x33}, 32)
	apiKey := []byte("expired-eventgrid-key")

	secrets := auth.NewStaticSecretProvider(
		&auth.HMACKeyRecord{KeyID: "expacct", Secret: sharedKey, Cloud: auth.CloudAzure, ExpiresAt: expiredAt},
		&auth.HMACKeyRecord{KeyID: "expkeyname", Secret: sbKey, Cloud: auth.CloudAzure, ExpiresAt: expiredAt},
		&auth.HMACKeyRecord{KeyID: "expcosmos", Secret: cosmosKey, Cloud: auth.CloudAzure, ExpiresAt: expiredAt},
		&auth.HMACKeyRecord{KeyID: "aeg-sas-key", Secret: apiKey, Cloud: auth.CloudAzure, ExpiresAt: expiredAt},
	)
	defer secrets.Close()

	// 1. VerifyAzureSharedKey
	skReq := httptest.NewRequest(http.MethodGet, "http://expacct.blob.core.windows.net/c1/b1", nil)
	skReq.Header.Set("x-ms-date", now.Format(http.TimeFormat))
	skReq.Header.Set("x-ms-version", "2026-10-06")
	skMac := hmac.New(sha256.New, sharedKey)
	skMac.Write([]byte(auth.BuildAzureSharedKeyStringToSign(skReq, "expacct")))
	skReq.Header.Set("Authorization", "SharedKey expacct:"+base64.StdEncoding.EncodeToString(skMac.Sum(nil)))
	if _, err := auth.VerifyAzureSharedKey(context.Background(), skReq, secrets, 15*time.Minute, clock); !errors.Is(err, auth.ErrExpiredToken) {
		t.Errorf("VerifyAzureSharedKey expired key = %v, want ErrExpiredToken", err)
	}

	// 2. VerifyAzureSharedAccessSignature
	sr := url.QueryEscape("https://expbus.servicebus.windows.net/q1")
	se := fmt.Sprintf("%d", now.Add(time.Hour).Unix())
	sbMac := hmac.New(sha256.New, sbKey)
	sbMac.Write([]byte(sr + "\n" + se))
	sbHdr := fmt.Sprintf("SharedAccessSignature sr=%s&sig=%s&se=%s&skn=expkeyname", sr, url.QueryEscape(base64.StdEncoding.EncodeToString(sbMac.Sum(nil))), se)
	if _, err := auth.VerifyAzureSharedAccessSignature(context.Background(), sbHdr, secrets, clock); !errors.Is(err, auth.ErrExpiredToken) {
		t.Errorf("VerifyAzureSharedAccessSignature expired key = %v, want ErrExpiredToken", err)
	}

	// 3. VerifyCosmosMasterKey
	dateStr := now.Format(http.TimeFormat)
	cSTS := "get\ndocs\ndbs/d1/colls/c1/docs/i1\n" + strings.ToLower(dateStr) + "\n\n"
	cMac := hmac.New(sha256.New, cosmosKey)
	cMac.Write([]byte(cSTS))
	cReq := httptest.NewRequest(http.MethodGet, "https://expcosmos.documents.azure.com/dbs/d1/colls/c1/docs/i1", nil)
	cReq.Header.Set("x-ms-date", dateStr)
	cReq.Header.Set("Authorization", url.QueryEscape("type=master&ver=1.0&sig="+base64.StdEncoding.EncodeToString(cMac.Sum(nil))))
	if _, err := auth.VerifyCosmosMasterKey(context.Background(), cReq, "expcosmos", secrets, 15*time.Minute, clock); !errors.Is(err, auth.ErrExpiredToken) {
		t.Errorf("VerifyCosmosMasterKey expired key = %v, want ErrExpiredToken", err)
	}

	// 4. VerifyAPIKey
	if _, err := auth.VerifyAPIKey(context.Background(), "aeg-sas-key", string(apiKey), secrets); !errors.Is(err, auth.ErrExpiredToken) {
		t.Errorf("VerifyAPIKey expired key = %v, want ErrExpiredToken", err)
	}

	// 5. VerifyAccountOrServiceSAS
	sasQ := url.Values{
		"sv": {"2022-11-02"},
		"sr": {"c"},
		"sp": {"r"},
		"se": {now.Add(time.Hour).Format("2006-01-02T15:04:05Z")},
	}
	svcSTS := strings.Join([]string{
		sasQ.Get("sp"), "", sasQ.Get("se"), "/blob/expacct/c1",
		"", "", "", sasQ.Get("sv"), sasQ.Get("sr"), "", "", "", "", "", "", "",
	}, "\n")
	sMac := hmac.New(sha256.New, sharedKey)
	sMac.Write([]byte(svcSTS))
	sasQ.Set("sig", base64.StdEncoding.EncodeToString(sMac.Sum(nil)))
	sasReq := httptest.NewRequest(http.MethodGet, "http://expacct.blob.core.windows.net/c1/b1?"+sasQ.Encode(), nil)
	if _, _, err := auth.VerifyAccountOrServiceSAS(context.Background(), sasReq, "expacct", secrets, clock); !errors.Is(err, auth.ErrExpiredToken) {
		t.Errorf("VerifyAccountOrServiceSAS expired key = %v, want ErrExpiredToken", err)
	}
}

func TestJWKSColdStartFloodSingleHitAndCloseCancelsInFlightRefresh(t *testing.T) {
	kp := newTestKeyPair(t)
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)

	// 1. Cold-start 50-concurrent unknown-kid flood hits IdP strictly 1 time per 10s.
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(kp.jwksJSON(t))
	}))
	defer srv.Close()

	v, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		JWKSURI:            srv.URL,
		UnknownKIDCooldown: 10 * time.Second,
		Clock:              func() time.Time { return now },
		DisableBackground:  true,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer v.Close()

	forged := kp.signJWT(t, "RS256", "unknown-cold-kid", map[string]any{
		"sub": "attacker",
		"exp": now.Add(time.Hour).Unix(),
	})

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, _ = v.Verify(context.Background(), forged)
		}()
	}
	close(start)
	wg.Wait()

	if got := hits.Load(); got != 1 {
		t.Fatalf("cold-start 50-concurrent unknown-kid flood hit IdP %d times, want strictly 1", got)
	}

	// 2. Close() cancels an in-flight background refresh promptly instead of blocking 10s.
	started := make(chan struct{})
	release := make(chan struct{})
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer func() {
		close(release)
		slowSrv.Close()
	}()

	vSlow, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		JWKSURI:         slowSrv.URL,
		RefreshInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier slow: %v", err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatalf("background refresh did not start")
	}

	closeStart := time.Now()
	_ = vSlow.Close()
	if elapsed := time.Since(closeStart); elapsed > time.Second {
		t.Fatalf("JWKSVerifier.Close blocked for %v waiting on slow IdP, want prompt cancel", elapsed)
	}
}

func TestKMSEnvelopeSealerOpenReturnsErrSealerClosedAndVerifiedHMACTargSAFallsBack(t *testing.T) {
	// 1. KMSEnvelopeSealer.Open propagates ErrSealerClosed after Close().
	kmsClient := newMockKMSClient()
	sealer, err := auth.NewKMSEnvelopeSealer(auth.KMSEnvelopeConfig{
		Client:  kmsClient,
		KeyName: "projects/p/locations/l/keyRings/r/cryptoKeys/k",
	})
	if err != nil {
		t.Fatalf("NewKMSEnvelopeSealer: %v", err)
	}
	tok, err := sealer.Seal(context.Background(), []byte("secret-payload"), []byte("aad"))
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	_ = sealer.Close()
	if _, err := sealer.Open(context.Background(), tok, []byte("aad")); !errors.Is(err, auth.ErrSealerClosed) {
		t.Fatalf("KMSEnvelopeSealer.Open after Close = %v, want ErrSealerClosed", err)
	}

	// 2. authenticateVerifiedHMAC falls back to Impersonator when sealed STS session has TargetSA without GCPAccessToken.
	now := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	kp := newTestKeyPair(t)
	swSealer, err := auth.NewSoftwareAEADSealer("v1", map[string][]byte{"v1": bytes.Repeat([]byte{0xAB}, 32)})
	if err != nil {
		t.Fatalf("NewSoftwareAEADSealer: %v", err)
	}
	defer swSealer.Close()

	jwksV, _ := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		StaticJWKS:        kp.jwksJSON(t),
		Clock:             func() time.Time { return now },
		DisableBackground: true,
	})
	defer jwksV.Close()

	broker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:         auth.AuthModeVerifiedHMACMapping,
		AccountID:    "123456789012",
		Sealer:       swSealer,
		JWKSVerifier: jwksV,
		RolePolicyMapper: func(context.Context, string, *auth.JWTClaims) (string, bool, error) {
			return "mapped-role-sa@prod.iam.gserviceaccount.com", true, nil
		},
		Clock: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSTSBroker: %v", err)
	}

	jwtTok := kp.signJWT(t, "RS256", kp.rsaKID, map[string]any{
		"sub":   "alice@corp.com",
		"email": "alice@corp.com",
		"exp":   now.Add(time.Hour).Unix(),
	})
	form := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/Orders"},
		"RoleSessionName":  {"sess-1"},
		"WebIdentityToken": {jwtTok},
	}.Encode()
	stsReq := httptest.NewRequest(http.MethodPost, "http://sts.local/", strings.NewReader(form))
	stsReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	stsRec := httptest.NewRecorder()
	broker.ServeHTTP(stsRec, stsReq)
	if stsRec.Code != http.StatusOK {
		t.Fatalf("STS AssumeRoleWithWebIdentity status=%d body=%s", stsRec.Code, stsRec.Body.String())
	}
	var stsResp struct {
		Result struct {
			Credentials struct {
				AccessKeyId     string `xml:"AccessKeyId"`
				SecretAccessKey string `xml:"SecretAccessKey"`
				SessionToken    string `xml:"SessionToken"`
			} `xml:"Credentials"`
		} `xml:"AssumeRoleWithWebIdentityResult"`
	}
	if err := xml.Unmarshal(stsRec.Body.Bytes(), &stsResp); err != nil {
		t.Fatalf("xml.Unmarshal STS resp: %v", err)
	}

	iamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"accessToken":"ya29.target-sa-impersonated","expireTime":%q}`, now.Add(time.Hour).Format(time.RFC3339))
	}))
	defer iamSrv.Close()
	imp, err := auth.NewIAMCredentialsClient(auth.IAMCredentialsClientConfig{
		Endpoint: iamSrv.URL,
		Clock:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewIAMCredentialsClient: %v", err)
	}
	defer imp.Close()

	authn, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:         auth.AuthModeVerifiedHMACMapping,
		Sealer:       swSealer,
		Impersonator: imp,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}
	s3Req := httptest.NewRequest(http.MethodGet, "http://s3.local/bucket/obj", nil)
	c := stsResp.Result.Credentials
	auth.SignAWSV4Request(s3Req, nil, c.AccessKeyId, c.SecretAccessKey, c.SessionToken, "us-east-1", "s3", now)
	p, _, err := authn.Authenticate(context.Background(), s3Req)
	if err != nil {
		t.Fatalf("Authenticate sealed TargetSA session: %v", err)
	}
	if p.GCPPrincipal != "mapped-role-sa@prod.iam.gserviceaccount.com" || p.GCPAccessToken() != "ya29.target-sa-impersonated" {
		t.Fatalf("unexpected TargetSA fallback principal: %+v tok=%q", p, p.GCPAccessToken())
	}
}

func TestSTSBrokerDirectConflictAndPassthroughActorDefense(t *testing.T) {
	kp := newTestKeyPair(t)
	now := time.Now().UTC().Truncate(time.Second)

	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		StaticJWKS:        kp.jwksJSON(t),
		Clock:             func() time.Time { return now },
		DisableBackground: true,
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer jwks.Close()

	broker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:         auth.AuthModeWorkloadPassthrough,
		AccountID:    "123456789012",
		JWKSVerifier: jwks,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSTSBroker: %v", err)
	}

	// 1. Direct STSBroker rejects conflicting query-vs-form Action with 400 MalformedQueryString.
	conflictReq := httptest.NewRequest(
		http.MethodPost,
		"http://sts.local/?Action=AssumeRoleWithWebIdentity&Version=2011-06-15",
		strings.NewReader("Action=GetSessionToken&Version=2011-06-15"),
	)
	conflictReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	conflictRec := httptest.NewRecorder()
	_, err = broker.ServeHTTPWithResult(conflictRec, conflictReq)
	if !errors.Is(err, protocol.ErrConflictingQueryParams) || conflictRec.Code != http.StatusBadRequest || !strings.Contains(conflictRec.Body.String(), "MalformedQueryString") {
		t.Fatalf("direct STS conflict: code=%d err=%v body=%s", conflictRec.Code, err, conflictRec.Body.String())
	}

	// 2. Direct STSBroker in WORKLOAD_PASSTHROUGH (without Pipeline/Authenticator) rejects forged X-Bridge-Actor-Token fail-closed!
	forgedReq := httptest.NewRequest(
		http.MethodPost,
		"http://sts.local/",
		strings.NewReader("Action=GetSessionToken&Version=2011-06-15"),
	)
	forgedReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	forgedReq.Header.Set(auth.HeaderBridgeActorToken, "forged.invalid.jwt")
	forgedRec := httptest.NewRecorder()
	_, err = broker.ServeHTTPWithResult(forgedRec, forgedReq)
	if !errors.Is(err, auth.ErrInvalidActorToken) || forgedRec.Code < 400 || strings.Contains(forgedRec.Body.String(), "ASIA") {
		t.Fatalf("direct STS passthrough forged actor: code=%d err=%v body=%s", forgedRec.Code, err, forgedRec.Body.String())
	}

	// 3. Direct STSBroker AssumeRoleWithWebIdentity ALSO rejects forged X-Bridge-Actor-Token fail-closed!
	validWebJWT := kp.signJWT(t, "RS256", kp.rsaKID, map[string]any{
		"sub":   "alice@corp.com",
		"email": "alice@corp.com",
		"exp":   now.Add(time.Hour).Unix(),
	})
	arwiBody := url.Values{
		"Action":           {"AssumeRoleWithWebIdentity"},
		"Version":          {"2011-06-15"},
		"RoleArn":          {"arn:aws:iam::123456789012:role/Orders"},
		"RoleSessionName":  {"alice"},
		"WebIdentityToken": {validWebJWT},
	}.Encode()
	arwiForged := httptest.NewRequest(http.MethodPost, "http://sts.local/", strings.NewReader(arwiBody))
	arwiForged.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	arwiForged.Header.Set(auth.HeaderBridgeActorToken, "forged.invalid.jwt")
	arwiRec := httptest.NewRecorder()
	_, err = broker.ServeHTTPWithResult(arwiRec, arwiForged)
	if !errors.Is(err, auth.ErrInvalidActorToken) || arwiRec.Code < 400 || strings.Contains(arwiRec.Body.String(), "ASIA") {
		t.Fatalf("direct STS ARWI forged actor: code=%d err=%v body=%s", arwiRec.Code, err, arwiRec.Body.String())
	}
}

func TestJWKSVerifierOptInTestHMACSecret(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	secret := []byte("e2e-test-hmac-secret-0123456789abcdef")

	v, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		AllowedIssuers:   []string{"https://issuer.e2e.local"},
		AllowedAudiences: []string{"cloud-migration-bridges"},
		TestHMACSecret:   secret,
		TestHMACKeyID:    "e2e-test-key",
		Clock:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier(TestHMACSecret): %v", err)
	}
	defer v.Close()

	signHS := func(alg, kid string, sec []byte, claims map[string]any) string {
		hb, _ := json.Marshal(map[string]any{"alg": alg, "typ": "JWT", "kid": kid})
		pb, _ := json.Marshal(claims)
		si := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
		if alg == "none" {
			return si + ".c2ln"
		}
		mac := hmac.New(sha256.New, sec)
		_, _ = mac.Write([]byte(si))
		return si + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	}

	validClaims := map[string]any{
		"sub":   "alice@corp.com",
		"email": "alice@corp.com",
		"iss":   "https://issuer.e2e.local",
		"aud":   "cloud-migration-bridges",
		"exp":   now.Add(time.Hour).Unix(),
	}

	got, err := v.Verify(context.Background(), signHS("HS256", "e2e-test-key", secret, validClaims))
	if err != nil || got.PrimarySubject() != "alice@corp.com" {
		t.Fatalf("Verify valid HS256: got=%+v err=%v", got, err)
	}
	if _, err := v.Verify(context.Background(), signHS("HS256", "e2e-test-key", []byte("wrong-secret"), validClaims)); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
		t.Errorf("wrong secret err = %v, want ErrSignatureDoesNotMatch", err)
	}
	if _, err := v.Verify(context.Background(), signHS("HS256", "wrong-kid", secret, validClaims)); !errors.Is(err, auth.ErrUnknownKeyID) {
		t.Errorf("wrong kid err = %v, want ErrUnknownKeyID", err)
	}
	if _, err := v.Verify(context.Background(), signHS("none", "e2e-test-key", secret, validClaims)); !errors.Is(err, auth.ErrUnsupportedAlgorithm) {
		t.Errorf("alg=none err = %v, want ErrUnsupportedAlgorithm", err)
	}
	expClaims := map[string]any{
		"sub": "alice@corp.com",
		"iss": "https://issuer.e2e.local",
		"aud": "cloud-migration-bridges",
		"exp": now.Add(-time.Minute).Unix(),
	}
	if _, err := v.Verify(context.Background(), signHS("HS256", "e2e-test-key", secret, expClaims)); !errors.Is(err, auth.ErrExpiredToken) {
		t.Errorf("expired HS256 err = %v, want ErrExpiredToken", err)
	}
	if _, err := v.Verify(context.Background(), signHS("RS256", "unknown-rsa-kid", secret, validClaims)); !errors.Is(err, auth.ErrUnsupportedAlgorithm) {
		t.Errorf("RS256 without JWKS err = %v, want ErrUnsupportedAlgorithm", err)
	}
	if _, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		JWKSURI:        "https://idp.example.com/.well-known/jwks.json",
		TestHMACSecret: secret,
		TestHMACKeyID:  "e2e-test-key",
	}); err == nil {
		t.Errorf("expected coexistence of JWKSURI and TestHMACSecret to fail closed")
	}
	if _, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret: []byte("too-short"),
		TestHMACKeyID:  "e2e-test-key",
	}); err == nil {
		t.Errorf("expected short TestHMACSecret (<32 bytes) to fail closed")
	}
}

func TestCosmosAADAuthorizationFederated(t *testing.T) {
	secret := []byte("e2e-test-hmac-secret-0123456789abcdef")
	now := time.Now().UTC()
	v, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		AllowedIssuers:   []string{"https://issuer.e2e.local"},
		AllowedAudiences: []string{"cloud-migration-bridges"},
		TestHMACSecret:   secret,
		TestHMACKeyID:    "e2e-test-key",
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer v.Close()

	a, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:            auth.AuthModeFederatedPrincipal,
		WorkforcePoolID: "locations/global/workforcePools/e2e-pool",
		JWKSVerifier:    v,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	signHS := func(alg, kid string, sec []byte, claims map[string]any) string {
		hb, _ := json.Marshal(map[string]any{"alg": alg, "typ": "JWT", "kid": kid})
		pb, _ := json.Marshal(claims)
		si := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
		mac := hmac.New(sha256.New, sec)
		_, _ = mac.Write([]byte(si))
		return si + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	}

	tok := signHS("HS256", "e2e-test-key", secret, map[string]any{
		"sub": "cosmos-user@corp.com",
		"iss": "https://issuer.e2e.local",
		"aud": "cloud-migration-bridges",
		"exp": now.Add(time.Hour).Unix(),
	})

	for _, hdr := range []string{
		"type=aad&ver=1.0&sig=" + tok,
		"type%3daad%26ver%3d1.0%26sig%3d" + tok,
	} {
		req := httptest.NewRequest(http.MethodGet, "http://localhost/dbs/shop/colls/orders/docs/d1", nil)
		req.Header.Set("x-ms-version", "2020-07-15")
		req.Header.Set("Authorization", hdr)
		p, _, err := a.Authenticate(context.Background(), req)
		if err != nil {
			t.Fatalf("Authenticate(%q) err = %v", hdr[:20], err)
		}
		if p.FederatedSubject != "cosmos-user@corp.com" || !p.ActorVerified {
			t.Fatalf("unexpected principal: %+v", p)
		}
	}
}

func TestAzureOpenAIAPIKeyAndBedrockAuthErrors(t *testing.T) {
	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:                "api-key",
		Secret:               []byte("aoai-test-key-123"),
		TargetServiceAccount: "aoai-sa@proj.iam.gserviceaccount.com",
		Cloud:                auth.CloudAzure,
		PrincipalLabel:       "aoai-client",
	})
	defer secrets.Close()

	a, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:           auth.AuthModeVerifiedHMACMapping,
		SecretProvider: secrets,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	reqOK := httptest.NewRequest(http.MethodPost, "http://localhost/openai/deployments/gpt-4o/chat/completions?api-version=2024-10-21", nil)
	reqOK.Header.Set("api-key", "aoai-test-key-123")
	p, _, err := a.Authenticate(context.Background(), reqOK)
	if err != nil {
		t.Fatalf("Authenticate valid api-key err = %v", err)
	}
	if !p.ActorVerified || p.AuthMethod != auth.AuthMethodAPIKey || p.GCPPrincipal != "aoai-sa@proj.iam.gserviceaccount.com" {
		t.Fatalf("unexpected api-key principal: %+v", p)
	}

	reqBad := httptest.NewRequest(http.MethodPost, "http://localhost/openai/deployments/gpt-4o/chat/completions?api-version=2024-10-21", nil)
	reqBad.Header.Set("api-key", "wrong-key")
	if _, _, err := a.Authenticate(context.Background(), reqBad); !errors.Is(err, auth.ErrInvalidSharedKey) {
		t.Fatalf("invalid api-key err = %v, want ErrInvalidSharedKey", err)
	}

	// WriteAuthError for Azure OpenAI MUST emit JSON (NOT Blob Storage XML).
	clsAOAI, _ := protocol.Classify(reqBad)
	rrAOAI := httptest.NewRecorder()
	if err := auth.WriteAuthError(rrAOAI, reqBad, clsAOAI, auth.ErrInvalidSharedKey); err != nil {
		t.Fatalf("WriteAuthError(AOAI): %v", err)
	}
	if rrAOAI.Code != http.StatusUnauthorized || !strings.Contains(rrAOAI.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("AOAI auth error status=%d ct=%q body=%s", rrAOAI.Code, rrAOAI.Header().Get("Content-Type"), rrAOAI.Body.String())
	}

	// WriteAuthError for Bedrock Bearer JWT failure MUST emit AWS JSON 401 (NOT S3 XML).
	reqBR := httptest.NewRequest(http.MethodPost, "http://localhost/model/anthropic.claude-sonnet-4/converse", nil)
	reqBR.Header.Set("Authorization", "Bearer bad.jwt.token")
	clsBR, _ := protocol.Classify(reqBR)
	rrBR := httptest.NewRecorder()
	if err := auth.WriteAuthError(rrBR, reqBR, clsBR, auth.ErrInvalidIdentityToken); err != nil {
		t.Fatalf("WriteAuthError(Bedrock): %v", err)
	}
	if rrBR.Code != http.StatusUnauthorized || !strings.Contains(rrBR.Header().Get("Content-Type"), "x-amz-json") {
		t.Fatalf("Bedrock auth error status=%d ct=%q body=%s", rrBR.Code, rrBR.Header().Get("Content-Type"), rrBR.Body.String())
	}

	// WriteAuthError for Step Functions MUST emit AWS JSON 1.0 + 400 + com.amazonaws.swf.service.v2.model#InvalidSignatureException.
	reqSFN := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
	reqSFN.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqSFN.Header.Set("X-Amz-Target", "AWSStepFunctions.StartExecution")
	clsSFN, _ := protocol.Classify(reqSFN)
	rrSFN := httptest.NewRecorder()
	if err := auth.WriteAuthError(rrSFN, reqSFN, clsSFN, auth.ErrSignatureDoesNotMatch); err != nil {
		t.Fatalf("WriteAuthError(SFN): %v", err)
	}
	if rrSFN.Code != http.StatusBadRequest || rrSFN.Header().Get("Content-Type") != protocol.ContentTypeAWSJSON10 {
		t.Fatalf("SFN auth error status=%d ct=%q body=%s", rrSFN.Code, rrSFN.Header().Get("Content-Type"), rrSFN.Body.String())
	}
	if !strings.Contains(rrSFN.Body.String(), "com.amazonaws.swf.service.v2.model#InvalidSignatureException") {
		t.Fatalf("SFN auth error missing SWF prefix/code: %s", rrSFN.Body.String())
	}
}

func TestMultiHeaderAuthorizationSmugglingAndCosmosAADOrder(t *testing.T) {
	secret := []byte("e2e-test-hmac-secret-0123456789abcdef")
	now := time.Now().UTC()
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		AllowedIssuers:   []string{"https://issuer.e2e.local"},
		AllowedAudiences: []string{"cloud-migration-bridges"},
		TestHMACSecret:   secret,
		TestHMACKeyID:    "e2e-test-key",
	})
	if err != nil {
		t.Fatalf("NewJWKSVerifier: %v", err)
	}
	defer func() { _ = jwks.Close() }()

	signHS := func(sub string) string {
		hb, _ := json.Marshal(map[string]any{"alg": "HS256", "typ": "JWT", "kid": "e2e-test-key"})
		pb, _ := json.Marshal(map[string]any{
			"sub": sub,
			"iss": "https://issuer.e2e.local",
			"aud": "cloud-migration-bridges",
			"exp": now.Add(time.Hour).Unix(),
		})
		si := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
		mac := hmac.New(sha256.New, secret)
		_, _ = mac.Write([]byte(si))
		return si + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	}
	validJWT := signHS("alice@corp.com")

	// 1. AllowActorTokenOnly + dual Authorization headers MUST fail closed.
	aActor, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:                auth.AuthModeFederatedPrincipal,
		AllowActorTokenOnly: true,
		JWKSVerifier:        jwks,
	})
	if err != nil {
		t.Fatal(err)
	}
	reqDualActor := httptest.NewRequest(http.MethodGet, "http://localhost/test", nil)
	reqDualActor.Header.Add("Authorization", "Custom dummy")
	reqDualActor.Header.Add("Authorization", "Bearer forged.bad.jwt")
	reqDualActor.Header.Set(auth.HeaderBridgeActorToken, validJWT)
	if _, _, err := aActor.Authenticate(context.Background(), reqDualActor); !errors.Is(err, auth.ErrIncompleteSignature) {
		t.Fatalf("AllowActorTokenOnly dual Auth err = %v, want ErrIncompleteSignature", err)
	}

	// 2. [valid Bearer, forged Bearer] MUST fail closed.
	reqDualBearer := httptest.NewRequest(http.MethodGet, "http://localhost/test", nil)
	reqDualBearer.Header.Add("Authorization", "Bearer "+validJWT)
	reqDualBearer.Header.Add("Authorization", "Bearer forged.bad.jwt")
	if _, _, err := aActor.Authenticate(context.Background(), reqDualBearer); !errors.Is(err, auth.ErrIncompleteSignature) {
		t.Fatalf("[valid Bearer, forged Bearer] err = %v, want ErrIncompleteSignature", err)
	}

	// 3. WORKLOAD_PASSTHROUGH MUST also reject dual Authorization headers.
	aPass, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode: auth.AuthModeWorkloadPassthrough,
	})
	if err != nil {
		t.Fatal(err)
	}
	reqDualPass := httptest.NewRequest(http.MethodGet, "http://localhost/test", nil)
	reqDualPass.Header.Add("Authorization", "Custom dummy")
	reqDualPass.Header.Add("Authorization", "Bearer forged.bad.jwt")
	if _, _, err := aPass.Authenticate(context.Background(), reqDualPass); !errors.Is(err, auth.ErrIncompleteSignature) {
		t.Fatalf("WORKLOAD_PASSTHROUGH dual Auth err = %v, want ErrIncompleteSignature", err)
	}

	// 4. SigV4Verifier.VerifyRequest rejects dual Authorization headers.
	sp := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:  "AKIAIOSFODNN7EXAMPLE",
		Secret: []byte("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"),
	})
	defer sp.Close()
	sv, err := auth.NewSigV4Verifier(auth.SigV4Config{Resolver: &auth.CompositeSigV4Resolver{Secrets: sp}})
	if err != nil {
		t.Fatal(err)
	}
	sigReq := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
	auth.SignAWSV4Request(sigReq, nil, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "", "us-east-1", "dynamodb", now)
	sigReq.Header.Add("Authorization", "Bearer extra")
	if _, err := sv.VerifyRequest(context.Background(), sigReq); !errors.Is(err, auth.ErrIncompleteSignature) {
		t.Fatalf("SigV4 dual Auth err = %v, want ErrIncompleteSignature", err)
	}

	// 5. Cosmos reordered type=aad (ver=1.0&type=aad&sig=...) MUST be recognized and verified/rejected in FEDERATED_PRINCIPAL.
	for _, hdr := range []string{
		"ver=1.0&type=aad&sig=" + validJWT,
		"ver%3D1.0%26type%3Daad%26sig%3D" + validJWT,
	} {
		reqOK := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
		reqOK.Header.Set("x-ms-version", "2020-07-15")
		reqOK.Header.Set("Authorization", hdr)
		p, _, err := aActor.Authenticate(context.Background(), reqOK)
		if err != nil || !p.ActorVerified || p.FederatedSubject != "alice@corp.com" {
			t.Fatalf("reordered valid Cosmos AAD (%s) = (%+v, %v)", hdr[:16], p, err)
		}
	}
	reqForgedAAD := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
	reqForgedAAD.Header.Set("x-ms-version", "2020-07-15")
	reqForgedAAD.Header.Set("Authorization", "ver=1.0&type=aad&sig=forged.bad.jwt")
	if _, _, err := aActor.Authenticate(context.Background(), reqForgedAAD); err == nil {
		t.Fatal("reordered forged Cosmos AAD succeeded, want error")
	}

	// 6. Cosmos type%3daad with invalid percent-escape in sig and duplicate type= masking MUST fail closed.
	for _, badHdr := range []string{
		"ver=1.0&type%3daad&sig=forged%ZZ",
		"ver%3D1.0%26type%3Daad%26sig%3Dforged%ZZ",
		"type=aad&ver=1.0&sig=forged.bad.jwt&type=master",
		"type=aad&ver=1.0&sig=" + validJWT + "&type=master",
		"type=master&ver=1.0&sig=forged.bad.jwt&type=aad",
	} {
		reqBad := httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
		reqBad.Header.Set("x-ms-version", "2020-07-15")
		reqBad.Header.Set("Authorization", badHdr)
		if _, _, err := aActor.Authenticate(context.Background(), reqBad); err == nil {
			t.Fatalf("malformed/smuggled Cosmos AAD (%q) succeeded, want error", badHdr)
		}
	}
}

func TestParseBearerTokenAndHTABRegressions(t *testing.T) {
	cases := []struct {
		hdr      string
		wantTok  string
		wantBool bool
	}{
		{"", "", false},
		{"   ", "", false},
		{"Basic dXNlcjpwYXNz", "", false},
		{"SharedKey acct:sig", "", false},
		{"BearerToken tok123", "", false},
		{"Bearer", "", true},
		{"bearer", "", true},
		{"  Bearer  ", "", true},
		{"Bearer\t", "", true},
		{"Bearer tok123", "tok123", true},
		{"Bearer\ttok123", "tok123", true},
		{"bearer\t  tok123  ", "tok123", true},
	}
	for _, tc := range cases {
		gotTok, gotOK := auth.ParseBearerToken(tc.hdr)
		if gotTok != tc.wantTok || gotOK != tc.wantBool {
			t.Fatalf("ParseBearerToken(%q) = (%q, %v), want (%q, %v)", tc.hdr, gotTok, gotOK, tc.wantTok, tc.wantBool)
		}
	}

	now := time.Now().UTC()
	hmacSecret := []byte("0123456789abcdef0123456789abcdef")
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   hmacSecret,
		TestHMACKeyID:    "k1",
		AllowedIssuers:   []string{"https://issuer.test"},
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jwks.Close() }()

	hb, _ := json.Marshal(map[string]any{"alg": "HS256", "typ": "JWT", "kid": "k1"})
	pb, _ := json.Marshal(map[string]any{
		"sub": "alice@corp.com",
		"iss": "https://issuer.test",
		"aud": "cloud-migration-bridges",
		"exp": now.Add(10 * time.Minute).Unix(),
	})
	si := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
	mac := hmac.New(sha256.New, hmacSecret)
	_, _ = mac.Write([]byte(si))
	validJWT := si + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	aFed, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:         auth.AuthModeFederatedPrincipal,
		JWKSVerifier: jwks,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Bare "Bearer" and "Bearer\tforged" fail closed in FEDERATED_PRINCIPAL.
	for _, bad := range []string{"Bearer", "Bearer\t", "Bearer\tforged.bad.jwt"} {
		req := httptest.NewRequest(http.MethodGet, "http://localhost/test", nil)
		req.Header.Set("Authorization", bad)
		if _, _, err := aFed.Authenticate(context.Background(), req); err == nil {
			t.Fatalf("FEDERATED_PRINCIPAL Authenticate(%q) succeeded, want error", bad)
		}
	}

	// Valid "Bearer\t<jwt>" succeeds in FEDERATED_PRINCIPAL.
	reqOK := httptest.NewRequest(http.MethodGet, "http://localhost/test", nil)
	reqOK.Header.Set("Authorization", "Bearer\t"+validJWT)
	p, _, err := aFed.Authenticate(context.Background(), reqOK)
	if err != nil || !p.ActorVerified || p.FederatedSubject != "alice@corp.com" {
		t.Fatalf("FEDERATED_PRINCIPAL Authenticate(Bearer\\t<valid>) = (%+v, %v)", p, err)
	}

	// Actor token with Bearer\tforged or bare Bearer fails closed.
	aPass, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:         auth.AuthModeWorkloadPassthrough,
		JWKSVerifier: jwks,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, badActor := range []string{"Bearer", "Bearer\t", "Bearer\tforged.bad.jwt"} {
		req := httptest.NewRequest(http.MethodGet, "http://localhost/test", nil)
		req.Header.Set(auth.HeaderBridgeActorToken, badActor)
		if _, _, err := aPass.Authenticate(context.Background(), req); err == nil {
			t.Fatalf("WORKLOAD_PASSTHROUGH actor=%q succeeded, want error", badActor)
		}
	}

	// WriteAuthError emits 401 (not 403) when Authorization uses Bearer<HTAB>.
	reqTab := httptest.NewRequest(http.MethodGet, "http://localhost/test", nil)
	reqTab.Header.Set("x-ms-version", "2020-07-15")
	reqTab.Header.Set("Authorization", "Bearer\tforged.bad.jwt")
	rec := httptest.NewRecorder()
	_ = auth.WriteAuthError(rec, reqTab, protocol.Classification{Protocol: protocol.ProtocolAzureREST, AzureSurface: "cosmos"}, auth.ErrInvalidIdentityToken)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("WriteAuthError(Bearer\\t) status = %d, want 401", rec.Code)
	}
}

func TestIsLoopbackRequestAndAuthErrorHints(t *testing.T) {
	// Strict default remains FEDERATED_PRINCIPAL.
	cfg, err := auth.ConfigFromLookup(nil)
	if err != nil {
		t.Fatalf("ConfigFromLookup(nil): %v", err)
	}
	if cfg.Mode != auth.AuthModeFederatedPrincipal {
		t.Fatalf("default AuthMode = %q, want %q", cfg.Mode, auth.AuthModeFederatedPrincipal)
	}

	// Strict RemoteAddr + X-Forwarded-For checks (ignoring spoofable Host).
	cases := []struct {
		name       string
		remoteAddr string
		host       string
		xff        string
		want       bool
	}{
		{"ipv4_loopback", "127.0.0.1:54321", "example.com", "", true},
		{"ipv6_loopback", "[::1]:54321", "example.com", "", true},
		{"ipv4_mapped_loopback", "[::ffff:127.0.0.1]:54321", "example.com", "", true},
		{"localhost_remote", "localhost:54321", "example.com", "", true},
		{"loopback_with_loopback_xff", "127.0.0.1:54321", "127.0.0.1", "127.0.0.1, ::1", true},
		{"non_loopback_with_spoofed_localhost_host", "203.0.113.5:443", "localhost", "", false},
		{"non_loopback_with_spoofed_xff", "203.0.113.5:443", "127.0.0.1", "127.0.0.1", false},
		{"loopback_with_non_loopback_xff", "127.0.0.1:54321", "127.0.0.1", "203.0.113.9", false},
		{"loopback_with_mixed_xff", "127.0.0.1:54321", "127.0.0.1", "127.0.0.1, 10.0.0.5", false},
		{"loopback_with_invalid_xff", "127.0.0.1:54321", "127.0.0.1", "invalid-ip", false},
		{"empty_remote_addr", "", "127.0.0.1", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://"+tc.host+"/", nil)
			req.RemoteAddr = tc.remoteAddr
			req.Host = tc.host
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			if got := auth.IsLoopbackRequest(req); got != tc.want {
				t.Fatalf("IsLoopbackRequest() = %v, want %v", got, tc.want)
			}
		})
	}

	// WriteAuthError: loopback appends single-line hint across AWS JSON, CBOR, and Azure Cosmos REST.
	t.Run("aws_json_loopback_vs_remote", func(t *testing.T) {
		cls := protocol.Classification{Protocol: protocol.ProtocolAWSJSON10, Service: "dynamodb", Operation: "ListTables"}

		reqLoop := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", nil)
		reqLoop.RemoteAddr = "127.0.0.1:41000"
		recLoop := httptest.NewRecorder()
		if err := auth.WriteAuthError(recLoop, reqLoop, cls, auth.ErrMissingAuthToken); err != nil {
			t.Fatalf("WriteAuthError(loopback): %v", err)
		}
		if recLoop.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", recLoop.Code)
		}
		var bodyLoop map[string]any
		if err := json.Unmarshal(recLoop.Body.Bytes(), &bodyLoop); err != nil {
			t.Fatalf("unmarshal loopback json: %v", err)
		}
		if bodyLoop["__type"] != "com.amazonaws.dynamodb.v20120810#MissingAuthenticationToken" {
			t.Fatalf("__type = %v, want com.amazonaws.dynamodb.v20120810#MissingAuthenticationToken", bodyLoop["__type"])
		}
		msgLoop, _ := bodyLoop["message"].(string)
		if !strings.Contains(msgLoop, "127.0.0.1") || !strings.Contains(msgLoop, "AUTH_MODE=WORKLOAD_PASSTHROUGH") || !strings.Contains(msgLoop, "examples/quickstart-dynamodb/") {
			t.Fatalf("loopback message missing remediation hint: %q", msgLoop)
		}
		if strings.ContainsAny(msgLoop, "\r\n") {
			t.Fatalf("loopback hint must be single-line, got %q", msgLoop)
		}

		reqRemote := httptest.NewRequest(http.MethodPost, "http://localhost:8081/", nil)
		reqRemote.RemoteAddr = "203.0.113.5:41000"
		reqRemote.Host = "localhost"
		recRemote := httptest.NewRecorder()
		if err := auth.WriteAuthError(recRemote, reqRemote, cls, auth.ErrMissingAuthToken); err != nil {
			t.Fatalf("WriteAuthError(remote): %v", err)
		}
		if strings.Contains(recRemote.Body.String(), "AUTH_MODE=WORKLOAD_PASSTHROUGH") {
			t.Fatalf("non-loopback RemoteAddr leaked dev hint: %s", recRemote.Body.String())
		}
	})

	t.Run("aws_cbor_loopback", func(t *testing.T) {
		cls := protocol.Classification{Protocol: protocol.ProtocolSmithyRPCv2CBOR, Service: "dynamodb"}
		reqLoop := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", nil)
		reqLoop.RemoteAddr = "[::1]:42000"
		recLoop := httptest.NewRecorder()
		if err := auth.WriteAuthError(recLoop, reqLoop, cls, auth.ErrSignatureDoesNotMatch); err != nil {
			t.Fatalf("WriteAuthError(cbor): %v", err)
		}
		var decoded map[string]any
		if err := protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, recLoop.Body.Bytes(), &decoded); err != nil {
			t.Fatalf("UnmarshalCBOR: %v", err)
		}
		msg, _ := decoded["message"].(string)
		if !strings.Contains(msg, "AUTH_MODE=WORKLOAD_PASSTHROUGH") || strings.ContainsAny(msg, "\r\n") {
			t.Fatalf("CBOR loopback message unexpected: %q", msg)
		}
	})

	t.Run("azure_cosmos_header_single_line", func(t *testing.T) {
		cls := protocol.Classification{Protocol: protocol.ProtocolAzureREST, AzureSurface: "cosmos"}
		reqLoop := httptest.NewRequest(http.MethodGet, "https://127.0.0.1:8082/dbs", nil)
		reqLoop.RemoteAddr = "127.0.0.1:43000"
		recLoop := httptest.NewRecorder()
		if err := auth.WriteAuthError(recLoop, reqLoop, cls, auth.ErrInvalidSAS); err != nil {
			t.Fatalf("WriteAuthError(cosmos): %v", err)
		}
		detail := recLoop.Header().Get("X-Ms-Authentication-Error-Detail")
		if !strings.Contains(detail, "AUTH_MODE=WORKLOAD_PASSTHROUGH") || !strings.Contains(detail, "examples/quickstart-cosmos/") {
			t.Fatalf("X-Ms-Authentication-Error-Detail missing hint: %q", detail)
		}
		if strings.ContainsAny(detail, "\r\n") {
			t.Fatalf("X-Ms-Authentication-Error-Detail contains newline: %q", detail)
		}
	})

	t.Run("sts_broker_loopback_vs_remote", func(t *testing.T) {
		sealer, err := auth.NewSoftwareAEADSealer("", nil)
		if err != nil {
			t.Fatalf("NewSoftwareAEADSealer: %v", err)
		}
		authN, err := auth.NewAuthenticator(auth.AuthenticatorConfig{Mode: auth.AuthModeFederatedPrincipal})
		if err != nil {
			t.Fatalf("NewAuthenticator: %v", err)
		}
		broker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
			Mode:          auth.AuthModeFederatedPrincipal,
			Sealer:        sealer,
			Authenticator: authN,
		})
		if err != nil {
			t.Fatalf("NewSTSBroker: %v", err)
		}

		reqLoop := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/?Action=GetCallerIdentity&Version=2011-06-15", nil)
		reqLoop.RemoteAddr = "127.0.0.1:44000"
		recLoop := httptest.NewRecorder()
		broker.ServeHTTP(recLoop, reqLoop)
		if recLoop.Code != http.StatusForbidden {
			t.Fatalf("STS loopback status = %d, want 403", recLoop.Code)
		}
		if !strings.Contains(recLoop.Body.String(), "AUTH_MODE=WORKLOAD_PASSTHROUGH") {
			t.Fatalf("STS loopback error missing hint: %s", recLoop.Body.String())
		}

		reqRemote := httptest.NewRequest(http.MethodPost, "http://localhost:8081/?Action=GetCallerIdentity&Version=2011-06-15", nil)
		reqRemote.RemoteAddr = "203.0.113.5:44000"
		recRemote := httptest.NewRecorder()
		broker.ServeHTTP(recRemote, reqRemote)
		if strings.Contains(recRemote.Body.String(), "AUTH_MODE=WORKLOAD_PASSTHROUGH") {
			t.Fatalf("STS non-loopback leaked hint: %s", recRemote.Body.String())
		}
	})
}

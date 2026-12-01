package auth_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

func TestSigV4TrustForwardedHostHeaderAndPresigned(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	const (
		akid   = "AKIAFORWARDEDTEST01"
		secret = "forwarded-host-test-secret-material"
	)
	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:                akid,
		Secret:               []byte(secret),
		Cloud:                auth.CloudAWS,
		TargetServiceAccount: "sa@proj.iam.gserviceaccount.com",
	})
	defer secrets.Close()

	sealer, err := auth.NewSoftwareAEADSealer("fwd-host-test", nil)
	if err != nil {
		t.Fatalf("NewSoftwareAEADSealer: %v", err)
	}
	defer sealer.Close()

	stsSess := auth.STSSession{
		AccessKeyID:      "ASIAFORWARDEDTEST01",
		SecretAccessKey:  "sts-forwarded-host-secret-material",
		AccountID:        "123456789012",
		FederatedSubject: "ci-runner@example.com",
		ExpiresAt:        now.Add(time.Hour).Unix(),
	}
	sessRaw, err := json.Marshal(stsSess)
	if err != nil {
		t.Fatalf("json.Marshal(STSSession): %v", err)
	}
	stsToken, err := sealer.Seal(context.Background(), sessRaw, []byte("bridgecore:aws-sts-session:v1"))
	if err != nil {
		t.Fatalf("sealer.Seal: %v", err)
	}

	newDDBProxyRequest := func(signedHost, upstreamHost, forwardedHost string, extraFwdHeaders []string, tamperSig bool) *http.Request {
		body := []byte(`{"TableName":"cohort-table"}`)
		req := httptest.NewRequest(http.MethodPost, "http://"+signedHost+"/", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810.DescribeTable")
		auth.SignAWSV4Request(req, body, stsSess.AccessKeyID, stsSess.SecretAccessKey, stsToken, "us-east-1", "dynamodb", now)

		if tamperSig {
			hdr := req.Header.Get("Authorization")
			last := hdr[len(hdr)-1]
			rep := "0"
			if last == '0' {
				rep = "1"
			}
			req.Header.Set("Authorization", hdr[:len(hdr)-1]+rep)
		}

		req.Host = upstreamHost
		req.URL.Host = upstreamHost
		if forwardedHost != "" {
			req.Header.Set(auth.HeaderBridgeForwardedHost, forwardedHost)
		}
		for _, extra := range extraFwdHeaders {
			req.Header.Add(auth.HeaderBridgeForwardedHost, extra)
		}
		return req
	}

	t.Run("default_false_ignores_forwarded_host_and_returns_InvalidSignatureException", func(t *testing.T) {
		v, err := auth.NewSigV4Verifier(auth.SigV4Config{
			Resolver: &auth.CompositeSigV4Resolver{Sealer: sealer, Clock: clock},
			Clock:    clock,
		})
		if err != nil {
			t.Fatalf("NewSigV4Verifier: %v", err)
		}
		req := newDDBProxyRequest("127.0.0.1:41234", "bridge-ci.a.run.app", "127.0.0.1:41234", nil, false)
		if _, err := v.VerifyRequest(context.Background(), req); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
			t.Fatalf("VerifyRequest err = %v, want ErrSignatureDoesNotMatch", err)
		}

		// Through Authenticator.Middleware, mismatched Host must return HTTP 400 InvalidSignatureException.
		authn, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
			Mode:   auth.AuthModeFederatedPrincipal,
			Sealer: sealer,
			Clock:  clock,
		})
		if err != nil {
			t.Fatalf("NewAuthenticator: %v", err)
		}
		mw := authn.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		rec := httptest.NewRecorder()
		mw.ServeHTTP(rec, newDDBProxyRequest("127.0.0.1:41234", "bridge-ci.a.run.app", "127.0.0.1:41234", nil, false))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("Middleware status = %d, want 400 (body=%s)", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "InvalidSignatureException") {
			t.Fatalf("expected InvalidSignatureException in response body, got %s", rec.Body.String())
		}

		// Presigned request must also reject when TrustForwardedHost == false.
		preReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:41234/cohort-bucket/obj.txt", nil)
		auth.PresignAWSV4Request(preReq, akid, secret, "", "us-east-1", "s3", 300, now)
		preReq.Host = "bridge-ci.a.run.app"
		preReq.URL.Host = "bridge-ci.a.run.app"
		preReq.Header.Set(auth.HeaderBridgeForwardedHost, "127.0.0.1:41234")

		vHMAC, err := auth.NewSigV4Verifier(auth.SigV4Config{
			Resolver: &auth.CompositeSigV4Resolver{Secrets: secrets, Clock: clock},
			Clock:    clock,
		})
		if err != nil {
			t.Fatalf("NewSigV4Verifier(HMAC): %v", err)
		}
		if _, err := vHMAC.VerifyRequest(context.Background(), preReq); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
			t.Fatalf("presigned VerifyRequest with TrustForwardedHost=false err = %v, want ErrSignatureDoesNotMatch", err)
		}
	})

	t.Run("opt_in_true_verifies_header_and_presigned_and_rejects_tampering", func(t *testing.T) {
		v, err := auth.NewSigV4Verifier(auth.SigV4Config{
			Resolver:           &auth.CompositeSigV4Resolver{Sealer: sealer, Secrets: secrets, Clock: clock},
			Clock:              clock,
			TrustForwardedHost: true,
		})
		if err != nil {
			t.Fatalf("NewSigV4Verifier: %v", err)
		}

		// 1. Valid header-signed STS request signed over 127.0.0.1:41234 succeeds when r.Host=bridge-ci.a.run.app.
		okReq := newDDBProxyRequest("127.0.0.1:41234", "bridge-ci.a.run.app", "127.0.0.1:41234", nil, false)
		res, err := v.VerifyRequest(context.Background(), okReq)
		if err != nil {
			t.Fatalf("VerifyRequest valid forwarded host failed: %v", err)
		}
		if res.Credential.AccessKeyID != stsSess.AccessKeyID {
			t.Fatalf("AccessKeyID = %q, want %q", res.Credential.AccessKeyID, stsSess.AccessKeyID)
		}

		// 2. End-to-end Authenticator.Middleware succeeds with HTTP 200.
		authn, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
			Mode:               auth.AuthModeFederatedPrincipal,
			Sealer:             sealer,
			Clock:              clock,
			TrustForwardedHost: true,
		})
		if err != nil {
			t.Fatalf("NewAuthenticator: %v", err)
		}
		mw := authn.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p, ok := auth.PrincipalFromContext(r.Context())
			if !ok || p.FederatedSubject != stsSess.FederatedSubject {
				t.Fatalf("unexpected principal: ok=%v p=%+v", ok, p)
			}
			w.WriteHeader(http.StatusOK)
		}))
		rec := httptest.NewRecorder()
		mw.ServeHTTP(rec, newDDBProxyRequest("127.0.0.1:41234", "bridge-ci.a.run.app", "127.0.0.1:41234", nil, false))
		if rec.Code != http.StatusOK {
			t.Fatalf("Middleware valid forwarded host status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}

		// 3. Direct r.Host match is still preferred even if X-Bridge-Forwarded-Host is absent or different.
		directReq := newDDBProxyRequest("bridge-ci.a.run.app", "bridge-ci.a.run.app", "127.0.0.1:9999", nil, false)
		if _, err := v.VerifyRequest(context.Background(), directReq); err != nil {
			t.Fatalf("direct r.Host match failed: %v", err)
		}

		// 4. Valid IPv6 loopback forwarded host [::1]:41234 succeeds.
		ipv6Req := newDDBProxyRequest("[::1]:41234", "bridge-ci.a.run.app", "[::1]:41234", nil, false)
		if _, err := v.VerifyRequest(context.Background(), ipv6Req); err != nil {
			t.Fatalf("IPv6 forwarded host failed: %v", err)
		}

		// 5. Valid presigned S3 and non-S3 requests signed for 127.0.0.1:41234 succeed.
		s3Pre := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:41234/cohort-bucket/obj.txt", nil)
		auth.PresignAWSV4Request(s3Pre, akid, secret, "", "us-east-1", "s3", 300, now)
		s3Pre.Host = "bridge-ci.a.run.app"
		s3Pre.URL.Host = "bridge-ci.a.run.app"
		s3Pre.Header.Set(auth.HeaderBridgeForwardedHost, "127.0.0.1:41234")
		if _, err := v.VerifyRequest(context.Background(), s3Pre); err != nil {
			t.Fatalf("presigned S3 forwarded host failed: %v", err)
		}

		sqsBody := []byte("Action=ListQueues")
		sqsPre := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:41234/", bytes.NewReader(sqsBody))
		auth.PresignAWSV4Request(sqsPre, akid, secret, "", "us-east-1", "sqs", 300, now)
		sqsPre.Host = "bridge-ci.a.run.app"
		sqsPre.URL.Host = "bridge-ci.a.run.app"
		sqsPre.Header.Set(auth.HeaderBridgeForwardedHost, "127.0.0.1:41234")
		if _, err := v.VerifyRequest(context.Background(), sqsPre); err != nil {
			t.Fatalf("presigned SQS forwarded host failed: %v", err)
		}

		// 6. Tampered signature MUST be rejected.
		tamperedSigReq := newDDBProxyRequest("127.0.0.1:41234", "bridge-ci.a.run.app", "127.0.0.1:41234", nil, true)
		if _, err := v.VerifyRequest(context.Background(), tamperedSigReq); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
			t.Fatalf("tampered signature err = %v, want ErrSignatureDoesNotMatch", err)
		}
		tamperedRec := httptest.NewRecorder()
		mw.ServeHTTP(tamperedRec, newDDBProxyRequest("127.0.0.1:41234", "bridge-ci.a.run.app", "127.0.0.1:41234", nil, true))
		if tamperedRec.Code != http.StatusBadRequest || !strings.Contains(tamperedRec.Body.String(), "InvalidSignatureException") {
			t.Fatalf("tampered sig middleware response = %d %s, want 400 InvalidSignatureException", tamperedRec.Code, tamperedRec.Body.String())
		}

		// 7. Static/forged "test" credential MUST be rejected.
		staticTestReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:41234/", bytes.NewReader([]byte(`{}`)))
		auth.SignAWSV4Request(staticTestReq, []byte(`{}`), "test", "test", "", "us-east-1", "dynamodb", now)
		staticTestReq.Host = "bridge-ci.a.run.app"
		staticTestReq.Header.Set(auth.HeaderBridgeForwardedHost, "127.0.0.1:41234")
		if _, err := v.VerifyRequest(context.Background(), staticTestReq); !errors.Is(err, auth.ErrInvalidClientTokenId) {
			t.Fatalf("static 'test' cred err = %v, want ErrInvalidClientTokenId", err)
		}

		// 8. Tampered or smuggled X-Bridge-Forwarded-Host values MUST be rejected.
		badForwardedHosts := []struct {
			name  string
			fwd   string
			extra []string
		}{
			{name: "wrong_port", fwd: "127.0.0.1:49999"},
			{name: "wrong_host", fwd: "evil.example.com:41234"},
			{name: "empty", fwd: ""},
			{name: "comma_list", fwd: "127.0.0.1:41234, evil.com"},
			{name: "multiple_headers", fwd: "127.0.0.1:41234", extra: []string{"127.0.0.1:41234"}},
			{name: "scheme_prefix", fwd: "http://127.0.0.1:41234"},
			{name: "userinfo", fwd: "user@127.0.0.1:41234"},
			{name: "path_injection", fwd: "127.0.0.1:41234/admin"},
			{name: "newline_injection", fwd: "127.0.0.1:41234\nx-amz-evil:1"},
			{name: "port_zero", fwd: "127.0.0.1:0"},
			{name: "port_plus", fwd: "127.0.0.1:+80"},
			{name: "port_overflow", fwd: "127.0.0.1:70000"},
		}
		for _, tc := range badForwardedHosts {
			t.Run("reject_"+tc.name, func(t *testing.T) {
				req := newDDBProxyRequest("127.0.0.1:41234", "bridge-ci.a.run.app", tc.fwd, tc.extra, false)
				if _, err := v.VerifyRequest(context.Background(), req); !errors.Is(err, auth.ErrSignatureDoesNotMatch) {
					t.Fatalf("%s: VerifyRequest err = %v, want ErrSignatureDoesNotMatch", tc.name, err)
				}
			})
		}
	})
}

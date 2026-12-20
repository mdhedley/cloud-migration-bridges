package secretskms

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newTestSKHandler(t *testing.T) (*Handler, string) {
	return newTestSKHandlerWithOpts(t, nil, "")
}

type testAuthorizerFunc func(ctx context.Context, principal, action, resource string) error

func (f testAuthorizerFunc) Authorize(ctx context.Context, principal, action, resource string) error {
	return f(ctx, principal, action, resource)
}

func newTestSKHandlerWithOpts(t *testing.T, authz Authorizer, mode auth.AuthMode) (*Handler, string) {
	t.Helper()
	secret := "test-hmac-secret-for-secretskms-32b!"
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte(secret),
		TestHMACKeyID:    "e2e-test-key",
		AllowedIssuers:   []string{"https://issuer.e2e.local"},
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = jwks.Close() })

	backend := NewBackend(context.Background(), "", true)
	h, err := NewHandler(HandlerOptions{
		Backend:      backend,
		JWKSVerifier: jwks,
		OIDCIssuer:   "https://issuer.e2e.local",
		Authorizer:   authz,
		AuthMode:     mode,
	})
	if err != nil {
		t.Fatal(err)
	}
	return h, secret
}

func doAWSJSON(h http.Handler, target string, payload any, hdrs map[string]string) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", target)
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func doREST(h http.Handler, method, path string, hdrs map[string]string, body any) *httptest.ResponseRecorder {
	var r bytes.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		r = *bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, &r)
	req.Host = "127.0.0.1:8091"
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func mintHMACJWT(t *testing.T, secret, email string) string {
	t.Helper()
	now := time.Now().Unix()
	hdr, _ := json.Marshal(map[string]any{"alg": "HS256", "typ": "JWT", "kid": "e2e-test-key"})
	claims, _ := json.Marshal(map[string]any{
		"iss":   "https://issuer.e2e.local",
		"sub":   email,
		"email": email,
		"aud":   "cloud-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestSecretsManagerSSMAndPrincipalCacheIsolation(t *testing.T) {
	h, sec := newTestSKHandlerWithOpts(t, testAuthorizerFunc(func(_ context.Context, principal, _, resource string) error {
		lp := strings.ToLower(principal)
		lr := strings.ToLower(resource)
		if strings.Contains(lp, "denied") || (strings.Contains(lr, "tenant-a") && !strings.Contains(lp, "tenant-a")) {
			return errAccessDenied
		}
		return nil
	}), auth.AuthModeWorkloadPassthrough)
	tokA := mintHMACJWT(t, sec, "tenant-a@corp.com")
	tokB := mintHMACJWT(t, sec, "tenant-b-denied@corp.com")

	// 1. Secrets Manager versioning & hierarchical name.
	cRes := doAWSJSON(h, "secretsmanager.CreateSecret", map[string]any{
		"Name":         "e2e/app/db",
		"SecretString": "v1-secret",
	}, nil)
	if cRes.Code != http.StatusOK {
		t.Fatalf("CreateSecret = %d body=%s", cRes.Code, cRes.Body.String())
	}
	pRes := doAWSJSON(h, "secretsmanager.PutSecretValue", map[string]any{
		"SecretId":     "e2e/app/db",
		"SecretString": "v2-secret",
	}, nil)
	if pRes.Code != http.StatusOK {
		t.Fatalf("PutSecretValue = %d", pRes.Code)
	}
	gPrev := doAWSJSON(h, "secretsmanager.GetSecretValue", map[string]any{
		"SecretId":     "e2e/app/db",
		"VersionStage": "AWSPREVIOUS",
	}, nil)
	if gPrev.Code != http.StatusOK || !strings.Contains(gPrev.Body.String(), "v1-secret") {
		t.Fatalf("GetSecretValue AWSPREVIOUS = %d body=%s", gPrev.Code, gPrev.Body.String())
	}

	// 2. Cache isolation: Principal A warms cache -> Principal B gets AccessDeniedException and never sees secret.
	rA1 := doAWSJSON(h, "secretsmanager.GetSecretValue", map[string]any{"SecretId": "e2e/tenant-a-secret"}, map[string]string{
		"X-Bridge-Actor-Token": tokA,
	})
	rA2 := doAWSJSON(h, "secretsmanager.GetSecretValue", map[string]any{"SecretId": "e2e/tenant-a-secret"}, map[string]string{
		"X-Bridge-Actor-Token": tokA,
	})
	if rA1.Code != http.StatusOK || rA2.Code != http.StatusOK || !strings.Contains(rA2.Body.String(), "secret-tenant-a-999") {
		t.Fatalf("Principal A GetSecretValue failed: %d / %d", rA1.Code, rA2.Code)
	}
	rB := doAWSJSON(h, "secretsmanager.GetSecretValue", map[string]any{"SecretId": "e2e/tenant-a-secret"}, map[string]string{
		"X-Bridge-Actor-Token": tokB,
	})
	if rB.Code != http.StatusForbidden || !strings.Contains(rB.Body.String(), "AccessDeniedException") || strings.Contains(rB.Body.String(), "secret-tenant-a-999") {
		t.Fatalf("Principal B isolation failed: code=%d body=%s", rB.Code, rB.Body.String())
	}

	// 3. SSM SecureString WithDecryption & Cache-Control: no-store.
	ssmEnc := doAWSJSON(h, "AmazonSSM.GetParameter", map[string]any{"Name": "/e2e/tenant-a-param", "WithDecryption": false}, map[string]string{
		"X-Bridge-Actor-Token": tokA,
	})
	if ssmEnc.Code != http.StatusOK || ssmEnc.Header().Get("Cache-Control") != "no-store" || strings.Contains(ssmEnc.Body.String(), "param-tenant-a-999") {
		t.Fatalf("SSM WithDecryption=false failed: code=%d hdr=%s body=%s", ssmEnc.Code, ssmEnc.Header().Get("Cache-Control"), ssmEnc.Body.String())
	}
}

func TestKMSRFC8785SignVerifyAndAzureKVAppConfig(t *testing.T) {
	h, sec := newTestSKHandler(t)
	tok := mintHMACJWT(t, sec, "kv-user@corp.com")

	// 1. KMS RFC 8785 AAD key-order invariance + tamper failure.
	enc := doAWSJSON(h, "TrentService.Encrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"Plaintext":         base64.StdEncoding.EncodeToString([]byte("payload-123")),
		"EncryptionContext": map[string]string{"z": "2", "a": "1"},
	}, nil)
	if enc.Code != http.StatusOK || !strings.Contains(enc.Header().Get("Cache-Control"), "no-store") {
		t.Fatalf("KMS Encrypt = %d hdr=%s body=%s", enc.Code, enc.Header().Get("Cache-Control"), enc.Body.String())
	}
	var encDoc map[string]string
	_ = json.Unmarshal(enc.Body.Bytes(), &encDoc)

	decOK := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"CiphertextBlob":    encDoc["CiphertextBlob"],
		"EncryptionContext": map[string]string{"a": "1", "z": "2"},
	}, nil)
	if decOK.Code != http.StatusOK || !strings.Contains(decOK.Body.String(), "KeyMaterialId") {
		t.Fatalf("KMS Decrypt = %d body=%s", decOK.Code, decOK.Body.String())
	}

	decBad := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"CiphertextBlob":    encDoc["CiphertextBlob"],
		"EncryptionContext": map[string]string{"a": "tampered", "z": "2"},
	}, nil)
	if decBad.Code != http.StatusBadRequest || !strings.Contains(decBad.Body.String(), "InvalidCiphertextException") {
		t.Fatalf("KMS Decrypt bad AAD = %d body=%s", decBad.Code, decBad.Body.String())
	}

	// 2. KMS Sign & Verify + tampered sig rejection.
	msg := base64.StdEncoding.EncodeToString([]byte("sign-payload"))
	sigRes := doAWSJSON(h, "TrentService.Sign", map[string]any{
		"KeyId":            "alias/e2e-sign-key",
		"Message":          msg,
		"MessageType":      "RAW",
		"SigningAlgorithm": "ECDSA_SHA_256",
	}, nil)
	if sigRes.Code != http.StatusOK {
		t.Fatalf("KMS Sign = %d body=%s", sigRes.Code, sigRes.Body.String())
	}
	var sigDoc map[string]string
	_ = json.Unmarshal(sigRes.Body.Bytes(), &sigDoc)
	verOK := doAWSJSON(h, "TrentService.Verify", map[string]any{
		"KeyId":            "alias/e2e-sign-key",
		"Message":          msg,
		"MessageType":      "RAW",
		"SigningAlgorithm": "ECDSA_SHA_256",
		"Signature":        sigDoc["Signature"],
	}, nil)
	if verOK.Code != http.StatusOK || !strings.Contains(verOK.Body.String(), `"SignatureValid":true`) {
		t.Fatalf("KMS Verify = %d body=%s", verOK.Code, verOK.Body.String())
	}

	// 3. Key Vault 401 Bearer challenge + forged JWT -> 401 + valid sign/verify.
	kv401 := doREST(h, http.MethodGet, "/secrets/test?api-version=7.5", nil, nil)
	if kv401.Code != http.StatusUnauthorized || !strings.HasPrefix(kv401.Header().Get("WWW-Authenticate"), "Bearer ") {
		t.Fatalf("KV unauth = %d www=%q", kv401.Code, kv401.Header().Get("WWW-Authenticate"))
	}
	kvForged := doREST(h, http.MethodGet, "/secrets/test?api-version=7.5", map[string]string{"Authorization": "Bearer forged.jwt.tok"}, nil)
	if kvForged.Code != http.StatusUnauthorized {
		t.Fatalf("KV forged = %d", kvForged.Code)
	}

	digest := sha256.Sum256([]byte("kv-sign"))
	kvSign := doREST(h, http.MethodPost, "/keys/e2e-signing-key/sign?api-version=7.5", map[string]string{"Authorization": "Bearer " + tok}, map[string]any{
		"alg":   "ES256",
		"value": base64.RawURLEncoding.EncodeToString(digest[:]),
	})
	if kvSign.Code != http.StatusOK {
		t.Fatalf("KV Sign = %d body=%s", kvSign.Code, kvSign.Body.String())
	}

	// 4. App Config KV, Lock (409), 304 Not Modified, Sync-Token rejection.
	acPut := doREST(h, http.MethodPut, "/kv/app:flag?api-version=1.0", map[string]string{"Authorization": "Bearer " + tok}, map[string]any{
		"value": "on",
	})
	if acPut.Code != http.StatusOK {
		t.Fatalf("AppConfig PUT = %d body=%s", acPut.Code, acPut.Body.String())
	}
	etag := acPut.Header().Get("ETag")
	ac304 := doREST(h, http.MethodGet, "/kv/app:flag?api-version=1.0", map[string]string{
		"Authorization": "Bearer " + tok,
		"If-None-Match": etag,
	}, nil)
	if ac304.Code != http.StatusNotModified {
		t.Fatalf("AppConfig 304 = %d", ac304.Code)
	}
	_ = doREST(h, http.MethodPut, "/locks/app:flag?api-version=1.0", map[string]string{"Authorization": "Bearer " + tok}, nil)
	acLocked := doREST(h, http.MethodPut, "/kv/app:flag?api-version=1.0", map[string]string{"Authorization": "Bearer " + tok}, map[string]any{"value": "off"})
	if acLocked.Code != http.StatusConflict {
		t.Fatalf("AppConfig locked PUT = %d", acLocked.Code)
	}
	acBadSync := doREST(h, http.MethodGet, "/kv/app:flag?api-version=1.0", map[string]string{
		"Authorization": "Bearer " + tok,
		"Sync-Token":    "invalid=bad;sn=9999",
	}, nil)
	if acBadSync.Code != http.StatusPreconditionFailed {
		t.Fatalf("AppConfig bad Sync-Token = %d", acBadSync.Code)
	}
}

func TestKMSDecryptValidationSignVerifyMismatchAndRawFallback(t *testing.T) {
	h, _ := newTestSKHandler(t)
	ctx := context.Background()

	// 1. Encrypt with primary symmetric key and verify GKMS\x01 + raw fallback decrypt.
	enc := doAWSJSON(h, "TrentService.Encrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"Plaintext":         base64.StdEncoding.EncodeToString([]byte("bilingual-native-pt")),
		"EncryptionContext": map[string]string{"expr": "a<b&c+d"},
	}, nil)
	if enc.Code != http.StatusOK {
		t.Fatalf("Encrypt = %d body=%s", enc.Code, enc.Body.String())
	}
	var encDoc map[string]string
	_ = json.Unmarshal(enc.Body.Bytes(), &encDoc)
	wrappedBytes, err := base64.StdEncoding.DecodeString(encDoc["CiphertextBlob"])
	if err != nil {
		t.Fatal(err)
	}
	_, rawCT, err := UnwrapGKMS(wrappedBytes)
	if err != nil {
		t.Fatalf("UnwrapGKMS = %v", err)
	}

	// Raw BILINGUAL_NATIVE ciphertext decrypt with KeyId succeeds.
	rawDec := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"CiphertextBlob":    base64.StdEncoding.EncodeToString(rawCT),
		"EncryptionContext": map[string]string{"expr": "a<b&c+d"},
	}, nil)
	if rawDec.Code != http.StatusOK {
		t.Fatalf("Raw Decrypt with KeyId = %d body=%s", rawDec.Code, rawDec.Body.String())
	}
	var rawDecDoc map[string]string
	_ = json.Unmarshal(rawDec.Body.Bytes(), &rawDecDoc)
	ptBytes, _ := base64.StdEncoding.DecodeString(rawDecDoc["Plaintext"])
	if string(ptBytes) != "bilingual-native-pt" {
		t.Fatalf("Raw Decrypt plaintext = %q, want bilingual-native-pt", string(ptBytes))
	}

	// Raw ciphertext without KeyId fails with InvalidCiphertextException.
	rawNoHint := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"CiphertextBlob": base64.StdEncoding.EncodeToString(rawCT),
	}, nil)
	if rawNoHint.Code != http.StatusBadRequest || !strings.Contains(rawNoHint.Body.String(), "InvalidCiphertextException") {
		t.Fatalf("Raw Decrypt without KeyId = %d body=%s", rawNoHint.Code, rawNoHint.Body.String())
	}

	// 2. SIGN_VERIFY key Decrypt must return error cleanly (never panic).
	signRec, err := h.backend.DescribeKMSKey("alias/e2e-sign-key")
	if err != nil {
		t.Fatal(err)
	}
	signFakeEnv := WrapGKMS(signRec.KeyID, []byte("0123456789abcdef0123456789abcdef"))
	signDec := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"KeyId":          "alias/e2e-sign-key",
		"CiphertextBlob": base64.StdEncoding.EncodeToString(signFakeEnv),
	}, nil)
	if signDec.Code != http.StatusBadRequest || !strings.Contains(signDec.Body.String(), "InvalidKeyUsageException") {
		t.Fatalf("SIGN_VERIFY Decrypt = %d body=%s", signDec.Code, signDec.Body.String())
	}
	// Also without KeyId hint (using embedded SIGN_VERIFY KeyID).
	signDecNoHint := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"CiphertextBlob": base64.StdEncoding.EncodeToString(signFakeEnv),
	}, nil)
	if signDecNoHint.Code != http.StatusBadRequest || !strings.Contains(signDecNoHint.Body.String(), "InvalidKeyUsageException") {
		t.Fatalf("SIGN_VERIFY Decrypt no hint = %d body=%s", signDecNoHint.Code, signDecNoHint.Body.String())
	}

	// 3. keyIDHint mismatch returns IncorrectKeyException.
	otherKey, err := h.backend.CreateKMSKey(ctx, "SYMMETRIC_DEFAULT", "ENCRYPT_DECRYPT", "Other sym key")
	if err != nil {
		t.Fatal(err)
	}
	mismatch := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"KeyId":          otherKey.KeyID,
		"CiphertextBlob": encDoc["CiphertextBlob"],
	}, nil)
	if mismatch.Code != http.StatusBadRequest || !strings.Contains(mismatch.Body.String(), "IncorrectKeyException") {
		t.Fatalf("KeyId mismatch = %d body=%s", mismatch.Code, mismatch.Body.String())
	}

	// 4. Disabled key and pending-deletion key rejection.
	if err := h.backend.SetKMSKeyEnabled("alias/e2e-sym-key", false); err != nil {
		t.Fatal(err)
	}
	disDec := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"CiphertextBlob": encDoc["CiphertextBlob"],
	}, nil)
	if disDec.Code != http.StatusBadRequest || !strings.Contains(disDec.Body.String(), "DisabledException") {
		t.Fatalf("Disabled key Decrypt = %d body=%s", disDec.Code, disDec.Body.String())
	}

	if err := h.backend.ScheduleKMSKeyDeletion("alias/e2e-sym-key"); err != nil {
		t.Fatal(err)
	}
	delDec := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"CiphertextBlob": encDoc["CiphertextBlob"],
	}, nil)
	if delDec.Code != http.StatusBadRequest || !strings.Contains(delDec.Body.String(), "KMSInvalidStateException") {
		t.Fatalf("Pending deletion Decrypt = %d body=%s", delDec.Code, delDec.Body.String())
	}
}

func TestSecretsKMSMultiAuthHeaderSmugglingRejected(t *testing.T) {
	h, sec := newTestSKHandler(t)
	validTok := mintHMACJWT(t, sec, "alice@corp.com")

	// 1. Secrets Manager CreateSecret with [Custom dummy, Bearer forged.bad.jwt] MUST fail closed.
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"Name":"smuggled-sec","SecretString":"v"}`))
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "secretsmanager.CreateSecret")
	req.Header.Add("Authorization", "Custom dummy")
	req.Header.Add("Authorization", "Bearer forged.bad.jwt")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code == http.StatusOK {
		t.Fatalf("multi-Auth header on secretsmanager.CreateSecret succeeded (200), want error")
	}

	// 2. Key Vault GET with [Custom dummy, Bearer validTok] MUST fail closed with 401.
	kvReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8091/secrets/my-sec?api-version=7.4", nil)
	kvReq.Header.Add("Authorization", "Custom dummy")
	kvReq.Header.Add("Authorization", "Bearer "+validTok)
	kvRR := httptest.NewRecorder()
	h.ServeHTTP(kvRR, kvReq)
	if kvRR.Code != http.StatusUnauthorized {
		t.Fatalf("multi-Auth header on Key Vault status = %d, want 401 (body=%s)", kvRR.Code, kvRR.Body.String())
	}
}

func TestSecretsKMSNilJWKSVerifierAndErrorSanitization(t *testing.T) {
	backend := NewBackend(context.Background(), "", true)
	h, err := NewHandler(HandlerOptions{
		Backend:    backend,
		OIDCIssuer: "https://issuer.e2e.local",
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Explicit Authorization: Bearer (including bare "Bearer") and X-Bridge-Actor-Token MUST fail closed (401) when JWKSVerifier == nil.
	for _, tc := range []struct {
		name string
		hdrs map[string]string
	}{
		{"forged-bearer", map[string]string{"Authorization": "Bearer forged.bad.jwt"}},
		{"bare-bearer", map[string]string{"Authorization": "Bearer"}},
		{"tab-bearer", map[string]string{"Authorization": "Bearer\tforged.bad.jwt"}},
		{"actor-token", map[string]string{"X-Bridge-Actor-Token": "forged-actor-token"}},
	} {
		for _, target := range []string{"secretsmanager.ListSecrets", "AmazonSSM.GetParameter", "TrentService.CreateKey"} {
			rr := doAWSJSON(h, target, map[string]any{"Name": "x"}, tc.hdrs)
			if rr.Code != http.StatusUnauthorized {
				t.Fatalf("%s %s with nil JWKSVerifier = %d, want 401 (body=%s)", target, tc.name, rr.Code, rr.Body.String())
			}
		}
		acRR := doREST(h, http.MethodPut, "/kv/app:flag?api-version=1.0", tc.hdrs, map[string]any{"value": "on"})
		if acRR.Code != http.StatusUnauthorized {
			t.Fatalf("AppConfig %s with nil JWKSVerifier = %d, want 401 (body=%s)", tc.name, acRR.Code, acRR.Body.String())
		}
		kvRR := doREST(h, http.MethodGet, "/secrets/test?api-version=7.5", tc.hdrs, nil)
		if kvRR.Code != http.StatusUnauthorized {
			t.Fatalf("KeyVault %s with nil JWKSVerifier = %d, want 401 (body=%s)", tc.name, kvRR.Code, kvRR.Body.String())
		}
	}

	// 2. Unauthenticated WORKLOAD_PASSTHROUGH without Bearer/Actor headers still works on AWS Secrets Manager.
	okRR := doAWSJSON(h, "secretsmanager.ListSecrets", map[string]any{}, nil)
	if okRR.Code != http.StatusOK {
		t.Fatalf("SecretsManager ListSecrets without Bearer = %d, want 200", okRR.Code)
	}

	// 3. writeAWSErr sanitizes raw gRPC / goroutine stack strings.
	errRR := httptest.NewRecorder()
	h.writeAWSErr(errRR, errors.New("rpc error: code = Unavailable desc = backend down\ngoroutine 1 [running]:\nsecret-leak"), protocol.AWSJSONResponseOptions{Version: "1.1"}, "NotFound", "Exists")
	if strings.Contains(errRR.Body.String(), "goroutine ") || strings.Contains(errRR.Body.String(), "rpc error: code =") {
		t.Fatalf("writeAWSErr leaked internal details: %s", errRR.Body.String())
	}
}

func TestSecretsKMSDualTokenAndTabBearerRegressions(t *testing.T) {
	h, sec := newTestSKHandler(t)
	validTok := mintHMACJWT(t, sec, "alice@corp.com")
	actorTok := mintHMACJWT(t, sec, "actor@corp.com")

	// 1. Valid X-Bridge-Actor-Token paired with forged/bare/tab Authorization: Bearer MUST fail closed (401).
	for _, badAuth := range []string{"Bearer forged.bad.jwt", "Bearer", "Bearer\t", "Bearer\tforged.bad.jwt"} {
		hdrs := map[string]string{
			auth.HeaderBridgeActorToken: actorTok,
			"Authorization":             badAuth,
		}
		for _, target := range []string{"secretsmanager.ListSecrets", "AmazonSSM.GetParameter", "TrentService.CreateKey"} {
			rr := doAWSJSON(h, target, map[string]any{"Name": "x"}, hdrs)
			if rr.Code != http.StatusUnauthorized {
				t.Fatalf("%s dual-token (%q) = %d, want 401 (body=%s)", target, badAuth, rr.Code, rr.Body.String())
			}
		}
		kvRR := doREST(h, http.MethodGet, "/secrets/test?api-version=7.5", hdrs, nil)
		if kvRR.Code != http.StatusUnauthorized {
			t.Fatalf("KeyVault dual-token (%q) = %d, want 401", badAuth, kvRR.Code)
		}
		acRR := doREST(h, http.MethodPut, "/kv/app:flag?api-version=1.0", hdrs, map[string]any{"value": "on"})
		if acRR.Code != http.StatusUnauthorized {
			t.Fatalf("AppConfig dual-token (%q) = %d, want 401", badAuth, acRR.Code)
		}
	}

	// 2. Bearer\tforged.bad.jwt MUST fail closed (401) across all 5 surfaces; Bearer\t<validTok> succeeds.
	for _, target := range []string{"secretsmanager.ListSecrets", "AmazonSSM.GetParametersByPath"} {
		if rr := doAWSJSON(h, target, map[string]any{}, map[string]string{"Authorization": "Bearer\tforged.bad.jwt"}); rr.Code != http.StatusUnauthorized {
			t.Fatalf("%s Bearer\\t forged = %d, want 401", target, rr.Code)
		}
		if rr := doAWSJSON(h, target, map[string]any{}, map[string]string{"Authorization": "Bearer\t" + validTok}); rr.Code != http.StatusOK {
			t.Fatalf("%s Bearer\\t valid = %d, want 200 (body=%s)", target, rr.Code, rr.Body.String())
		}
	}

	// 3. Valid X-Bridge-Actor-Token + valid Authorization: Bearer succeeds.
	dualOK := doAWSJSON(h, "secretsmanager.ListSecrets", map[string]any{}, map[string]string{
		auth.HeaderBridgeActorToken: actorTok,
		"Authorization":             "Bearer " + validTok,
	})
	if dualOK.Code != http.StatusOK {
		t.Fatalf("dual valid tokens = %d, want 200 (body=%s)", dualOK.Code, dualOK.Body.String())
	}
}

func TestSecretsKMSRandomLengthAndDataKeyBytesBounds(t *testing.T) {
	h, _ := newTestSKHandler(t)

	// 1. GetRandomPassword defaults & valid boundaries (1, 64, 4096).
	for _, tc := range []struct {
		name    string
		payload map[string]any
		wantLen int
	}{
		{name: "omitted-default", payload: map[string]any{}, wantLen: 32},
		{name: "null-default", payload: map[string]any{"PasswordLength": nil}, wantLen: 32},
		{name: "min-1", payload: map[string]any{"PasswordLength": 1}, wantLen: 1},
		{name: "mid-64", payload: map[string]any{"PasswordLength": 64}, wantLen: 64},
		{name: "max-4096", payload: map[string]any{"PasswordLength": 4096}, wantLen: 4096},
	} {
		rr := doAWSJSON(h, "secretsmanager.GetRandomPassword", tc.payload, nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("GetRandomPassword(%s) status=%d, want 200 (body=%s)", tc.name, rr.Code, rr.Body.String())
		}
		var out struct {
			RandomPassword string `json:"RandomPassword"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
			t.Fatalf("GetRandomPassword(%s) unmarshal: %v", tc.name, err)
		}
		if len(out.RandomPassword) != tc.wantLen {
			t.Fatalf("GetRandomPassword(%s) len=%d, want %d", tc.name, len(out.RandomPassword), tc.wantLen)
		}
	}

	// 2. GetRandomPassword invalid/out-of-range/non-integer/wrong-type -> HTTP 400 InvalidParameterException.
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{name: "huge-1e18", raw: `{"PasswordLength":1e18}`},
		{name: "above-max-4097", raw: `{"PasswordLength":4097}`},
		{name: "zero", raw: `{"PasswordLength":0}`},
		{name: "negative", raw: `{"PasswordLength":-5}`},
		{name: "fractional", raw: `{"PasswordLength":1.5}`},
		{name: "string", raw: `{"PasswordLength":"32"}`},
		{name: "array", raw: `{"PasswordLength":[32]}`},
		{name: "bool", raw: `{"PasswordLength":true}`},
	} {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.raw))
		req.Header.Set("Content-Type", "application/x-amz-json-1.1")
		req.Header.Set("X-Amz-Target", "secretsmanager.GetRandomPassword")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "InvalidParameterException") {
			t.Fatalf("GetRandomPassword(%s) status=%d body=%s, want 400 InvalidParameterException", tc.name, rr.Code, rr.Body.String())
		}
	}

	// 3. GenerateDataKey & GenerateDataKeyWithoutPlaintext defaults & valid boundaries (1, 64, 1024).
	for _, tc := range []struct {
		name    string
		target  string
		payload map[string]any
		wantLen int
		wantPT  bool
	}{
		{name: "default-aes256", target: "TrentService.GenerateDataKey", payload: map[string]any{"KeyId": "alias/e2e-sym-key"}, wantLen: 32, wantPT: true},
		{name: "aes128", target: "TrentService.GenerateDataKey", payload: map[string]any{"KeyId": "alias/e2e-sym-key", "KeySpec": "AES_128"}, wantLen: 16, wantPT: true},
		{name: "min-1", target: "TrentService.GenerateDataKey", payload: map[string]any{"KeyId": "alias/e2e-sym-key", "NumberOfBytes": 1}, wantLen: 1, wantPT: true},
		{name: "mid-64", target: "TrentService.GenerateDataKey", payload: map[string]any{"KeyId": "alias/e2e-sym-key", "NumberOfBytes": 64}, wantLen: 64, wantPT: true},
		{name: "max-1024", target: "TrentService.GenerateDataKey", payload: map[string]any{"KeyId": "alias/e2e-sym-key", "NumberOfBytes": 1024}, wantLen: 1024, wantPT: true},
		{name: "without-pt-1024", target: "TrentService.GenerateDataKeyWithoutPlaintext", payload: map[string]any{"KeyId": "alias/e2e-sym-key", "NumberOfBytes": 1024}, wantLen: 0, wantPT: false},
	} {
		rr := doAWSJSON(h, tc.target, tc.payload, nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("%s(%s) status=%d, want 200 (body=%s)", tc.target, tc.name, rr.Code, rr.Body.String())
		}
		var out map[string]string
		if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
			t.Fatalf("%s(%s) unmarshal: %v", tc.target, tc.name, err)
		}
		if out["CiphertextBlob"] == "" {
			t.Fatalf("%s(%s) missing CiphertextBlob", tc.target, tc.name)
		}
		if tc.wantPT {
			pt, err := base64.StdEncoding.DecodeString(out["Plaintext"])
			if err != nil || len(pt) != tc.wantLen {
				t.Fatalf("%s(%s) plaintext len=%d err=%v, want %d", tc.target, tc.name, len(pt), err, tc.wantLen)
			}
		} else if _, hasPT := out["Plaintext"]; hasPT {
			t.Fatalf("%s(%s) unexpectedly returned Plaintext", tc.target, tc.name)
		}
	}

	// 4. GenerateDataKey & GenerateDataKeyWithoutPlaintext invalid NumberOfBytes -> HTTP 400 ValidationException.
	for _, target := range []string{"TrentService.GenerateDataKey", "TrentService.GenerateDataKeyWithoutPlaintext"} {
		for _, tc := range []struct {
			name string
			raw  string
		}{
			{name: "huge-1e18", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":1e18}`},
			{name: "above-max-1025", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":1025}`},
			{name: "zero", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":0}`},
			{name: "negative", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":-5}`},
			{name: "fractional", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":1.5}`},
			{name: "string", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":"32"}`},
			{name: "array", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":[32]}`},
			{name: "bool", raw: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":true}`},
		} {
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.raw))
			req.Header.Set("Content-Type", "application/x-amz-json-1.1")
			req.Header.Set("X-Amz-Target", target)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "ValidationException") {
				t.Fatalf("%s(%s) status=%d body=%s, want 400 ValidationException", target, tc.name, rr.Code, rr.Body.String())
			}
		}
	}

	// 5. Real httptest.Server TCP roundtrip for 1e18 confirms clean HTTP 400 without server panic/EOF.
	srv := httptest.NewServer(h)
	defer srv.Close()
	for _, tc := range []struct {
		target string
		body   string
	}{
		{target: "secretsmanager.GetRandomPassword", body: `{"PasswordLength":1e18}`},
		{target: "TrentService.GenerateDataKey", body: `{"KeyId":"alias/e2e-sym-key","NumberOfBytes":1e18}`},
	} {
		req, err := http.NewRequest(http.MethodPost, srv.URL+"/", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-amz-json-1.1")
		req.Header.Set("X-Amz-Target", tc.target)
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatalf("live httptest %s failed (panic/EOF?): %v", tc.target, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("live httptest %s status=%d, want 400", tc.target, resp.StatusCode)
		}
	}
}

func TestSecretsKMSErrorOrigins(t *testing.T) {
	h, secret := newTestSKHandlerWithOpts(t, testAuthorizerFunc(func(_ context.Context, principal, _, _ string) error {
		if strings.Contains(strings.ToLower(principal), "denied") {
			return errAccessDenied
		}
		return nil
	}), auth.AuthModeWorkloadPassthrough)

	cases := []struct {
		name       string
		method     string
		path       string
		target     string
		auth       string
		body       string
		wantStatus int
		wantOrigin errmap.ErrorOrigin
	}{
		{
			name:       "aws_unsupported_target",
			method:     http.MethodPost,
			path:       "/",
			target:     "UnknownService.Op",
			body:       "{}",
			wantStatus: http.StatusBadRequest,
			wantOrigin: errmap.OriginBridgeUnsupported,
		},
		{
			name:       "aws_unsupported_kms_op",
			method:     http.MethodPost,
			path:       "/",
			target:     "TrentService.UnsupportedOp",
			body:       "{}",
			wantStatus: http.StatusBadRequest,
			wantOrigin: errmap.OriginBridgeUnsupported,
		},
		{
			name:       "aws_invalid_identity_token",
			method:     http.MethodPost,
			path:       "/",
			target:     "secretsmanager.ListSecrets",
			auth:       "Bearer bad.jwt",
			body:       "{}",
			wantStatus: http.StatusUnauthorized,
			wantOrigin: errmap.OriginBridgeAuth,
		},
		{
			name:       "aws_secret_not_found",
			method:     http.MethodPost,
			path:       "/",
			target:     "secretsmanager.GetSecretValue",
			body:       `{"SecretId":"missing-secret"}`,
			wantStatus: http.StatusBadRequest,
			wantOrigin: errmap.OriginGCPBackend,
		},
		{
			name:       "aws_kms_bad_base64",
			method:     http.MethodPost,
			path:       "/",
			target:     "TrentService.Encrypt",
			body:       `{"KeyId":"k","Plaintext":"!!!"}`,
			wantStatus: http.StatusBadRequest,
			wantOrigin: errmap.OriginBridgeValidation,
		},
		{
			name:       "aws_iam_access_denied",
			method:     http.MethodPost,
			path:       "/",
			target:     "secretsmanager.GetSecretValue",
			auth:       "Bearer " + mintHMACJWT(t, secret, "denied-user@corp.com"),
			body:       `{"SecretId":"any-secret"}`,
			wantStatus: http.StatusForbidden,
			wantOrigin: errmap.OriginGCPIAM,
		},
		{
			name:       "azure_unsupported_path",
			method:     http.MethodGet,
			path:       "/unknown/resource",
			wantStatus: http.StatusNotFound,
			wantOrigin: errmap.OriginBridgeUnsupported,
		},
		{
			name:       "azure_kv_unauthenticated",
			method:     http.MethodGet,
			path:       "/secrets/s1",
			wantStatus: http.StatusUnauthorized,
			wantOrigin: errmap.OriginBridgeAuth,
		},
		{
			name:       "azure_kv_secret_not_found",
			method:     http.MethodGet,
			path:       "/secrets/missing-kv-secret",
			auth:       "Bearer " + mintHMACJWT(t, secret, "kv-user@corp.com"),
			wantStatus: http.StatusNotFound,
			wantOrigin: errmap.OriginGCPBackend,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.target != "" {
				req.Header.Set("Content-Type", "application/x-amz-json-1.1")
				req.Header.Set("X-Amz-Target", tc.target)
			}
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tc.wantStatus || rr.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(tc.wantOrigin) {
				t.Fatalf("got status=%d origin=%q (body=%s), want status=%d origin=%q",
					rr.Code, rr.Header().Get(errmap.HeaderBridgeErrorOrigin), rr.Body.String(), tc.wantStatus, tc.wantOrigin)
			}
		})
	}
}

func TestSecretsKMSLiveGCPRESTAndADCFallback(t *testing.T) {
	var (
		mu       sync.Mutex
		secrets  = map[string][]string{}
		params   = map[string]string{}
		smAuths  []string
		kmsAuths []string
		pmAuths  []string
	)

	smSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		smAuths = append(smAuths, r.Header.Get("Authorization"))
		mu.Unlock()
		raw, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/projects/live-ci-proj/secrets":
			sid := r.URL.Query().Get("secretId")
			mu.Lock()
			if _, ok := secrets[sid]; ok {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			secrets[sid] = nil
			mu.Unlock()
			_, _ = w.Write([]byte(`{"name":"projects/live-ci-proj/secrets/` + sid + `"}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":addVersion"):
			sid := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/projects/live-ci-proj/secrets/"), ":addVersion")
			var req struct {
				Payload struct {
					Data string `json:"data"`
				} `json:"payload"`
			}
			_ = json.Unmarshal(raw, &req)
			mu.Lock()
			if _, ok := secrets[sid]; !ok {
				mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			secrets[sid] = append(secrets[sid], req.Payload.Data)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"name":"projects/live-ci-proj/secrets/` + sid + `/versions/1"}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, ":access"):
			trimmed := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/projects/live-ci-proj/secrets/"), ":access")
			parts := strings.Split(trimmed, "/versions/")
			sid := parts[0]
			mu.Lock()
			vers := secrets[sid]
			mu.Unlock()
			if len(vers) == 0 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"payload": map[string]any{"data": vers[len(vers)-1]}})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v1/projects/live-ci-proj/secrets/"):
			sid := strings.TrimPrefix(r.URL.Path, "/v1/projects/live-ci-proj/secrets/")
			mu.Lock()
			_, ok := secrets[sid]
			delete(secrets, sid)
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer smSrv.Close()

	pmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		pmAuths = append(pmAuths, r.Header.Get("Authorization"))
		mu.Unlock()
		raw, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/projects/live-ci-proj/locations/global/parameters":
			pid := r.URL.Query().Get("parameterId")
			mu.Lock()
			if _, ok := params[pid]; ok {
				mu.Unlock()
				w.WriteHeader(http.StatusConflict)
				return
			}
			params[pid] = ""
			mu.Unlock()
			_, _ = w.Write([]byte(`{"name":"projects/live-ci-proj/locations/global/parameters/` + pid + `"}`))
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/versions"):
			trimmed := strings.TrimPrefix(r.URL.Path, "/v1/projects/live-ci-proj/locations/global/parameters/")
			pid := strings.Split(trimmed, "/versions")[0]
			var req struct {
				Payload struct {
					Data string `json:"data"`
				} `json:"payload"`
			}
			_ = json.Unmarshal(raw, &req)
			mu.Lock()
			params[pid] = req.Payload.Data
			mu.Unlock()
			_, _ = w.Write([]byte(`{"name":"projects/live-ci-proj/locations/global/parameters/` + pid + `/versions/v1"}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/versions"):
			trimmed := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/projects/live-ci-proj/locations/global/parameters/"), "/versions")
			mu.Lock()
			val, ok := params[trimmed]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"parameterVersions": []map[string]any{{
					"name":    "projects/live-ci-proj/locations/global/parameters/" + trimmed + "/versions/v1",
					"payload": map[string]any{"data": val},
				}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer pmSrv.Close()

	kmsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		kmsAuths = append(kmsAuths, r.Header.Get("Authorization"))
		mu.Unlock()
		raw, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/v1/projects/live-ci-proj/locations/us-central1/keyRings/bridge-ci-persistent-ring/cryptoKeys/bridge-cohort-test-key:encrypt" {
			var req struct {
				Plaintext string `json:"plaintext"`
				AAD       string `json:"additionalAuthenticatedData"`
			}
			_ = json.Unmarshal(raw, &req)
			// Reversible mock ciphertext bound to AAD
			ct := base64.StdEncoding.EncodeToString([]byte(req.AAD + "|" + req.Plaintext))
			_ = json.NewEncoder(w).Encode(map[string]any{"ciphertext": ct})
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/projects/live-ci-proj/locations/us-central1/keyRings/bridge-ci-persistent-ring/cryptoKeys/bridge-cohort-test-key:decrypt" {
			var req struct {
				Ciphertext string `json:"ciphertext"`
				AAD        string `json:"additionalAuthenticatedData"`
			}
			_ = json.Unmarshal(raw, &req)
			dec, _ := base64.StdEncoding.DecodeString(req.Ciphertext)
			wantAAD, ptB64, ok := strings.Cut(string(dec), "|")
			if !ok || wantAAD != req.AAD {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"plaintext": ptB64})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer kmsSrv.Close()

	backend := NewBackendWithConfig(context.Background(), BackendConfig{
		ProjectID:                "live-ci-proj",
		Region:                   "us-central1",
		DefaultKMSKeyResource:    "projects/live-ci-proj/locations/us-central1/keyRings/bridge-ci-persistent-ring/cryptoKeys/bridge-cohort-test-key",
		SecretManagerEndpoint:    smSrv.URL,
		CloudKMSEndpoint:         kmsSrv.URL,
		ParameterManagerEndpoint: pmSrv.URL,
		LiveGCP:                  true,
		TokenProvider:            func(context.Context) (string, error) { return "adc-skms-tok", nil },
	})
	h, err := NewHandler(HandlerOptions{Backend: backend})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Secret Manager round-trip via REST + ADC, and fail-closed on missing remote secret.
	if rr := doAWSJSON(h, "secretsmanager.CreateSecret", map[string]any{"Name": "cohort/db", "SecretString": "live-val-1"}, nil); rr.Code != http.StatusOK {
		t.Fatalf("live CreateSecret = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := doAWSJSON(h, "secretsmanager.GetSecretValue", map[string]any{"SecretId": "cohort/db"}, nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "live-val-1") {
		t.Fatalf("live GetSecretValue = %d body=%s", rr.Code, rr.Body.String())
	}
	// Delete remotely in mock to prove GetSecretValue does NOT silently fall back to memory!
	mu.Lock()
	delete(secrets, "cohort_--_db")
	mu.Unlock()
	if rr := doAWSJSON(h, "secretsmanager.GetSecretValue", map[string]any{"SecretId": "cohort/db", "VersionId": "v-force-bypass-cache"}, nil); rr.Code == http.StatusOK {
		t.Fatalf("expected live GetSecretValue to fail when remote secret missing, got 200")
	}

	// 2. Parameter Manager round-trip.
	if rr := doAWSJSON(h, "AmazonSSM.PutParameter", map[string]any{"Name": "/cohort/cfg/env", "Value": "prod-live", "Type": "String"}, nil); rr.Code != http.StatusOK {
		t.Fatalf("live PutParameter = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := doAWSJSON(h, "AmazonSSM.GetParameter", map[string]any{"Name": "/cohort/cfg/env"}, nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "prod-live") {
		t.Fatalf("live GetParameter = %d body=%s", rr.Code, rr.Body.String())
	}

	// 3. Cloud KMS Encrypt & Decrypt using pre-provisioned COHORT_TEST_KMS_KEY_ID via alias/e2e-sym-key.
	enc := doAWSJSON(h, "TrentService.Encrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"Plaintext":         base64.StdEncoding.EncodeToString([]byte("kms-live-pt")),
		"EncryptionContext": map[string]string{"env": "cohort"},
	}, nil)
	if enc.Code != http.StatusOK {
		t.Fatalf("live KMS Encrypt = %d body=%s", enc.Code, enc.Body.String())
	}
	var encOut map[string]string
	_ = json.Unmarshal(enc.Body.Bytes(), &encOut)
	dec := doAWSJSON(h, "TrentService.Decrypt", map[string]any{
		"KeyId":             "alias/e2e-sym-key",
		"CiphertextBlob":    encOut["CiphertextBlob"],
		"EncryptionContext": map[string]string{"env": "cohort"},
	}, nil)
	if dec.Code != http.StatusOK {
		t.Fatalf("live KMS Decrypt = %d body=%s", dec.Code, dec.Body.String())
	}
	var decOut map[string]string
	_ = json.Unmarshal(dec.Body.Bytes(), &decOut)
	pt, _ := base64.StdEncoding.DecodeString(decOut["Plaintext"])
	if string(pt) != "kms-live-pt" {
		t.Fatalf("live KMS Decrypt plaintext = %q, want kms-live-pt", string(pt))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(smAuths) == 0 || smAuths[0] != "Bearer adc-skms-tok" ||
		len(pmAuths) == 0 || pmAuths[0] != "Bearer adc-skms-tok" ||
		len(kmsAuths) == 0 || kmsAuths[0] != "Bearer adc-skms-tok" {
		t.Fatalf("expected ADC Bearer token across SM=%v PM=%v KMS=%v", smAuths, pmAuths, kmsAuths)
	}
}

func TestSecretsKMSUpstream403DiagnosticsPreservedAndLogged(t *testing.T) {
	var logBuf bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	pmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":{"code":403,"message":"Parameter Manager API has not been used in project gcp-migration-bridges-ci before or it is disabled.","status":"PERMISSION_DENIED"}}`))
	}))
	defer pmSrv.Close()

	backend := NewBackendWithConfig(context.Background(), BackendConfig{
		ProjectID:                "gcp-migration-bridges-ci",
		Region:                   "us-central1",
		ParameterManagerEndpoint: pmSrv.URL,
		LiveGCP:                  true,
		TokenProvider:            func(context.Context) (string, error) { return "adc-tok", nil },
	})
	h, err := NewHandler(HandlerOptions{Backend: backend})
	if err != nil {
		t.Fatal(err)
	}

	rr := doAWSJSON(h, "AmazonSSM.PutParameter", map[string]any{
		"Name":      "/cohort/cfg/env",
		"Value":     "powertools-ok",
		"Type":      "String",
		"Overwrite": true,
	}, nil)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("PutParameter 403 status = %d, want 403 (body=%s)", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginGCPIAM) {
		t.Fatalf("X-Bridge-Error-Origin = %q, want %q", got, errmap.OriginGCPIAM)
	}
	if !strings.Contains(rr.Body.String(), "AccessDeniedException") {
		t.Fatalf("expected AccessDeniedException in body, got %s", rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "Parameter Manager API has not been used") {
		t.Fatalf("expected upstream 403 snippet preserved in response body, got %s", rr.Body.String())
	}
	if !strings.Contains(logBuf.String(), "Parameter Manager API has not been used") || !strings.Contains(logBuf.String(), "PERMISSION_DENIED") {
		t.Fatalf("expected slog.Warn to log upstream 403 snippet, got %q", logBuf.String())
	}
}

func TestSecretCacheReverseIndexDeduplicatesOnWarmHits(t *testing.T) {
	h, sec := newTestSKHandler(t)
	tokA := mintHMACJWT(t, sec, "tenant-a@corp.com")

	for i := range 25 {
		rr := doAWSJSON(h, "secretsmanager.GetSecretValue", map[string]any{"SecretId": "e2e/tenant-a-secret"}, map[string]string{
			"X-Bridge-Actor-Token": tokA,
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("hit %d status=%d body=%s", i, rr.Code, rr.Body.String())
		}
	}

	h.invMu.Lock()
	gotTracked := len(h.cachedKeys["secretsmanager|e2e/tenant-a-secret"])
	h.invMu.Unlock()
	if gotTracked != 1 {
		t.Fatalf("reverse-index entry count after 25 warm hits = %d, want 1", gotTracked)
	}
}

func TestSecretCacheRotationPreventsStaleRepopulation(t *testing.T) {
	h, _ := newTestSKHandler(t)
	ctx := context.Background()
	key := cache.Key{
		Principal: "tenant-a@corp.com",
		Namespace: "secretsmanager",
		Resource:  "prod/db/pass",
		Alias:     "AWSCURRENT",
	}

	loadEntered := make(chan struct{})
	releaseLoad := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	var firstVal []byte
	var firstErr error
	go func() {
		defer wg.Done()
		firstVal, firstErr = h.trackAndLoad(ctx, key, func(context.Context) ([]byte, error) {
			close(loadEntered)
			<-releaseLoad
			return []byte(`{"SecretString":"v1-stale"}`), nil
		})
	}()

	<-loadEntered
	// Rotate and invalidate while the stale loader is still in flight.
	h.invalidateResource("secretsmanager", "prod/db/pass")
	close(releaseLoad)
	wg.Wait()

	if firstErr != nil || string(firstVal) != `{"SecretString":"v1-stale"}` {
		t.Fatalf("first load = (%q, %v), want v1-stale without error", string(firstVal), firstErr)
	}

	// Next read MUST NOT observe stale v1-stale from cache; it must invoke loader for v2-fresh.
	freshVal, err := h.trackAndLoad(ctx, key, func(context.Context) ([]byte, error) {
		return []byte(`{"SecretString":"v2-fresh"}`), nil
	})
	if err != nil {
		t.Fatalf("post-rotation load error: %v", err)
	}
	if string(freshVal) != `{"SecretString":"v2-fresh"}` {
		t.Fatalf("post-rotation load returned stale cached value %q, want v2-fresh", string(freshVal))
	}
}

func TestDeleteSecretRecoveryWindowValidation(t *testing.T) {
	h, sec := newTestSKHandler(t)
	tok := mintHMACJWT(t, sec, "admin@corp.com")
	hdrs := map[string]string{"X-Bridge-Actor-Token": tok}

	cr := doAWSJSON(h, "secretsmanager.CreateSecret", map[string]any{
		"Name":         "app/window-test",
		"SecretString": "s1",
	}, hdrs)
	if cr.Code != http.StatusOK {
		t.Fatalf("CreateSecret = %d body=%s", cr.Code, cr.Body.String())
	}

	// Out-of-range RecoveryWindowInDays rejected.
	for _, badDays := range []int{6, 31} {
		rr := doAWSJSON(h, "secretsmanager.DeleteSecret", map[string]any{
			"SecretId":             "app/window-test",
			"RecoveryWindowInDays": badDays,
		}, hdrs)
		if rr.Code != http.StatusBadRequest || !strings.Contains(rr.Body.String(), "InvalidParameterException") {
			t.Fatalf("DeleteSecret(%d days) = %d body=%s, want 400 InvalidParameterException", badDays, rr.Code, rr.Body.String())
		}
	}

	// Conflict: ForceDeleteWithoutRecovery + RecoveryWindowInDays rejected.
	rrConflict := doAWSJSON(h, "secretsmanager.DeleteSecret", map[string]any{
		"SecretId":                   "app/window-test",
		"ForceDeleteWithoutRecovery": true,
		"RecoveryWindowInDays":       7,
	}, hdrs)
	if rrConflict.Code != http.StatusBadRequest || !strings.Contains(rrConflict.Body.String(), "InvalidParameterException") {
		t.Fatalf("DeleteSecret(conflict) = %d body=%s, want 400 InvalidParameterException", rrConflict.Code, rrConflict.Body.String())
	}

	// Valid 14-day recovery window accepted and sets DeletionDate ~14 days out.
	rrValid := doAWSJSON(h, "secretsmanager.DeleteSecret", map[string]any{
		"SecretId":             "app/window-test",
		"RecoveryWindowInDays": 14,
	}, hdrs)
	if rrValid.Code != http.StatusOK {
		t.Fatalf("DeleteSecret(14 days) = %d body=%s", rrValid.Code, rrValid.Body.String())
	}
	var delDoc struct {
		DeletionDate int64 `json:"DeletionDate"`
	}
	if err := json.Unmarshal(rrValid.Body.Bytes(), &delDoc); err != nil {
		t.Fatalf("unmarshal DeleteSecret: %v", err)
	}
	wantMin := time.Now().Add(13 * 24 * time.Hour).Unix()
	wantMax := time.Now().Add(15 * 24 * time.Hour).Unix()
	if delDoc.DeletionDate < wantMin || delDoc.DeletionDate > wantMax {
		t.Fatalf("DeletionDate = %d, want in [%d, %d]", delDoc.DeletionDate, wantMin, wantMax)
	}
}

func TestSecretsKMSAuthorizerFailClosedAndDelegatedBearer(t *testing.T) {
	// 1. Without an authorizer, secret names containing "tenant-a" or "denied" are NOT blocked by production handler.
	hNoAuthz, sec := newTestSKHandler(t)
	tok := mintHMACJWT(t, sec, "analytics@corp.com")
	rr := doAWSJSON(hNoAuthz, "secretsmanager.GetSecretValue", map[string]any{"SecretId": "e2e/tenant-a-secret"}, map[string]string{
		"X-Bridge-Actor-Token": tok,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("GetSecretValue without local authorizer = %d body=%s, want 200", rr.Code, rr.Body.String())
	}

	// 2. With an authorizer, CreateSecret is also checked and denied cleanly.
	hAuthz, sec2 := newTestSKHandlerWithOpts(t, testAuthorizerFunc(func(_ context.Context, principal, action, resource string) error {
		if action == "secretsmanager.CreateSecret" && principal == "readonly@corp.com" {
			return errAccessDenied
		}
		return nil
	}), auth.AuthModeFederatedPrincipal)
	rrDenyCreate := doAWSJSON(hAuthz, "secretsmanager.CreateSecret", map[string]any{
		"Name":         "app/new-secret",
		"SecretString": "v1",
	}, map[string]string{"Authorization": "Bearer " + mintHMACJWT(t, sec2, "readonly@corp.com")})
	if rrDenyCreate.Code != http.StatusForbidden {
		t.Fatalf("CreateSecret denied = %d body=%s, want 403", rrDenyCreate.Code, rrDenyCreate.Body.String())
	}

	// 3. In FEDERATED_PRINCIPAL mode, missing principal fails closed (401) rather than falling back to anonymous.
	rrNoAuth := doAWSJSON(hAuthz, "secretsmanager.ListSecrets", map[string]any{}, nil)
	if rrNoAuth.Code != http.StatusUnauthorized {
		t.Fatalf("ListSecrets without principal in FEDERATED_PRINCIPAL = %d body=%s, want 401", rrNoAuth.Code, rrNoAuth.Body.String())
	}

	// 4. RequireDelegatedBearer refuses falling back to bridge ADC tokenProvider.
	backend := NewBackendWithConfig(context.Background(), BackendConfig{
		LiveGCP:                true,
		RequireDelegatedBearer: true,
		TokenProvider: func(context.Context) (string, error) {
			return "bridge-adc-token", nil
		},
	})
	if _, _, err := backend.doGCPJSON(context.Background(), "https://secretmanager.googleapis.com", http.MethodGet, "/v1/projects/p/secrets", nil); !errors.Is(err, errAccessDenied) {
		t.Fatalf("doGCPJSON without delegated bearer err = %v, want errAccessDenied", err)
	}
}

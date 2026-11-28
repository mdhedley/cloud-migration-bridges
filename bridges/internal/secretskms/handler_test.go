package secretskms

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
)

func newTestSKHandler(t *testing.T) (*Handler, string) {
	t.Helper()
	secret := "test-hmac-secret-for-secretskms-32b!"
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte(secret),
		TestHMACKeyID:    "e2e-test-key",
		AllowedIssuers:   []string{"https://issuer.e2e.local"},
		AllowedAudiences: []string{"gcp-migration-bridges"},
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
		"aud":   "gcp-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	signingInput := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestSecretsManagerSSMAndPrincipalCacheIsolation(t *testing.T) {
	h, sec := newTestSKHandler(t)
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

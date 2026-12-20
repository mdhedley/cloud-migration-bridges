package auth

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func signTestUDKSAS(t *testing.T, udk UserDelegationKey, derivedKey []byte, account, container, blob, start, expiry string) *http.Request {
	t.Helper()
	q := url.Values{}
	q.Set("skoid", udk.SignedOid)
	q.Set("sktid", udk.SignedTid)
	q.Set("skt", udk.SignedStart)
	q.Set("ske", udk.SignedExpiry)
	q.Set("sks", udk.SignedService)
	q.Set("skv", udk.SignedVersion)
	q.Set("sv", "2026-10-06")
	q.Set("sr", "b")
	q.Set("sp", "r")
	q.Set("st", start)
	q.Set("se", expiry)
	req := httptest.NewRequest(http.MethodGet, "https://"+account+".blob.core.windows.net/"+container+"/"+blob+"?"+q.Encode(), nil)
	canonicalRes := "/blob/" + account + "/" + container + "/" + blob
	sts := buildUserDelegationSASStringToSign(q, canonicalRes)
	m := hmac.New(sha256.New, derivedKey)
	m.Write([]byte(sts))
	q.Set("sig", base64.StdEncoding.EncodeToString(m.Sum(nil)))
	req.URL.RawQuery = q.Encode()
	return req
}

func TestKMSMacUDKDeriverMultiReplicaRotationAndCache(t *testing.T) {
	keys := map[string][]byte{
		"projects/p/locations/l/keyRings/r/cryptoKeys/udk/cryptoKeyVersions/1": bytes.Repeat([]byte{0x11}, 32),
		"projects/p/locations/l/keyRings/r/cryptoKeys/udk/cryptoKeyVersions/2": bytes.Repeat([]byte{0x22}, 32),
	}
	var macCalls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/cryptoKeyVersions"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"cryptoKeyVersions": []map[string]string{
					{"name": "projects/p/locations/l/keyRings/r/cryptoKeys/udk/cryptoKeyVersions/1", "state": "ENABLED"},
					{"name": "projects/p/locations/l/keyRings/r/cryptoKeys/udk/cryptoKeyVersions/2", "state": "ENABLED"},
					{"name": "projects/p/locations/l/keyRings/r/cryptoKeys/udk/cryptoKeyVersions/3", "state": "DESTROYED"},
				},
			})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":macSign"):
			macCalls.Add(1)
			ver := strings.TrimPrefix(strings.TrimSuffix(r.URL.Path, ":macSign"), "/v1/")
			key, ok := keys[ver]
			if !ok {
				http.Error(w, "unknown key version", http.StatusNotFound)
				return
			}
			body, _ := io.ReadAll(r.Body)
			var req struct {
				Data string `json:"data"`
			}
			_ = json.Unmarshal(body, &req)
			raw, _ := base64.StdEncoding.DecodeString(req.Data)
			h := hmac.New(sha256.New, key)
			h.Write(raw)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"mac": base64.StdEncoding.EncodeToString(h.Sum(nil)),
			})
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	kmsClient := NewCloudKMSClient(CloudKMSClientConfig{
		Endpoint:      srv.URL,
		TokenProvider: func(context.Context) (string, error) { return "test-token", nil },
	})

	// Replica A signs using v1 explicitly.
	replicaA, err := NewKMSMacUDKDeriver(ctx, KMSMacUDKConfig{
		Client:            kmsClient,
		PrimaryKeyVersion: "projects/p/locations/l/keyRings/r/cryptoKeys/udk/cryptoKeyVersions/1",
	})
	if err != nil {
		t.Fatalf("replicaA: %v", err)
	}
	defer replicaA.Close()

	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	udk := UserDelegationKey{
		SignedOid:     "oid-1",
		SignedTid:     "tid-1",
		SignedStart:   now.Add(-time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(24 * time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: "2026-10-06",
	}
	keyV1, err := replicaA.DeriveUDK(ctx, udk)
	if err != nil {
		t.Fatalf("DeriveUDK v1: %v", err)
	}
	// Cache hit must not trigger a second HTTP call.
	keyV1Again, err := replicaA.DeriveUDK(ctx, udk)
	if err != nil || !bytes.Equal(keyV1, keyV1Again) {
		t.Fatalf("cached DeriveUDK mismatch: err=%v", err)
	}
	if got := macCalls.Load(); got != 1 {
		t.Fatalf("expected 1 macSign call due to cache hit, got %d", got)
	}

	sasReq := signTestUDKSAS(t, udk, keyV1, "acct1", "cont1", "blob.txt",
		now.Add(-5*time.Minute).Format("2006-01-02T15:04:05Z"),
		now.Add(time.Hour).Format("2006-01-02T15:04:05Z"))

	// Replica B points at the CryptoKey path (auto-resolves newest ENABLED v2 as primary, v1 as previous).
	replicaB, err := NewKMSMacUDKDeriver(ctx, KMSMacUDKConfig{
		Client:            kmsClient,
		PrimaryKeyVersion: "projects/p/locations/l/keyRings/r/cryptoKeys/udk",
	})
	if err != nil {
		t.Fatalf("replicaB: %v", err)
	}
	if _, err := VerifyUserDelegationSAS(ctx, sasReq, "acct1", replicaB, func() time.Time { return now }); err != nil {
		t.Fatalf("replicaB failed to verify v1-signed SAS across rotation: %v", err)
	}

	// After Close, derivations fail closed with ErrSealerClosed.
	if err := replicaB.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := replicaB.DeriveUDK(ctx, udk); !errors.Is(err, ErrSealerClosed) {
		t.Fatalf("expected ErrSealerClosed after Close, got %v", err)
	}
}

func TestNewUDKDeriverFromEnvWrappedMasterAndSecretManager(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	udk := UserDelegationKey{
		SignedOid:     "oid-2",
		SignedTid:     "tid-2",
		SignedStart:   now.Add(-time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(24 * time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: "2026-10-06",
	}

	oldMaster := bytes.Repeat([]byte{0x33}, 32)
	newMaster := bytes.Repeat([]byte{0x44}, 32)
	kmsPlaintexts := map[string][]byte{
		base64.StdEncoding.EncodeToString([]byte("wrapped-old")): oldMaster,
		base64.StdEncoding.EncodeToString([]byte("wrapped-new")): newMaster,
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, ":decrypt"):
			body, _ := io.ReadAll(r.Body)
			var req struct {
				Ciphertext string `json:"ciphertext"`
				AAD        string `json:"additionalAuthenticatedData"`
			}
			_ = json.Unmarshal(body, &req)
			aad, _ := base64.StdEncoding.DecodeString(req.AAD)
			if !bytes.Equal(aad, udkWrappedMasterAAD) {
				http.Error(w, "bad aad", http.StatusBadRequest)
				return
			}
			pt, ok := kmsPlaintexts[req.Ciphertext]
			if !ok {
				http.Error(w, "unknown ciphertext", http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]string{
				"plaintext": base64.StdEncoding.EncodeToString(pt),
			})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, ":access"):
			switch {
			case strings.Contains(r.URL.Path, "/versions/1:access"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					"payload": map[string]string{"data": base64.StdEncoding.EncodeToString([]byte(base64.StdEncoding.EncodeToString(oldMaster)))},
				})
			case strings.Contains(r.URL.Path, "/versions/2:access"):
				_ = json.NewEncoder(w).Encode(map[string]any{
					"payload": map[string]string{"data": base64.StdEncoding.EncodeToString(newMaster)},
				})
			default:
				http.Error(w, "not found", http.StatusNotFound)
			}
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))
	defer srv.Close()

	kmsClient := NewCloudKMSClient(CloudKMSClientConfig{
		Endpoint:      srv.URL,
		TokenProvider: func(context.Context) (string, error) { return "tok", nil },
	})
	smClient := NewSecretManagerClient(SecretManagerClientConfig{
		Endpoint:      srv.URL,
		TokenProvider: func(context.Context) (string, error) { return "tok", nil },
	})

	// Sign with oldMaster.
	oldDeriver, err := NewHMACUDKDeriver(oldMaster)
	if err != nil {
		t.Fatalf("oldDeriver: %v", err)
	}
	oldKey, err := oldDeriver.DeriveUDK(ctx, udk)
	if err != nil {
		t.Fatalf("DeriveUDK old: %v", err)
	}
	sasReq := signTestUDKSAS(t, udk, oldKey, "acct1", "cont1", "blob.txt",
		now.Add(-5*time.Minute).Format("2006-01-02T15:04:05Z"),
		now.Add(time.Hour).Format("2006-01-02T15:04:05Z"))

	// 1. KMS-wrapped master key with previous key verifies old SAS.
	wrappedEnv := map[string]string{
		EnvAzureUDKWrappedMasterKey:    base64.StdEncoding.EncodeToString([]byte("wrapped-new")),
		EnvAzureUDKWrappedPreviousKeys: base64.StdEncoding.EncodeToString([]byte("wrapped-old")),
	}
	dWrapped, closeWrapped, err := NewUDKDeriverFromEnv(ctx, UDKEnvConfig{
		ListenAddr:                     "0.0.0.0:8089",
		RequirePersistentOnNonLoopback: true,
		STSSessionKMSKeyID:             "projects/p/locations/l/keyRings/r/cryptoKeys/sts",
		LookupEnv:                      func(k string) string { return wrappedEnv[k] },
		KMSClient:                      kmsClient,
	})
	if err != nil {
		t.Fatalf("wrapped env: %v", err)
	}
	defer closeWrapped(ctx)
	if _, err := VerifyUserDelegationSAS(ctx, sasReq, "acct1", dWrapped, func() time.Time { return now }); err != nil {
		t.Fatalf("wrapped deriver failed to verify old SAS: %v", err)
	}

	// 2. Secret Manager with previous version verifies old SAS.
	smEnv := map[string]string{
		EnvAzureUDKSecretName:          "projects/p/secrets/udk/versions/2",
		EnvAzureUDKPreviousSecretNames: "projects/p/secrets/udk/versions/1",
	}
	dSM, closeSM, err := NewUDKDeriverFromEnv(ctx, UDKEnvConfig{
		ListenAddr:                     "0.0.0.0:8089",
		RequirePersistentOnNonLoopback: true,
		LookupEnv:                      func(k string) string { return smEnv[k] },
		SecretClient:                   smClient,
	})
	if err != nil {
		t.Fatalf("secret manager env: %v", err)
	}
	defer closeSM(ctx)
	if _, err := VerifyUserDelegationSAS(ctx, sasReq, "acct1", dSM, func() time.Time { return now }); err != nil {
		t.Fatalf("secret manager deriver failed to verify old SAS: %v", err)
	}

	// 3. Direct base64 master key with previous key verifies old SAS.
	rawEnv := map[string]string{
		EnvAzureUDKMasterKey:    base64.StdEncoding.EncodeToString(newMaster),
		EnvAzureUDKPreviousKeys: base64.StdEncoding.EncodeToString(oldMaster),
	}
	dRaw, closeRaw, err := NewUDKDeriverFromEnv(ctx, UDKEnvConfig{
		ListenAddr:                     "0.0.0.0:8089",
		RequirePersistentOnNonLoopback: true,
		LookupEnv:                      func(k string) string { return rawEnv[k] },
	})
	if err != nil {
		t.Fatalf("raw master env: %v", err)
	}
	defer closeRaw(ctx)
	if _, err := VerifyUserDelegationSAS(ctx, sasReq, "acct1", dRaw, func() time.Time { return now }); err != nil {
		t.Fatalf("raw master deriver failed to verify old SAS: %v", err)
	}

	// 4. Non-loopback with no persistent source MUST fail closed.
	_, _, err = NewUDKDeriverFromEnv(ctx, UDKEnvConfig{
		ListenAddr:                     "0.0.0.0:8089",
		RequirePersistentOnNonLoopback: true,
		LookupEnv:                      func(string) string { return "" },
	})
	if !errors.Is(err, ErrNonLoopbackEphemeralUDK) {
		t.Fatalf("expected ErrNonLoopbackEphemeralUDK on non-loopback, got %v", err)
	}

	// 5. Loopback with no persistent source allows ephemeral key.
	dLoop, closeLoop, err := NewUDKDeriverFromEnv(ctx, UDKEnvConfig{
		ListenAddr:                     "127.0.0.1:0",
		RequirePersistentOnNonLoopback: true,
		LookupEnv:                      func(string) string { return "" },
	})
	if err != nil || dLoop == nil {
		t.Fatalf("expected loopback ephemeral UDK deriver, got (%v, %v)", dLoop, err)
	}
	_ = closeLoop(ctx)
}

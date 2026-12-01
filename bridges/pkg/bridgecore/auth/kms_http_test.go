package auth_test

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

func TestCloudKMSClientAndCrossBridgeEnvelopeSealer(t *testing.T) {
	// Mock GCE metadata server for ADC token resolution.
	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			http.Error(w, "missing Metadata-Flavor", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "ya29.kms-adc-test-token",
			"expires_in":   3600,
			"token_type":   "Bearer",
		})
	}))
	defer metaSrv.Close()

	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(metaSrv.URL, "http://"))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("MOCKGCP_ENDPOINT", "")

	// Real AES-256-GCM backed mock Cloud KMS REST server verifying Bearer ADC + keyName + AAD.
	const keyName = "projects/test-proj/locations/us-central1/keyRings/ring/cryptoKeys/sts-key"
	masterKey := sha256.Sum256([]byte("mock-cloud-kms-hsm-root-key"))
	var encryptCalls, decryptCalls atomic.Int32

	kmsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ya29.kms-adc-test-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		block, _ := aes.NewCipher(masterKey[:])
		gcm, _ := cipher.NewGCM(block)

		switch r.URL.Path {
		case "/v1/" + keyName + ":encrypt":
			encryptCalls.Add(1)
			var req struct {
				Plaintext                   string `json:"plaintext"`
				AdditionalAuthenticatedData string `json:"additionalAuthenticatedData"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			pt, err := base64.StdEncoding.DecodeString(req.Plaintext)
			if err != nil {
				http.Error(w, "bad pt", http.StatusBadRequest)
				return
			}
			aad, _ := base64.StdEncoding.DecodeString(req.AdditionalAuthenticatedData)
			nonce := make([]byte, gcm.NonceSize())
			_, _ = rand.Read(nonce)
			ct := gcm.Seal(nonce, nonce, pt, aad)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"ciphertext": base64.StdEncoding.EncodeToString(ct),
			})
		case "/v1/" + keyName + ":decrypt":
			decryptCalls.Add(1)
			var req struct {
				Ciphertext                  string `json:"ciphertext"`
				AdditionalAuthenticatedData string `json:"additionalAuthenticatedData"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			ct, err := base64.StdEncoding.DecodeString(req.Ciphertext)
			if err != nil || len(ct) < gcm.NonceSize()+gcm.Overhead() {
				http.Error(w, "bad ct", http.StatusBadRequest)
				return
			}
			aad, _ := base64.StdEncoding.DecodeString(req.AdditionalAuthenticatedData)
			pt, err := gcm.Open(nil, ct[:gcm.NonceSize()], ct[gcm.NonceSize():], aad)
			if err != nil {
				http.Error(w, "decrypt failed", http.StatusBadRequest)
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

	clientA := auth.NewCloudKMSClient(auth.CloudKMSClientConfig{Endpoint: kmsSrv.URL})
	clientB := auth.NewCloudKMSClient(auth.CloudKMSClientConfig{Endpoint: kmsSrv.URL})

	sealerA, err := auth.NewKMSEnvelopeSealer(auth.KMSEnvelopeConfig{Client: clientA, KeyName: keyName})
	if err != nil {
		t.Fatalf("NewKMSEnvelopeSealer A: %v", err)
	}
	defer sealerA.Close()

	sealerB, err := auth.NewKMSEnvelopeSealer(auth.KMSEnvelopeConfig{Client: clientB, KeyName: keyName})
	if err != nil {
		t.Fatalf("NewKMSEnvelopeSealer B: %v", err)
	}
	defer sealerB.Close()

	ctx := context.Background()
	aad := []byte("bridgecore:aws-sts-session:v1")
	sealed, err := sealerA.Seal(ctx, []byte(`{"akid":"ASIA123"}`), aad)
	if err != nil {
		t.Fatalf("sealerA.Seal: %v", err)
	}

	got, err := sealerB.Open(ctx, sealed, aad)
	if err != nil {
		t.Fatalf("sealerB.Open: %v", err)
	}
	if string(got) != `{"akid":"ASIA123"}` {
		t.Fatalf("sealerB.Open = %q, want {\"akid\":\"ASIA123\"}", string(got))
	}
	if _, err := sealerB.Open(ctx, sealed, []byte("wrong-aad")); err == nil {
		t.Fatal("expected wrong AAD to fail decryption")
	}
	if encryptCalls.Load() != 1 || decryptCalls.Load() != 1 {
		t.Fatalf("KMS RPC counts encrypt=%d decrypt=%d, want 1, 1", encryptCalls.Load(), decryptCalls.Load())
	}
}

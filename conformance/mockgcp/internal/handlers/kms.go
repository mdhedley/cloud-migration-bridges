package handlers

import (
	"crypto"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"hash"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

type kmsKeyMaterial struct {
	Name      string
	Purpose   string
	Algorithm string
	AESKey    []byte
	HMACKey   []byte
	ECKey     *ecdsa.PrivateKey
	RSAKey    *rsa.PrivateKey
}

// KMSHandler implements Cloud KMS v1 with real AES-256-GCM AEAD, ECDSA/RSA asymmetric ops, and HMAC.
type KMSHandler struct {
	Stats *state.Stats
	mu    sync.RWMutex
	rings map[string]bool
	keys  map[string]*kmsKeyMaterial
}

// NewKMSHandler initializes a KMSHandler.
func NewKMSHandler(stats *state.Stats) *KMSHandler {
	return &KMSHandler{
		Stats: stats,
		rings: make(map[string]bool),
		keys:  make(map[string]*kmsKeyMaterial),
	}
}

func (h *KMSHandler) Handle(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	basePath, action := splitResourceAction(path)

	switch action {
	case "encrypt":
		if r.Method != http.MethodPost {
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
			return
		}
		h.handleEncrypt(w, r, basePath)
		return
	case "decrypt":
		if r.Method != http.MethodPost {
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
			return
		}
		h.handleDecrypt(w, r, basePath)
		return
	case "asymmetricSign":
		if r.Method != http.MethodPost {
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
			return
		}
		h.handleAsymmetricSign(w, r, basePath)
		return
	case "asymmetricDecrypt":
		if r.Method != http.MethodPost {
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
			return
		}
		h.handleAsymmetricDecrypt(w, r, basePath)
		return
	case "macSign":
		if r.Method != http.MethodPost {
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
			return
		}
		h.handleMacSign(w, r, basePath)
		return
	case "macVerify":
		if r.Method != http.MethodPost {
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
			return
		}
		h.handleMacVerify(w, r, basePath)
		return
	}

	if strings.HasSuffix(basePath, "/publicKey") && r.Method == http.MethodGet {
		keyName := trimVersionSuffix(strings.TrimSuffix(basePath, "/publicKey"))
		mat := h.getOrCreateKey(keyName, "", "")
		h.mu.RLock()
		rsaKey := mat.RSAKey
		ecKey := mat.ECKey
		alg := mat.Algorithm
		h.mu.RUnlock()
		var pubDER []byte
		var err error
		if rsaKey != nil && strings.Contains(alg, "RSA") {
			pubDER, err = x509.MarshalPKIXPublicKey(&rsaKey.PublicKey)
		} else {
			pubDER, err = x509.MarshalPKIXPublicKey(&ecKey.PublicKey)
		}
		if err != nil {
			writeGoogleError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
			return
		}
		pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})
		writeJSON(w, http.StatusOK, map[string]any{
			"pem":             string(pemBytes),
			"algorithm":       alg,
			"pemCrc32c":       crc32cString(pemBytes),
			"name":            keyName + "/cryptoKeyVersions/1",
			"protectionLevel": "SOFTWARE",
		})
		return
	}

	if strings.HasSuffix(basePath, "/keyRings") {
		switch r.Method {
		case http.MethodPost:
			ringID := r.URL.Query().Get("keyRingId")
			if ringID == "" {
				ringID = "default-ring"
			}
			fullName := basePath + "/" + ringID
			h.mu.Lock()
			h.rings[fullName] = true
			h.mu.Unlock()
			writeJSON(w, http.StatusOK, map[string]any{"name": fullName})
			return
		case http.MethodGet:
			h.mu.RLock()
			var list []map[string]any
			prefix := basePath + "/"
			for k := range h.rings {
				if strings.HasPrefix(k, prefix) {
					list = append(list, map[string]any{"name": k})
				}
			}
			h.mu.RUnlock()
			writeJSON(w, http.StatusOK, map[string]any{"keyRings": list})
			return
		}
	}

	if strings.HasSuffix(basePath, "/cryptoKeys") {
		switch r.Method {
		case http.MethodPost:
			keyID := r.URL.Query().Get("cryptoKeyId")
			if keyID == "" {
				writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "cryptoKeyId query parameter required")
				return
			}
			var req struct {
				Purpose         string `json:"purpose"`
				VersionTemplate struct {
					Algorithm string `json:"algorithm"`
				} `json:"versionTemplate"`
			}
			_ = decodeJSONBody(r, &req)
			fullName := basePath + "/" + keyID
			mat := h.getOrCreateKey(fullName, req.Purpose, req.VersionTemplate.Algorithm)
			h.mu.RLock()
			res := kmsKeyResource(mat)
			h.mu.RUnlock()
			writeJSON(w, http.StatusOK, res)
			return
		case http.MethodGet:
			h.mu.RLock()
			var list []map[string]any
			prefix := basePath + "/"
			for k, mat := range h.keys {
				if strings.HasPrefix(k, prefix) {
					list = append(list, kmsKeyResource(mat))
				}
			}
			h.mu.RUnlock()
			writeJSON(w, http.StatusOK, map[string]any{"cryptoKeys": list})
			return
		}
	}

	if strings.Contains(basePath, "/cryptoKeys/") && r.Method == http.MethodGet {
		keyName := trimVersionSuffix(basePath)
		mat := h.getOrCreateKey(keyName, "", "")
		h.mu.RLock()
		res := kmsKeyResource(mat)
		h.mu.RUnlock()
		writeJSON(w, http.StatusOK, res)
		return
	}

	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported KMS path: "+r.URL.Path)
}

func kmsKeyResource(mat *kmsKeyMaterial) map[string]any {
	return map[string]any{
		"name":    mat.Name,
		"purpose": mat.Purpose,
		"primary": map[string]any{
			"name":            mat.Name + "/cryptoKeyVersions/1",
			"state":           "ENABLED",
			"algorithm":       mat.Algorithm,
			"protectionLevel": "SOFTWARE",
		},
		"versionTemplate": map[string]any{
			"algorithm":       mat.Algorithm,
			"protectionLevel": "SOFTWARE",
		},
	}
}

func trimVersionSuffix(p string) string {
	if idx := strings.Index(p, "/cryptoKeyVersions/"); idx >= 0 {
		return p[:idx]
	}
	return p
}

func (h *KMSHandler) getOrCreateKey(keyName, purpose, algorithm string) *kmsKeyMaterial {
	keyName = trimVersionSuffix(keyName)
	h.mu.RLock()
	if existing, ok := h.keys[keyName]; ok {
		h.mu.RUnlock()
		return existing
	}
	h.mu.RUnlock()

	h.mu.Lock()
	defer h.mu.Unlock()
	if existing, ok := h.keys[keyName]; ok {
		return existing
	}

	if purpose == "" {
		purpose = "ENCRYPT_DECRYPT"
	}
	if algorithm == "" {
		switch purpose {
		case "ASYMMETRIC_SIGN":
			algorithm = "EC_SIGN_P256_SHA256"
		case "ASYMMETRIC_DECRYPT":
			algorithm = "RSA_DECRYPT_OAEP_2048_SHA256"
		case "MAC":
			algorithm = "HMAC_SHA256"
		default:
			algorithm = "GOOGLE_SYMMETRIC_ENCRYPTION"
		}
	}

	aesSum := sha256.Sum256([]byte("mockgcp-kms-aes|" + keyName))
	hmacSum := sha256.Sum256([]byte("mockgcp-kms-hmac|" + keyName))
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	var rsaKey *rsa.PrivateKey
	if strings.Contains(algorithm, "RSA") {
		rsaKey, _ = rsa.GenerateKey(rand.Reader, 2048)
	}

	mat := &kmsKeyMaterial{
		Name:      keyName,
		Purpose:   purpose,
		Algorithm: algorithm,
		AESKey:    aesSum[:],
		HMACKey:   hmacSum[:],
		ECKey:     ecKey,
		RSAKey:    rsaKey,
	}
	h.keys[keyName] = mat
	return mat
}

func (h *KMSHandler) handleEncrypt(w http.ResponseWriter, r *http.Request, keyPath string) {
	var req struct {
		Plaintext                   string `json:"plaintext"`
		AdditionalAuthenticatedData string `json:"additionalAuthenticatedData"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON request")
		return
	}
	pt, err := base64.StdEncoding.DecodeString(req.Plaintext)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 plaintext")
		return
	}
	var aad []byte
	if req.AdditionalAuthenticatedData != "" {
		aad, err = base64.StdEncoding.DecodeString(req.AdditionalAuthenticatedData)
		if err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 additionalAuthenticatedData")
			return
		}
	}

	mat := h.getOrCreateKey(keyPath, "ENCRYPT_DECRYPT", "GOOGLE_SYMMETRIC_ENCRYPTION")
	block, err := aes.NewCipher(mat.AESKey)
	if err != nil {
		writeGoogleError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		writeGoogleError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		writeGoogleError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	sealed := gcm.Seal(nonce, nonce, pt, aad)
	h.Stats.KMSEncryptCalls.Add(1)

	writeJSON(w, http.StatusOK, map[string]any{
		"name":                    mat.Name + "/cryptoKeyVersions/1",
		"ciphertext":              base64.StdEncoding.EncodeToString(sealed),
		"ciphertextCrc32c":        crc32cString(sealed),
		"verifiedPlaintextCrc32c": true,
		"verifiedAdditionalAuthenticatedDataCrc32c": true,
		"protectionLevel": "SOFTWARE",
	})
}

func (h *KMSHandler) handleDecrypt(w http.ResponseWriter, r *http.Request, keyPath string) {
	var req struct {
		Ciphertext                  string `json:"ciphertext"`
		AdditionalAuthenticatedData string `json:"additionalAuthenticatedData"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON request")
		return
	}
	ctBytes, err := base64.StdEncoding.DecodeString(req.Ciphertext)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 ciphertext")
		return
	}
	var aad []byte
	if req.AdditionalAuthenticatedData != "" {
		aad, err = base64.StdEncoding.DecodeString(req.AdditionalAuthenticatedData)
		if err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 additionalAuthenticatedData")
			return
		}
	}

	mat := h.getOrCreateKey(keyPath, "ENCRYPT_DECRYPT", "GOOGLE_SYMMETRIC_ENCRYPTION")
	block, err := aes.NewCipher(mat.AESKey)
	if err != nil {
		writeGoogleError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		writeGoogleError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	if len(ctBytes) < gcm.NonceSize()+gcm.Overhead() {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "decryption failed: malformed ciphertext")
		return
	}
	nonce := ctBytes[:gcm.NonceSize()]
	payload := ctBytes[gcm.NonceSize():]
	pt, err := gcm.Open(nil, nonce, payload, aad)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "decryption failed: AEAD authentication mismatch")
		return
	}

	h.Stats.KMSDecryptCalls.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{
		"plaintext":       base64.StdEncoding.EncodeToString(pt),
		"plaintextCrc32c": crc32cString(pt),
		"usedPrimary":     true,
		"protectionLevel": "SOFTWARE",
	})
}

func (h *KMSHandler) handleAsymmetricSign(w http.ResponseWriter, r *http.Request, keyPath string) {
	var req struct {
		Digest struct {
			SHA256 string `json:"sha256"`
			SHA384 string `json:"sha384"`
			SHA512 string `json:"sha512"`
		} `json:"digest"`
		Data string `json:"data"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON request")
		return
	}
	digest, hashAlg, err := resolveDigest(req.Digest.SHA256, req.Digest.SHA384, req.Digest.SHA512, req.Data)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	mat := h.getOrCreateKey(trimVersionSuffix(keyPath), "ASYMMETRIC_SIGN", "EC_SIGN_P256_SHA256")
	h.mu.RLock()
	rsaKey := mat.RSAKey
	ecKey := mat.ECKey
	alg := mat.Algorithm
	keyName := mat.Name
	h.mu.RUnlock()
	var sig []byte
	if rsaKey != nil && strings.Contains(alg, "RSA") {
		if strings.Contains(alg, "PSS") {
			sig, err = rsa.SignPSS(rand.Reader, rsaKey, hashAlg, digest, nil)
		} else {
			sig, err = rsa.SignPKCS1v15(rand.Reader, rsaKey, hashAlg, digest)
		}
	} else {
		sig, err = ecdsa.SignASN1(rand.Reader, ecKey, digest)
	}
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"signature":            base64.StdEncoding.EncodeToString(sig),
		"signatureCrc32c":      crc32cString(sig),
		"verifiedDigestCrc32c": true,
		"name":                 keyName + "/cryptoKeyVersions/1",
		"protectionLevel":      "SOFTWARE",
	})
}

func (h *KMSHandler) ensureRSAKey(keyName string) (*rsa.PrivateKey, error) {
	keyName = trimVersionSuffix(keyName)
	_ = h.getOrCreateKey(keyName, "ASYMMETRIC_DECRYPT", "RSA_DECRYPT_OAEP_2048_SHA256")

	h.mu.RLock()
	mat := h.keys[keyName]
	rsaKey := mat.RSAKey
	h.mu.RUnlock()
	if rsaKey != nil {
		return rsaKey, nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	mat = h.keys[keyName]
	if mat.RSAKey == nil {
		generated, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			return nil, err
		}
		mat.RSAKey = generated
		if mat.Algorithm == "GOOGLE_SYMMETRIC_ENCRYPTION" || mat.Purpose == "ENCRYPT_DECRYPT" {
			mat.Purpose = "ASYMMETRIC_DECRYPT"
			mat.Algorithm = "RSA_DECRYPT_OAEP_2048_SHA256"
		}
	}
	return mat.RSAKey, nil
}

func (h *KMSHandler) handleAsymmetricDecrypt(w http.ResponseWriter, r *http.Request, keyPath string) {
	var req struct {
		Ciphertext string `json:"ciphertext"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON request")
		return
	}
	ct, err := base64.StdEncoding.DecodeString(req.Ciphertext)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 ciphertext")
		return
	}
	rsaKey, err := h.ensureRSAKey(keyPath)
	if err != nil {
		writeGoogleError(w, http.StatusInternalServerError, "INTERNAL", err.Error())
		return
	}
	pt, err := rsa.DecryptOAEP(sha256.New(), rand.Reader, rsaKey, ct, nil)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "asymmetric decryption failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"plaintext":       base64.StdEncoding.EncodeToString(pt),
		"plaintextCrc32c": crc32cString(pt),
		"protectionLevel": "SOFTWARE",
	})
}

func (h *KMSHandler) handleMacSign(w http.ResponseWriter, r *http.Request, keyPath string) {
	var req struct {
		Data string `json:"data"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON request")
		return
	}
	data, err := base64.StdEncoding.DecodeString(req.Data)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 data")
		return
	}
	mat := h.getOrCreateKey(trimVersionSuffix(keyPath), "MAC", "HMAC_SHA256")
	mac := hmac.New(sha256.New, mat.HMACKey)
	_, _ = mac.Write(data)
	tag := mac.Sum(nil)
	writeJSON(w, http.StatusOK, map[string]any{
		"name":            mat.Name + "/cryptoKeyVersions/1",
		"mac":             base64.StdEncoding.EncodeToString(tag),
		"macCrc32c":       crc32cString(tag),
		"protectionLevel": "SOFTWARE",
	})
}

func (h *KMSHandler) handleMacVerify(w http.ResponseWriter, r *http.Request, keyPath string) {
	var req struct {
		Data string `json:"data"`
		Mac  string `json:"mac"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON request")
		return
	}
	data, err := base64.StdEncoding.DecodeString(req.Data)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 data")
		return
	}
	given, err := base64.StdEncoding.DecodeString(req.Mac)
	if err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid base64 mac")
		return
	}
	mat := h.getOrCreateKey(trimVersionSuffix(keyPath), "MAC", "HMAC_SHA256")
	mac := hmac.New(sha256.New, mat.HMACKey)
	_, _ = mac.Write(data)
	expected := mac.Sum(nil)
	writeJSON(w, http.StatusOK, map[string]any{
		"name":            mat.Name + "/cryptoKeyVersions/1",
		"success":         hmac.Equal(given, expected),
		"protectionLevel": "SOFTWARE",
	})
}

func resolveDigest(s256, s384, s512, data string) ([]byte, crypto.Hash, error) {
	if s256 != "" {
		b, err := base64.StdEncoding.DecodeString(s256)
		return b, crypto.SHA256, err
	}
	if s384 != "" {
		b, err := base64.StdEncoding.DecodeString(s384)
		return b, crypto.SHA384, err
	}
	if s512 != "" {
		b, err := base64.StdEncoding.DecodeString(s512)
		return b, crypto.SHA512, err
	}
	if data != "" {
		raw, err := base64.StdEncoding.DecodeString(data)
		if err != nil {
			return nil, 0, err
		}
		var hfn hash.Hash = sha256.New()
		_, _ = hfn.Write(raw)
		return hfn.Sum(nil), crypto.SHA256, nil
	}
	_ = sha512.New()
	return nil, 0, errors.New("digest or data required")
}

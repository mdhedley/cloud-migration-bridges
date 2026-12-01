package auth

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cache"
)

const (
	swTokenPrefix  = "v1.aead.sw."
	kmsTokenPrefix = "v1.aead.kms."
	gcmNonceSize   = 12
	aes256KeySize  = 32
)

// Sealer provides authenticated encryption (AEAD) for stateless bridge tokens
// such as AWS STS X-Amz-Security-Token.
type Sealer interface {
	Seal(ctx context.Context, plaintext, aad []byte) (string, error)
	Open(ctx context.Context, token string, aad []byte) ([]byte, error)
}

// KMSCryptoClient is a minimal Cloud KMS adapter interface implementable with
// cloud.google.com/go/kms or conformance/mockgcp without adding heavy SDK
// dependencies to bridgecore.
type KMSCryptoClient interface {
	Encrypt(ctx context.Context, keyName string, plaintext, aad []byte) (ciphertext []byte, err error)
	Decrypt(ctx context.Context, keyName string, ciphertext, aad []byte) (plaintext []byte, err error)
}

// SoftwareAEADSealer implements AES-256-GCM sealing in software with support
// for multi-key zero-downtime key rotation and explicit zeroization on Close.
// Wire format: "v1.aead.sw.<keyID>.<base64url(nonce12 || ciphertext || tag16)>".
type SoftwareAEADSealer struct {
	mu           sync.RWMutex
	closed       bool
	primaryKeyID string
	keys         map[string][]byte
}

// NewSoftwareAEADSealer constructs a SoftwareAEADSealer with primaryKeyID and
// key map (every key MUST be exactly 32 bytes for AES-256-GCM). If keys is nil,
// a random ephemeral 32-byte key is generated under keyID "ephemeral-v1".
func NewSoftwareAEADSealer(primaryKeyID string, keys map[string][]byte) (*SoftwareAEADSealer, error) {
	cloned := make(map[string][]byte)
	if len(keys) == 0 {
		if primaryKeyID == "" {
			primaryKeyID = "ephemeral-v1"
		}
		k := make([]byte, aes256KeySize)
		if _, err := rand.Read(k); err != nil {
			return nil, fmt.Errorf("auth: generating software AEAD key: %w", err)
		}
		cloned[primaryKeyID] = k
	} else {
		for id, raw := range keys {
			if id == "" || strings.Contains(id, ".") {
				return nil, fmt.Errorf("auth: invalid AEAD key ID %q", id)
			}
			if len(raw) != aes256KeySize {
				return nil, fmt.Errorf("auth: AEAD key %q must be %d bytes, got %d", id, aes256KeySize, len(raw))
			}
			cloned[id] = bytes.Clone(raw)
		}
		if primaryKeyID == "" {
			return nil, errors.New("auth: primaryKeyID is required when keys are provided")
		}
		if _, ok := cloned[primaryKeyID]; !ok {
			return nil, fmt.Errorf("auth: primaryKeyID %q not found in keys", primaryKeyID)
		}
	}
	return &SoftwareAEADSealer{
		primaryKeyID: primaryKeyID,
		keys:         cloned,
	}, nil
}

// Rotate adds a new 32-byte key and promotes it to primary while retaining
// previous keys for decrypting in-flight tokens.
func (s *SoftwareAEADSealer) Rotate(newKeyID string, newKey []byte) error {
	if newKeyID == "" || strings.Contains(newKeyID, ".") {
		return fmt.Errorf("auth: invalid AEAD key ID %q", newKeyID)
	}
	if len(newKey) != aes256KeySize {
		return fmt.Errorf("auth: AEAD key must be %d bytes, got %d", aes256KeySize, len(newKey))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrSealerClosed
	}
	s.keys[newKeyID] = bytes.Clone(newKey)
	s.primaryKeyID = newKeyID
	return nil
}

// Seal encrypts plaintext with AES-256-GCM binding both aad and the active keyID.
func (s *SoftwareAEADSealer) Seal(_ context.Context, plaintext, aad []byte) (string, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return "", ErrSealerClosed
	}
	keyID := s.primaryKeyID
	key := bytes.Clone(s.keys[keyID])
	s.mu.RUnlock()
	defer clear(key)

	combinedAAD := combineKeyAAD(keyID, aad)
	raw, err := aesGCMSeal(key, plaintext, combinedAAD)
	if err != nil {
		return "", err
	}
	return swTokenPrefix + keyID + "." + base64.RawURLEncoding.EncodeToString(raw), nil
}

// Open authenticates and decrypts a token sealed by SoftwareAEADSealer.
func (s *SoftwareAEADSealer) Open(_ context.Context, token string, aad []byte) ([]byte, error) {
	if !strings.HasPrefix(token, swTokenPrefix) {
		return nil, ErrInvalidSealedToken
	}
	rest := token[len(swTokenPrefix):]
	keyID, encoded, ok := strings.Cut(rest, ".")
	if !ok || keyID == "" || encoded == "" {
		return nil, ErrInvalidSealedToken
	}

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrSealerClosed
	}
	rawKey, found := s.keys[keyID]
	if !found {
		s.mu.RUnlock()
		return nil, ErrInvalidSealedToken
	}
	key := bytes.Clone(rawKey)
	s.mu.RUnlock()
	defer clear(key)

	raw, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, ErrInvalidSealedToken
	}
	pt, err := aesGCMOpen(key, raw, combineKeyAAD(keyID, aad))
	if err != nil {
		return nil, ErrInvalidSealedToken
	}
	return pt, nil
}

// Close zeroizes all 32-byte key buffers and prevents further sealing/opening.
func (s *SoftwareAEADSealer) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	for id, k := range s.keys {
		clear(k)
		delete(s.keys, id)
	}
	return nil
}

// KMSSealer delegates Seal and Open directly to Cloud KMS Encrypt/Decrypt.
// Wire format: "v1.aead.kms.<base64url(kmsCiphertext)>".
type KMSSealer struct {
	client  KMSCryptoClient
	keyName string
}

// NewKMSSealer creates a direct Cloud KMS Sealer.
func NewKMSSealer(client KMSCryptoClient, keyName string) (*KMSSealer, error) {
	if client == nil || strings.TrimSpace(keyName) == "" {
		return nil, errors.New("auth: KMSCryptoClient and keyName are required")
	}
	return &KMSSealer{client: client, keyName: strings.TrimSpace(keyName)}, nil
}

// Seal encrypts plaintext via Cloud KMS Encrypt.
func (s *KMSSealer) Seal(ctx context.Context, plaintext, aad []byte) (string, error) {
	ct, err := s.client.Encrypt(ctx, s.keyName, plaintext, aad)
	if err != nil {
		return "", fmt.Errorf("auth: kms encrypt failed: %w", err)
	}
	return kmsTokenPrefix + base64.RawURLEncoding.EncodeToString(ct), nil
}

// Open decrypts token via Cloud KMS Decrypt.
func (s *KMSSealer) Open(ctx context.Context, token string, aad []byte) ([]byte, error) {
	if !strings.HasPrefix(token, kmsTokenPrefix) {
		return nil, ErrInvalidSealedToken
	}
	ct, err := base64.RawURLEncoding.DecodeString(token[len(kmsTokenPrefix):])
	if err != nil || len(ct) == 0 {
		return nil, ErrInvalidSealedToken
	}
	pt, err := s.client.Decrypt(ctx, s.keyName, ct, aad)
	if err != nil {
		return nil, ErrInvalidSealedToken
	}
	return pt, nil
}

// KMSEnvelopeSealer implements high-throughput envelope encryption backed by
// Cloud KMS. A 32-byte DEK is wrapped once via KMS, rotated every
// DEKRotationInterval (default 6h), and cached in memory across replicas so
// SigV4 unsealing executes locally in < 5 µs with zero per-request KMS RPCs.
//
// Wire format: "v1.aead.kms.<base64url(uint16_be(len(wrappedDEK)) || wrappedDEK || nonce12 || ct || tag16)>".
type KMSEnvelopeSealer struct {
	client           KMSCryptoClient
	keyName          string
	rotationInterval time.Duration
	maxCachedDEKs    int
	clock            func() time.Time

	mu          sync.RWMutex
	closed      bool
	activeDEK   []byte
	activeWrap  []byte
	activeUntil time.Time
	dekCache    map[string][]byte // hex(sha256(wrappedDEK)) -> 32B DEK
	unwrapFG    cache.FlightGroup[[]byte]
}

// KMSEnvelopeConfig configures KMSEnvelopeSealer.
type KMSEnvelopeConfig struct {
	Client              KMSCryptoClient
	KeyName             string
	DEKRotationInterval time.Duration // Default: 6h
	MaxCachedDEKs       int           // Default: 64
	Clock               func() time.Time
}

// NewKMSEnvelopeSealer creates a KMSEnvelopeSealer.
func NewKMSEnvelopeSealer(cfg KMSEnvelopeConfig) (*KMSEnvelopeSealer, error) {
	if cfg.Client == nil || strings.TrimSpace(cfg.KeyName) == "" {
		return nil, errors.New("auth: KMSCryptoClient and KeyName are required")
	}
	if cfg.DEKRotationInterval <= 0 {
		cfg.DEKRotationInterval = 6 * time.Hour
	}
	if cfg.MaxCachedDEKs <= 0 {
		cfg.MaxCachedDEKs = 64
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	return &KMSEnvelopeSealer{
		client:           cfg.Client,
		keyName:          strings.TrimSpace(cfg.KeyName),
		rotationInterval: cfg.DEKRotationInterval,
		maxCachedDEKs:    cfg.MaxCachedDEKs,
		clock:            cfg.Clock,
		dekCache:         make(map[string][]byte),
		unwrapFG:         cache.FlightGroup[[]byte]{Timeout: 10 * time.Second},
	}, nil
}

var envelopeDEKAAD = []byte("bridgecore:kms-envelope-dek:v1")

// Seal encrypts plaintext locally using the cached KMS-wrapped DEK.
func (s *KMSEnvelopeSealer) Seal(ctx context.Context, plaintext, aad []byte) (string, error) {
	dek, wrapped, err := s.getOrMintActiveDEK(ctx)
	if err != nil {
		return "", err
	}
	defer clear(dek)

	if len(wrapped) > 0xFFFF {
		return "", errors.New("auth: wrapped DEK exceeds 65535 bytes")
	}

	// Bind wrappedDEK hash + caller aad so tampering wrappedDEK fails GCM authentication.
	combinedAAD := combineEnvelopeAAD(wrapped, aad)
	gcmBlob, err := aesGCMSeal(dek, plaintext, combinedAAD)
	if err != nil {
		return "", err
	}

	wire := make([]byte, 2+len(wrapped)+len(gcmBlob))
	binary.BigEndian.PutUint16(wire[:2], uint16(len(wrapped)))
	copy(wire[2:2+len(wrapped)], wrapped)
	copy(wire[2+len(wrapped):], gcmBlob)
	return kmsTokenPrefix + base64.RawURLEncoding.EncodeToString(wire), nil
}

// Open unwraps (and caches via singleflight) the DEK and decrypts the token locally.
func (s *KMSEnvelopeSealer) Open(ctx context.Context, token string, aad []byte) ([]byte, error) {
	if !strings.HasPrefix(token, kmsTokenPrefix) {
		return nil, ErrInvalidSealedToken
	}
	wire, err := base64.RawURLEncoding.DecodeString(token[len(kmsTokenPrefix):])
	if err != nil || len(wire) < 2+gcmNonceSize+16 {
		return nil, ErrInvalidSealedToken
	}
	wrapLen := int(binary.BigEndian.Uint16(wire[:2]))
	if wrapLen == 0 || len(wire) < 2+wrapLen+gcmNonceSize+16 {
		return nil, ErrInvalidSealedToken
	}
	wrapped := wire[2 : 2+wrapLen]
	gcmBlob := wire[2+wrapLen:]

	dek, err := s.getOrUnwrapDEK(ctx, wrapped)
	if err != nil {
		if errors.Is(err, ErrSealerClosed) {
			return nil, ErrSealerClosed
		}
		return nil, ErrInvalidSealedToken
	}
	defer clear(dek)

	pt, err := aesGCMOpen(dek, gcmBlob, combineEnvelopeAAD(wrapped, aad))
	if err != nil {
		return nil, ErrInvalidSealedToken
	}
	return pt, nil
}

// Close wipes all cached DEKs from memory.
func (s *KMSEnvelopeSealer) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	clear(s.activeDEK)
	s.activeDEK = nil
	s.activeWrap = nil
	for k, v := range s.dekCache {
		clear(v)
		delete(s.dekCache, k)
	}
	return nil
}

func (s *KMSEnvelopeSealer) getOrMintActiveDEK(ctx context.Context) ([]byte, []byte, error) {
	now := s.clock()
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, nil, ErrSealerClosed
	}
	if len(s.activeDEK) == aes256KeySize && now.Before(s.activeUntil) {
		dek := bytes.Clone(s.activeDEK)
		wrap := bytes.Clone(s.activeWrap)
		s.mu.RUnlock()
		return dek, wrap, nil
	}
	s.mu.RUnlock()

	newDEK := make([]byte, aes256KeySize)
	if _, err := rand.Read(newDEK); err != nil {
		return nil, nil, fmt.Errorf("auth: generating DEK: %w", err)
	}
	wrapped, err := s.client.Encrypt(ctx, s.keyName, newDEK, envelopeDEKAAD)
	if err != nil {
		clear(newDEK)
		return nil, nil, fmt.Errorf("auth: KMS wrapping DEK: %w", err)
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		clear(newDEK)
		return nil, nil, ErrSealerClosed
	}
	// Double-check if another goroutine minted a fresh DEK while we called KMS.
	if len(s.activeDEK) == aes256KeySize && s.clock().Before(s.activeUntil) {
		dek := bytes.Clone(s.activeDEK)
		wrap := bytes.Clone(s.activeWrap)
		s.mu.Unlock()
		clear(newDEK)
		return dek, wrap, nil
	}
	clear(s.activeDEK)
	s.activeDEK = bytes.Clone(newDEK)
	s.activeWrap = bytes.Clone(wrapped)
	s.activeUntil = s.clock().Add(s.rotationInterval)
	s.cacheDEKLocked(wrapped, newDEK)
	s.mu.Unlock()

	return newDEK, wrapped, nil
}

func (s *KMSEnvelopeSealer) getOrUnwrapDEK(ctx context.Context, wrapped []byte) ([]byte, error) {
	sum := sha256.Sum256(wrapped)
	cacheKey := hex.EncodeToString(sum[:])

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrSealerClosed
	}
	if dek, ok := s.dekCache[cacheKey]; ok {
		out := bytes.Clone(dek)
		s.mu.RUnlock()
		return out, nil
	}
	s.mu.RUnlock()

	dek, err, _ := s.unwrapFG.Do(ctx, cacheKey, func(uCtx context.Context) ([]byte, error) {
		plain, uerr := s.client.Decrypt(uCtx, s.keyName, wrapped, envelopeDEKAAD)
		if uerr != nil {
			return nil, uerr
		}
		if len(plain) != aes256KeySize {
			clear(plain)
			return nil, ErrInvalidSealedToken
		}
		s.mu.Lock()
		if !s.closed {
			s.cacheDEKLocked(wrapped, plain)
		}
		s.mu.Unlock()
		return plain, nil
	})
	if err != nil {
		return nil, err
	}
	return bytes.Clone(dek), nil
}

func (s *KMSEnvelopeSealer) cacheDEKLocked(wrapped, dek []byte) {
	sum := sha256.Sum256(wrapped)
	k := hex.EncodeToString(sum[:])
	if len(s.dekCache) >= s.maxCachedDEKs {
		// Evict an arbitrary older key (keeping activeWrap if present).
		activeSum := sha256.Sum256(s.activeWrap)
		activeKey := hex.EncodeToString(activeSum[:])
		for existingKey, existingVal := range maps.Clone(s.dekCache) {
			if existingKey == activeKey {
				continue
			}
			clear(existingVal)
			delete(s.dekCache, existingKey)
			break
		}
	}
	s.dekCache[k] = bytes.Clone(dek)
}

func combineKeyAAD(keyID string, aad []byte) []byte {
	out := make([]byte, 0, len(keyID)+1+len(aad))
	out = append(out, keyID...)
	out = append(out, 0)
	out = append(out, aad...)
	return out
}

func combineEnvelopeAAD(wrapped, aad []byte) []byte {
	sum := sha256.Sum256(wrapped)
	out := make([]byte, 0, len(sum)+len(aad))
	out = append(out, sum[:]...)
	out = append(out, aad...)
	return out
}

func aesGCMSeal(key, plaintext, aad []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	ct := gcm.Seal(nonce, nonce, plaintext, aad)
	return ct, nil
}

func aesGCMOpen(key, blob, aad []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	if len(blob) < ns+gcm.Overhead() {
		return nil, ErrInvalidSealedToken
	}
	return gcm.Open(nil, blob[:ns], blob[ns:], aad)
}

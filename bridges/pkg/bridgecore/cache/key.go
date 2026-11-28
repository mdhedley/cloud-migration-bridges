package cache

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strings"
)

// BootKeySize is the default ephemeral HMAC boot key length in bytes (256 bits).
const BootKeySize = 32

// MinBootKeySize is the minimum accepted caller-supplied HMAC boot key length.
const MinBootKeySize = 16

var (
	// ErrCacheClosed is returned when operations are attempted on a closed Cache.
	ErrCacheClosed = errors.New("cache: cache is closed")
	// ErrInvalidKey is returned when Key.Principal or Key.Resource is empty.
	ErrInvalidKey = errors.New("cache: principal and resource must be non-empty")
	// ErrInvalidConfig is returned when Cache configuration fails validation.
	ErrInvalidConfig = errors.New("cache: invalid configuration")
	// ErrNilLoader is returned when GetOrLoad is called with a nil LoaderFunc.
	ErrNilLoader = errors.New("cache: loader function is required")
)

// Key uniquely identifies a cached secret, parameter, public key, or token,
// strictly partitioned by the cryptographically verified principal subject.
type Key struct {
	// Principal is required: the verified principal subject (or explicit
	// workload service account in WORKLOAD_PASSTHROUGH).
	Principal string
	// Namespace is optional (e.g., "secretsmanager", "ssm", "keyvault", "kms-pubkey").
	Namespace string
	// Resource is required (e.g., "prod/payments/stripe-key").
	Resource string
	// Alias is optional (e.g., "AWSCURRENT", "latest", "v3").
	Alias string
}

// Validate checks that k contains non-empty Principal and Resource fields.
func (k Key) Validate() error {
	if strings.TrimSpace(k.Principal) == "" || strings.TrimSpace(k.Resource) == "" {
		return ErrInvalidKey
	}
	return nil
}

// GenerateBootKey returns a cryptographically random 32-byte HMAC boot key.
func GenerateBootKey() ([]byte, error) {
	b := make([]byte, BootKeySize)
	if _, err := rand.Read(b); err != nil {
		return nil, fmt.Errorf("cache: generating boot key: %w", err)
	}
	return b, nil
}

// Zero explicitly overwrites every byte in b with zero.
// Callers should defer cache.Zero(buf) on returned secret buffers after use.
func Zero(b []byte) {
	clear(b)
}

func computePrincipalMAC(bootKey []byte, principal string) [sha256.Size]byte {
	mac := hmac.New(sha256.New, bootKey)
	_, _ = mac.Write([]byte(principal))
	var sum [sha256.Size]byte
	mac.Sum(sum[:0])
	return sum
}

// deriveKey constructs a canonical, collision-free binary key:
//
//	HMAC-SHA256(bootKey, principal) (32B)
//	  || uint32_be(len(ns))       || ns
//	  || uint32_be(len(resource)) || resource
//	  || uint32_be(len(alias))    || alias
func deriveKey(bootKey []byte, k Key) (derived string, principalMAC [sha256.Size]byte) {
	principalMAC = computePrincipalMAC(bootKey, k.Principal)

	totalLen := sha256.Size + 12 + len(k.Namespace) + len(k.Resource) + len(k.Alias)
	buf := make([]byte, 0, totalLen)
	buf = append(buf, principalMAC[:]...)
	buf = appendLengthPrefixed(buf, k.Namespace)
	buf = appendLengthPrefixed(buf, k.Resource)
	buf = appendLengthPrefixed(buf, k.Alias)
	return string(buf), principalMAC
}

func appendLengthPrefixed(dst []byte, s string) []byte {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(s)))
	dst = append(dst, lenBuf[:]...)
	dst = append(dst, s...)
	return dst
}

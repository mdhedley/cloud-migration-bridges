package secretskms

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"unicode/utf16"
)

const (
	doubleUnderscore = "_--_"
	defaultProject   = "default-project"
	defaultKeyRing   = "default-keyring"
)

var (
	arnRandomSuffixRe = regexp.MustCompile(`-[A-Za-z0-9]{6}$`)
	gkmsMagic         = []byte("GKMS\x01")

	errNotFound          = errors.New("not found")
	errAlreadyExists     = errors.New("already exists")
	errInvalidCiphertext = errors.New("invalid ciphertext")
	errInvalidSignature  = errors.New("signature verification failed")
	errAccessDenied      = errors.New("access denied")
	errInvalidRequest    = errors.New("invalid request")
	errIncorrectKey      = errors.New("incorrect key")
	errDisabledKey       = errors.New("key is disabled")
	errInvalidKeyState   = errors.New("invalid key state")
	errInvalidKeyUsage   = errors.New("invalid key usage")
	errLocked            = errors.New("resource locked")
	errPrecondition      = errors.New("precondition failed")
	errNotModified       = errors.New("not modified")
	errInvalidSyncToken  = errors.New("invalid sync token")
)

// NormalizeSecretName translates AWS hierarchical secret IDs or full ARNs
// into GCP Secret Manager IDs using double-underscore `_--_` encoding.
func NormalizeSecretName(raw string) (awsName, gcpID string) {
	s := strings.TrimSpace(raw)
	if strings.HasPrefix(s, "arn:aws:secretsmanager:") {
		if idx := strings.Index(s, ":secret:"); idx >= 0 {
			s = s[idx+len(":secret:"):]
			s = arnRandomSuffixRe.ReplaceAllString(s, "")
		}
	}
	awsName = s
	gcpID = strings.ReplaceAll(strings.TrimPrefix(s, "/"), "/", doubleUnderscore)
	return awsName, gcpID
}

// CanonicalJCS serializes a string map according to RFC 8785 JSON Canonicalization Scheme
// (keys sorted lexicographically by UTF-16 code units, compact JSON, no HTML escaping).
func CanonicalJCS(ctxMap map[string]string) ([]byte, error) {
	if len(ctxMap) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(ctxMap))
	for k := range ctxMap {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a := utf16.Encode([]rune(keys[i]))
		b := utf16.Encode([]rune(keys[j]))
		n := len(a)
		if len(b) < n {
			n = len(b)
		}
		for idx := 0; idx < n; idx++ {
			if a[idx] != b[idx] {
				return a[idx] < b[idx]
			}
		}
		return len(a) < len(b)
	})

	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		kb, err := marshalCompactString(k)
		if err != nil {
			return nil, err
		}
		vb, err := marshalCompactString(ctxMap[k])
		if err != nil {
			return nil, err
		}
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(vb)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func marshalCompactString(s string) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// WrapGKMS wraps raw KMS ciphertext bytes in the 5-byte GKMS\x01 envelope.
func WrapGKMS(keyName string, ct []byte) []byte {
	hdr := fmt.Sprintf("%s%s|", string(gkmsMagic), keyName)
	out := make([]byte, len(hdr)+len(ct))
	copy(out, hdr)
	copy(out[len(hdr):], ct)
	return out
}

// UnwrapGKMS unwraps a GKMS\x01 envelope, returning embedded key name and raw ciphertext.
func UnwrapGKMS(blob []byte) (keyName string, ct []byte, err error) {
	if !bytes.HasPrefix(blob, gkmsMagic) {
		return "", nil, errInvalidCiphertext
	}
	rest := blob[len(gkmsMagic):]
	sep := bytes.IndexByte(rest, '|')
	if sep <= 0 || sep >= len(rest)-1 {
		return "", nil, errInvalidCiphertext
	}
	return string(rest[:sep]), rest[sep+1:], nil
}

func randomARN(service, resourceType, name string) string {
	const alpha = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	var b [6]byte
	_, _ = rand.Read(b[:])
	var sfx strings.Builder
	for _, v := range b {
		sfx.WriteByte(alpha[int(v)%len(alpha)])
	}
	return fmt.Sprintf("arn:aws:%s:us-east-1:000000000000:%s:%s-%s", service, resourceType, name, sfx.String())
}

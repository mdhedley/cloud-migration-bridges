package workflows

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

const (
	maxTaskTokenLen      = 8192
	maxTaskTokenFuture   = 5 * time.Minute
	taskTokenVersion     = 1
)

// TokenPayload holds the decoded execution & callback metadata carried inside a taskToken.
type TokenPayload struct {
	ExecARN     string `json:"execArn"`
	CallbackURL string `json:"callbackUrl,omitempty"`
	CallbackID  string `json:"callbackId,omitempty"`
	IssuedAt    int64  `json:"iat,omitempty"`
	// Sealed is set to true ONLY by TaskTokenCodec.Decode after HMAC verification.
	// It is excluded from JSON so untrusted payloads cannot assert it.
	Sealed bool `json:"-"`
}

type sealedToken struct {
	Version     int    `json:"v"`
	ExecARN     string `json:"execArn"`
	CallbackURL string `json:"callbackUrl,omitempty"`
	CallbackID  string `json:"callbackId,omitempty"`
	IssuedAt    int64  `json:"iat"`
	Signature   string `json:"sig"`
}

// TaskTokenCodec seals and verifies HMAC-SHA256 authenticated taskTokens.
type TaskTokenCodec struct {
	secret []byte
	ttl    time.Duration
	clock  func() time.Time
}

// NewTaskTokenCodec constructs a TaskTokenCodec using secret.
func NewTaskTokenCodec(secret []byte) *TaskTokenCodec {
	return NewTaskTokenCodecWithOptions(secret, DefaultTaskTokenTTL, nil)
}

// NewTaskTokenCodecWithOptions constructs a TaskTokenCodec with explicit TTL and clock.
func NewTaskTokenCodecWithOptions(secret []byte, ttl time.Duration, clock func() time.Time) *TaskTokenCodec {
	cp := make([]byte, len(secret))
	copy(cp, secret)
	if ttl <= 0 {
		ttl = DefaultTaskTokenTTL
	}
	if clock == nil {
		clock = time.Now
	}
	return &TaskTokenCodec{secret: cp, ttl: ttl, clock: clock}
}

// Seal encodes p with an HMAC-SHA256 signature into a base64url taskToken.
func (c *TaskTokenCodec) Seal(p TokenPayload) (string, error) {
	if p.ExecARN == "" {
		return "", invalidTokenErr("taskToken requires executionArn")
	}
	iat := p.IssuedAt
	if iat == 0 {
		iat = c.clock().UTC().Unix()
	}
	st := sealedToken{
		Version:     taskTokenVersion,
		ExecARN:     p.ExecARN,
		CallbackURL: p.CallbackURL,
		CallbackID:  p.CallbackID,
		IssuedAt:    iat,
		Signature:   hex.EncodeToString(c.signBytes(taskTokenVersion, p.ExecARN, p.CallbackURL, p.CallbackID, iat)),
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return "", err
	}
	return base64.URLEncoding.EncodeToString(raw), nil
}

// Decode verifies and decodes an HMAC-sealed JSON taskToken. Unsigned bare-ARN
// tokens are rejected.
func (c *TaskTokenCodec) Decode(rawToken string) (TokenPayload, error) {
	trimmed := strings.TrimSpace(rawToken)
	if trimmed == "" || len(trimmed) > maxTaskTokenLen {
		return TokenPayload{}, invalidTokenErr("Invalid Token: empty or oversized taskToken")
	}

	decoded, err := decodeBase64Flexible(trimmed)
	if err != nil {
		return TokenPayload{}, invalidTokenErr("Invalid Token: malformed base64 taskToken")
	}

	str := strings.TrimSpace(string(decoded))
	if !strings.HasPrefix(str, "{") {
		return TokenPayload{}, invalidTokenErr("Invalid Token: unrecognized taskToken format")
	}

	var st sealedToken
	if err := json.Unmarshal(decoded, &st); err != nil {
		return TokenPayload{}, invalidTokenErr("Invalid Token: malformed token payload")
	}
	if st.Version != taskTokenVersion || strings.TrimSpace(st.ExecARN) == "" {
		return TokenPayload{}, invalidTokenErr("Invalid Token: missing required version or executionArn")
	}
	if len(st.Signature) != sha256.Size*2 || st.Signature != strings.ToLower(st.Signature) {
		return TokenPayload{}, invalidTokenErr("Invalid Token: non-canonical signature format")
	}
	sigBytes, err := hex.DecodeString(st.Signature)
	if err != nil || len(sigBytes) != sha256.Size {
		return TokenPayload{}, invalidTokenErr("Invalid Token: malformed signature")
	}
	if st.IssuedAt <= 0 {
		return TokenPayload{}, invalidTokenErr("Invalid Token: missing or invalid issued-at timestamp")
	}
	now := c.clock().UTC()
	issued := time.Unix(st.IssuedAt, 0).UTC()
	if issued.After(now.Add(maxTaskTokenFuture)) {
		return TokenPayload{}, invalidTokenErr("Invalid Token: issued-at timestamp is in the future")
	}
	if now.Sub(issued) > c.ttl {
		return TokenPayload{}, invalidTokenErr("Invalid Token: taskToken has expired")
	}

	expected := c.signBytes(st.Version, st.ExecARN, st.CallbackURL, st.CallbackID, st.IssuedAt)
	if !hmac.Equal(sigBytes, expected) {
		return TokenPayload{}, invalidTokenErr("Invalid Token: signature verification failed")
	}
	return TokenPayload{
		ExecARN:     st.ExecARN,
		CallbackURL: st.CallbackURL,
		CallbackID:  st.CallbackID,
		IssuedAt:    st.IssuedAt,
		Sealed:      true,
	}, nil
}

func (c *TaskTokenCodec) signBytes(version int, execARN, callbackURL, callbackID string, iat int64) []byte {
	mac := hmac.New(sha256.New, c.secret)
	var u32 [4]byte
	var u64 [8]byte
	binary.BigEndian.PutUint32(u32[:], uint32(version))
	mac.Write(u32[:])
	writeLenPrefixed(mac.Write, execARN)
	writeLenPrefixed(mac.Write, callbackURL)
	writeLenPrefixed(mac.Write, callbackID)
	binary.BigEndian.PutUint64(u64[:], uint64(iat))
	mac.Write(u64[:])
	return mac.Sum(nil)
}

func writeLenPrefixed(write func([]byte) (int, error), s string) {
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(s)))
	_, _ = write(lenBuf[:])
	_, _ = write([]byte(s))
}

func decodeBase64Flexible(s string) ([]byte, error) {
	if out, err := base64.URLEncoding.DecodeString(s); err == nil {
		return out, nil
	}
	if out, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(s, "=")); err == nil {
		return out, nil
	}
	if out, err := base64.StdEncoding.DecodeString(s); err == nil {
		return out, nil
	}
	return base64.RawStdEncoding.DecodeString(strings.TrimRight(s, "="))
}

func invalidTokenErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       "InvalidToken",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "bridge-validation",
		},
	}
}

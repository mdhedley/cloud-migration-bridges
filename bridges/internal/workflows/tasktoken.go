package workflows

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

const maxTaskTokenLen = 8192

// TokenPayload holds the decoded execution & callback metadata carried inside a taskToken.
type TokenPayload struct {
	ExecARN     string `json:"execArn"`
	CallbackURL string `json:"callbackUrl,omitempty"`
	CallbackID  string `json:"callbackId,omitempty"`
	IssuedAt    int64  `json:"iat,omitempty"`
}

type sealedToken struct {
	Version     int    `json:"v"`
	ExecARN     string `json:"execArn"`
	CallbackURL string `json:"callbackUrl,omitempty"`
	CallbackID  string `json:"callbackId,omitempty"`
	IssuedAt    int64  `json:"iat"`
	Signature   string `json:"sig"`
}

// TaskTokenCodec seals and verifies taskTokens while also accepting
// standard padded/unpadded base64url(executionArn) fallback tokens.
type TaskTokenCodec struct {
	secret []byte
}

// NewTaskTokenCodec constructs a TaskTokenCodec using secret.
func NewTaskTokenCodec(secret []byte) *TaskTokenCodec {
	cp := make([]byte, len(secret))
	copy(cp, secret)
	return &TaskTokenCodec{secret: cp}
}

// Seal encodes p with an HMAC-SHA256 signature into a base64url taskToken.
func (c *TaskTokenCodec) Seal(p TokenPayload) (string, error) {
	if p.ExecARN == "" {
		return "", invalidTokenErr("taskToken requires executionArn")
	}
	iat := p.IssuedAt
	if iat == 0 {
		iat = time.Now().UTC().Unix()
	}
	st := sealedToken{
		Version:     1,
		ExecARN:     p.ExecARN,
		CallbackURL: p.CallbackURL,
		CallbackID:  p.CallbackID,
		IssuedAt:    iat,
		Signature:   c.sign(p.ExecARN, p.CallbackURL, p.CallbackID, iat),
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return "", err
	}
	return base64.URLEncoding.EncodeToString(raw), nil
}

// Decode decodes either an HMAC-sealed JSON taskToken or a padded/unpadded
// base64url-encoded Step Functions executionArn.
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
	if strings.HasPrefix(str, "{") {
		var st sealedToken
		if err := json.Unmarshal(decoded, &st); err != nil {
			return TokenPayload{}, invalidTokenErr("Invalid Token: malformed token payload")
		}
		if st.Version != 1 || strings.TrimSpace(st.Signature) == "" || strings.TrimSpace(st.ExecARN) == "" {
			return TokenPayload{}, invalidTokenErr("Invalid Token: missing required signature, version, or executionArn")
		}
		expected := c.sign(st.ExecARN, st.CallbackURL, st.CallbackID, st.IssuedAt)
		if !hmac.Equal([]byte(strings.ToLower(strings.TrimSpace(st.Signature))), []byte(expected)) {
			return TokenPayload{}, invalidTokenErr("Invalid Token: signature verification failed")
		}
		return TokenPayload{
			ExecARN:     st.ExecARN,
			CallbackURL: st.CallbackURL,
			CallbackID:  st.CallbackID,
			IssuedAt:    st.IssuedAt,
		}, nil
	}

	if strings.HasPrefix(str, "arn:aws:states:") && (strings.Contains(str, ":execution:") || strings.Contains(str, ":express:")) {
		return TokenPayload{ExecARN: str}, nil
	}

	return TokenPayload{}, invalidTokenErr("Invalid Token: unrecognized taskToken format")
}

func (c *TaskTokenCodec) sign(execARN, callbackURL, callbackID string, iat int64) string {
	mac := hmac.New(sha256.New, c.secret)
	mac.Write([]byte(execARN))
	mac.Write([]byte{0})
	mac.Write([]byte(callbackURL))
	mac.Write([]byte{0})
	mac.Write([]byte(callbackID))
	mac.Write([]byte{0})
	mac.Write([]byte(formatInt64(iat)))
	return hex.EncodeToString(mac.Sum(nil))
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

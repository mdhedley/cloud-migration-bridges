package awssqssns

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

const ReceiptPrefix = "AQEBv1."

type ReceiptPayload struct {
	SubShortID     string `json:"s"`
	LeaseUUID      string `json:"l"`
	ExpiresEpochMs int64  `json:"e"`
	AckID          string `json:"a"`
}

type ReceiptCodec struct {
	secret []byte
}

func NewReceiptCodec(secret []byte) (*ReceiptCodec, error) {
	if len(secret) == 0 {
		return nil, errors.New("receipt HMAC secret must be non-empty")
	}
	cp := make([]byte, len(secret))
	copy(cp, secret)
	return &ReceiptCodec{secret: cp}, nil
}

func (c *ReceiptCodec) Encode(p ReceiptPayload) string {
	raw, _ := json.Marshal(p)
	b64 := base64.RawURLEncoding.EncodeToString(raw)
	sig := c.sign16Hex(b64)
	return ReceiptPrefix + b64 + "." + sig
}

func (c *ReceiptCodec) Decode(handle, expectedSubShortID string) (ReceiptPayload, error) {
	if !strings.HasPrefix(handle, ReceiptPrefix) {
		return ReceiptPayload{}, &BridgeError{Code: "ReceiptHandleIsInvalid", Message: "ReceiptHandle must begin with AQEBv1.", StatusCode: 400}
	}
	rest := handle[len(ReceiptPrefix):]
	dot := strings.IndexByte(rest, '.')
	if dot <= 0 {
		return ReceiptPayload{}, &BridgeError{Code: "ReceiptHandleIsInvalid", Message: "Malformed ReceiptHandle.", StatusCode: 400}
	}
	b64 := rest[:dot]
	sig := rest[dot+1:]
	if len(sig) != 16 {
		return ReceiptPayload{}, &BridgeError{Code: "ReceiptHandleIsInvalid", Message: "Invalid ReceiptHandle signature length.", StatusCode: 400}
	}
	expected := c.sign16Hex(b64)
	if !hmac.Equal([]byte(sig), []byte(expected)) {
		return ReceiptPayload{}, &BridgeError{Code: "ReceiptHandleIsInvalid", Message: "ReceiptHandle signature mismatch.", StatusCode: 400}
	}
	raw, err := base64.RawURLEncoding.DecodeString(b64)
	if err != nil {
		return ReceiptPayload{}, &BridgeError{Code: "ReceiptHandleIsInvalid", Message: "Corrupt ReceiptHandle payload.", StatusCode: 400}
	}
	var p ReceiptPayload
	if err := json.Unmarshal(raw, &p); err != nil || p.SubShortID == "" || p.AckID == "" {
		return ReceiptPayload{}, &BridgeError{Code: "ReceiptHandleIsInvalid", Message: "Incomplete ReceiptHandle payload.", StatusCode: 400}
	}
	if expectedSubShortID != "" && p.SubShortID != expectedSubShortID {
		return ReceiptPayload{}, &BridgeError{Code: "ReceiptHandleIsInvalid", Message: "ReceiptHandle does not belong to this queue.", StatusCode: 400}
	}
	return p, nil
}

func (c *ReceiptCodec) sign16Hex(b64 string) string {
	mac := hmac.New(sha256.New, c.secret)
	_, _ = mac.Write([]byte(b64))
	return hex.EncodeToString(mac.Sum(nil)[:8])
}

package snscore

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

// ReceiptHandlePrefix is the canonical AWS-style receipt handle prefix emitted by
// both Stage 1 and Stage 2 receipt codecs.
const ReceiptHandlePrefix = "AQEBv1."

// ReceiptPayload is the authenticated stateless payload inside an SQS ReceiptHandle.
type ReceiptPayload struct {
	SubShortID     string `json:"s"`
	LeaseUUID      string `json:"l"`
	ExpiresEpochMs int64  `json:"e"`
	AckID          string `json:"a"`
}

func invalidReceiptQueryErr(msg string) *coretypes.QueryError {
	if msg == "" {
		msg = "The input receipt handle is invalid."
	}
	return coretypes.NewBadRequestError("ReceiptHandleIsInvalid", msg)
}

// PipeReceiptCodec encodes and verifies Stage 1 stateless HMAC-SHA256 ReceiptHandles:
// AQEBv1.<base64url(subShortID|leaseUUID|expiresEpochMs|ackID)>.<16hex>
// where the HMAC covers "AQEBv1.<base64url>".
type PipeReceiptCodec struct {
	key []byte
}

// NewPipeReceiptCodec constructs a PipeReceiptCodec with a copy of key.
func NewPipeReceiptCodec(key []byte) *PipeReceiptCodec {
	cp := make([]byte, len(key))
	copy(cp, key)
	return &PipeReceiptCodec{key: cp}
}

// Encode mints a signed Stage 1 ReceiptHandle for p.
func (c *PipeReceiptCodec) Encode(p ReceiptPayload) string {
	raw := fmt.Sprintf("%s|%s|%d|%s", p.SubShortID, p.LeaseUUID, p.ExpiresEpochMs, p.AckID)
	payloadB64 := base64.RawURLEncoding.EncodeToString([]byte(raw))
	unsigned := ReceiptHandlePrefix + payloadB64
	sig := c.signHex(unsigned)
	return unsigned + "." + sig
}

// Decode verifies handle's prefix, format, constant-time HMAC signature, and
// subscription ownership (expectedSubShortID).
func (c *PipeReceiptCodec) Decode(handle, expectedSubShortID string) (ReceiptPayload, error) {
	if !strings.HasPrefix(handle, ReceiptHandlePrefix) {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	rest := strings.TrimPrefix(handle, ReceiptHandlePrefix)
	dotIdx := strings.LastIndexByte(rest, '.')
	if dotIdx <= 0 || dotIdx >= len(rest)-1 {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	payloadB64 := rest[:dotIdx]
	sigHex := rest[dotIdx+1:]
	if len(sigHex) != 16 {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	gotSig, err := hex.DecodeString(sigHex)
	if err != nil || len(gotSig) != 8 {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}

	unsigned := ReceiptHandlePrefix + payloadB64
	wantSig := c.signRaw(unsigned)
	if !hmac.Equal(gotSig, wantSig) {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}

	decodedBytes, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	parts := strings.SplitN(string(decodedBytes), "|", 4)
	if len(parts) != 4 {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	subShortID, leaseUUID, expStr, ackID := parts[0], parts[1], parts[2], parts[3]
	if subShortID == "" || leaseUUID == "" || ackID == "" {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	if expectedSubShortID != "" && subShortID != expectedSubShortID {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	expMs, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || expMs < 0 {
		return ReceiptPayload{}, invalidReceiptQueryErr("")
	}
	return ReceiptPayload{
		SubShortID:     subShortID,
		LeaseUUID:      leaseUUID,
		ExpiresEpochMs: expMs,
		AckID:          ackID,
	}, nil
}

func (c *PipeReceiptCodec) signRaw(unsigned string) []byte {
	mac := hmac.New(sha256.New, c.key)
	_, _ = mac.Write([]byte(unsigned))
	return mac.Sum(nil)[:8]
}

func (c *PipeReceiptCodec) signHex(unsigned string) string {
	return hex.EncodeToString(c.signRaw(unsigned))
}

// JSONReceiptCodec encodes and verifies Stage 2 stateless HMAC-SHA256 ReceiptHandles:
// AQEBv1.<base64url({"s":...,"l":...,"e":...,"a":...})>.<16hex>
// where the HMAC covers "<base64url>".
type JSONReceiptCodec struct {
	secret []byte
}

// NewJSONReceiptCodec constructs a JSONReceiptCodec, rejecting empty secrets.
func NewJSONReceiptCodec(secret []byte) (*JSONReceiptCodec, error) {
	if len(secret) == 0 {
		return nil, coretypes.NewBadRequestError("InvalidParameterValue", "receipt HMAC secret must be non-empty")
	}
	cp := make([]byte, len(secret))
	copy(cp, secret)
	return &JSONReceiptCodec{secret: cp}, nil
}

// Encode mints a signed Stage 2 ReceiptHandle for p.
func (c *JSONReceiptCodec) Encode(p ReceiptPayload) string {
	raw, _ := json.Marshal(p)
	b64 := base64.RawURLEncoding.EncodeToString(raw)
	sig := c.sign16Hex(b64)
	return ReceiptHandlePrefix + b64 + "." + sig
}

// Decode verifies handle's prefix, format, constant-time HMAC signature, and
// subscription ownership (expectedSubShortID).
func (c *JSONReceiptCodec) Decode(handle, expectedSubShortID string) (ReceiptPayload, error) {
	if !strings.HasPrefix(handle, ReceiptHandlePrefix) {
		return ReceiptPayload{}, invalidReceiptQueryErr("ReceiptHandle must begin with AQEBv1.")
	}
	rest := handle[len(ReceiptHandlePrefix):]
	dot := strings.IndexByte(rest, '.')
	if dot <= 0 {
		return ReceiptPayload{}, invalidReceiptQueryErr("Malformed ReceiptHandle.")
	}
	b64 := rest[:dot]
	sig := rest[dot+1:]
	if len(sig) != 16 {
		return ReceiptPayload{}, invalidReceiptQueryErr("Invalid ReceiptHandle signature length.")
	}
	expected := c.sign16Hex(b64)
	if !hmac.Equal([]byte(sig), []byte(expected)) {
		return ReceiptPayload{}, invalidReceiptQueryErr("ReceiptHandle signature mismatch.")
	}
	raw, err := base64.RawURLEncoding.DecodeString(b64)
	if err != nil {
		return ReceiptPayload{}, invalidReceiptQueryErr("Corrupt ReceiptHandle payload.")
	}
	var p ReceiptPayload
	if err := json.Unmarshal(raw, &p); err != nil || p.SubShortID == "" || p.AckID == "" {
		return ReceiptPayload{}, invalidReceiptQueryErr("Incomplete ReceiptHandle payload.")
	}
	if expectedSubShortID != "" && p.SubShortID != expectedSubShortID {
		return ReceiptPayload{}, invalidReceiptQueryErr("ReceiptHandle does not belong to this queue.")
	}
	return p, nil
}

func (c *JSONReceiptCodec) sign16Hex(b64 string) string {
	mac := hmac.New(sha256.New, c.secret)
	_, _ = mac.Write([]byte(b64))
	return hex.EncodeToString(mac.Sum(nil)[:8])
}

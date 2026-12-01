package sqssns

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

const receiptHandlePrefix = "AQEBv1."

// ReceiptPayload is the authenticated stateless payload inside an SQS ReceiptHandle.
type ReceiptPayload struct {
	SubShortID     string
	LeaseUUID      string
	ExpiresEpochMs int64
	AckID          string
}

// ReceiptCodec encodes and verifies stateless HMAC-SHA256 ReceiptHandles:
// AQEBv1.<base64url(subShortID|leaseUUID|expiresEpochMs|ackID)>.<16hex>
type ReceiptCodec struct {
	key []byte
}

// NewReceiptCodec constructs a ReceiptCodec with a copy of key.
func NewReceiptCodec(key []byte) *ReceiptCodec {
	cp := make([]byte, len(key))
	copy(cp, key)
	return &ReceiptCodec{key: cp}
}

// Encode mints a signed ReceiptHandle for p.
func (c *ReceiptCodec) Encode(p ReceiptPayload) string {
	raw := fmt.Sprintf("%s|%s|%d|%s", p.SubShortID, p.LeaseUUID, p.ExpiresEpochMs, p.AckID)
	payloadB64 := base64.RawURLEncoding.EncodeToString([]byte(raw))
	unsigned := receiptHandlePrefix + payloadB64
	sig := c.signHex(unsigned)
	return unsigned + "." + sig
}

// Decode verifies handle's prefix, format, constant-time HMAC signature, and
// subscription ownership (expectedSubShortID).
func (c *ReceiptCodec) Decode(handle, expectedSubShortID string) (ReceiptPayload, error) {
	if !strings.HasPrefix(handle, receiptHandlePrefix) {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	rest := strings.TrimPrefix(handle, receiptHandlePrefix)
	dotIdx := strings.LastIndexByte(rest, '.')
	if dotIdx <= 0 || dotIdx >= len(rest)-1 {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	payloadB64 := rest[:dotIdx]
	sigHex := rest[dotIdx+1:]
	if len(sigHex) != 16 {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	gotSig, err := hex.DecodeString(sigHex)
	if err != nil || len(gotSig) != 8 {
		return ReceiptPayload{}, invalidReceiptErr()
	}

	unsigned := receiptHandlePrefix + payloadB64
	wantSig := c.signRaw(unsigned)
	if !hmac.Equal(gotSig, wantSig) {
		return ReceiptPayload{}, invalidReceiptErr()
	}

	decodedBytes, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	parts := strings.SplitN(string(decodedBytes), "|", 4)
	if len(parts) != 4 {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	subShortID, leaseUUID, expStr, ackID := parts[0], parts[1], parts[2], parts[3]
	if subShortID == "" || leaseUUID == "" || ackID == "" {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	if expectedSubShortID != "" && subShortID != expectedSubShortID {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	expMs, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || expMs < 0 {
		return ReceiptPayload{}, invalidReceiptErr()
	}
	return ReceiptPayload{
		SubShortID:     subShortID,
		LeaseUUID:      leaseUUID,
		ExpiresEpochMs: expMs,
		AckID:          ackID,
	}, nil
}

func (c *ReceiptCodec) signRaw(unsigned string) []byte {
	mac := hmac.New(sha256.New, c.key)
	_, _ = mac.Write([]byte(unsigned))
	return mac.Sum(nil)[:8]
}

func (c *ReceiptCodec) signHex(unsigned string) string {
	return hex.EncodeToString(c.signRaw(unsigned))
}

func invalidReceiptErr() error {
	return &errmap.DomainError{
		Kind:           errmap.KindLockLost,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "ReceiptHandleIsInvalid",
		QueryErrorCode: "ReceiptHandleIsInvalid;Sender",
		Message:        "The input receipt handle is invalid.",
	}
}

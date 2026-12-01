package sqssns

import (
	"errors"
	"net/http"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"
)

// ReceiptPayload is the authenticated stateless payload inside an SQS ReceiptHandle.
type ReceiptPayload = snscore.ReceiptPayload

// ReceiptCodec encodes and verifies stateless HMAC-SHA256 ReceiptHandles:
// AQEBv1.<base64url(subShortID|leaseUUID|expiresEpochMs|ackID)>.<16hex>
type ReceiptCodec struct {
	inner *snscore.PipeReceiptCodec
}

// NewReceiptCodec constructs a ReceiptCodec with a copy of key.
func NewReceiptCodec(key []byte) *ReceiptCodec {
	return &ReceiptCodec{inner: snscore.NewPipeReceiptCodec(key)}
}

// Encode mints a signed ReceiptHandle for p.
func (c *ReceiptCodec) Encode(p ReceiptPayload) string {
	return c.inner.Encode(p)
}

// Decode verifies handle's prefix, format, constant-time HMAC signature, and
// subscription ownership (expectedSubShortID).
func (c *ReceiptCodec) Decode(handle, expectedSubShortID string) (ReceiptPayload, error) {
	p, err := c.inner.Decode(handle, expectedSubShortID)
	if err != nil {
		var qe *coretypes.QueryError
		if errors.As(err, &qe) {
			return ReceiptPayload{}, invalidReceiptErr()
		}
		return ReceiptPayload{}, invalidReceiptErr()
	}
	return p, nil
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

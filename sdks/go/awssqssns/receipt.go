package awssqssns

import (
	"errors"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"
)

const ReceiptPrefix = snscore.ReceiptHandlePrefix

type ReceiptPayload = snscore.ReceiptPayload

type ReceiptCodec struct {
	inner *snscore.JSONReceiptCodec
}

func NewReceiptCodec(secret []byte) (*ReceiptCodec, error) {
	c, err := snscore.NewJSONReceiptCodec(secret)
	if err != nil {
		return nil, err
	}
	return &ReceiptCodec{inner: c}, nil
}

func (c *ReceiptCodec) Encode(p ReceiptPayload) string {
	return c.inner.Encode(p)
}

func (c *ReceiptCodec) Decode(handle, expectedSubShortID string) (ReceiptPayload, error) {
	p, err := c.inner.Decode(handle, expectedSubShortID)
	if err != nil {
		msg := err.Error()
		var qe *coretypes.QueryError
		if errors.As(err, &qe) && qe.Message != "" {
			msg = qe.Message
		}
		return ReceiptPayload{}, &BridgeError{
			Code:       "ReceiptHandleIsInvalid",
			Message:    msg,
			StatusCode: 400,
			Cause:      err,
		}
	}
	return p, nil
}

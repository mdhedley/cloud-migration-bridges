package azeventgrid

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Error represents a typed Stage 2 Azure Event Grid error mapped from gRPC/GCP errors.
type Error struct {
	Code       string
	StatusCode int
	Message    string
	Err        error
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s (%d): %s: %v", e.Code, e.StatusCode, e.Message, e.Err)
	}
	return fmt.Sprintf("%s (%d): %s", e.Code, e.StatusCode, e.Message)
}

func (e *Error) Unwrap() error { return e.Err }

var (
	ErrValidation       = errors.New("azeventgrid: validation error")
	ErrPayloadTooLarge  = errors.New("azeventgrid: payload too large")
	ErrResourceNotFound = errors.New("azeventgrid: resource not found")
	ErrUnauthorized     = errors.New("azeventgrid: unauthorized")
	ErrForbidden        = errors.New("azeventgrid: forbidden")
	ErrTokenLost        = errors.New("azeventgrid: lock token lost")
	ErrTransient        = errors.New("azeventgrid: transient service error")
)

func validationErr(msg string) error {
	return &Error{Code: "BadRequest", StatusCode: http.StatusBadRequest, Message: msg, Err: ErrValidation}
}

func payloadTooLargeErr(msg string) error {
	return &Error{Code: "PayloadTooLarge", StatusCode: http.StatusRequestEntityTooLarge, Message: msg, Err: ErrPayloadTooLarge}
}

func mapGCPError(err error) error {
	if err == nil {
		return nil
	}
	var egErr *Error
	if errors.As(err, &egErr) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &Error{
			Code:       "ServiceUnavailable",
			StatusCode: http.StatusServiceUnavailable,
			Message:    err.Error(),
			Err:        ErrTransient,
		}
	}
	st, ok := status.FromError(err)
	if !ok {
		return &Error{Code: "InternalServerError", StatusCode: http.StatusInternalServerError, Message: err.Error(), Err: err}
	}
	switch st.Code() {
	case codes.InvalidArgument:
		return &Error{Code: "BadRequest", StatusCode: http.StatusBadRequest, Message: st.Message(), Err: ErrValidation}
	case codes.NotFound:
		return &Error{Code: "ResourceNotFound", StatusCode: http.StatusNotFound, Message: st.Message(), Err: ErrResourceNotFound}
	case codes.Unauthenticated:
		return &Error{Code: "Unauthorized", StatusCode: http.StatusUnauthorized, Message: st.Message(), Err: ErrUnauthorized}
	case codes.PermissionDenied:
		return &Error{Code: "Forbidden", StatusCode: http.StatusForbidden, Message: st.Message(), Err: ErrForbidden}
	case codes.ResourceExhausted:
		return &Error{Code: "TooManyRequests", StatusCode: http.StatusTooManyRequests, Message: st.Message(), Err: ErrTransient}
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return &Error{Code: "ServiceUnavailable", StatusCode: http.StatusServiceUnavailable, Message: st.Message(), Err: ErrTransient}
	default:
		return &Error{Code: "InternalServerError", StatusCode: http.StatusInternalServerError, Message: st.Message(), Err: err}
	}
}

package azeventhubs

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrNotFound            = errors.New("messaging entity not found")
	ErrAlreadyExists       = errors.New("messaging entity already exists")
	ErrMessageSizeExceeded = errors.New("message size exceeded")
	ErrUnauthorizedAccess  = errors.New("unauthorized access")
	ErrServiceBusy         = errors.New("service busy")
	ErrInvalidArgument     = errors.New("invalid argument")
)

type BridgeError struct {
	Code       string
	Message    string
	StatusCode int
	Sentinel   error
	Cause      error
}

func (e *BridgeError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *BridgeError) Unwrap() error {
	if e.Sentinel != nil {
		return e.Sentinel
	}
	return e.Cause
}

func (e *BridgeError) Is(target error) bool {
	return e.Sentinel != nil && errors.Is(e.Sentinel, target)
}

func IsAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrAlreadyExists) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.AlreadyExists
	}
	return false
}

// MapPubSubError maps Pub/Sub gRPC / context failures to Event Hubs errors.
// Context / gRPC DeadlineExceeded maps to transient 503 ErrServiceBusy.
func MapPubSubError(err error) error {
	if err == nil {
		return nil
	}
	var be *BridgeError
	if errors.As(err, &be) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &BridgeError{
			Code:       "ServiceBusy",
			Message:    err.Error(),
			StatusCode: http.StatusServiceUnavailable,
			Sentinel:   ErrServiceBusy,
			Cause:      err,
		}
	}
	st, ok := status.FromError(err)
	if !ok {
		return &BridgeError{
			Code:       "ServiceBusy",
			Message:    err.Error(),
			StatusCode: http.StatusServiceUnavailable,
			Sentinel:   ErrServiceBusy,
			Cause:      err,
		}
	}
	msg := st.Message()
	switch st.Code() {
	case codes.NotFound:
		return &BridgeError{Code: "MessagingEntityNotFound", Message: msg, StatusCode: http.StatusNotFound, Sentinel: ErrNotFound, Cause: err}
	case codes.AlreadyExists:
		return &BridgeError{Code: "MessagingEntityAlreadyExists", Message: msg, StatusCode: http.StatusConflict, Sentinel: ErrAlreadyExists, Cause: err}
	case codes.PermissionDenied, codes.Unauthenticated:
		return &BridgeError{Code: "UnauthorizedAccess", Message: msg, StatusCode: http.StatusForbidden, Sentinel: ErrUnauthorizedAccess, Cause: err}
	case codes.InvalidArgument, codes.OutOfRange:
		return &BridgeError{Code: "InvalidArgument", Message: msg, StatusCode: http.StatusBadRequest, Sentinel: ErrInvalidArgument, Cause: err}
	case codes.DeadlineExceeded, codes.ResourceExhausted, codes.Unavailable, codes.Aborted, codes.Internal:
		return &BridgeError{Code: "ServiceBusy", Message: msg, StatusCode: http.StatusServiceUnavailable, Sentinel: ErrServiceBusy, Cause: err}
	default:
		return &BridgeError{Code: "EventHubsError", Message: msg, StatusCode: http.StatusInternalServerError, Cause: err}
	}
}

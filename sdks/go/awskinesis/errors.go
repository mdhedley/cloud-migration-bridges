package awskinesis

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type BridgeError struct {
	Code       string
	Message    string
	StatusCode int
	Cause      error
}

func (e *BridgeError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *BridgeError) Unwrap() error {
	return e.Cause
}

var (
	ErrValidation            = errors.New("ValidationException")
	ErrInvalidArgument       = errors.New("InvalidArgumentException")
	ErrResourceNotFound      = errors.New("ResourceNotFoundException")
	ErrResourceInUse         = errors.New("ResourceInUseException")
	ErrExpiredIterator       = errors.New("ExpiredIteratorException")
	ErrProvisionedThroughput = errors.New("ProvisionedThroughputExceededException")
	ErrAccessDenied          = errors.New("AccessDeniedException")
	ErrTransientService      = errors.New("ServiceUnavailable")
)

func (e *BridgeError) Is(target error) bool {
	switch target {
	case ErrValidation:
		return e.Code == "ValidationException"
	case ErrInvalidArgument:
		return e.Code == "InvalidArgumentException"
	case ErrResourceNotFound:
		return e.Code == "ResourceNotFoundException"
	case ErrResourceInUse:
		return e.Code == "ResourceInUseException"
	case ErrExpiredIterator:
		return e.Code == "ExpiredIteratorException"
	case ErrProvisionedThroughput:
		return e.Code == "ProvisionedThroughputExceededException"
	case ErrAccessDenied:
		return e.Code == "AccessDeniedException"
	case ErrTransientService:
		return e.StatusCode == 503
	}
	return false
}

// MapPubSubError maps gRPC / context failures cleanly, mapping context.DeadlineExceeded
// and transient gRPC errors to 503 ServiceUnavailable.
func MapPubSubError(err error) error {
	if err == nil {
		return nil
	}
	var be *BridgeError
	if errors.As(err, &be) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &BridgeError{Code: "ServiceUnavailable", Message: err.Error(), StatusCode: 503, Cause: err}
	}
	st, ok := status.FromError(err)
	if !ok {
		return &BridgeError{Code: "InternalFailure", Message: err.Error(), StatusCode: 503, Cause: err}
	}
	switch st.Code() {
	case codes.NotFound:
		return &BridgeError{Code: "ResourceNotFoundException", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.AlreadyExists:
		return &BridgeError{Code: "ResourceInUseException", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.PermissionDenied, codes.Unauthenticated:
		return &BridgeError{Code: "AccessDeniedException", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.InvalidArgument, codes.FailedPrecondition:
		return &BridgeError{Code: "InvalidArgumentException", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.ResourceExhausted:
		return &BridgeError{Code: "ProvisionedThroughputExceededException", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.Aborted:
		return &BridgeError{Code: "ServiceUnavailable", Message: st.Message(), StatusCode: 503, Cause: err}
	default:
		return &BridgeError{Code: "InternalFailure", Message: st.Message(), StatusCode: 503, Cause: err}
	}
}

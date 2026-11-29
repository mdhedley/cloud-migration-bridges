package awseventbridge

import (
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
	ErrValidation          = errors.New("ValidationException")
	ErrInvalidEventPattern = errors.New("InvalidEventPatternException")
	ErrResourceNotFound    = errors.New("ResourceNotFoundException")
	ErrAccessDenied        = errors.New("AccessDeniedException")
	ErrTransientService    = errors.New("ServiceUnavailable")
)

func (e *BridgeError) Is(target error) bool {
	switch target {
	case ErrValidation:
		return e.Code == "ValidationException"
	case ErrInvalidEventPattern:
		return e.Code == "InvalidEventPatternException"
	case ErrResourceNotFound:
		return e.Code == "ResourceNotFoundException"
	case ErrAccessDenied:
		return e.Code == "AccessDeniedException"
	case ErrTransientService:
		return e.StatusCode == 503
	}
	return false
}

// MapPubSubError maps gRPC / Pub/Sub failures into typed EventBridge domain errors.
func MapPubSubError(err error) error {
	if err == nil {
		return nil
	}
	var be *BridgeError
	if errors.As(err, &be) {
		return err
	}
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	switch st.Code() {
	case codes.NotFound:
		return &BridgeError{Code: "ResourceNotFoundException", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.PermissionDenied, codes.Unauthenticated:
		return &BridgeError{Code: "AccessDeniedException", Message: st.Message(), StatusCode: 403, Cause: err}
	case codes.InvalidArgument, codes.FailedPrecondition:
		return &BridgeError{Code: "ValidationException", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted, codes.Aborted:
		return &BridgeError{Code: "ServiceUnavailable", Message: st.Message(), StatusCode: 503, Cause: err}
	default:
		return &BridgeError{Code: "InternalException", Message: st.Message(), StatusCode: 503, Cause: err}
	}
}

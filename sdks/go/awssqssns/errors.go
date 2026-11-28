package awssqssns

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
	ErrInvalidParameterValue        = errors.New("InvalidParameterValue")
	ErrBatchEntryIdsNotDistinct     = errors.New("BatchEntryIdsNotDistinct")
	ErrBatchRequestTooLong          = errors.New("BatchRequestTooLong")
	ErrEmptyBatchRequest            = errors.New("EmptyBatchRequest")
	ErrTooManyEntriesInBatchRequest = errors.New("TooManyEntriesInBatchRequest")
	ErrQueueDoesNotExist            = errors.New("AWS.SimpleQueueService.NonExistentQueue")
	ErrTopicNotFound                = errors.New("NotFound")
	ErrReceiptHandleIsInvalid       = errors.New("ReceiptHandleIsInvalid")
	ErrPurgeQueueInProgress         = errors.New("AWS.SimpleQueueService.PurgeQueueInProgress")
	ErrAccessDenied                 = errors.New("AccessDenied")
	ErrTransientService             = errors.New("ServiceUnavailable")
)

func (e *BridgeError) Is(target error) bool {
	switch target {
	case ErrInvalidParameterValue:
		return e.Code == "InvalidParameterValue"
	case ErrBatchEntryIdsNotDistinct:
		return e.Code == "BatchEntryIdsNotDistinct"
	case ErrBatchRequestTooLong:
		return e.Code == "BatchRequestTooLong"
	case ErrEmptyBatchRequest:
		return e.Code == "EmptyBatchRequest"
	case ErrTooManyEntriesInBatchRequest:
		return e.Code == "TooManyEntriesInBatchRequest"
	case ErrQueueDoesNotExist:
		return e.Code == "AWS.SimpleQueueService.NonExistentQueue"
	case ErrTopicNotFound:
		return e.Code == "NotFound"
	case ErrReceiptHandleIsInvalid:
		return e.Code == "ReceiptHandleIsInvalid"
	case ErrPurgeQueueInProgress:
		return e.Code == "AWS.SimpleQueueService.PurgeQueueInProgress"
	case ErrAccessDenied:
		return e.Code == "AccessDenied"
	case ErrTransientService:
		return e.StatusCode == 503
	}
	return false
}

// MapPubSubError maps gRPC / PubSub failures without swallowing transient errors as NotFound.
func MapPubSubError(err error, isSNS bool) error {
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
		if isSNS {
			return &BridgeError{Code: "NotFound", Message: st.Message(), StatusCode: 404, Cause: err}
		}
		return &BridgeError{Code: "AWS.SimpleQueueService.NonExistentQueue", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.PermissionDenied, codes.Unauthenticated:
		return &BridgeError{Code: "AccessDenied", Message: st.Message(), StatusCode: 403, Cause: err}
	case codes.InvalidArgument, codes.FailedPrecondition:
		return &BridgeError{Code: "InvalidParameterValue", Message: st.Message(), StatusCode: 400, Cause: err}
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted, codes.Aborted:
		return &BridgeError{Code: "ServiceUnavailable", Message: st.Message(), StatusCode: 503, Cause: err}
	default:
		return &BridgeError{Code: "InternalError", Message: st.Message(), StatusCode: 503, Cause: err}
	}
}

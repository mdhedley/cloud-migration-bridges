package errmap

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
)

// ErrorKind enumerates canonical cloud-agnostic error categories produced by
// GCP backends, cpguard, and bridge translation layers.
type ErrorKind string

const (
	KindNotFound               ErrorKind = "not_found"
	KindContainerNotFound      ErrorKind = "container_not_found"
	KindUploadNotFound         ErrorKind = "upload_not_found"
	KindAlreadyExists          ErrorKind = "already_exists"
	KindConditionalCheckFailed ErrorKind = "conditional_check_failed"
	KindTransactionCanceled    ErrorKind = "transaction_canceled"
	KindTransactionConflict    ErrorKind = "transaction_conflict"
	KindThrottled              ErrorKind = "throttled"
	KindAborted                ErrorKind = "aborted"
	KindInvalidArgument        ErrorKind = "invalid_argument"
	KindPayloadTooLarge        ErrorKind = "payload_too_large"
	KindChecksumMismatch       ErrorKind = "checksum_mismatch"
	KindInvalidRange           ErrorKind = "invalid_range"
	KindUnauthenticated        ErrorKind = "unauthenticated"
	KindExpiredToken           ErrorKind = "expired_token"
	KindPermissionDenied       ErrorKind = "permission_denied"
	KindLockLost               ErrorKind = "lock_lost"
	KindLinkStolen             ErrorKind = "link_stolen"
	KindSessionCannotBeLocked  ErrorKind = "session_cannot_be_locked"
	KindUnavailable            ErrorKind = "unavailable"
	KindDeadlineExceeded       ErrorKind = "deadline_exceeded"
	KindInternal               ErrorKind = "internal"
)

// CancellationReason represents one ordered per-item entry in a DynamoDB
// TransactionCanceledException CancellationReasons array.
type CancellationReason struct {
	Code    string         `json:"Code"`
	Message string         `json:"Message,omitempty"`
	Item    map[string]any `json:"Item,omitempty"`
}

// HeaderBridgeErrorOrigin is the diagnostic HTTP response header identifying
// which layer produced a >= 400 error response.
const HeaderBridgeErrorOrigin = "X-Bridge-Error-Origin"

// ErrorOrigin identifies the exact architectural layer responsible for an error
// per docs/architecture/08-platform-drift-and-production-resilience.md §7.2.
type ErrorOrigin string

const (
	OriginBridgeAuth           ErrorOrigin = "bridge-auth"
	OriginBridgeCPGuard        ErrorOrigin = "bridge-cpguard"
	OriginBridgeUnsupported    ErrorOrigin = "bridge-unsupported"
	OriginBridgeSemanticStrict ErrorOrigin = "bridge-semantic-strict"
	OriginBridgeValidation     ErrorOrigin = "bridge-validation"
	OriginGCPIAM               ErrorOrigin = "gcp-iam"
	OriginGCPQuota             ErrorOrigin = "gcp-quota"
	OriginGCPBackend           ErrorOrigin = "gcp-backend"
	OriginBridgeInternal       ErrorOrigin = "bridge-internal"
)

// DomainError carries rich canonical error metadata for lossless formatting
// onto AWS JSON, AWS Query/XML, AWS S3 REST-XML, Azure REST, and Azure AMQP.
type DomainError struct {
	Kind                ErrorKind
	Origin              ErrorOrigin          // Canonical X-Bridge-Error-Origin fault layer
	Code                string               // Optional wire error code override
	Message             string               // Human-readable error message
	HTTPStatus          int                  // Optional HTTP status override (0 => derived)
	SubStatus           int                  // Azure Cosmos x-ms-substatus (0, 1003, 3200, 3302)
	HasSubStatus        bool                 // Forces x-ms-substatus emission even when 0
	RetryAfter          time.Duration        // Emits x-ms-retry-after-ms and/or Retry-After
	CancellationReasons []CancellationReason // Ordered 1:1 with TransactItems
	Item                map[string]any       // Optional ALL_OLD item on ConditionalCheckFailedException
	Resource            string               // Optional S3 XML <Resource>
	BucketName          string               // Optional S3 XML <BucketName>
	Key                 string               // Optional S3 XML <Key>
	RequestID           string               // Generated UUID/hex if empty
	HostID              string               // S3 x-amz-id-2 / <HostId> (generated if empty)
	QueryErrorCode      string               // Optional AWS JSON @awsQueryCompatible x-amzn-query-error
	ExtraHeaders        map[string]string    // Optional extra headers (e.g. Content-Range for 416)
	Cause               error
}

// Error implements the error interface.
func (e *DomainError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Code != "" {
		return e.Code
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return string(e.Kind)
}

// Unwrap returns the underlying cause error, if any.
func (e *DomainError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// WireResponse holds a fully formatted HTTP error response ready for writing
// to an http.ResponseWriter or inspecting directly in tests.
type WireResponse struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

// WriteTo writes the formatted WireResponse to w. When headOnly is true, status
// and headers are written with a 0-byte body (preserving HEAD response safety).
func (wr WireResponse) WriteTo(w http.ResponseWriter, headOnly bool) error {
	dst := w.Header()
	for k, vals := range wr.Headers {
		cp := make([]string, len(vals))
		copy(cp, vals)
		dst[k] = cp
	}
	if !headOnly && len(wr.Body) > 0 && dst.Get("Content-Length") == "" {
		dst.Set("Content-Length", strconv.Itoa(len(wr.Body)))
	}
	w.WriteHeader(wr.StatusCode)
	if headOnly || len(wr.Body) == 0 {
		return nil
	}
	_, err := w.Write(wr.Body)
	return err
}

// FromError converts any Go error (nil, *DomainError, *cpguard.DeniedError /
// cpguard.ErrControlPlaneDenied, gRPC status error, context.DeadlineExceeded /
// context.Canceled, or generic error) into a canonical *DomainError.
func FromError(err error) *DomainError {
	if err == nil {
		return nil
	}

	var domErr *DomainError
	if errors.As(err, &domErr) {
		return domErr
	}

	var denied *cpguard.DeniedError
	if errors.As(err, &denied) || errors.Is(err, cpguard.ErrControlPlaneDenied) {
		return &DomainError{
			Kind:    KindPermissionDenied,
			Origin:  OriginBridgeCPGuard,
			Message: err.Error(),
			Cause:   err,
		}
	}

	if st, ok := status.FromError(err); ok {
		if st.Code() == codes.OK {
			return nil
		}
		de := FromGRPCStatus(st)
		de.Cause = err
		return de
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return &DomainError{
			Kind:       KindDeadlineExceeded,
			Origin:     OriginGCPBackend,
			Message:    err.Error(),
			RetryAfter: 500 * time.Millisecond,
			Cause:      err,
		}
	}
	if errors.Is(err, context.Canceled) {
		return &DomainError{
			Kind:    KindInternal,
			Origin:  OriginGCPBackend,
			Message: err.Error(),
			Cause:   err,
		}
	}

	return &DomainError{
		Kind:    KindInternal,
		Origin:  OriginBridgeInternal,
		Message: err.Error(),
		Cause:   err,
	}
}

// FromGRPCStatus maps a gRPC *status.Status into a canonical *DomainError.
// Returns nil when st is nil or st.Code() == codes.OK.
func FromGRPCStatus(st *status.Status) *DomainError {
	if st == nil || st.Code() == codes.OK {
		return nil
	}
	msg := st.Message()
	if msg == "" {
		msg = fmt.Sprintf("backend error (%s)", st.Code().String())
	}

	de := &DomainError{
		Message: msg,
		Cause:   st.Err(),
	}

	switch st.Code() {
	case codes.NotFound:
		de.Kind = KindNotFound
		de.Origin = OriginGCPBackend
	case codes.AlreadyExists:
		de.Kind = KindAlreadyExists
		de.Origin = OriginGCPBackend
	case codes.FailedPrecondition:
		de.Kind = KindConditionalCheckFailed
		de.Origin = OriginGCPBackend
	case codes.Aborted:
		de.Kind = KindAborted
		de.Origin = OriginGCPQuota
	case codes.ResourceExhausted:
		de.Kind = KindThrottled
		de.Origin = OriginGCPQuota
		de.RetryAfter = 250 * time.Millisecond
	case codes.InvalidArgument, codes.OutOfRange:
		de.Kind = KindInvalidArgument
		de.Origin = OriginBridgeValidation
	case codes.PermissionDenied:
		de.Kind = KindPermissionDenied
		de.Origin = OriginGCPIAM
	case codes.Unauthenticated:
		de.Kind = KindUnauthenticated
		de.Origin = OriginGCPIAM
	case codes.DeadlineExceeded:
		de.Kind = KindDeadlineExceeded
		de.Origin = OriginGCPBackend
		de.RetryAfter = 500 * time.Millisecond
	case codes.Unavailable:
		de.Kind = KindUnavailable
		de.Origin = OriginGCPBackend
		de.RetryAfter = 500 * time.Millisecond
	case codes.Unimplemented:
		de.Kind = KindInternal
		de.Origin = OriginBridgeUnsupported
	case codes.Internal, codes.Unknown, codes.DataLoss, codes.Canceled:
		de.Kind = KindInternal
		de.Origin = OriginGCPBackend
	default:
		de.Kind = KindInternal
		de.Origin = OriginGCPBackend
	}
	return de
}

// SetOriginHeader writes X-Bridge-Error-Origin onto h when both h and origin are non-empty.
func SetOriginHeader(h http.Header, origin ErrorOrigin) {
	if h == nil || origin == "" {
		return
	}
	h.Set(HeaderBridgeErrorOrigin, string(origin))
}

// StatusFallbackOrigin returns a deterministic ErrorOrigin derived solely from
// an HTTP status code when no explicit DomainError or header origin was supplied.
func StatusFallbackOrigin(statusCode int) ErrorOrigin {
	switch statusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		return OriginBridgeAuth
	case http.StatusNotFound, http.StatusConflict, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return OriginGCPBackend
	case http.StatusTooManyRequests:
		return OriginGCPQuota
	case http.StatusNotImplemented:
		return OriginBridgeUnsupported
	default:
		if statusCode >= 400 && statusCode < 500 {
			return OriginBridgeValidation
		}
		return OriginBridgeInternal
	}
}

// OriginFromError resolves the canonical ErrorOrigin for de and HTTP statusCode.
func OriginFromError(de *DomainError, statusCode int) ErrorOrigin {
	if de == nil {
		return StatusFallbackOrigin(statusCode)
	}
	if de.Origin != "" {
		return de.Origin
	}
	for k, v := range de.ExtraHeaders {
		if strings.EqualFold(strings.TrimSpace(k), HeaderBridgeErrorOrigin) {
			if trimmed := strings.TrimSpace(v); trimmed != "" {
				return ErrorOrigin(trimmed)
			}
		}
	}
	if de.Cause != nil {
		var denied *cpguard.DeniedError
		if errors.As(de.Cause, &denied) || errors.Is(de.Cause, cpguard.ErrControlPlaneDenied) {
			return OriginBridgeCPGuard
		}
		if st, ok := status.FromError(de.Cause); ok && st.Code() != codes.OK {
			if grpcDE := FromGRPCStatus(st); grpcDE != nil && grpcDE.Origin != "" {
				return grpcDE.Origin
			}
		}
	}
	switch de.Kind {
	case KindUnauthenticated, KindExpiredToken, KindPermissionDenied:
		return OriginBridgeAuth
	case KindThrottled, KindAborted:
		return OriginGCPQuota
	case KindNotFound, KindContainerNotFound, KindUploadNotFound, KindAlreadyExists, KindUnavailable, KindDeadlineExceeded:
		return OriginGCPBackend
	case KindInvalidArgument, KindPayloadTooLarge, KindChecksumMismatch, KindInvalidRange,
		KindConditionalCheckFailed, KindTransactionCanceled, KindTransactionConflict,
		KindLockLost, KindLinkStolen, KindSessionCannotBeLocked:
		return OriginBridgeValidation
	case KindInternal:
		if statusCode >= 400 && statusCode < 500 {
			return StatusFallbackOrigin(statusCode)
		}
		return OriginBridgeInternal
	default:
		return StatusFallbackOrigin(statusCode)
	}
}

// NormalizeDomainError converts err into a *DomainError with its wire Message sanitized.
func NormalizeDomainError(err error) *DomainError {
	if de := FromError(err); de != nil {
		cp := *de
		cp.Message = SanitizeWireMessage(cp.Message)
		return &cp
	}
	return &DomainError{
		Kind:    KindInternal,
		Message: "internal error",
	}
}

func normalizeDomainError(err error) *DomainError {
	return NormalizeDomainError(err)
}

// SanitizeWireMessage strips Go stack traces ("goroutine ...") and raw gRPC
// status wrappers ("rpc error: code =") from wire-facing error messages.
func SanitizeWireMessage(msg string) string {
	if msg == "" {
		return ""
	}
	if idx := strings.Index(msg, "goroutine "); idx >= 0 {
		msg = strings.TrimSpace(msg[:idx])
		if msg == "" {
			return "internal backend error"
		}
	}
	if strings.Contains(msg, "rpc error: code =") {
		if descIdx := strings.Index(msg, "desc = "); descIdx >= 0 {
			cleaned := strings.TrimSpace(msg[descIdx+len("desc = "):])
			if cleaned != "" && !strings.Contains(cleaned, "rpc error: code =") {
				return cleaned
			}
		}
		return "backend service unavailable"
	}
	return msg
}

func sanitizeWireMessage(msg string) string {
	return SanitizeWireMessage(msg)
}

func applyExtraHeaders(h http.Header, extra map[string]string) {
	for k, v := range extra {
		h.Set(k, v)
	}
}

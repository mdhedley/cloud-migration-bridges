package coretypes

import "fmt"

const (
	// OriginBridgeSemanticStrict matches bridgecore/errmap.OriginBridgeSemanticStrict
	// for X-Bridge-Error-Origin diagnostics.
	OriginBridgeSemanticStrict = "bridge-semantic-strict"
	// OriginBridgeValidation matches bridgecore/errmap.OriginBridgeValidation.
	OriginBridgeValidation = "bridge-validation"
)

// QueryError is a pure sans-I/O error returned by querycore parsers, planners,
// evaluators, and codecs. Stage 1 maps it to *errmap.DomainError and Stage 2 Go
// maps it to *BridgeError.
type QueryError struct {
	HTTPStatus   int
	Code         string
	SubStatus    int
	HasSubStatus bool
	OriginStrict bool
	Kind         string
	Message      string
	Err          error
}

// Error implements the error interface.
func (e *QueryError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Code != "" {
		return e.Code
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("querycore error (status=%d)", e.HTTPStatus)
}

// Unwrap returns the underlying wrapped error, if any.
func (e *QueryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Origin returns the canonical X-Bridge-Error-Origin string when applicable.
func (e *QueryError) Origin() string {
	if e == nil {
		return ""
	}
	if e.OriginStrict {
		return OriginBridgeSemanticStrict
	}
	if e.HTTPStatus >= 400 && e.HTTPStatus < 500 {
		return OriginBridgeValidation
	}
	return ""
}

// NewBadRequestError constructs a 400 Bad Request QueryError.
func NewBadRequestError(code, message string) *QueryError {
	return &QueryError{
		HTTPStatus: 400,
		Code:       code,
		Kind:       "invalid_argument",
		Message:    message,
	}
}

// NewPreconditionFailedError constructs a 412 Precondition Failed QueryError.
func NewPreconditionFailedError(code, message string) *QueryError {
	return &QueryError{
		HTTPStatus: 412,
		Code:       code,
		Kind:       "conditional_check_failed",
		Message:    message,
	}
}

// NewStrictSemanticError constructs a strict semantic guard error carrying
// OriginStrict=true (for X-Bridge-Error-Origin: bridge-semantic-strict).
func NewStrictSemanticError(code string, subStatus int, message string, cause error) *QueryError {
	return &QueryError{
		HTTPStatus:   400,
		Code:         code,
		SubStatus:    subStatus,
		HasSubStatus: subStatus != 0,
		OriginStrict: true,
		Kind:         "invalid_argument",
		Message:      message,
		Err:          cause,
	}
}

// NewInternalError constructs a 500 Internal QueryError wrapping cause.
func NewInternalError(message string, cause error) *QueryError {
	return &QueryError{
		HTTPStatus: 500,
		Code:       "InternalError",
		Kind:       "internal",
		Message:    message,
		Err:        cause,
	}
}

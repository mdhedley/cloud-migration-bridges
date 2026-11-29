package identitycognitoentra

import (
	"errors"
	"fmt"
)

var (
	ErrNotAuthorized    = errors.New("identitycognitoentra: NotAuthorizedException")
	ErrUserNotFound     = errors.New("identitycognitoentra: UserNotFoundException")
	ErrUsernameExists   = errors.New("identitycognitoentra: UsernameExistsException")
	ErrUserNotConfirmed = errors.New("identitycognitoentra: UserNotConfirmedException")
	ErrInvalidParameter = errors.New("identitycognitoentra: InvalidParameterException")
	ErrCodeMismatch     = errors.New("identitycognitoentra: CodeMismatchException")
	ErrExpiredCode      = errors.New("identitycognitoentra: ExpiredCodeException")
	ErrResourceNotFound = errors.New("identitycognitoentra: ResourceNotFoundException")
	ErrAccessDenied     = errors.New("identitycognitoentra: AccessDeniedException")
	ErrUnauthorized     = errors.New("identitycognitoentra: UnauthorizedException")
	ErrValidation       = errors.New("identitycognitoentra: ValidationException")
)

type BridgeError struct {
	Code        string
	Message     string
	StatusCode  int
	ErrorOrigin string
	Sentinel    error
}

func (e *BridgeError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *BridgeError) Unwrap() error {
	return e.Sentinel
}

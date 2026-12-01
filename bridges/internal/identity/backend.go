package identity

import (
	"context"
	"errors"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

var (
	ErrUserNotFound    = errors.New("identity: user not found")
	ErrEmailExists     = errors.New("identity: email or username already exists")
	ErrInvalidPassword = errors.New("identity: incorrect username or password")
	ErrUserDisabled    = errors.New("identity: user is disabled")
	ErrInvalidCode     = errors.New("identity: invalid verification or confirmation code")
	ErrExpiredCode     = errors.New("identity: verification code has expired")
)

// UserRecord represents a canonical CIAM user across Identity Platform and Cognito/Entra.
type UserRecord struct {
	LocalID             string            `json:"localId"`
	Email               string            `json:"email"`
	Username            string            `json:"username"`
	DisplayName         string            `json:"displayName,omitempty"`
	EmailVerified       bool              `json:"emailVerified"`
	Disabled            bool              `json:"disabled"`
	ForceChangePassword bool              `json:"forceChangePassword,omitempty"`
	ValidSince          int64             `json:"validSince,omitempty"`
	TenantID            string            `json:"tenantId,omitempty"`
	PhoneNumber         string            `json:"phoneNumber,omitempty"`
	Groups              []string          `json:"groups,omitempty"`
	Attributes          map[string]string `json:"attributes,omitempty"`
	CustomAttributes    map[string]any    `json:"customAttributes,omitempty"`
}

// SignUpInput carries Cognito SignUp / registration fields.
type SignUpInput struct {
	Username      string
	Email         string
	Password      string
	DisplayName   string
	PhoneNumber   string
	Attributes    map[string]string
	EmailVerified bool
}

// AdminCreateUserInput carries Cognito AdminCreateUser fields.
type AdminCreateUserInput struct {
	LocalID             string
	Username            string
	Email               string
	TemporaryPassword   string
	ForceChangePassword bool
	DisplayName         string
	PhoneNumber         string
	EmailVerified       bool
	Disabled            bool
	TenantID            string
	Attributes          map[string]string
	Groups              []string
}

// UserUpdateInput carries partial updates for an existing user.
type UserUpdateInput struct {
	Email               *string
	DisplayName         *string
	Password            *string
	ForceChangePassword *bool
	PhoneNumber         *string
	Disabled            *bool
	EmailVerified       *bool
	Attributes          map[string]string
	CustomAttributes    map[string]any
}

// MFAFinalizeInput carries Cognito RespondToAuthChallenge MFA finalization fields.
type MFAFinalizeInput struct {
	Username             string
	LocalID              string
	ChallengeName        string
	Session              string
	Code                 string
	MfaPendingCredential string
}

// Backend abstracts Identity Platform REST (`identitytoolkit`) and deterministic MemoryBackend.
type Backend interface {
	SignUp(ctx context.Context, in SignUpInput) (*UserRecord, error)
	SignInWithPassword(ctx context.Context, emailOrUsername, password string) (*UserRecord, error)
	LookupByID(ctx context.Context, localID string) (*UserRecord, error)
	LookupByEmailOrUsername(ctx context.Context, emailOrUsername string) (*UserRecord, error)
	UpdateUser(ctx context.Context, localID string, upd UserUpdateInput) (*UserRecord, error)
	DeleteUser(ctx context.Context, localID string) error
	ListUsers(ctx context.Context, filter string, limit int) ([]*UserRecord, error)
	AdminCreateUser(ctx context.Context, in AdminCreateUserInput) (*UserRecord, error)
	AddUserToGroup(ctx context.Context, usernameOrID, groupName string) error
	RemoveUserFromGroup(ctx context.Context, usernameOrID, groupName string) error
	ListUsersInGroup(ctx context.Context, groupName string) ([]*UserRecord, error)
	RevokeRefreshTokens(ctx context.Context, localID string) error
	SendOobCode(ctx context.Context, emailOrUsername, requestType string) (string, error)
	ResetPassword(ctx context.Context, emailOrUsername, oobCode, newPassword string) (*UserRecord, error)
	ConfirmSignUp(ctx context.Context, emailOrUsername, code string) (*UserRecord, error)
	FinalizeMFASignIn(ctx context.Context, in MFAFinalizeInput) (*UserRecord, error)
	SeedUsers(ctx context.Context, users []BootstrapUser) error
	ReadinessCheck(ctx context.Context) error
}

// OverflowStore persists full untruncated claims when >950B/1000B claims_overflow triggers.
type OverflowStore interface {
	PutOverflowClaims(ctx context.Context, uid string, claims map[string]any) error
	GetOverflowClaims(ctx context.Context, uid string) (map[string]any, error)
}

// mapBackendError translates canonical backend errors into Cognito IDP DomainErrors.
func mapBackendError(err error) error {
	if err == nil {
		return nil
	}
	var de *errmap.DomainError
	if errors.As(err, &de) {
		return de
	}
	switch {
	case errors.Is(err, ErrUserNotFound):
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			Origin:     errmap.OriginGCPBackend,
			Code:       "UserNotFoundException",
			HTTPStatus: 400,
			Message:    "User does not exist.",
			Cause:      err,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginGCPBackend),
			},
		}
	case errors.Is(err, ErrEmailExists):
		return &errmap.DomainError{
			Kind:       errmap.KindAlreadyExists,
			Origin:     errmap.OriginGCPBackend,
			Code:       "UsernameExistsException",
			HTTPStatus: 400,
			Message:    "An account with the given email or username already exists.",
			Cause:      err,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginGCPBackend),
			},
		}
	case errors.Is(err, ErrInvalidPassword):
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			Origin:     errmap.OriginBridgeAuth,
			Code:       "NotAuthorizedException",
			HTTPStatus: 400,
			Message:    "Incorrect username or password.",
			Cause:      err,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeAuth),
			},
		}
	case errors.Is(err, ErrUserDisabled):
		return &errmap.DomainError{
			Kind:       errmap.KindConditionalCheckFailed,
			Origin:     errmap.OriginBridgeAuth,
			Code:       "NotAuthorizedException",
			HTTPStatus: 400,
			Message:    "User is disabled.",
			Cause:      err,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeAuth),
			},
		}
	case errors.Is(err, ErrInvalidCode):
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Origin:     errmap.OriginBridgeValidation,
			Code:       "CodeMismatchException",
			HTTPStatus: 400,
			Message:    "Invalid verification code provided, please try again.",
			Cause:      err,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeValidation),
			},
		}
	case errors.Is(err, ErrExpiredCode):
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Origin:     errmap.OriginBridgeValidation,
			Code:       "ExpiredCodeException",
			HTTPStatus: 400,
			Message:    "Invalid code provided, please request a code again.",
			Cause:      err,
			ExtraHeaders: map[string]string{
				errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeValidation),
			},
		}
	default:
		return err
	}
}

func cognitoInvalidParam(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Origin:     errmap.OriginBridgeValidation,
		Code:       "InvalidParameterException",
		HTTPStatus: 400,
		Message:    msg,
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeValidation),
		},
	}
}

func cognitoNotAuthorized(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindUnauthenticated,
		Origin:     errmap.OriginBridgeAuth,
		Code:       "NotAuthorizedException",
		HTTPStatus: 400,
		Message:    msg,
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeAuth),
		},
	}
}

func cloneStringSlice(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	out := make([]string, len(s))
	copy(out, s)
	return out
}

func cloneStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneAnyMap(m map[string]any) map[string]any {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		switch tv := v.(type) {
		case []string:
			out[k] = cloneStringSlice(tv)
		case []any:
			cp := make([]any, len(tv))
			copy(cp, tv)
			out[k] = cp
		case map[string]any:
			out[k] = cloneAnyMap(tv)
		default:
			out[k] = v
		}
	}
	return out
}

func extractGroupsFromCustomAttrs(attrs map[string]any) []string {
	if len(attrs) == 0 {
		return nil
	}
	raw, ok := attrs["cognito:groups"]
	if !ok || raw == nil {
		return nil
	}
	switch v := raw.(type) {
	case []string:
		return cloneStringSlice(v)
	case []any:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

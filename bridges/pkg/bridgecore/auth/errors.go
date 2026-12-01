package auth

import (
	"errors"
	"net/http"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

// Sentinel errors covering configuration, JWKS, SigV4, STS, SAS, and actor verification.
var (
	ErrInvalidAuthMode        = errors.New("auth: invalid AUTH_MODE")
	ErrNonLoopbackPassthrough = errors.New("auth: WORKLOAD_PASSTHROUGH refused on non-loopback BRIDGE_LISTEN_ADDR")
	ErrInvalidListenAddr      = errors.New("auth: invalid BRIDGE_LISTEN_ADDR")
	ErrUnauthenticated        = errors.New("auth: missing or unauthenticated credentials")
	ErrMissingAuthToken       = errors.New("auth: missing authentication token")
	ErrIncompleteSignature    = errors.New("auth: incomplete or malformed signature")
	ErrSignatureDoesNotMatch  = errors.New("auth: signature does not match")
	ErrRequestTimeTooSkewed   = errors.New("auth: request timestamp outside allowed replay window")
	ErrExpiredToken           = errors.New("auth: security token or JWT has expired")
	ErrInvalidClientTokenId   = errors.New("auth: invalid client token ID or access key ID")
	ErrInvalidIdentityToken   = errors.New("auth: invalid web identity token")
	ErrContentSHA256Mismatch  = errors.New("auth: x-amz-content-sha256 payload digest mismatch")
	ErrUnknownKeyID           = errors.New("auth: unknown JWT kid")
	ErrUnsupportedAlgorithm   = errors.New("auth: unsupported or forbidden JWT signing algorithm")
	ErrTokenMissingExpiry     = errors.New("auth: JWT missing mandatory exp claim")
	ErrTokenNotYetValid       = errors.New("auth: JWT not yet valid (nbf)")
	ErrInvalidIssuer          = errors.New("auth: JWT issuer not allowed")
	ErrInvalidAudience        = errors.New("auth: JWT audience not allowed")
	ErrJWKSStale              = errors.New("auth: cached JWKS exceeded maximum stale age")
	ErrInvalidActorToken      = errors.New("auth: invalid X-Bridge-Actor-Token")
	ErrInvalidSAS             = errors.New("auth: invalid or expired Azure SAS signature")
	ErrInvalidSharedKey       = errors.New("auth: invalid Azure SharedKey signature")
	ErrSealerClosed           = errors.New("auth: sealer is closed")
	ErrInvalidSealedToken     = errors.New("auth: invalid or tampered sealed token")
	ErrAccessDenied           = errors.New("auth: access denied")
)

// AuthError carries protocol-aware AWS and Azure wire error codes alongside the
// canonical error category so both auth.Middleware and bridgecore.Pipeline
// format exact SDK-compatible wire error responses and Layer 4 DENY records.
type AuthError struct {
	Kind       errmap.ErrorKind
	HTTPStatus int
	AWSCode    string
	AzureCode  string
	Message    string
	Cause      error
}

// Error implements error.
func (e *AuthError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return e.AWSCode
}

// Unwrap supports errors.Is and errors.As matching against sentinel errors.
func (e *AuthError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// WireCode returns the best non-empty error code for Layer 4 audit logging.
func (e *AuthError) WireCode() string {
	if e == nil {
		return ""
	}
	if e.AWSCode != "" {
		return e.AWSCode
	}
	if e.AzureCode != "" {
		return e.AzureCode
	}
	return string(e.Kind)
}

// ToDomainError converts e into an *errmap.DomainError for AWS or Azure wire formatting.
func (e *AuthError) ToDomainError(cloud Cloud) *errmap.DomainError {
	if e == nil {
		return nil
	}
	code := e.AWSCode
	if cloud == CloudAzure && e.AzureCode != "" {
		code = e.AzureCode
	}
	de := &errmap.DomainError{
		Kind:       e.Kind,
		Origin:     errmap.OriginBridgeAuth,
		Code:       code,
		Message:    e.Message,
		HTTPStatus: e.HTTPStatus,
		Cause:      e.Cause,
	}
	if cloud == CloudAzure && e.AzureCode == "AuthenticationFailed" && e.Message != "" {
		de.ExtraHeaders = map[string]string{
			"X-Ms-Authentication-Error-Detail": e.Message,
		}
	}
	return de
}

func newAuthError(cause error, kind errmap.ErrorKind, status int, awsCode, azureCode, msg string) *AuthError {
	if msg == "" && cause != nil {
		msg = cause.Error()
	}
	return &AuthError{
		Kind:       kind,
		HTTPStatus: status,
		AWSCode:    awsCode,
		AzureCode:  azureCode,
		Message:    msg,
		Cause:      cause,
	}
}

// AsAuthError converts any error (including bare sentinel errors) into a
// structured *AuthError with accurate wire codes and HTTP status.
func AsAuthError(err error) *AuthError {
	if err == nil {
		return nil
	}
	var ae *AuthError
	if errors.As(err, &ae) {
		return ae
	}
	switch {
	case errors.Is(err, ErrContentSHA256Mismatch):
		return newAuthError(err, errmap.KindChecksumMismatch, http.StatusBadRequest, "XAmzContentSHA256Mismatch", "Md5Mismatch", "The provided 'x-amz-content-sha256' header does not match what was computed.")
	case errors.Is(err, ErrExpiredToken):
		return newAuthError(err, errmap.KindExpiredToken, http.StatusForbidden, "ExpiredToken", "AuthenticationFailed", "The provided security token has expired.")
	case errors.Is(err, ErrRequestTimeTooSkewed):
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusForbidden, "RequestTimeTooSkewed", "AuthenticationFailed", "The difference between the request time and the current time is too large.")
	case errors.Is(err, ErrInvalidClientTokenId):
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusForbidden, "InvalidClientTokenId", "AuthenticationFailed", "The security token included in the request is invalid.")
	case errors.Is(err, ErrInvalidIdentityToken):
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusBadRequest, "InvalidIdentityToken", "AuthenticationFailed", "The web identity token that was passed could not be validated.")
	case errors.Is(err, ErrSignatureDoesNotMatch):
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusForbidden, "SignatureDoesNotMatch", "AuthenticationFailed", "The request signature we calculated does not match the signature you provided.")
	case errors.Is(err, ErrIncompleteSignature):
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusBadRequest, "IncompleteSignature", "AuthenticationFailed", "Authorization header or presigned parameters are malformed or incomplete.")
	case errors.Is(err, ErrAccessDenied):
		return newAuthError(err, errmap.KindPermissionDenied, http.StatusForbidden, "AccessDenied", "AuthorizationPermissionMismatch", "Access denied.")
	case errors.Is(err, ErrInvalidSAS), errors.Is(err, ErrInvalidSharedKey):
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusForbidden, "SignatureDoesNotMatch", "AuthenticationFailed", "Server failed to authenticate the request. Make sure the value of Authorization header or SAS signature is formed correctly.")
	case errors.Is(err, ErrInvalidActorToken),
		errors.Is(err, ErrUnknownKeyID),
		errors.Is(err, ErrUnsupportedAlgorithm),
		errors.Is(err, ErrTokenMissingExpiry),
		errors.Is(err, ErrTokenNotYetValid),
		errors.Is(err, ErrInvalidIssuer),
		errors.Is(err, ErrInvalidAudience),
		errors.Is(err, ErrJWKSStale),
		errors.Is(err, ErrInvalidSealedToken):
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusForbidden, "InvalidClientTokenId", "AuthenticationFailed", err.Error())
	default:
		return newAuthError(err, errmap.KindUnauthenticated, http.StatusForbidden, "MissingAuthenticationToken", "AuthenticationFailed", err.Error())
	}
}

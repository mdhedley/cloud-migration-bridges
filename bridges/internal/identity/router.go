package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxInboundBodyBytes = 4 << 20 // 4 MiB

// Handler multiplexes Cognito IDP JSON 1.1, OIDC Discovery/JWKS/OAuth2, and
// Identity Platform Blocking Functions on :8094.
type Handler struct {
	cfg       Config
	backend   Backend
	signer    *TokenSigner
	blocking  *BlockingClaimsHandler
	migration *MigrationHook
}

// NewHandler constructs an identity Handler.
func NewHandler(
	cfg Config,
	backend Backend,
	overflowStore OverflowStore,
	signer *TokenSigner,
	warnings UnmappedWarningRecorder,
) *Handler {
	if overflowStore == nil {
		if os, ok := backend.(OverflowStore); ok {
			overflowStore = os
		}
	}
	return &Handler{
		cfg:       cfg,
		backend:   backend,
		signer:    signer,
		blocking:  NewBlockingClaimsHandler(cfg, overflowStore, signer, warnings),
		migration: NewMigrationHook(cfg.MigrationHookURL, cfg.MigrationHookSecret),
	}
}

func hasAnyHeaderValue(h http.Header, name string) bool {
	for _, v := range h.Values(name) {
		if strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// SkipAuth selectively permits public OIDC/JWKS/OAuth2, Blocking webhooks, and
// public user-facing Cognito operations (verified in-handler) to reach the
// handler without outer STS/Bearer bridge headers, while keeping Admin* and
// CreateUserPool*/DeleteUserPool* gated by bridgecore/auth.
func (h *Handler) SkipAuth(r *http.Request, cls protocol.Classification) bool {
	if r == nil || r.URL == nil || cls.Service == "sts" {
		return false
	}
	if hasAnyHeaderValue(r.Header, auth.HeaderBridgeActorToken) {
		return false
	}
	if auth.IsSigV4Request(r) {
		return false
	}

	lowerPath := strings.ToLower(r.URL.Path)

	// 1. OIDC Discovery & JWKS (public GET/HEAD).
	if (r.Method == http.MethodGet || r.Method == http.MethodHead) && isOIDCDiscoveryOrJWKSPath(lowerPath) {
		if !hasAnyHeaderValue(r.Header, "Authorization") {
			return true
		}
	}

	// 2. OAuth2 endpoints (/oauth2/token, /oauth2/authorize, /oauth2/userInfo, and B2C tenant/policy equivalents).
	// /oauth2/userInfo verifies Bearer RS256 JWKS + validSince strictly inside the handler and emits 401 + WWW-Authenticate.
	if isOAuth2Route(lowerPath) {
		return true
	}

	// 3. Identity Platform Blocking Function webhooks (when no Authorization header is attached).
	if (lowerPath == "/_blocking/beforesignin" || lowerPath == "/_blocking/beforecreate") &&
		!hasAnyHeaderValue(r.Header, "Authorization") {
		return true
	}

	// 4. Public Cognito user-facing operations (when no outer Authorization header is attached).
	if cls.Service == "cognito-idp" && !hasAnyHeaderValue(r.Header, "Authorization") {
		switch cls.Operation {
		case "InitiateAuth",
			"RespondToAuthChallenge",
			"SignUp",
			"ConfirmSignUp",
			"ResendConfirmationCode",
			"ForgotPassword",
			"ConfirmForgotPassword",
			"GetUser",
			"UpdateUserAttributes",
			"ChangePassword",
			"GlobalSignOut":
			return true
		}
	}

	return false
}

// OperationClassifier classifies Cognito/OIDC/Blocking operations for CPGuard.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	if cls.Service == "cognito-idp" || strings.Contains(strings.ToLower(r.Header.Get("X-Amz-Target")), "cognito") {
		op := cls.Operation
		if op == "" {
			if _, parsedOp, ok := strings.Cut(r.Header.Get("X-Amz-Target"), "."); ok {
				op = strings.TrimSpace(parsedOp)
			}
		}
		switch op {
		case "CreateUserPool", "CreateUserPoolClient", "UpdateUserPool", "UpdateUserPoolClient":
			return cpguard.EvalRequest{
				Operation: op,
				Class:     cpguard.ClassControlWrite,
				Resource:  r.URL.Path,
				Checker: func(context.Context, string) (bool, error) {
					return false, nil
				},
			}, true
		case "DeleteUserPool", "DeleteUserPoolClient":
			return cpguard.EvalRequest{
				Operation: op,
				Class:     cpguard.ClassControlDestructive,
				Resource:  r.URL.Path,
			}, true
		case "DescribeUserPool", "DescribeUserPoolClient", "ListUserPools", "ListUserPoolClients":
			return cpguard.EvalRequest{
				Operation: op,
				Class:     cpguard.ClassControlRead,
				Resource:  r.URL.Path,
			}, true
		default:
			return cpguard.EvalRequest{
				Operation: op,
				Class:     cpguard.ClassData,
				Resource:  r.URL.Path,
			}, true
		}
	}
	return cpguard.EvalRequest{
		Operation: r.Method + " " + r.URL.Path,
		Class:     cpguard.ClassData,
		Resource:  r.URL.Path,
	}, true
}

// ExtractAuditTarget extracts Layer 4 audit target metadata.
func ExtractAuditTarget(r *http.Request, cls protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "identitytoolkit.googleapis.com"}
	}
	res := r.URL.Path
	if cls.Operation != "" {
		res = cls.Operation
	}
	gcpSvc := "identitytoolkit.googleapis.com"
	if strings.HasPrefix(strings.ToLower(r.URL.Path), "/_blocking/") {
		gcpSvc = "run.googleapis.com"
	}
	return audit.TargetInfo{
		Resource:   res,
		RawKey:     r.URL.Path,
		GCPService: gcpSvc,
	}
}

// ServeHTTP handles requests directly when invoked outside bridgecore.Pipeline.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := h.HandleError(w, r); err != nil {
		de := errmap.NormalizeDomainError(err)
		_ = errmap.WriteAWSJSON(w, de, errmap.AWSJSONOptions{Service: errmap.AWSJSONCognitoIDP})
	}
}

// HandleError dispatches inbound HTTP requests across OIDC, OAuth2, Blocking, and Cognito IDP.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	path := r.URL.Path
	lowerPath := strings.ToLower(path)
	base := strings.TrimRight(h.cfg.OIDCPublicIssuerBase, "/")

	// 1. Root OIDC Discovery
	if lowerPath == "/.well-known/openid-configuration" {
		return h.handleOIDCDiscovery(w, r,
			base,
			base+"/jwks.json",
			base+"/oauth2/authorize",
			base+"/oauth2/token",
			base+"/oauth2/userInfo",
		)
	}

	// 2. Entra External ID / B2C v2.0 OIDC Discovery: /{tenant}/{policy}/v2.0/.well-known/openid-configuration or /{tenant}/v2.0/.well-known/openid-configuration
	if tenant, policy, ok := parseEntraDiscoveryPath(path); ok {
		var prefix string
		if policy != "" {
			prefix = fmtBasePath(base, tenant, policy)
		} else {
			prefix = fmtBasePath(base, tenant)
		}
		return h.handleOIDCDiscovery(w, r,
			prefix+"/v2.0",
			prefix+"/discovery/v2.0/keys",
			prefix+"/oauth2/v2.0/authorize",
			prefix+"/oauth2/v2.0/token",
			prefix+"/oauth2/v2.0/userinfo",
		)
	}

	// 3. Cognito pool-scoped OIDC Discovery: /{poolId}/.well-known/openid-configuration
	if poolID, ok := parsePoolDiscoveryPath(path); ok {
		return h.handleOIDCDiscovery(w, r,
			base+"/"+poolID,
			base+"/"+poolID+"/.well-known/jwks.json",
			base+"/oauth2/authorize",
			base+"/oauth2/token",
			base+"/oauth2/userInfo",
		)
	}

	// 4. JWKS endpoints
	if lowerPath == "/jwks.json" ||
		lowerPath == "/.well-known/jwks.json" ||
		strings.HasSuffix(lowerPath, "/.well-known/jwks.json") ||
		strings.HasSuffix(lowerPath, "/discovery/v2.0/keys") {
		return h.handleJWKS(w, r)
	}

	// 5. OAuth2 Authorize / Token / UserInfo (root and Entra B2C tenant/policy scoped)
	if lowerPath == "/oauth2/authorize" || strings.HasSuffix(lowerPath, "/oauth2/v2.0/authorize") {
		return h.handleOAuth2Authorize(w, r)
	}
	if lowerPath == "/oauth2/token" {
		return h.handleOAuth2Token(w, r, "")
	}
	if tenant, policy, ok := parseEntraOAuth2Path(path, "/oauth2/v2.0/token"); ok {
		return h.handleOAuth2Token(w, r, fmtBasePath(base, tenant, policy)+"/v2.0")
	}
	if lowerPath == "/oauth2/userinfo" || strings.HasSuffix(lowerPath, "/oauth2/v2.0/userinfo") {
		return h.handleOAuth2UserInfo(w, r)
	}

	// 6. Blocking Function Webhooks
	if lowerPath == "/_blocking/beforesignin" || lowerPath == "/_blocking/beforecreate" {
		return h.blocking.Handle(w, r)
	}

	// 7. AWS Cognito IDP JSON-RPC 1.1 (POST / with X-Amz-Target)
	target := strings.TrimSpace(r.Header.Get("X-Amz-Target"))
	if prefix, op, ok := strings.Cut(target, "."); ok && strings.EqualFold(strings.TrimSpace(prefix), "AWSCognitoIdentityProviderService") {
		return h.handleCognitoIDP(w, r, strings.TrimSpace(op))
	}

	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		Origin:     errmap.OriginBridgeValidation,
		Code:       "ResourceNotFoundException",
		HTTPStatus: http.StatusNotFound,
		Message:    "unsupported identity bridge route: " + path,
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeValidation),
		},
	}
}

func isOIDCDiscoveryOrJWKSPath(lowerPath string) bool {
	return lowerPath == "/.well-known/openid-configuration" ||
		strings.HasSuffix(lowerPath, "/.well-known/openid-configuration") ||
		lowerPath == "/jwks.json" ||
		lowerPath == "/.well-known/jwks.json" ||
		strings.HasSuffix(lowerPath, "/.well-known/jwks.json") ||
		strings.HasSuffix(lowerPath, "/discovery/v2.0/keys")
}

func isOAuth2Route(lowerPath string) bool {
	return lowerPath == "/oauth2/token" ||
		lowerPath == "/oauth2/authorize" ||
		lowerPath == "/oauth2/userinfo" ||
		strings.HasSuffix(lowerPath, "/oauth2/v2.0/token") ||
		strings.HasSuffix(lowerPath, "/oauth2/v2.0/authorize") ||
		strings.HasSuffix(lowerPath, "/oauth2/v2.0/userinfo")
}

func parsePoolDiscoveryPath(path string) (string, bool) {
	trimmed := strings.Trim(path, "/")
	segs := strings.Split(trimmed, "/")
	if len(segs) == 3 && segs[0] != "" && segs[1] == ".well-known" && strings.EqualFold(segs[2], "openid-configuration") {
		return segs[0], true
	}
	return "", false
}

func parseEntraDiscoveryPath(path string) (tenant, policy string, ok bool) {
	trimmed := strings.Trim(path, "/")
	segs := strings.Split(trimmed, "/")
	if len(segs) == 5 && segs[0] != "" && segs[1] != "" && strings.EqualFold(segs[2], "v2.0") && segs[3] == ".well-known" && strings.EqualFold(segs[4], "openid-configuration") {
		return segs[0], segs[1], true
	}
	if len(segs) == 4 && segs[0] != "" && strings.EqualFold(segs[1], "v2.0") && segs[2] == ".well-known" && strings.EqualFold(segs[3], "openid-configuration") {
		return segs[0], "", true
	}
	return "", "", false
}

func parseEntraOAuth2Path(path, suffix string) (tenant, policy string, ok bool) {
	lower := strings.ToLower(path)
	if !strings.HasSuffix(lower, suffix) {
		return "", "", false
	}
	prefix := strings.Trim(path[:len(path)-len(suffix)], "/")
	segs := strings.Split(prefix, "/")
	if len(segs) == 2 && segs[0] != "" && segs[1] != "" {
		return segs[0], segs[1], true
	}
	if len(segs) == 1 && segs[0] != "" {
		return segs[0], "", true
	}
	return "", "", false
}

func fmtBasePath(base string, parts ...string) string {
	out := strings.TrimRight(base, "/")
	for _, p := range parts {
		if p != "" {
			out += "/" + p
		}
	}
	return out
}

func decodeLimitedJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxInboundBodyBytes {
		return io.ErrShortBuffer
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeInternal)
		http.Error(w, "internal encoding error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(status))
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

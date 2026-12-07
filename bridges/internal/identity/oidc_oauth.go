package identity

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

func (h *Handler) handleOIDCDiscovery(w http.ResponseWriter, r *http.Request, issuer, jwksURI, authEP, tokenEP, userInfoEP string) error {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return nil
	}
	doc := map[string]any{
		"issuer":                                issuer,
		"jwks_uri":                              jwksURI,
		"authorization_endpoint":                authEP,
		"token_endpoint":                        tokenEP,
		"userinfo_endpoint":                     userInfoEP,
		"response_types_supported":              []string{"code", "id_token", "token id_token"},
		"subject_types_supported":               []string{"public"},
		"id_token_signing_alg_values_supported": []string{"RS256"},
		"scopes_supported":                      []string{"openid", "profile", "email", "offline_access"},
		"token_endpoint_auth_methods_supported": []string{"client_secret_post", "client_secret_basic", "none"},
		"claims_supported": []string{
			"sub", "iss", "aud", "exp", "iat", "email", "email_verified",
			"cognito:username", "cognito:groups", "oid", "tid", "roles",
		},
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=300")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_ = json.NewEncoder(w).Encode(doc)
	}
	return nil
}

func (h *Handler) handleJWKS(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method_not_allowed"})
		return nil
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=300")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(h.signer.JWKSJSON())
	}
	return nil
}

func (h *Handler) handleOAuth2Authorize(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	clientID := strings.TrimSpace(q.Get("client_id"))
	if clientID == "" {
		clientID = h.cfg.DefaultClientID
	}
	redirectURI := strings.TrimSpace(q.Get("redirect_uri"))
	state := strings.TrimSpace(q.Get("state"))
	scope := strings.TrimSpace(q.Get("scope"))
	nonce := strings.TrimSpace(q.Get("nonce"))
	loginHint := strings.TrimSpace(q.Get("login_hint"))
	username := loginHint
	if username == "" {
		username = DefaultE2EUser
	}
	u, err := h.backend.LookupByEmailOrUsername(r.Context(), username)
	if err != nil {
		if loginHint != "" {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "user not found")
			return nil
		}
		users, lerr := h.backend.ListUsers(r.Context(), "", 1)
		if lerr != nil || len(users) == 0 {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "no user available for authorization")
			return nil
		}
		u = users[0]
	}
	if u.Disabled {
		writeOAuth2Error(w, http.StatusForbidden, "access_denied", "user is disabled")
		return nil
	}
	if u.ForceChangePassword {
		writeOAuth2Error(w, http.StatusForbidden, "access_denied", "password change required before authorization")
		return nil
	}

	code := h.signer.CreateAuthCode(u, clientID, redirectURI, scope, nonce)
	if redirectURI != "" {
		safeTarget, ok := validateOAuthRedirectURI(redirectURI, r.Host, code, state)
		if !ok {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "redirect_uri is not allowed")
			return nil
		}
		http.Redirect(w, r, safeTarget, http.StatusFound)
		return nil
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"code":  code,
		"state": state,
	})
	return nil
}

func validateOAuthRedirectURI(rawURI, reqHost, code, state string) (string, bool) {
	parsed, err := url.Parse(rawURI)
	if err != nil || parsed.User != nil {
		return "", false
	}
	var safeScheme string
	switch strings.ToLower(parsed.Scheme) {
	case "http":
		safeScheme = "http"
	case "https":
		safeScheme = "https"
	default:
		return "", false
	}
	host := parsed.Hostname()
	if host == "" {
		return "", false
	}
	// Restrict redirects to loopback callbacks (RFC 8252) or the request's own host.
	allowedHost := false
	switch strings.ToLower(host) {
	case "localhost", "127.0.0.1", "::1":
		allowedHost = true
	default:
		if reqHost != "" && strings.EqualFold(parsed.Host, reqHost) {
			allowedHost = true
		}
	}
	if !allowedHost {
		return "", false
	}
	safeHost := parsed.Hostname()
	if port := parsed.Port(); port != "" {
		if strings.Contains(safeHost, ":") {
			safeHost = "[" + safeHost + "]:" + port
		} else {
			safeHost = safeHost + ":" + port
		}
	} else if strings.Contains(safeHost, ":") {
		safeHost = "[" + safeHost + "]"
	}
	params := parsed.Query()
	params.Set("code", code)
	if state != "" {
		params.Set("state", state)
	}
	clean := &url.URL{
		Scheme:   safeScheme,
		Host:     safeHost,
		Path:     parsed.Path,
		RawQuery: params.Encode(),
	}
	return clean.String(), true
}

func (h *Handler) handleOAuth2Token(w http.ResponseWriter, r *http.Request, issuerOverride string) error {
	if r.Method != http.MethodPost {
		writeOAuth2Error(w, http.StatusMethodNotAllowed, "invalid_request", "POST method is required")
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "failed reading token request")
		return nil
	}

	params := make(map[string]string)
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	if strings.Contains(ct, "application/json") || (strings.HasPrefix(strings.TrimSpace(string(raw)), "{") && !strings.Contains(ct, "x-www-form-urlencoded")) {
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "malformed JSON token request")
			return nil
		}
		for k, v := range m {
			if s, ok := v.(string); ok {
				params[k] = s
			}
		}
	} else {
		vals, err := url.ParseQuery(string(raw))
		if err != nil {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "malformed form token request")
			return nil
		}
		for k := range vals {
			params[k] = vals.Get(k)
		}
	}

	authHdr, hdrErr := auth.ExtractSingleAuthorizationHeader(r.Header)
	if hdrErr != nil {
		writeOAuth2Error(w, http.StatusUnauthorized, "invalid_client", "conflicting or multiple Authorization headers")
		return nil
	}
	clientID := strings.TrimSpace(params["client_id"])
	if basicID, _, ok := parseBasicAuth(authHdr); ok && clientID == "" {
		clientID = basicID
	}
	if clientID == "" {
		clientID = h.cfg.DefaultClientID
	}

	issuer := issuerOverride
	if issuer == "" {
		issuer = strings.TrimRight(h.cfg.OIDCPublicIssuerBase, "/")
	}

	grantType := strings.TrimSpace(params["grant_type"])
	switch grantType {
	case "password":
		username := strings.TrimSpace(params["username"])
		password := params["password"]
		u, err := h.backend.SignInWithPassword(r.Context(), username, password)
		if err != nil {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_grant", "invalid username or password")
			return nil
		}
		if u.ForceChangePassword {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_grant", "Password change required before OAuth2 password grant")
			return nil
		}
		return h.writeOAuth2TokenResponse(w, u, issuer, clientID, "")

	case "refresh_token":
		rtok := strings.TrimSpace(params["refresh_token"])
		if rtok == "" {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "refresh_token is required")
			return nil
		}
		entry, err := h.signer.ValidateRefreshToken(rtok, func(uid string) int64 {
			u, lerr := h.backend.LookupByID(r.Context(), uid)
			if lerr != nil || u.Disabled || u.ForceChangePassword {
				return 1<<62 - 1
			}
			return u.ValidSince
		})
		if err != nil {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_grant", err.Error())
			return nil
		}
		u, err := h.backend.LookupByID(r.Context(), entry.UID)
		if err != nil || u.Disabled || u.ForceChangePassword {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_grant", "user unavailable")
			return nil
		}
		return h.writeOAuth2TokenResponse(w, u, issuer, clientID, rtok)

	case "authorization_code":
		code := strings.TrimSpace(params["code"])
		if code == "" {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "code is required")
			return nil
		}
		entry, err := h.signer.ConsumeAuthCode(code, params["client_id"], params["redirect_uri"])
		if err != nil {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_grant", err.Error())
			return nil
		}
		u, err := h.backend.LookupByID(r.Context(), entry.UID)
		if err != nil || u.Disabled || u.ForceChangePassword {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_grant", "user unavailable")
			return nil
		}
		return h.writeOAuth2TokenResponse(w, u, issuer, clientID, "")

	case "client_credentials":
		cid := strings.TrimSpace(params["client_id"])
		if basicID, _, ok := parseBasicAuth(authHdr); ok && cid == "" {
			cid = basicID
		}
		if cid == "" {
			writeOAuth2Error(w, http.StatusBadRequest, "invalid_client", "client_id is required")
			return nil
		}
		scope := strings.TrimSpace(params["scope"])
		if scope == "" {
			scope = "openid"
		}
		tok, err := h.signer.MintClientCredentialsToken(cid, issuer, scope, defaultTokenTTL)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"access_token": tok,
			"token_type":   "Bearer",
			"expires_in":   3600,
			"scope":        scope,
		})
		return nil

	case "":
		writeOAuth2Error(w, http.StatusBadRequest, "invalid_request", "grant_type is required")
		return nil

	default:
		writeOAuth2Error(w, http.StatusBadRequest, "unsupported_grant_type", fmt.Sprintf("unsupported grant_type %q", grantType))
		return nil
	}
}

func (h *Handler) writeOAuth2TokenResponse(w http.ResponseWriter, u *UserRecord, issuer, clientID, existingRefresh string) error {
	idTok, accTok, refTok, err := h.signer.MintCognitoTokens(u, issuer, clientID, nil, defaultTokenTTL)
	if err != nil {
		return err
	}
	if existingRefresh != "" {
		refTok = existingRefresh
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token":  accTok,
		"id_token":      idTok,
		"refresh_token": refTok,
		"token_type":    "Bearer",
		"expires_in":    3600,
		"scope":         "openid profile email",
	})
	return nil
}

func (h *Handler) handleOAuth2UserInfo(w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		writeOAuth2Error(w, http.StatusMethodNotAllowed, "invalid_request", "GET or POST is required")
		return nil
	}
	rawAuth, err := auth.ExtractSingleAuthorizationHeader(r.Header)
	if err != nil {
		writeUserInfoUnauthorized(w, "conflicting or multiple Authorization headers")
		return nil
	}
	token, isBearer := auth.ParseBearerToken(rawAuth)
	if !isBearer || token == "" {
		writeUserInfoUnauthorized(w, "missing or malformed bearer token")
		return nil
	}
	claims, err := h.signer.VerifyToken(r.Context(), token)
	if err != nil {
		writeUserInfoUnauthorized(w, "invalid or expired access token")
		return nil
	}
	tokenUse, _ := claims.Raw["token_use"].(string)
	if !strings.EqualFold(strings.TrimSpace(tokenUse), "access") {
		writeUserInfoUnauthorized(w, "invalid or expired access token")
		return nil
	}

	u, err := h.backend.LookupByID(r.Context(), claims.Subject)
	if err != nil {
		writeUserInfoUnauthorized(w, "token subject not found")
		return nil
	}
	if u.Disabled {
		writeUserInfoUnauthorized(w, "user is disabled")
		return nil
	}
	if err := h.signer.CheckValidSince(claims, u.ValidSince); err != nil {
		writeUserInfoUnauthorized(w, "token has been revoked")
		return nil
	}

	resp := map[string]any{
		"sub":              u.LocalID,
		"oid":              u.LocalID,
		"email":            u.Email,
		"email_verified":   u.EmailVerified,
		"cognito:username": u.Username,
	}
	if u.DisplayName != "" {
		resp["name"] = u.DisplayName
	}
	if u.TenantID != "" {
		resp["tid"] = u.TenantID
	}
	if len(u.Groups) > 0 {
		resp["cognito:groups"] = u.Groups
	}
	writeJSON(w, http.StatusOK, resp)
	return nil
}

func writeUserInfoUnauthorized(w http.ResponseWriter, desc string) {
	w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token", error_description="`+desc+`"`)
	errmap.SetOriginHeader(w.Header(), errmap.OriginBridgeAuth)
	writeOAuth2Error(w, http.StatusUnauthorized, "invalid_token", desc)
}

func writeOAuth2Error(w http.ResponseWriter, status int, errCode, desc string) {
	if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		origin := errmap.StatusFallbackOrigin(status)
		switch status {
		case http.StatusUnauthorized, http.StatusForbidden:
			origin = errmap.OriginBridgeAuth
		case http.StatusBadRequest:
			origin = errmap.OriginBridgeValidation
		}
		errmap.SetOriginHeader(w.Header(), origin)
	}
	writeJSON(w, status, map[string]string{
		"error":             errCode,
		"error_description": desc,
	})
}

func parseBasicAuth(hdr string) (id, secret string, ok bool) {
	if len(hdr) <= 6 || !strings.EqualFold(hdr[:6], "Basic ") {
		return "", "", false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(hdr[6:]))
	if err != nil {
		return "", "", false
	}
	parts := strings.SplitN(string(decoded), ":", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	return parts[0], parts[1], true
}

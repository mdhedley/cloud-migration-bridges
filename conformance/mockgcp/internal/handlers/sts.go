package handlers

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

const (
	grantTypeTokenExchange = "urn:ietf:params:oauth:grant-type:token-exchange"
	grantTypeRefreshToken  = "refresh_token"
	tokenTypeAccessToken   = "urn:ietf:params:oauth:token-type:access_token"
)

// STSHandler implements RFC 8693 /v1/token and IAMCredentials :generateAccessToken.
type STSHandler struct {
	Stats *state.Stats
	seq   atomic.Int64
}

type stsTokenReq struct {
	GrantType          string `json:"grant_type"`
	GrantTypeCamel     string `json:"grantType"`
	SubjectToken       string `json:"subject_token"`
	SubjectTokenCamel  string `json:"subjectToken"`
	SubjectTokenType   string `json:"subject_token_type"`
	SubjectTypeCamel   string `json:"subjectTokenType"`
	Audience           string `json:"audience"`
	RequestedTokenType string `json:"requested_token_type"`
	RequestedTypeCamel string `json:"requestedTokenType"`
	Scope              string `json:"scope"`
	RefreshToken       string `json:"refresh_token"`
	RefreshTokenCamel  string `json:"refreshToken"`
}

// HandleToken handles POST /v1/token (both application/x-www-form-urlencoded and application/json).
func (h *STSHandler) HandleToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeOAuthError(w, http.StatusMethodNotAllowed, "invalid_request", "POST required")
		return
	}

	raw, err := readLimitedBody(r)
	if err != nil {
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "failed reading token request")
		return
	}

	var grantType, subjectToken, audience, scope, refreshToken string
	ct := strings.ToLower(r.Header.Get("Content-Type"))
	trimmed := strings.TrimSpace(string(raw))

	if strings.Contains(ct, "application/json") || (strings.HasPrefix(trimmed, "{") && !strings.Contains(ct, "x-www-form-urlencoded")) {
		var req stsTokenReq
		if err := json.Unmarshal(raw, &req); err != nil {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "malformed JSON token request")
			return
		}
		grantType = firstNonEmpty(req.GrantType, req.GrantTypeCamel)
		subjectToken = firstNonEmpty(req.SubjectToken, req.SubjectTokenCamel)
		audience = req.Audience
		scope = req.Scope
		refreshToken = firstNonEmpty(req.RefreshToken, req.RefreshTokenCamel)
	} else {
		vals, err := url.ParseQuery(string(raw))
		if err != nil {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "malformed form token request")
			return
		}
		grantType = vals.Get("grant_type")
		subjectToken = vals.Get("subject_token")
		audience = vals.Get("audience")
		scope = vals.Get("scope")
		refreshToken = vals.Get("refresh_token")
	}

	switch grantType {
	case grantTypeTokenExchange:
		if strings.TrimSpace(subjectToken) == "" {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "subject_token is required for token exchange")
			return
		}
	case grantTypeRefreshToken:
		if strings.TrimSpace(refreshToken) == "" && strings.TrimSpace(subjectToken) == "" {
			writeOAuthError(w, http.StatusBadRequest, "invalid_request", "refresh_token is required")
			return
		}
		if subjectToken == "" {
			subjectToken = refreshToken
		}
	case "":
		writeOAuthError(w, http.StatusBadRequest, "invalid_request", "grant_type is required")
		return
	default:
		writeOAuthError(w, http.StatusBadRequest, "unsupported_grant_type", fmt.Sprintf("unsupported grant_type %q", grantType))
		return
	}

	n := h.Stats.STSExchanges.Add(1)
	seq := h.seq.Add(1)
	subject := extractJWTSubject(subjectToken)
	if subject == "" {
		subject = subjectToken
	}
	_ = audience
	_ = scope

	tok := fmt.Sprintf("ya29.mockgcp.%s.%d.%d", shortSHA256Hex(subject, 12), n, seq)
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token":      tok,
		"issued_token_type": tokenTypeAccessToken,
		"token_type":        "Bearer",
		"expires_in":        3600,
	})
}

// HandleGenerateAccessToken implements IAMCredentials POST /v1/projects/{project}/serviceAccounts/{sa}:generateAccessToken.
func (h *STSHandler) HandleGenerateAccessToken(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}

	var req struct {
		Scope     []string `json:"scope"`
		Lifetime  string   `json:"lifetime"`
		Delegates []string `json:"delegates"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}

	lifetime := 3600 * time.Second
	if req.Lifetime != "" {
		if d, err := time.ParseDuration(req.Lifetime); err == nil && d > 0 {
			lifetime = d
		}
	}

	resourcePath, _ := splitResourceAction(r.URL.Path)
	sa := resourcePath
	if idx := strings.LastIndex(resourcePath, "/serviceAccounts/"); idx >= 0 {
		sa = resourcePath[idx+len("/serviceAccounts/"):]
	}
	if decoded, err := url.PathUnescape(sa); err == nil && decoded != "" {
		sa = decoded
	}

	h.Stats.IAMTokenCalls.Add(1)
	seq := h.seq.Add(1)
	exp := time.Now().UTC().Add(lifetime).Format(time.RFC3339Nano)
	writeJSON(w, http.StatusOK, map[string]any{
		"accessToken": fmt.Sprintf("ya29.impersonated.%s.%d", shortSHA256Hex(sa, 12), seq),
		"expireTime":  exp,
	})
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func extractJWTSubject(tok string) string {
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return ""
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return ""
	}
	var claims map[string]any
	if json.Unmarshal(raw, &claims) != nil {
		return ""
	}
	for _, k := range []string{"email", "sub", "upn", "oid"} {
		if v, ok := claims[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

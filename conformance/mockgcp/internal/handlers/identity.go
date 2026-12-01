package handlers

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

type identityUser struct {
	LocalID          string           `json:"localId"`
	Email            string           `json:"email"`
	DisplayName      string           `json:"displayName,omitempty"`
	Password         string           `json:"-"`
	EmailVerified    bool             `json:"emailVerified"`
	Disabled         bool             `json:"disabled,omitempty"`
	ValidSince       string           `json:"validSince,omitempty"`
	CustomAttributes string           `json:"customAttributes,omitempty"`
	TenantID         string           `json:"tenantId,omitempty"`
	PhoneNumber      string           `json:"phoneNumber,omitempty"`
	MfaInfo          []map[string]any `json:"mfaInfo,omitempty"`
}

type oobCodeEntry struct {
	Code        string
	Email       string
	LocalID     string
	RequestType string
	Used        bool
}

type mfaSession struct {
	Credential      string
	LocalID         string
	MfaEnrollmentID string
	ExpectedCode    string
}

// IdentityHandler implements GCP Identity Platform (identitytoolkit v1) endpoints.
type IdentityHandler struct {
	Stats        *state.Stats
	mu           sync.RWMutex
	usersByID    map[string]*identityUser
	usersByEmail map[string]*identityUser
	tokens       map[string]string
	oobCodes     map[string]*oobCodeEntry
	mfaPending   map[string]*mfaSession
	seq          atomic.Int64
}

// NewIdentityHandler initializes an IdentityHandler.
func NewIdentityHandler(stats *state.Stats) *IdentityHandler {
	return &IdentityHandler{
		Stats:        stats,
		usersByID:    make(map[string]*identityUser),
		usersByEmail: make(map[string]*identityUser),
		tokens:       make(map[string]string),
		oobCodes:     make(map[string]*oobCodeEntry),
		mfaPending:   make(map[string]*mfaSession),
	}
}

func (h *IdentityHandler) Handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}
	h.Stats.IdentityCalls.Add(1)

	res, action := splitResourceAction(r.URL.Path)
	switch {
	case strings.HasSuffix(res, "/mfaSignIn") && action == "start":
		h.mfaSignInStart(w, r)
	case strings.HasSuffix(res, "/mfaSignIn") && action == "finalize":
		h.mfaSignInFinalize(w, r)
	case action == "signUp":
		h.signUp(w, r)
	case action == "signInWithPassword":
		h.signInWithPassword(w, r)
	case action == "signInWithCustomToken":
		h.signInWithCustomToken(w, r)
	case action == "lookup":
		h.lookup(w, r)
	case action == "update":
		h.update(w, r)
	case action == "delete":
		h.deleteUser(w, r)
	case action == "sendOobCode":
		h.sendOobCode(w, r)
	case action == "resetPassword":
		h.resetPassword(w, r)
	case action == "batchCreate":
		h.batchCreate(w, r)
	case action == "batchGet":
		h.batchGet(w, r)
	case action == "revokeRefreshTokens":
		h.revokeRefreshTokens(w, r)
	default:
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Identity Platform action: "+action)
	}
}

func normalizeIdentityEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

func (h *IdentityHandler) signUp(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Email       string `json:"email"`
		Password    string `json:"password"`
		DisplayName string `json:"displayName"`
		TenantID    string `json:"tenantId"`
	}
	if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.Email) == "" {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "email is required")
		return
	}
	email := strings.TrimSpace(req.Email)
	emailKey := normalizeIdentityEmail(email)
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.usersByEmail[emailKey]; exists {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "EMAIL_EXISTS")
		return
	}
	id := fmt.Sprintf("uid-%d", h.seq.Add(1))
	tenantID := req.TenantID
	if tenantID == "" {
		tenantID = extractTenantFromPath(r.URL.Path)
	}
	u := &identityUser{
		LocalID:     id,
		Email:       email,
		DisplayName: req.DisplayName,
		Password:    req.Password,
		TenantID:    tenantID,
	}
	h.usersByID[id] = u
	h.usersByEmail[emailKey] = u
	idTok := fmt.Sprintf("mock-id-token-%s-%d", id, h.seq.Add(1))
	refTok := fmt.Sprintf("mock-refresh-token-%s-%d", id, h.seq.Add(1))
	h.tokens[idTok] = id
	writeJSON(w, http.StatusOK, map[string]any{
		"localId":      id,
		"email":        u.Email,
		"displayName":  u.DisplayName,
		"idToken":      idTok,
		"refreshToken": refTok,
		"expiresIn":    "3600",
	})
}

func (h *IdentityHandler) signInWithPassword(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	u, ok := h.usersByEmail[normalizeIdentityEmail(req.Email)]
	if !ok {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "EMAIL_NOT_FOUND")
		return
	}
	if u.Disabled {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "USER_DISABLED")
		return
	}
	if req.Password == "" || u.Password == "" || req.Password != u.Password {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "INVALID_PASSWORD")
		return
	}
	idTok := fmt.Sprintf("mock-id-token-%s-%d", u.LocalID, h.seq.Add(1))
	refTok := fmt.Sprintf("mock-refresh-token-%s-%d", u.LocalID, h.seq.Add(1))
	h.tokens[idTok] = u.LocalID
	resp := map[string]any{
		"localId":      u.LocalID,
		"email":        u.Email,
		"displayName":  u.DisplayName,
		"idToken":      idTok,
		"refreshToken": refTok,
		"expiresIn":    "3600",
		"registered":   true,
	}
	if u.ValidSince != "" {
		resp["validSince"] = u.ValidSince
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *IdentityHandler) signInWithCustomToken(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Token             string `json:"token"`
		ReturnSecureToken bool   `json:"returnSecureToken"`
		TenantID          string `json:"tenantId"`
	}
	if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.Token) == "" {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "INVALID_CUSTOM_TOKEN")
		return
	}

	uid := extractCustomTokenUID(req.Token)
	if uid == "" {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "INVALID_CUSTOM_TOKEN")
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	isNew := false
	u, ok := h.usersByID[uid]
	if !ok {
		if byEmail, okEmail := h.usersByEmail[normalizeIdentityEmail(uid)]; okEmail {
			u = byEmail
			ok = true
		}
	}
	if !ok {
		isNew = true
		tenantID := req.TenantID
		if tenantID == "" {
			tenantID = extractTenantFromPath(r.URL.Path)
		}
		u = &identityUser{
			LocalID:  uid,
			TenantID: tenantID,
		}
		h.usersByID[uid] = u
	}
	if u.Disabled {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "USER_DISABLED")
		return
	}
	idTok := fmt.Sprintf("mock-id-token-%s-%d", u.LocalID, h.seq.Add(1))
	refTok := fmt.Sprintf("mock-refresh-token-%s-%d", u.LocalID, h.seq.Add(1))
	h.tokens[idTok] = u.LocalID
	writeJSON(w, http.StatusOK, map[string]any{
		"localId":      u.LocalID,
		"idToken":      idTok,
		"refreshToken": refTok,
		"expiresIn":    "3600",
		"isNewUser":    isNew,
	})
}

func (h *IdentityHandler) mfaSignInStart(w http.ResponseWriter, r *http.Request) {
	var req struct {
		MfaPendingCredential string         `json:"mfaPendingCredential"`
		MfaEnrollmentID      string         `json:"mfaEnrollmentId"`
		LocalID              string         `json:"localId"`
		PhoneSignInInfo      map[string]any `json:"phoneSignInInfo"`
		TotpSignInInfo       map[string]any `json:"totpSignInInfo"`
	}
	if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.MfaPendingCredential) == "" {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "MISSING_MFA_PENDING_CREDENTIAL")
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	sessID := fmt.Sprintf("mfa-session-%d", h.seq.Add(1))
	h.mfaPending[req.MfaPendingCredential] = &mfaSession{
		Credential:      req.MfaPendingCredential,
		LocalID:         req.LocalID,
		MfaEnrollmentID: req.MfaEnrollmentID,
	}
	h.mfaPending[sessID] = h.mfaPending[req.MfaPendingCredential]

	resp := map[string]any{
		"sessionInfo": sessID,
	}
	if req.PhoneSignInInfo != nil {
		resp["phoneResponseInfo"] = map[string]any{"sessionInfo": sessID}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (h *IdentityHandler) mfaSignInFinalize(w http.ResponseWriter, r *http.Request) {
	var req struct {
		MfaPendingCredential  string `json:"mfaPendingCredential"`
		LocalID               string `json:"localId"`
		Email                 string `json:"email"`
		PhoneVerificationInfo struct {
			SessionInfo string `json:"sessionInfo"`
			Code        string `json:"code"`
		} `json:"phoneVerificationInfo"`
		TotpVerificationInfo struct {
			VerificationCode string `json:"verificationCode"`
		} `json:"totpVerificationInfo"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}

	code := strings.TrimSpace(req.TotpVerificationInfo.VerificationCode)
	if code == "" {
		code = strings.TrimSpace(req.PhoneVerificationInfo.Code)
	}
	if code == "" || code == "000000" || strings.EqualFold(code, "invalid") {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "INVALID_CODE")
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	uid := req.LocalID
	if sess, ok := h.mfaPending[req.MfaPendingCredential]; ok {
		if uid == "" {
			uid = sess.LocalID
		}
		if sess.ExpectedCode != "" && code != sess.ExpectedCode {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "INVALID_CODE")
			return
		}
	} else if sess, ok := h.mfaPending[req.PhoneVerificationInfo.SessionInfo]; ok && uid == "" {
		uid = sess.LocalID
	}

	var u *identityUser
	if uid != "" {
		u = h.usersByID[uid]
	}
	if u == nil && req.Email != "" {
		u = h.usersByEmail[normalizeIdentityEmail(req.Email)]
	}
	if u == nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "USER_NOT_FOUND")
		return
	}
	if u.Disabled {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "USER_DISABLED")
		return
	}

	idTok := fmt.Sprintf("mock-id-token-%s-%d", u.LocalID, h.seq.Add(1))
	refTok := fmt.Sprintf("mock-refresh-token-%s-%d", u.LocalID, h.seq.Add(1))
	h.tokens[idTok] = u.LocalID
	writeJSON(w, http.StatusOK, map[string]any{
		"localId":      u.LocalID,
		"email":        u.Email,
		"idToken":      idTok,
		"refreshToken": refTok,
		"expiresIn":    "3600",
	})
}

func (h *IdentityHandler) lookup(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDToken string   `json:"idToken"`
		LocalID []string `json:"localId"`
		Email   []string `json:"email"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	found := make([]*identityUser, 0)
	seen := make(map[string]struct{})
	addUser := func(u *identityUser) {
		if u == nil {
			return
		}
		if _, dup := seen[u.LocalID]; dup {
			return
		}
		seen[u.LocalID] = struct{}{}
		found = append(found, u)
	}
	if req.IDToken != "" {
		if uid, ok := h.tokens[req.IDToken]; ok {
			if u, ok := h.usersByID[uid]; ok {
				addUser(u)
			}
		}
	}
	for _, id := range req.LocalID {
		if u, ok := h.usersByID[id]; ok {
			addUser(u)
		}
	}
	for _, em := range req.Email {
		if u, ok := h.usersByEmail[normalizeIdentityEmail(em)]; ok {
			addUser(u)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": found})
}

func (h *IdentityHandler) update(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDToken          string  `json:"idToken"`
		LocalID          string  `json:"localId"`
		DisplayName      string  `json:"displayName"`
		Email            string  `json:"email"`
		Password         string  `json:"password"`
		DisableUser      *bool   `json:"disableUser"`
		EmailVerified    *bool   `json:"emailVerified"`
		CustomAttributes *string `json:"customAttributes"`
		ValidSince       *string `json:"validSince"`
		PhoneNumber      *string `json:"phoneNumber"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	uid := req.LocalID
	if uid == "" && req.IDToken != "" {
		uid = h.tokens[req.IDToken]
	}
	u, ok := h.usersByID[uid]
	if !ok {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "USER_NOT_FOUND")
		return
	}
	if req.DisplayName != "" {
		u.DisplayName = req.DisplayName
	}
	if newEmail := strings.TrimSpace(req.Email); newEmail != "" {
		newKey := normalizeIdentityEmail(newEmail)
		if existing, exists := h.usersByEmail[newKey]; exists && existing.LocalID != u.LocalID {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "EMAIL_EXISTS")
			return
		}
		if u.Email != "" {
			delete(h.usersByEmail, normalizeIdentityEmail(u.Email))
		}
		u.Email = newEmail
		h.usersByEmail[newKey] = u
	}
	if req.Password != "" {
		u.Password = req.Password
	}
	if req.DisableUser != nil {
		u.Disabled = *req.DisableUser
	}
	if req.EmailVerified != nil {
		u.EmailVerified = *req.EmailVerified
	}
	if req.CustomAttributes != nil {
		u.CustomAttributes = *req.CustomAttributes
	}
	if req.ValidSince != nil {
		u.ValidSince = *req.ValidSince
	}
	if req.PhoneNumber != nil {
		u.PhoneNumber = *req.PhoneNumber
	}
	writeJSON(w, http.StatusOK, u)
}

func (h *IdentityHandler) deleteUser(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDToken string `json:"idToken"`
		LocalID string `json:"localId"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	uid := req.LocalID
	if uid == "" && req.IDToken != "" {
		uid = h.tokens[req.IDToken]
	}
	if u, ok := h.usersByID[uid]; ok {
		if u.Email != "" {
			delete(h.usersByEmail, normalizeIdentityEmail(u.Email))
		}
		delete(h.usersByID, uid)
		for tok, owner := range h.tokens {
			if owner == uid {
				delete(h.tokens, tok)
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (h *IdentityHandler) sendOobCode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RequestType string `json:"requestType"`
		Email       string `json:"email"`
		IDToken     string `json:"idToken"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	var u *identityUser
	if req.Email != "" {
		u = h.usersByEmail[normalizeIdentityEmail(req.Email)]
	} else if req.IDToken != "" {
		if uid, ok := h.tokens[req.IDToken]; ok {
			u = h.usersByID[uid]
		}
	}
	if u == nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "EMAIL_NOT_FOUND")
		return
	}
	reqType := strings.TrimSpace(req.RequestType)
	if reqType == "" {
		reqType = "PASSWORD_RESET"
	}
	code := fmt.Sprintf("oob-%d", h.seq.Add(1))
	h.oobCodes[code] = &oobCodeEntry{
		Code:        code,
		Email:       u.Email,
		LocalID:     u.LocalID,
		RequestType: reqType,
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"email":   u.Email,
		"oobCode": code,
	})
}

func (h *IdentityHandler) resetPassword(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OobCode     string `json:"oobCode"`
		NewPassword string `json:"newPassword"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.oobCodes[req.OobCode]
	if !ok || entry.Used {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "INVALID_OOB_CODE")
		return
	}
	u := h.usersByID[entry.LocalID]
	if u == nil && entry.Email != "" {
		u = h.usersByEmail[normalizeIdentityEmail(entry.Email)]
	}
	if u == nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "USER_NOT_FOUND")
		return
	}
	entry.Used = true
	if req.NewPassword != "" {
		u.Password = req.NewPassword
	} else if entry.RequestType == "VERIFY_EMAIL" {
		u.EmailVerified = true
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"email":       u.Email,
		"requestType": entry.RequestType,
	})
}

func (h *IdentityHandler) batchCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Users []struct {
			LocalID          string           `json:"localId"`
			Email            string           `json:"email"`
			DisplayName      string           `json:"displayName"`
			RawPassword      string           `json:"rawPassword"`
			Password         string           `json:"password"`
			EmailVerified    bool             `json:"emailVerified"`
			Disabled         bool             `json:"disabled"`
			CustomAttributes string           `json:"customAttributes"`
			TenantID         string           `json:"tenantId"`
			PhoneNumber      string           `json:"phoneNumber"`
			ValidSince       string           `json:"validSince"`
			MfaInfo          []map[string]any `json:"mfaInfo"`
		} `json:"users"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	pathTenant := extractTenantFromPath(r.URL.Path)

	h.mu.Lock()
	defer h.mu.Unlock()
	errs := make([]map[string]any, 0)
	for i, item := range req.Users {
		id := item.LocalID
		if id == "" {
			id = fmt.Sprintf("uid-%d", h.seq.Add(1))
		}
		if _, dupID := h.usersByID[id]; dupID {
			errs = append(errs, map[string]any{"index": i, "message": "DUPLICATE_LOCAL_ID"})
			continue
		}
		if item.Email != "" {
			if _, dupEmail := h.usersByEmail[normalizeIdentityEmail(item.Email)]; dupEmail {
				errs = append(errs, map[string]any{"index": i, "message": "EMAIL_EXISTS"})
				continue
			}
		}
		pw := item.RawPassword
		if pw == "" {
			pw = item.Password
		}
		tenantID := item.TenantID
		if tenantID == "" {
			tenantID = pathTenant
		}
		u := &identityUser{
			LocalID:          id,
			Email:            strings.TrimSpace(item.Email),
			DisplayName:      item.DisplayName,
			Password:         pw,
			EmailVerified:    item.EmailVerified,
			Disabled:         item.Disabled,
			ValidSince:       item.ValidSince,
			CustomAttributes: item.CustomAttributes,
			TenantID:         tenantID,
			PhoneNumber:      item.PhoneNumber,
			MfaInfo:          item.MfaInfo,
		}
		h.usersByID[id] = u
		if u.Email != "" {
			h.usersByEmail[normalizeIdentityEmail(u.Email)] = u
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"error": errs})
}

func (h *IdentityHandler) batchGet(w http.ResponseWriter, r *http.Request) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]*identityUser, 0, len(h.usersByID))
	for _, u := range h.usersByID {
		out = append(out, u)
	}
	writeJSON(w, http.StatusOK, map[string]any{"userInfo": out})
}

func (h *IdentityHandler) revokeRefreshTokens(w http.ResponseWriter, r *http.Request) {
	var req struct {
		LocalID string `json:"localId"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if u, ok := h.usersByID[req.LocalID]; ok {
		now := time.Now().UTC().Unix()
		if prev, err := strconv.ParseInt(u.ValidSince, 10, 64); err == nil && now <= prev {
			now = prev + 1
		}
		u.ValidSince = strconv.FormatInt(now, 10)
		for tok, owner := range h.tokens {
			if owner == req.LocalID {
				delete(h.tokens, tok)
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{})
}

func extractTenantFromPath(p string) string {
	idx := strings.Index(p, "/tenants/")
	if idx < 0 {
		return ""
	}
	rest := p[idx+len("/tenants/"):]
	if slash := strings.IndexByte(rest, '/'); slash >= 0 {
		return rest[:slash]
	}
	return rest
}

func extractCustomTokenUID(tok string) string {
	parts := strings.Split(tok, ".")
	if len(parts) == 3 {
		if raw, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
			var claims map[string]any
			if json.Unmarshal(raw, &claims) == nil {
				for _, k := range []string{"uid", "sub"} {
					if v, ok := claims[k].(string); ok && strings.TrimSpace(v) != "" {
						return strings.TrimSpace(v)
					}
				}
			}
		}
	}
	trimmed := strings.TrimSpace(tok)
	if !strings.Contains(trimmed, ".") && trimmed != "" {
		return trimmed
	}
	return ""
}

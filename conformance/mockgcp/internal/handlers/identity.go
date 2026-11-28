package handlers

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/mdhedley/gcp-migration-bridges/conformance/mockgcp/internal/state"
)

type identityUser struct {
	LocalID       string `json:"localId"`
	Email         string `json:"email"`
	DisplayName   string `json:"displayName,omitempty"`
	Password      string `json:"-"`
	EmailVerified bool   `json:"emailVerified"`
	Disabled      bool   `json:"disabled,omitempty"`
	ValidSince    string `json:"validSince,omitempty"`
}

// IdentityHandler implements GCP Identity Platform (identitytoolkit v1) endpoints.
type IdentityHandler struct {
	Stats        *state.Stats
	mu           sync.RWMutex
	usersByID    map[string]*identityUser
	usersByEmail map[string]*identityUser
	tokens       map[string]string
	seq          atomic.Int64
}

// NewIdentityHandler initializes an IdentityHandler.
func NewIdentityHandler(stats *state.Stats) *IdentityHandler {
	return &IdentityHandler{
		Stats:        stats,
		usersByID:    make(map[string]*identityUser),
		usersByEmail: make(map[string]*identityUser),
		tokens:       make(map[string]string),
	}
}

func (h *IdentityHandler) Handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}
	h.Stats.IdentityCalls.Add(1)

	_, action := splitResourceAction(r.URL.Path)
	switch action {
	case "signUp":
		h.signUp(w, r)
	case "signInWithPassword":
		h.signInWithPassword(w, r)
	case "lookup":
		h.lookup(w, r)
	case "update":
		h.update(w, r)
	case "delete":
		h.deleteUser(w, r)
	case "sendOobCode":
		h.sendOobCode(w, r)
	case "resetPassword":
		h.resetPassword(w, r)
	case "batchCreate":
		h.batchCreate(w, r)
	case "batchGet":
		h.batchGet(w, r)
	case "revokeRefreshTokens":
		h.revokeRefreshTokens(w, r)
	default:
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Identity Platform action: "+action)
	}
}

func (h *IdentityHandler) signUp(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Email       string `json:"email"`
		Password    string `json:"password"`
		DisplayName string `json:"displayName"`
	}
	if err := decodeJSONBody(r, &req); err != nil || strings.TrimSpace(req.Email) == "" {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "email is required")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.usersByEmail[req.Email]; exists {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "EMAIL_EXISTS")
		return
	}
	id := fmt.Sprintf("uid-%d", h.seq.Add(1))
	u := &identityUser{
		LocalID:     id,
		Email:       req.Email,
		DisplayName: req.DisplayName,
		Password:    req.Password,
	}
	h.usersByID[id] = u
	h.usersByEmail[req.Email] = u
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
	u, ok := h.usersByEmail[req.Email]
	if !ok {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "EMAIL_NOT_FOUND")
		return
	}
	if u.Disabled {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "USER_DISABLED")
		return
	}
	if u.Password != "" && req.Password != u.Password {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "INVALID_PASSWORD")
		return
	}
	idTok := fmt.Sprintf("mock-id-token-%s-%d", u.LocalID, h.seq.Add(1))
	refTok := fmt.Sprintf("mock-refresh-token-%s-%d", u.LocalID, h.seq.Add(1))
	h.tokens[idTok] = u.LocalID
	writeJSON(w, http.StatusOK, map[string]any{
		"localId":      u.LocalID,
		"email":        u.Email,
		"displayName":  u.DisplayName,
		"idToken":      idTok,
		"refreshToken": refTok,
		"expiresIn":    "3600",
		"registered":   true,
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
	var found []*identityUser
	if req.IDToken != "" {
		if uid, ok := h.tokens[req.IDToken]; ok {
			if u, ok := h.usersByID[uid]; ok {
				found = append(found, u)
			}
		}
	}
	for _, id := range req.LocalID {
		if u, ok := h.usersByID[id]; ok {
			found = append(found, u)
		}
	}
	for _, em := range req.Email {
		if u, ok := h.usersByEmail[em]; ok {
			found = append(found, u)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": found})
}

func (h *IdentityHandler) update(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDToken     string `json:"idToken"`
		LocalID     string `json:"localId"`
		DisplayName string `json:"displayName"`
		Email       string `json:"email"`
		Password    string `json:"password"`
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
	if req.Email != "" && req.Email != u.Email {
		delete(h.usersByEmail, u.Email)
		u.Email = req.Email
		h.usersByEmail[u.Email] = u
	}
	if req.Password != "" {
		u.Password = req.Password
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
		delete(h.usersByEmail, u.Email)
		delete(h.usersByID, uid)
	}
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (h *IdentityHandler) sendOobCode(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RequestType string `json:"requestType"`
		Email       string `json:"email"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"email": req.Email})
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
	writeJSON(w, http.StatusOK, map[string]any{"requestType": "PASSWORD_RESET"})
}

func (h *IdentityHandler) batchCreate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Users []struct {
			LocalID     string `json:"localId"`
			Email       string `json:"email"`
			DisplayName string `json:"displayName"`
		} `json:"users"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, item := range req.Users {
		id := item.LocalID
		if id == "" {
			id = fmt.Sprintf("uid-%d", h.seq.Add(1))
		}
		u := &identityUser{LocalID: id, Email: item.Email, DisplayName: item.DisplayName}
		h.usersByID[id] = u
		if item.Email != "" {
			h.usersByEmail[item.Email] = u
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"error": []any{}})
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
		u.ValidSince = fmt.Sprintf("%d", h.seq.Add(1))
	}
	writeJSON(w, http.StatusOK, map[string]any{})
}

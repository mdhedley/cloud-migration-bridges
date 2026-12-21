package handlers

import (
	"encoding/base64"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

type paramVersion struct {
	Name       string `json:"name"`
	CreateTime string `json:"createTime"`
	Disabled   bool   `json:"disabled,omitempty"`
	Payload    struct {
		Data string `json:"data"`
	} `json:"payload"`
}

type paramEntry struct {
	Name       string            `json:"name"`
	Format     string            `json:"format,omitempty"`
	CreateTime string            `json:"createTime"`
	Labels     map[string]string `json:"labels,omitempty"`
	Versions   []*paramVersion   `json:"-"`
}

// ParameterManagerHandler implements GCP Parameter Manager v1 in memory.
type ParameterManagerHandler struct {
	Stats  *state.Stats
	mu     sync.RWMutex
	params map[string]*paramEntry
}

// NewParameterManagerHandler initializes a ParameterManagerHandler.
func NewParameterManagerHandler(stats *state.Stats) *ParameterManagerHandler {
	return &ParameterManagerHandler{
		Stats:  stats,
		params: make(map[string]*paramEntry),
	}
}

func (h *ParameterManagerHandler) Handle(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	basePath, action := splitResourceAction(path)
	h.Stats.ParameterCalls.Add(1)

	if strings.HasSuffix(basePath, "/parameters") && action == "" {
		switch r.Method {
		case http.MethodPost:
			h.createParam(w, r, basePath)
		case http.MethodGet:
			h.listParams(w, r, basePath)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	if strings.Contains(basePath, "/versions/") {
		idx := strings.Index(basePath, "/versions/")
		paramName := basePath[:idx]
		verID := basePath[idx+len("/versions/"):]

		if action == "render" && r.Method == http.MethodGet {
			if mockIAMDenies(r.Header.Get("X-Goog-Request-Reason"), paramName) {
				writeGoogleError(w, http.StatusForbidden, "PERMISSION_DENIED", "mockgcp IAM denied access to parameter")
				return
			}
			h.renderVersion(w, paramName, verID)
			return
		}
		switch r.Method {
		case http.MethodGet:
			if mockIAMDenies(r.Header.Get("X-Goog-Request-Reason"), paramName) {
				writeGoogleError(w, http.StatusForbidden, "PERMISSION_DENIED", "mockgcp IAM denied access to parameter")
				return
			}
			h.getVersion(w, paramName, verID)
		case http.MethodDelete:
			h.deleteVersion(w, paramName, verID)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	if strings.HasSuffix(basePath, "/versions") && action == "" {
		paramName := strings.TrimSuffix(basePath, "/versions")
		switch r.Method {
		case http.MethodPost:
			h.createVersion(w, r, paramName)
		case http.MethodGet:
			h.listVersions(w, paramName)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	if strings.Contains(basePath, "/parameters/") && action == "" {
		switch r.Method {
		case http.MethodGet:
			h.getParam(w, basePath)
		case http.MethodPatch:
			h.patchParam(w, r, basePath)
		case http.MethodDelete:
			h.deleteParam(w, basePath)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Parameter Manager path: "+r.URL.Path)
}

func (h *ParameterManagerHandler) createParam(w http.ResponseWriter, r *http.Request, parentPath string) {
	id := strings.TrimSpace(r.URL.Query().Get("parameterId"))
	if id == "" {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "parameterId query parameter is required")
		return
	}
	var req struct {
		Format string            `json:"format"`
		Labels map[string]string `json:"labels"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}
	if req.Format == "" {
		req.Format = "UNFORMATTED"
	}
	fullName := parentPath + "/" + id

	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.params[fullName]; exists {
		writeGoogleError(w, http.StatusConflict, "ALREADY_EXISTS", "parameter already exists")
		return
	}
	entry := &paramEntry{
		Name:       fullName,
		Format:     req.Format,
		CreateTime: time.Now().UTC().Format(time.RFC3339Nano),
		Labels:     cloneStringMap(req.Labels),
	}
	h.params[fullName] = entry
	writeJSON(w, http.StatusOK, entry)
}

func (h *ParameterManagerHandler) listParams(w http.ResponseWriter, r *http.Request, parentPath string) {
	prefix := parentPath + "/"
	filter := strings.TrimSpace(r.URL.Query().Get("filter"))

	h.mu.RLock()
	defer h.mu.RUnlock()
	var keys []string
	for k, p := range h.params {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if filter != "" && !matchesParamFilter(p, filter) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*paramEntry, 0, len(keys))
	for _, k := range keys {
		out = append(out, h.params[k])
	}
	writeJSON(w, http.StatusOK, map[string]any{"parameters": out})
}

func matchesParamFilter(p *paramEntry, filter string) bool {
	if strings.HasPrefix(filter, "labels.") {
		rest := strings.TrimPrefix(filter, "labels.")
		if kv := strings.SplitN(rest, "=", 2); len(kv) == 2 {
			return p.Labels[strings.TrimSpace(kv[0])] == strings.Trim(strings.TrimSpace(kv[1]), `"`)
		}
	}
	return strings.Contains(p.Name, filter)
}

func (h *ParameterManagerHandler) getParam(w http.ResponseWriter, name string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	p, ok := h.params[name]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (h *ParameterManagerHandler) patchParam(w http.ResponseWriter, r *http.Request, name string) {
	var req struct {
		Format string            `json:"format"`
		Labels map[string]string `json:"labels"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	p, ok := h.params[name]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	if req.Format != "" {
		p.Format = req.Format
	}
	if req.Labels != nil {
		p.Labels = cloneStringMap(req.Labels)
	}
	writeJSON(w, http.StatusOK, p)
}

func (h *ParameterManagerHandler) deleteParam(w http.ResponseWriter, name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.params[name]; !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	delete(h.params, name)
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (h *ParameterManagerHandler) createVersion(w http.ResponseWriter, r *http.Request, paramName string) {
	verID := strings.TrimSpace(r.URL.Query().Get("parameterVersionId"))
	if verID == "" {
		verID = "v1"
	}
	var req struct {
		Disabled bool `json:"disabled"`
		Payload  struct {
			Data string `json:"data"`
		} `json:"payload"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}
	if _, err := base64.StdEncoding.DecodeString(req.Payload.Data); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "payload.data must be valid base64")
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	p, ok := h.params[paramName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	ver := &paramVersion{
		Name:       paramName + "/versions/" + verID,
		CreateTime: time.Now().UTC().Format(time.RFC3339Nano),
		Disabled:   req.Disabled,
	}
	ver.Payload.Data = req.Payload.Data
	p.Versions = append(p.Versions, ver)
	writeJSON(w, http.StatusOK, ver)
}

func (h *ParameterManagerHandler) listVersions(w http.ResponseWriter, paramName string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	p, ok := h.params[paramName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"parameterVersions": p.Versions})
}

func (h *ParameterManagerHandler) getVersion(w http.ResponseWriter, paramName, verID string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	p, ok := h.params[paramName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	target := paramName + "/versions/" + verID
	for _, v := range p.Versions {
		if v.Name == target {
			writeJSON(w, http.StatusOK, v)
			return
		}
	}
	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter version not found")
}

func (h *ParameterManagerHandler) renderVersion(w http.ResponseWriter, paramName, verID string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	p, ok := h.params[paramName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	var chosen *paramVersion
	if verID == "latest" && len(p.Versions) > 0 {
		chosen = p.Versions[len(p.Versions)-1]
	} else {
		target := paramName + "/versions/" + verID
		for _, v := range p.Versions {
			if v.Name == target {
				chosen = v
				break
			}
		}
	}
	if chosen == nil {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter version not found")
		return
	}
	raw, _ := base64.StdEncoding.DecodeString(chosen.Payload.Data)
	writeJSON(w, http.StatusOK, map[string]any{
		"parameterVersion": chosen.Name,
		"payload": map[string]any{
			"data": chosen.Payload.Data,
		},
		"renderedPayload": base64.StdEncoding.EncodeToString(raw),
	})
}

func (h *ParameterManagerHandler) deleteVersion(w http.ResponseWriter, paramName, verID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p, ok := h.params[paramName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter not found")
		return
	}
	target := paramName + "/versions/" + verID
	for i, v := range p.Versions {
		if v.Name == target {
			p.Versions = append(p.Versions[:i], p.Versions[i+1:]...)
			writeJSON(w, http.StatusOK, map[string]any{})
			return
		}
	}
	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "parameter version not found")
}

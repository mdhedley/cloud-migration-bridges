package handlers

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

type secretVersion struct {
	Name       string `json:"name"`
	VersionID  string `json:"-"`
	State      string `json:"state"`
	CreateTime string `json:"createTime"`
	DataB64    string `json:"-"`
}

type secretEntry struct {
	Name           string            `json:"name"`
	CreateTime     string            `json:"createTime"`
	Replication    map[string]any    `json:"replication"`
	Labels         map[string]string `json:"labels,omitempty"`
	Annotations    map[string]string `json:"annotations,omitempty"`
	VersionAliases map[string]string `json:"versionAliases,omitempty"`
	Versions       []*secretVersion  `json:"-"`
	NextVersion    int               `json:"-"`
}

// SecretManagerHandler implements GCP Secret Manager v1 in memory.
type SecretManagerHandler struct {
	Stats   *state.Stats
	mu      sync.RWMutex
	secrets map[string]*secretEntry
}

// NewSecretManagerHandler constructs a SecretManagerHandler.
func NewSecretManagerHandler(stats *state.Stats) *SecretManagerHandler {
	return &SecretManagerHandler{
		Stats:   stats,
		secrets: make(map[string]*secretEntry),
	}
}

func (h *SecretManagerHandler) Handle(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	basePath, action := splitResourceAction(path)

	// POST /v1/projects/{p}/secrets?secretId={id}
	if strings.HasSuffix(basePath, "/secrets") && action == "" {
		switch r.Method {
		case http.MethodPost:
			h.createSecret(w, r, basePath)
		case http.MethodGet:
			h.listSecrets(w, basePath)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	// .../secrets/{id}:addVersion
	if action == "addVersion" && r.Method == http.MethodPost {
		h.addVersion(w, r, basePath)
		return
	}

	// .../secrets/{id}/versions/{ver}:access|disable|enable|destroy
	if strings.Contains(basePath, "/versions/") {
		idx := strings.Index(basePath, "/versions/")
		secretName := basePath[:idx]
		verSpec := basePath[idx+len("/versions/"):]

		switch action {
		case "access":
			if r.Method != http.MethodGet {
				writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "GET required")
				return
			}
			if mockIAMDenies(r.Header.Get("X-Goog-Request-Reason"), secretName) {
				writeGoogleError(w, http.StatusForbidden, "PERMISSION_DENIED", "mockgcp IAM denied access to secret")
				return
			}
			h.accessVersion(w, secretName, verSpec)
		case "disable":
			h.setVersionState(w, secretName, verSpec, "DISABLED")
		case "enable":
			h.setVersionState(w, secretName, verSpec, "ENABLED")
		case "destroy":
			h.setVersionState(w, secretName, verSpec, "DESTROYED")
		case "":
			if r.Method == http.MethodGet {
				h.getVersion(w, secretName, verSpec)
			} else {
				writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
			}
		default:
			writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unknown secret version action: "+action)
		}
		return
	}

	// .../secrets/{id}/versions
	if strings.HasSuffix(basePath, "/versions") && r.Method == http.MethodGet {
		secretName := strings.TrimSuffix(basePath, "/versions")
		h.listVersions(w, secretName)
		return
	}

	// .../secrets/{id}
	if strings.Contains(basePath, "/secrets/") && action == "" {
		switch r.Method {
		case http.MethodGet:
			h.getSecret(w, basePath)
		case http.MethodPatch:
			h.patchSecret(w, r, basePath)
		case http.MethodDelete:
			h.deleteSecret(w, basePath)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Secret Manager path: "+r.URL.Path)
}

func (h *SecretManagerHandler) createSecret(w http.ResponseWriter, r *http.Request, parentSecretsPath string) {
	secretID := strings.TrimSpace(r.URL.Query().Get("secretId"))
	if secretID == "" {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "secretId query parameter is required")
		return
	}
	var req struct {
		Replication    map[string]any    `json:"replication"`
		Labels         map[string]string `json:"labels"`
		Annotations    map[string]string `json:"annotations"`
		VersionAliases map[string]string `json:"versionAliases"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}
	if req.Replication == nil {
		req.Replication = map[string]any{"automatic": map[string]any{}}
	}

	fullName := parentSecretsPath + "/" + secretID
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.secrets[fullName]; exists {
		writeGoogleError(w, http.StatusConflict, "ALREADY_EXISTS", "secret already exists: "+fullName)
		return
	}
	entry := &secretEntry{
		Name:           fullName,
		CreateTime:     time.Now().UTC().Format(time.RFC3339Nano),
		Replication:    req.Replication,
		Labels:         cloneStringMap(req.Labels),
		Annotations:    cloneStringMap(req.Annotations),
		VersionAliases: cloneStringMap(req.VersionAliases),
		NextVersion:    1,
	}
	h.secrets[fullName] = entry
	writeJSON(w, http.StatusOK, entry)
}

func (h *SecretManagerHandler) listSecrets(w http.ResponseWriter, parentSecretsPath string) {
	prefix := parentSecretsPath + "/"
	h.mu.RLock()
	defer h.mu.RUnlock()
	var keys []string
	for k := range h.secrets {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	items := make([]*secretEntry, 0, len(keys))
	for _, k := range keys {
		items = append(items, h.secrets[k])
	}
	writeJSON(w, http.StatusOK, map[string]any{"secrets": items})
}

func (h *SecretManagerHandler) getSecret(w http.ResponseWriter, name string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	entry, ok := h.secrets[name]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found: "+name)
		return
	}
	writeJSON(w, http.StatusOK, entry)
}

func (h *SecretManagerHandler) patchSecret(w http.ResponseWriter, r *http.Request, name string) {
	var req struct {
		Labels         map[string]string `json:"labels"`
		Annotations    map[string]string `json:"annotations"`
		VersionAliases map[string]string `json:"versionAliases"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}
	mask := r.URL.Query().Get("updateMask")

	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.secrets[name]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found: "+name)
		return
	}
	if mask == "" || strings.Contains(mask, "labels") {
		if req.Labels != nil {
			entry.Labels = cloneStringMap(req.Labels)
		}
	}
	if mask == "" || strings.Contains(mask, "annotations") {
		if req.Annotations != nil {
			entry.Annotations = cloneStringMap(req.Annotations)
		}
	}
	if mask == "" || strings.Contains(mask, "version_aliases") || strings.Contains(mask, "versionAliases") {
		if req.VersionAliases != nil {
			if entry.VersionAliases == nil {
				entry.VersionAliases = make(map[string]string)
			}
			for k, v := range req.VersionAliases {
				entry.VersionAliases[k] = v
			}
		}
	}
	writeJSON(w, http.StatusOK, entry)
}

func (h *SecretManagerHandler) deleteSecret(w http.ResponseWriter, name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.secrets[name]; !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found: "+name)
		return
	}
	delete(h.secrets, name)
	writeJSON(w, http.StatusOK, map[string]any{})
}

func (h *SecretManagerHandler) addVersion(w http.ResponseWriter, r *http.Request, secretName string) {
	var req struct {
		Payload struct {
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
	entry, ok := h.secrets[secretName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found: "+secretName)
		return
	}
	verID := strconv.Itoa(entry.NextVersion)
	entry.NextVersion++
	ver := &secretVersion{
		Name:       fmt.Sprintf("%s/versions/%s", secretName, verID),
		VersionID:  verID,
		State:      "ENABLED",
		CreateTime: time.Now().UTC().Format(time.RFC3339Nano),
		DataB64:    req.Payload.Data,
	}
	entry.Versions = append(entry.Versions, ver)
	writeJSON(w, http.StatusOK, ver)
}

func (h *SecretManagerHandler) resolveVersionLocked(entry *secretEntry, spec string) (*secretVersion, bool) {
	if resolved, ok := entry.VersionAliases[spec]; ok {
		spec = resolved
	}
	if spec == "latest" {
		for i := len(entry.Versions) - 1; i >= 0; i-- {
			if entry.Versions[i].State == "ENABLED" {
				return entry.Versions[i], true
			}
		}
		if len(entry.Versions) > 0 {
			return entry.Versions[len(entry.Versions)-1], true
		}
		return nil, false
	}
	for _, v := range entry.Versions {
		if v.VersionID == spec {
			return v, true
		}
	}
	return nil, false
}

func (h *SecretManagerHandler) accessVersion(w http.ResponseWriter, secretName, verSpec string) {
	h.mu.RLock()
	entry, ok := h.secrets[secretName]
	if !ok {
		h.mu.RUnlock()
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found: "+secretName)
		return
	}
	ver, found := h.resolveVersionLocked(entry, verSpec)
	if !found {
		h.mu.RUnlock()
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret version not found: "+verSpec)
		return
	}
	verName := ver.Name
	verState := ver.State
	dataB64 := ver.DataB64
	h.mu.RUnlock()

	if verState != "ENABLED" {
		writeGoogleError(w, http.StatusBadRequest, "FAILED_PRECONDITION", "secret version is "+verState)
		return
	}
	raw, _ := base64.StdEncoding.DecodeString(dataB64)
	h.Stats.SecretAccessCalls.Add(1)
	writeJSON(w, http.StatusOK, map[string]any{
		"name": verName,
		"payload": map[string]any{
			"data":       dataB64,
			"dataCrc32c": crc32cString(raw),
		},
	})
}

func (h *SecretManagerHandler) getVersion(w http.ResponseWriter, secretName, verSpec string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	entry, ok := h.secrets[secretName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found")
		return
	}
	ver, found := h.resolveVersionLocked(entry, verSpec)
	if !found {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret version not found")
		return
	}
	writeJSON(w, http.StatusOK, ver)
}

func (h *SecretManagerHandler) listVersions(w http.ResponseWriter, secretName string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	entry, ok := h.secrets[secretName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"versions": entry.Versions})
}

func (h *SecretManagerHandler) setVersionState(w http.ResponseWriter, secretName, verSpec, targetState string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	entry, ok := h.secrets[secretName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret not found")
		return
	}
	ver, found := h.resolveVersionLocked(entry, verSpec)
	if !found {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "secret version not found")
		return
	}
	ver.State = targetState
	if targetState == "DESTROYED" {
		ver.DataB64 = ""
	}
	writeJSON(w, http.StatusOK, ver)
}

func mockIAMDenies(requestReason, resource string) bool {
	lr := strings.ToLower(strings.TrimSpace(resource))
	lp := strings.ToLower(strings.TrimSpace(requestReason))
	if lp == "" || lp == "anonymous" || lp == "workload-passthrough" {
		return false
	}
	if strings.Contains(lp, "denied") {
		return true
	}
	return strings.Contains(lr, "tenant-a") && !strings.Contains(lp, "tenant-a")
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

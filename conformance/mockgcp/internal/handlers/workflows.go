package handlers

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/conformance/mockgcp/internal/state"
)

type workflowExecution struct {
	Name       string           `json:"name"`
	State      string           `json:"state"`
	Argument   string           `json:"argument,omitempty"`
	Result     string           `json:"result,omitempty"`
	StartTime  string           `json:"startTime"`
	EndTime    string           `json:"endTime,omitempty"`
	CallbackID string           `json:"callbackId,omitempty"`
	Steps      []map[string]any `json:"-"`
}

// WorkflowsHandler implements Cloud Workflows Executions v1 and human-callback waking.
type WorkflowsHandler struct {
	Stats *state.Stats
	mu    sync.RWMutex
	execs map[string]*workflowExecution
	byCB  map[string]string
	seq   atomic.Int64
}

// NewWorkflowsHandler initializes a WorkflowsHandler.
func NewWorkflowsHandler(stats *state.Stats) *WorkflowsHandler {
	return &WorkflowsHandler{
		Stats: stats,
		execs: make(map[string]*workflowExecution),
		byCB:  make(map[string]string),
	}
}

func (h *WorkflowsHandler) Handle(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/_mockgcp/workflows/callbacks/") {
		cbID := strings.TrimPrefix(r.URL.Path, "/_mockgcp/workflows/callbacks/")
		h.handleCallback(w, r, cbID)
		return
	}

	path := strings.TrimPrefix(r.URL.Path, "/v1/")
	basePath, action := splitResourceAction(path)

	if strings.HasSuffix(basePath, "/executions") && action == "" {
		switch r.Method {
		case http.MethodPost:
			h.createExecution(w, r, basePath)
		case http.MethodGet:
			h.listExecutions(w, basePath)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	if strings.HasSuffix(basePath, "/stepEntries") && r.Method == http.MethodGet {
		h.getStepEntries(w, strings.TrimSuffix(basePath, "/stepEntries"))
		return
	}

	if action == "cancel" && r.Method == http.MethodPost {
		h.mu.Lock()
		defer h.mu.Unlock()
		ex, ok := h.execs[basePath]
		if !ok {
			writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "execution not found")
			return
		}
		if ex.State == "ACTIVE" {
			ex.State = "CANCELLED"
			ex.EndTime = time.Now().UTC().Format(time.RFC3339Nano)
		}
		writeJSON(w, http.StatusOK, ex)
		return
	}

	if strings.Contains(basePath, "/executions/") && r.Method == http.MethodGet {
		h.getExecution(w, basePath)
		return
	}

	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Workflows path: "+r.URL.Path)
}

func (h *WorkflowsHandler) getStepEntries(w http.ResponseWriter, execName string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ex, ok := h.execs[execName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "execution not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"stepEntries": ex.Steps})
}

func (h *WorkflowsHandler) getExecution(w http.ResponseWriter, execName string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	ex, ok := h.execs[execName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "execution not found")
		return
	}
	writeJSON(w, http.StatusOK, ex)
}

func (h *WorkflowsHandler) createExecution(w http.ResponseWriter, r *http.Request, executionsParent string) {
	var req struct {
		Argument string `json:"argument"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}

	n := h.seq.Add(1)
	name := fmt.Sprintf("%s/exec-%d", executionsParent, n)
	now := time.Now().UTC().Format(time.RFC3339Nano)

	ex := &workflowExecution{
		Name:      name,
		Argument:  req.Argument,
		StartTime: now,
		Steps: []map[string]any{
			{
				"name":       name + "/stepEntries/1",
				"step":       "init",
				"state":      "STATE_SUCCEEDED",
				"createTime": now,
			},
		},
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if strings.Contains(req.Argument, "waitForCallback") || strings.Contains(req.Argument, "callback") {
		cbID := fmt.Sprintf("cb-%d", n)
		ex.State = "ACTIVE"
		ex.CallbackID = cbID
		h.byCB[cbID] = name
		h.execs[name] = ex
	} else {
		ex.State = "SUCCEEDED"
		ex.Result = `{"status":"completed"}`
		ex.EndTime = now
		h.execs[name] = ex
	}

	h.Stats.WorkflowExecutions.Add(1)
	writeJSON(w, http.StatusOK, ex)
}

func (h *WorkflowsHandler) listExecutions(w http.ResponseWriter, parent string) {
	prefix := parent + "/"
	h.mu.RLock()
	defer h.mu.RUnlock()
	var keys []string
	for k := range h.execs {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]*workflowExecution, 0, len(keys))
	for _, k := range keys {
		out = append(out, h.execs[k])
	}
	writeJSON(w, http.StatusOK, map[string]any{"executions": out})
}

func (h *WorkflowsHandler) handleCallback(w http.ResponseWriter, r *http.Request, cbID string) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}
	raw, _ := readLimitedBody(r)
	h.mu.Lock()
	defer h.mu.Unlock()
	execName, ok := h.byCB[cbID]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "callback not found")
		return
	}
	ex := h.execs[execName]
	now := time.Now().UTC().Format(time.RFC3339Nano)
	ex.State = "SUCCEEDED"
	ex.EndTime = now
	if len(strings.TrimSpace(string(raw))) > 0 {
		ex.Result = string(raw)
	} else {
		ex.Result = `{"callback":"resumed"}`
	}
	ex.Steps = append(ex.Steps, map[string]any{
		"name":       execName + "/stepEntries/2",
		"step":       "callback_resumed",
		"state":      "STATE_SUCCEEDED",
		"createTime": now,
	})
	writeJSON(w, http.StatusOK, ex)
}

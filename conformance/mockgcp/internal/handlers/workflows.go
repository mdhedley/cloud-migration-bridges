package handlers

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

type workflowExecError struct {
	Payload string `json:"payload,omitempty"`
	Context string `json:"context,omitempty"`
}

type workflowExecution struct {
	Name       string             `json:"name"`
	State      string             `json:"state"`
	Argument   string             `json:"argument,omitempty"`
	Result     string             `json:"result,omitempty"`
	Error      *workflowExecError `json:"error,omitempty"`
	StartTime  string             `json:"startTime"`
	EndTime    string             `json:"endTime,omitempty"`
	CallbackID string             `json:"callbackId,omitempty"`
	Steps      []map[string]any   `json:"-"`
}

type workflowDefinition struct {
	Name           string            `json:"name"`
	Description    string            `json:"description,omitempty"`
	State          string            `json:"state"`
	RevisionID     string            `json:"revisionId,omitempty"`
	CreateTime     string            `json:"createTime"`
	UpdateTime     string            `json:"updateTime"`
	SourceContents string            `json:"sourceContents,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	ServiceAccount string            `json:"serviceAccount,omitempty"`
}

// WorkflowsHandler implements Cloud Workflows v1 CRUD, Executions v1, and human-callback waking.
type WorkflowsHandler struct {
	Stats     *state.Stats
	mu        sync.RWMutex
	workflows map[string]*workflowDefinition
	execs     map[string]*workflowExecution
	byCB      map[string]string
	cbWaits   map[string]*callbackWaitState
	seq       atomic.Int64
}

// NewWorkflowsHandler initializes a WorkflowsHandler.
func NewWorkflowsHandler(stats *state.Stats) *WorkflowsHandler {
	return &WorkflowsHandler{
		Stats:     stats,
		workflows: make(map[string]*workflowDefinition),
		execs:     make(map[string]*workflowExecution),
		byCB:      make(map[string]string),
		cbWaits:   make(map[string]*callbackWaitState),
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
			h.listExecutions(w, r, basePath)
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

	// Workflows collection: projects/{p}/locations/{l}/workflows
	if strings.HasSuffix(basePath, "/workflows") && action == "" {
		switch r.Method {
		case http.MethodPost:
			h.createWorkflow(w, r, basePath)
		case http.MethodGet:
			h.listWorkflows(w, basePath)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	// Single workflow resource: projects/{p}/locations/{l}/workflows/{wf}
	if isWorkflowSinglePath(basePath) && action == "" {
		switch r.Method {
		case http.MethodGet:
			h.getWorkflow(w, basePath)
		case http.MethodPatch:
			h.updateWorkflow(w, r, basePath)
		case http.MethodDelete:
			h.deleteWorkflow(w, basePath)
		default:
			writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "method not allowed")
		}
		return
	}

	writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "unsupported Workflows path: "+r.URL.Path)
}

func isWorkflowSinglePath(basePath string) bool {
	segs := strings.Split(strings.Trim(basePath, "/"), "/")
	return len(segs) == 6 && segs[0] == "projects" && segs[2] == "locations" && segs[4] == "workflows" && segs[5] != ""
}

func (h *WorkflowsHandler) createWorkflow(w http.ResponseWriter, r *http.Request, collectionPath string) {
	var req struct {
		Name           string            `json:"name"`
		Description    string            `json:"description"`
		SourceContents string            `json:"sourceContents"`
		Labels         map[string]string `json:"labels"`
		ServiceAccount string            `json:"serviceAccount"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}
	if trimmedSrc := strings.TrimSpace(req.SourceContents); trimmedSrc != "" && !strings.HasPrefix(trimmedSrc, "{") {
		if _, err := ParseWorkflowYAML(req.SourceContents); err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
			return
		}
	}

	wfID := strings.TrimSpace(r.URL.Query().Get("workflowId"))
	if wfID == "" && req.Name != "" {
		if idx := strings.LastIndexByte(req.Name, '/'); idx >= 0 && idx+1 < len(req.Name) {
			wfID = req.Name[idx+1:]
		} else {
			wfID = req.Name
		}
	}
	if wfID == "" {
		wfID = fmt.Sprintf("workflow-%d", h.seq.Add(1))
	}
	fullName := collectionPath + "/" + wfID
	now := time.Now().UTC().Format(time.RFC3339Nano)

	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.workflows[fullName]; exists {
		writeGoogleError(w, http.StatusConflict, "ALREADY_EXISTS", "workflow already exists: "+fullName)
		return
	}
	wf := &workflowDefinition{
		Name:           fullName,
		Description:    req.Description,
		State:          "ACTIVE",
		RevisionID:     "000001-000",
		CreateTime:     now,
		UpdateTime:     now,
		SourceContents: req.SourceContents,
		Labels:         copyStringMap(req.Labels),
		ServiceAccount: req.ServiceAccount,
	}
	h.workflows[fullName] = wf
	writeJSON(w, http.StatusOK, wf)
}

func (h *WorkflowsHandler) getWorkflow(w http.ResponseWriter, wfName string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	wf, ok := h.workflows[wfName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "workflow not found")
		return
	}
	writeJSON(w, http.StatusOK, wf)
}

func (h *WorkflowsHandler) listWorkflows(w http.ResponseWriter, collectionPath string) {
	prefix := collectionPath + "/"
	h.mu.RLock()
	defer h.mu.RUnlock()
	var keys []string
	for k := range h.workflows {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]*workflowDefinition, 0, len(keys))
	for _, k := range keys {
		out = append(out, h.workflows[k])
	}
	writeJSON(w, http.StatusOK, map[string]any{"workflows": out})
}

func (h *WorkflowsHandler) updateWorkflow(w http.ResponseWriter, r *http.Request, wfName string) {
	var req struct {
		Description    *string           `json:"description"`
		SourceContents *string           `json:"sourceContents"`
		Labels         map[string]string `json:"labels"`
		ServiceAccount *string           `json:"serviceAccount"`
	}
	if err := decodeJSONBody(r, &req); err != nil {
		writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid JSON body")
		return
	}
	if req.SourceContents != nil {
		if trimmedSrc := strings.TrimSpace(*req.SourceContents); trimmedSrc != "" && !strings.HasPrefix(trimmedSrc, "{") {
			if _, err := ParseWorkflowYAML(*req.SourceContents); err != nil {
				writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
				return
			}
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	wf, ok := h.workflows[wfName]
	if !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "workflow not found")
		return
	}
	if req.Description != nil {
		wf.Description = *req.Description
	}
	if req.SourceContents != nil {
		wf.SourceContents = *req.SourceContents
	}
	if req.Labels != nil {
		wf.Labels = copyStringMap(req.Labels)
	}
	if req.ServiceAccount != nil {
		wf.ServiceAccount = *req.ServiceAccount
	}
	wf.UpdateTime = time.Now().UTC().Format(time.RFC3339Nano)
	wf.RevisionID = fmt.Sprintf("000002-%03d", h.seq.Add(1)%1000)
	writeJSON(w, http.StatusOK, wf)
}

func (h *WorkflowsHandler) deleteWorkflow(w http.ResponseWriter, wfName string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.workflows[wfName]; !ok {
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "workflow not found")
		return
	}
	delete(h.workflows, wfName)
	writeJSON(w, http.StatusOK, map[string]any{"done": true})
}

func copyStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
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
	wfName := strings.TrimSuffix(executionsParent, "/executions")

	h.mu.RLock()
	wf, hasWF := h.workflows[wfName]
	var srcContents string
	if hasWF && wf != nil {
		srcContents = wf.SourceContents
	}
	h.mu.RUnlock()

	trimmedSrc := strings.TrimSpace(srcContents)
	if trimmedSrc != "" && !strings.HasPrefix(trimmedSrc, "{") {
		prog, err := ParseWorkflowYAML(srcContents)
		if err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
			return
		}
		argStr := strings.TrimSpace(req.Argument)
		if argStr == "" {
			argStr = "{}"
		}
		inputVal, err := decodeJSONPreservingInts([]byte(argStr))
		if err != nil {
			writeGoogleError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid execution argument JSON: "+err.Error())
			return
		}

		projectID, locationID := parseWorkflowProjectLocation(wfName)
		cbBase := "http://127.0.0.1"
		if r.Host != "" {
			scheme := "http"
			if r.TLS != nil {
				scheme = "https"
			}
			cbBase = scheme + "://" + r.Host
		}

		ex := &workflowExecution{
			Name:      name,
			State:     "ACTIVE",
			Argument:  req.Argument,
			StartTime: now,
		}
		h.mu.Lock()
		h.execs[name] = ex
		h.mu.Unlock()

		pausedCh := make(chan *callbackWaitState, 1)
		finishedCh := make(chan struct{})
		rt := &evalRuntime{
			prog:     prog,
			execName: name,
			env: map[string]string{
				"GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID": name,
				"GOOGLE_CLOUD_PROJECT_ID":            projectID,
				"GOOGLE_CLOUD_LOCATION":              locationID,
			},
			httpClient:      &http.Client{},
			handler:         h,
			callbackBaseURL: cbBase,
			callbacks:       make(map[string]*callbackWaitState),
			onAwaitCB: func(cb *callbackWaitState) {
				select {
				case pausedCh <- cb:
				default:
				}
			},
		}

		go func() {
			defer close(finishedCh)
			resVal, execErr, steps := rt.run(inputVal)
			endNow := time.Now().UTC().Format(time.RFC3339Nano)

			h.mu.Lock()
			ex.Steps = steps
			ex.EndTime = endNow
			if execErr != nil {
				ex.State = "FAILED"
				ex.Error = execErr
			} else {
				ex.State = "SUCCEEDED"
				encoded, merr := json.Marshal(resVal)
				if merr != nil {
					ex.State = "FAILED"
					ex.Error = &workflowExecError{Payload: "MarshalError", Context: merr.Error()}
				} else {
					ex.Result = string(encoded)
				}
			}
			rt.mu.Lock()
			for _, cb := range rt.callbacks {
				close(cb.doneCh)
			}
			rt.mu.Unlock()
			h.mu.Unlock()
		}()

		var snap workflowExecution
		select {
		case <-finishedCh:
			h.mu.RLock()
			snap = *ex
			h.mu.RUnlock()
		case cb := <-pausedCh:
			h.mu.Lock()
			if ex.State == "ACTIVE" {
				ex.CallbackID = cb.cbID
			}
			snap = *ex
			h.mu.Unlock()
		}

		h.Stats.WorkflowExecutions.Add(1)
		writeJSON(w, http.StatusOK, &snap)
		return
	}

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

func parseWorkflowProjectLocation(wfName string) (string, string) {
	segs := strings.Split(strings.Trim(wfName, "/"), "/")
	if len(segs) >= 4 && segs[0] == "projects" && segs[2] == "locations" {
		return segs[1], segs[3]
	}
	return "demo-project", "us-central1"
}

func (h *WorkflowsHandler) listExecutions(w http.ResponseWriter, r *http.Request, parent string) {
	prefix := parent + "/"
	stateFilter := extractExecutionStateFilter(r.URL.Query().Get("filter"))

	h.mu.RLock()
	defer h.mu.RUnlock()
	var keys []string
	for k := range h.execs {
		if strings.HasPrefix(k, prefix) {
			if stateFilter != "" && !strings.EqualFold(h.execs[k].State, stateFilter) {
				continue
			}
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

func extractExecutionStateFilter(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	upper := strings.ToUpper(trimmed)
	for _, candidate := range []string{"ACTIVE", "SUCCEEDED", "FAILED", "CANCELLED"} {
		if strings.Contains(upper, candidate) {
			return candidate
		}
	}
	return ""
}

func (h *WorkflowsHandler) handleCallback(w http.ResponseWriter, r *http.Request, cbID string) {
	if r.Method != http.MethodPost {
		writeGoogleError(w, http.StatusMethodNotAllowed, "UNIMPLEMENTED", "POST required")
		return
	}
	raw, _ := readLimitedBody(r)
	trimmed := strings.TrimSpace(string(raw))

	var bodyMap map[string]any
	if trimmed != "" {
		_ = json.Unmarshal(raw, &bodyMap)
	}

	h.mu.Lock()
	execName, ok := h.byCB[cbID]
	if !ok {
		h.mu.Unlock()
		writeGoogleError(w, http.StatusNotFound, "NOT_FOUND", "callback not found")
		return
	}
	ex := h.execs[execName]
	if wait, hasWait := h.cbWaits[cbID]; hasWait {
		delete(h.cbWaits, cbID)
		h.mu.Unlock()
		sig := callbackSignal{ok: true, payload: trimmed}
		if okVal, hasOK := bodyMap["ok"].(bool); hasOK && !okVal {
			errCode, _ := bodyMap["error"].(string)
			cause, _ := bodyMap["cause"].(string)
			sig = callbackSignal{ok: false, errCode: errCode, cause: cause}
		}
		wait.ch <- sig
		<-wait.doneCh
		h.mu.RLock()
		snap := *ex
		h.mu.RUnlock()
		writeJSON(w, http.StatusOK, &snap)
		return
	}
	defer h.mu.Unlock()
	now := time.Now().UTC().Format(time.RFC3339Nano)
	ex.EndTime = now

	if okVal, hasOK := bodyMap["ok"].(bool); hasOK && !okVal {
		errCode, _ := bodyMap["error"].(string)
		cause, _ := bodyMap["cause"].(string)
		if errCode == "" {
			errCode = "TaskFailed"
		}
		ex.State = "FAILED"
		ex.Error = &workflowExecError{
			Payload: errCode,
			Context: cause,
		}
		ex.Result = trimmed
		ex.Steps = append(ex.Steps, map[string]any{
			"name":       execName + "/stepEntries/2",
			"step":       "callback_failed",
			"state":      "STATE_FAILED",
			"createTime": now,
		})
		writeJSON(w, http.StatusOK, ex)
		return
	}

	ex.State = "SUCCEEDED"
	if len(trimmed) > 0 {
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

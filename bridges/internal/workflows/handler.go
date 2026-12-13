package workflows

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const maxInboundBodyBytes = 4 << 20 // 4 MiB

// Handler translates AWS Step Functions (AWSStepFunctions.* & AmazonStatesService.*)
// and Azure Logic Apps / Durable Functions HTTP triggers to Cloud Workflows.
type Handler struct {
	cfg     Config
	backend Backend
}

// NewHandler constructs a workflows Handler.
func NewHandler(cfg Config, backend Backend) *Handler {
	return &Handler{
		cfg:     cfg,
		backend: backend,
	}
}

// OperationClassifier classifies Step Functions & Logic Apps routes for CPGuard.
func (h *Handler) OperationClassifier(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
	if r == nil || r.URL == nil {
		return cpguard.EvalRequest{}, false
	}
	if isAzureWorkflowPath(r.URL.Path) {
		class := cpguard.ClassData
		if r.Method == http.MethodGet {
			class = cpguard.ClassControlRead
		}
		return cpguard.EvalRequest{
			Operation: "AzureWorkflowTrigger",
			Class:     class,
			Resource:  r.URL.Path,
		}, true
	}

	op := resolveSFNOperation(r, cls)
	switch op {
	case "CreateStateMachine", "UpdateStateMachine", "CreateActivity":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlWrite,
			Resource:  r.URL.Path,
		}, true
	case "DeleteStateMachine", "DeleteActivity":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlDestructive,
			Resource:  r.URL.Path,
		}, true
	case "DescribeStateMachine", "ListStateMachines", "ListExecutions", "DescribeActivity", "ListActivities", "ListTagsForResource":
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassControlRead,
			Resource:  r.URL.Path,
		}, true
	default:
		if op == "" {
			op = r.Method
		}
		return cpguard.EvalRequest{
			Operation: op,
			Class:     cpguard.ClassData,
			Resource:  r.URL.Path,
		}, true
	}
}

// ExtractAuditTarget supplies Layer 4 audit target attribution for Step Functions & Logic Apps.
func ExtractAuditTarget(r *http.Request, cls protocol.Classification) audit.TargetInfo {
	if r == nil || r.URL == nil {
		return audit.TargetInfo{GCPService: "workflowexecutions.googleapis.com"}
	}
	op := resolveSFNOperation(r, cls)
	gcpSvc := "workflowexecutions.googleapis.com"
	if strings.Contains(op, "StateMachine") {
		gcpSvc = "workflows.googleapis.com"
	}
	res := r.URL.Path
	if op != "" {
		res = op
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
		cls, ok := protocol.ClassificationFromContext(r.Context())
		if !ok {
			cls, _ = protocol.Classify(r)
		}
		if cls.Protocol == protocol.ProtocolAzureREST || isAzureWorkflowPath(r.URL.Path) {
			_ = errmap.WriteAzureREST(w, r, err, errmap.AzureRESTOptions{Flavor: errmap.AzureFlavorJSON})
			return
		}
		_ = errmap.WriteAWSJSON(w, err, errmap.AWSJSONOptions{Service: errmap.AWSJSONStepFunctions})
	}
}

// HandleError dispatches inbound AWS Step Functions and Azure Logic Apps / Durable Functions calls.
func (h *Handler) HandleError(w http.ResponseWriter, r *http.Request) error {
	if r == nil || r.URL == nil {
		return invalidArgErr("InvalidExecutionInput", "invalid HTTP request")
	}

	// Azure Logic Apps HTTP Trigger: POST /workflows/{wfName}/triggers/{triggerName}/paths/invoke
	if wfName, ok := parseLogicAppsTriggerPath(r.URL.Path); ok {
		return h.handleLogicAppsTrigger(w, r, wfName)
	}

	// Azure Durable Functions Webhooks: /runtime/webhooks/durabletask/...
	if strings.HasPrefix(strings.ToLower(r.URL.Path), "/runtime/webhooks/durabletask") {
		return h.handleDurableWebhook(w, r)
	}

	if r.Method != http.MethodPost {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "InvalidRequest",
			HTTPStatus: http.StatusMethodNotAllowed,
			Message:    "POST method is required for Step Functions JSON-RPC API",
			ExtraHeaders: map[string]string{
				"X-Bridge-Error-Origin": "bridge-validation",
			},
		}
	}

	cls, _ := protocol.ClassificationFromContext(r.Context())
	targetPrefix := cls.TargetPrefix
	op := cls.Operation
	if targetPrefix == "" || op == "" {
		rawTarget := strings.TrimSpace(r.Header.Get("X-Amz-Target"))
		if dot := strings.LastIndexByte(rawTarget, '.'); dot > 0 {
			targetPrefix = rawTarget[:dot]
			op = rawTarget[dot+1:]
		}
	}
	if !isSupportedTargetPrefix(targetPrefix) {
		return invalidArgErr("UnknownOperationException", "unsupported X-Amz-Target: "+r.Header.Get("X-Amz-Target"))
	}

	rawBody, err := readLimitedBody(r)
	if err != nil {
		var de *errmap.DomainError
		if errors.As(err, &de) {
			return de
		}
		return invalidArgErr("InvalidExecutionInput", "failed to read request body")
	}
	if len(strings.TrimSpace(string(rawBody))) == 0 {
		rawBody = []byte("{}")
	}

	switch op {
	case "StartExecution":
		return h.handleStartExecution(w, r, rawBody)
	case "StartSyncExecution":
		return h.handleStartSyncExecution(w, r, rawBody)
	case "DescribeExecution":
		return h.handleDescribeExecution(w, r, rawBody)
	case "GetExecutionHistory":
		return h.handleGetExecutionHistory(w, r, rawBody)
	case "ListExecutions":
		return h.handleListExecutions(w, r, rawBody)
	case "StopExecution":
		return h.handleStopExecution(w, r, rawBody)
	case "SendTaskSuccess":
		return h.handleSendTaskSuccess(w, r, rawBody)
	case "SendTaskFailure":
		return h.handleSendTaskFailure(w, r, rawBody)
	case "SendTaskHeartbeat":
		return h.handleSendTaskHeartbeat(w, r, rawBody)
	case "DescribeStateMachine":
		return h.handleDescribeStateMachine(w, r, rawBody)
	case "ListStateMachines":
		return h.handleListStateMachines(w, r, rawBody)
	case "CreateStateMachine":
		return h.handleCreateStateMachine(w, r, rawBody)
	case "UpdateStateMachine":
		return h.handleUpdateStateMachine(w, r, rawBody)
	case "DeleteStateMachine":
		return h.handleDeleteStateMachine(w, r, rawBody)
	default:
		return invalidArgErr("UnknownOperationException", "unsupported Step Functions operation: "+op)
	}
}

func (h *Handler) handleStartExecution(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		StateMachineARN string `json:"stateMachineArn"`
		Name            string `json:"name"`
		Input           string `json:"input"`
		TraceHeader     string `json:"traceHeader"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidExecutionInput", "malformed StartExecution JSON body")
	}
	rec, err := h.backend.StartExecution(r.Context(), StartExecutionInput{
		StateMachineARN: req.StateMachineARN,
		Name:            req.Name,
		Input:           req.Input,
		TraceHeader:     req.TraceHeader,
	})
	if err != nil {
		return err
	}
	resp := map[string]any{
		"executionArn": rec.ExecutionARN,
		"startDate":    rec.StartDate,
	}
	if rec.TaskToken != "" {
		resp["taskToken"] = rec.TaskToken
	}
	writeAWSJSON10(w, http.StatusOK, resp)
	return nil
}

func (h *Handler) handleStartSyncExecution(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		StateMachineARN string `json:"stateMachineArn"`
		Name            string `json:"name"`
		Input           string `json:"input"`
		TraceHeader     string `json:"traceHeader"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidExecutionInput", "malformed StartSyncExecution JSON body")
	}
	rec, err := h.backend.StartSyncExecution(r.Context(), StartExecutionInput{
		StateMachineARN: req.StateMachineARN,
		Name:            req.Name,
		Input:           req.Input,
		TraceHeader:     req.TraceHeader,
		Express:         true,
	})
	if err != nil {
		return err
	}
	resp := map[string]any{
		"executionArn":    rec.ExecutionARN,
		"stateMachineArn": rec.StateMachineARN,
		"name":            rec.Name,
		"status":          rec.Status,
		"startDate":       rec.StartDate,
		"stopDate":        rec.StopDate,
		"input":           rec.Input,
	}
	if rec.Output != "" {
		resp["output"] = rec.Output
	}
	if rec.Error != "" {
		resp["error"] = rec.Error
	}
	if rec.Cause != "" {
		resp["cause"] = rec.Cause
	}
	writeAWSJSON10(w, http.StatusOK, resp)
	return nil
}

func (h *Handler) handleDescribeExecution(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		ExecutionARN string `json:"executionArn"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidArn", "malformed DescribeExecution JSON body")
	}
	rec, err := h.backend.DescribeExecution(r.Context(), req.ExecutionARN)
	if err != nil {
		return err
	}
	resp := map[string]any{
		"executionArn":    rec.ExecutionARN,
		"stateMachineArn": rec.StateMachineARN,
		"name":            rec.Name,
		"status":          rec.Status,
		"startDate":       rec.StartDate,
		"input":           rec.Input,
	}
	if rec.StopDate > 0 {
		resp["stopDate"] = rec.StopDate
	}
	if rec.Output != "" {
		resp["output"] = rec.Output
	}
	if rec.Error != "" {
		resp["error"] = rec.Error
	}
	if rec.Cause != "" {
		resp["cause"] = rec.Cause
	}
	writeAWSJSON10(w, http.StatusOK, resp)
	return nil
}

func (h *Handler) handleGetExecutionHistory(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		ExecutionARN string `json:"executionArn"`
		MaxResults   int    `json:"maxResults"`
		NextToken    string `json:"nextToken"`
		ReverseOrder bool   `json:"reverseOrder"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidArn", "malformed GetExecutionHistory JSON body")
	}
	events, err := h.backend.GetExecutionHistory(r.Context(), req.ExecutionARN, req.ReverseOrder)
	if err != nil {
		return err
	}
	page, nextTok := paginateSlice(events, req.MaxResults, req.NextToken)
	resp := map[string]any{
		"events": page,
	}
	if nextTok != "" {
		resp["nextToken"] = nextTok
	}
	writeAWSJSON10(w, http.StatusOK, resp)
	return nil
}

func (h *Handler) handleListExecutions(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		StateMachineARN string `json:"stateMachineArn"`
		StatusFilter    string `json:"statusFilter"`
		MaxResults      int    `json:"maxResults"`
		NextToken       string `json:"nextToken"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidArn", "malformed ListExecutions JSON body")
	}
	items, err := h.backend.ListExecutions(r.Context(), req.StateMachineARN, req.StatusFilter)
	if err != nil {
		return err
	}
	page, nextTok := paginateSlice(items, req.MaxResults, req.NextToken)
	resp := map[string]any{
		"executions": page,
	}
	if nextTok != "" {
		resp["nextToken"] = nextTok
	}
	writeAWSJSON10(w, http.StatusOK, resp)
	return nil
}

func (h *Handler) handleStopExecution(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		ExecutionARN string `json:"executionArn"`
		Error        string `json:"error"`
		Cause        string `json:"cause"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidArn", "malformed StopExecution JSON body")
	}
	stopDate, err := h.backend.StopExecution(r.Context(), req.ExecutionARN, req.Error, req.Cause)
	if err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, map[string]any{
		"stopDate": stopDate,
	})
	return nil
}

func (h *Handler) handleSendTaskSuccess(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		TaskToken string `json:"taskToken"`
		Output    string `json:"output"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidExecutionInput", "malformed SendTaskSuccess JSON body")
	}
	if err := h.backend.SendTaskSuccess(r.Context(), req.TaskToken, req.Output); err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) handleSendTaskFailure(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		TaskToken string `json:"taskToken"`
		Error     string `json:"error"`
		Cause     string `json:"cause"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidExecutionInput", "malformed SendTaskFailure JSON body")
	}
	if err := h.backend.SendTaskFailure(r.Context(), req.TaskToken, req.Error, req.Cause); err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) handleSendTaskHeartbeat(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		TaskToken string `json:"taskToken"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidExecutionInput", "malformed SendTaskHeartbeat JSON body")
	}
	if err := h.backend.SendTaskHeartbeat(r.Context(), req.TaskToken); err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) handleDescribeStateMachine(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		StateMachineARN string `json:"stateMachineArn"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidArn", "malformed DescribeStateMachine JSON body")
	}
	info, err := h.backend.DescribeStateMachine(r.Context(), req.StateMachineARN)
	if err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, info)
	return nil
}

func (h *Handler) handleListStateMachines(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		MaxResults int    `json:"maxResults"`
		NextToken  string `json:"nextToken"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidExecutionInput", "malformed ListStateMachines JSON body")
	}
	items, err := h.backend.ListStateMachines(r.Context())
	if err != nil {
		return err
	}
	page, nextTok := paginateSlice(items, req.MaxResults, req.NextToken)
	resp := map[string]any{
		"stateMachines": page,
	}
	if nextTok != "" {
		resp["nextToken"] = nextTok
	}
	writeAWSJSON10(w, http.StatusOK, resp)
	return nil
}

func (h *Handler) handleCreateStateMachine(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		Name       string `json:"name"`
		Definition string `json:"definition"`
		RoleARN    string `json:"roleArn"`
		Type       string `json:"type"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidDefinition", "malformed CreateStateMachine JSON body")
	}
	info, err := h.backend.CreateStateMachine(r.Context(), CreateStateMachineInput{
		Name:       req.Name,
		Definition: req.Definition,
		RoleARN:    req.RoleARN,
		Type:       req.Type,
	})
	if err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, map[string]any{
		"stateMachineArn": info.StateMachineARN,
		"creationDate":    info.CreationDate,
	})
	return nil
}

func (h *Handler) handleUpdateStateMachine(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		StateMachineARN string `json:"stateMachineArn"`
		Definition      string `json:"definition"`
		RoleARN         string `json:"roleArn"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidDefinition", "malformed UpdateStateMachine JSON body")
	}
	updDate, err := h.backend.UpdateStateMachine(r.Context(), UpdateStateMachineInput{
		StateMachineARN: req.StateMachineARN,
		Definition:      req.Definition,
		RoleARN:         req.RoleARN,
	})
	if err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, map[string]any{
		"updateDate": updDate,
	})
	return nil
}

func (h *Handler) handleDeleteStateMachine(w http.ResponseWriter, r *http.Request, body []byte) error {
	var req struct {
		StateMachineARN string `json:"stateMachineArn"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return invalidArgErr("InvalidArn", "malformed DeleteStateMachine JSON body")
	}
	if err := h.backend.DeleteStateMachine(r.Context(), req.StateMachineARN); err != nil {
		return err
	}
	writeAWSJSON10(w, http.StatusOK, map[string]any{})
	return nil
}

func (h *Handler) handleLogicAppsTrigger(w http.ResponseWriter, r *http.Request, wfName string) error {
	if r.Method != http.MethodPost {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "MethodNotAllowed",
			HTTPStatus: http.StatusMethodNotAllowed,
			Message:    "POST method is required for Logic Apps trigger invoke",
		}
	}
	raw, err := readLimitedBody(r)
	if err != nil {
		var de *errmap.DomainError
		if errors.As(err, &de) {
			return de
		}
		return invalidArgErr("InvalidRequestContent", "failed to read Logic Apps request body")
	}
	inputStr := strings.TrimSpace(string(raw))
	if inputStr == "" {
		inputStr = "{}"
	}
	rec, err := h.backend.StartExecution(r.Context(), StartExecutionInput{
		StateMachineARN: wfName,
		Input:           inputStr,
	})
	if err != nil {
		return err
	}
	w.Header().Set("X-Ms-Workflow-Run-Id", rec.Name)
	writePlainJSON(w, http.StatusAccepted, map[string]any{
		"id":           rec.Name,
		"executionArn": rec.ExecutionARN,
		"status":       rec.Status,
		"startDate":    rec.StartDate,
	})
	return nil
}

func (h *Handler) handleDurableWebhook(w http.ResponseWriter, r *http.Request) error {
	trimmed := strings.Trim(r.URL.Path, "/")
	segs := strings.Split(trimmed, "/")
	// /runtime/webhooks/durabletask/orchestrators/{name}
	if len(segs) >= 5 && segs[3] == "orchestrators" && r.Method == http.MethodPost {
		wfName := segs[4]
		raw, err := readLimitedBody(r)
		if err != nil {
			var de *errmap.DomainError
			if errors.As(err, &de) {
				return de
			}
			return invalidArgErr("InvalidRequestContent", "failed to read Durable Functions body")
		}
		inputStr := strings.TrimSpace(string(raw))
		if inputStr == "" {
			inputStr = "{}"
		}
		rec, err := h.backend.StartExecution(r.Context(), StartExecutionInput{
			StateMachineARN: wfName,
			Input:           inputStr,
		})
		if err != nil {
			return err
		}
		instToken := base64.URLEncoding.EncodeToString([]byte(rec.ExecutionARN))
		writePlainJSON(w, http.StatusAccepted, map[string]any{
			"id":                rec.ExecutionARN,
			"instanceId":        rec.ExecutionARN,
			"statusQueryGetUri": "/runtime/webhooks/durabletask/instances/" + instToken,
			"sendEventPostUri":  "/runtime/webhooks/durabletask/instances/" + instToken + "/raiseEvent/{eventName}",
			"terminatePostUri":  "/runtime/webhooks/durabletask/instances/" + instToken + "/terminate",
		})
		return nil
	}

	// /runtime/webhooks/durabletask/instances/{id}[/{action}[/{eventName}]]
	if len(segs) >= 5 && segs[3] == "instances" {
		execARN := decodeInstanceID(segs[4])
		if len(segs) == 5 && r.Method == http.MethodGet {
			rec, err := h.backend.DescribeExecution(r.Context(), execARN)
			if err != nil {
				return err
			}
			writePlainJSON(w, http.StatusOK, map[string]any{
				"instanceId":    rec.ExecutionARN,
				"runtimeStatus": mapSFNToDurableRuntimeStatus(rec.Status),
				"input":         rec.Input,
				"output":        rec.Output,
			})
			return nil
		}
		if len(segs) >= 6 && segs[5] == "raiseEvent" && r.Method == http.MethodPost {
			raw, err := readLimitedBody(r)
			if err != nil {
				var de *errmap.DomainError
				if errors.As(err, &de) {
					return de
				}
				return invalidArgErr("InvalidRequestContent", "failed to read Durable Functions event body")
			}
			outStr := strings.TrimSpace(string(raw))
			if outStr == "" {
				outStr = "{}"
			}
			tok := base64.URLEncoding.EncodeToString([]byte(execARN))
			if err := h.backend.SendTaskSuccess(r.Context(), tok, outStr); err != nil {
				return err
			}
			writePlainJSON(w, http.StatusAccepted, map[string]any{"accepted": true})
			return nil
		}
		if len(segs) == 6 && segs[5] == "terminate" && r.Method == http.MethodPost {
			stopDate, err := h.backend.StopExecution(r.Context(), execARN, "Terminated", r.URL.Query().Get("reason"))
			if err != nil {
				return err
			}
			writePlainJSON(w, http.StatusAccepted, map[string]any{"stopDate": stopDate})
			return nil
		}
	}

	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		Code:       "NotFound",
		HTTPStatus: http.StatusNotFound,
		Message:    "unsupported Durable Functions webhook path: " + r.URL.Path,
	}
}

func decodeInstanceID(raw string) string {
	if strings.HasPrefix(raw, "arn:aws:states:") {
		return raw
	}
	if decoded, err := decodeBase64Flexible(raw); err == nil {
		s := string(decoded)
		if strings.HasPrefix(s, "arn:aws:states:") {
			return s
		}
	}
	return raw
}

func mapSFNToDurableRuntimeStatus(status string) string {
	switch status {
	case "RUNNING":
		return "Running"
	case "SUCCEEDED":
		return "Completed"
	case "FAILED":
		return "Failed"
	case "ABORTED":
		return "Terminated"
	default:
		return "Pending"
	}
}

func resolveSFNOperation(r *http.Request, cls protocol.Classification) string {
	if cls.Operation != "" {
		return cls.Operation
	}
	raw := strings.TrimSpace(r.Header.Get("X-Amz-Target"))
	if idx := strings.LastIndexByte(raw, '.'); idx >= 0 && idx+1 < len(raw) {
		return raw[idx+1:]
	}
	return ""
}

func isSupportedTargetPrefix(prefix string) bool {
	return strings.EqualFold(prefix, "AWSStepFunctions") || strings.EqualFold(prefix, "AmazonStatesService")
}

func isAzureWorkflowPath(p string) bool {
	low := strings.ToLower(p)
	return (strings.HasPrefix(low, "/workflows/") && strings.Contains(low, "/triggers/")) ||
		strings.HasPrefix(low, "/runtime/webhooks/durabletask")
}

func parseLogicAppsTriggerPath(p string) (string, bool) {
	trimmed := strings.Trim(p, "/")
	segs := strings.Split(trimmed, "/")
	// workflows/{workflowName}/triggers/{triggerName}/paths/invoke
	if len(segs) >= 4 && strings.EqualFold(segs[0], "workflows") && strings.EqualFold(segs[2], "triggers") && segs[1] != "" {
		return segs[1], true
	}
	return "", false
}

func readLimitedBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxInboundBodyBytes {
		return nil, &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			Code:       "RequestEntityTooLarge",
			HTTPStatus: http.StatusRequestEntityTooLarge,
			Message:    fmt.Sprintf("request body exceeds maximum allowed size of %d bytes", maxInboundBodyBytes),
		}
	}
	return raw, nil
}

func writeAWSJSON10(w http.ResponseWriter, status int, payload any) {
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", protocol.ContentTypeAWSJSON10)
	w.Header().Set("X-Amzn-RequestId", uuid.NewString())
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(status))
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writePlainJSON(w http.ResponseWriter, status int, payload any) {
	raw, _ := json.Marshal(payload)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	if status >= http.StatusBadRequest && w.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
		errmap.SetOriginHeader(w.Header(), errmap.StatusFallbackOrigin(status))
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func paginateSlice[T any](items []T, maxResults int, nextToken string) ([]T, string) {
	if items == nil {
		items = []T{}
	}
	start := 0
	if nextToken != "" {
		if off, err := strconv.Atoi(nextToken); err == nil && off > 0 && off <= len(items) {
			start = off
		}
	}
	end := len(items)
	if maxResults > 0 && start+maxResults < end {
		end = start + maxResults
	}
	page := items[start:end]
	if page == nil {
		page = []T{}
	}
	var outToken string
	if end < len(items) {
		outToken = strconv.Itoa(end)
	}
	return page, outToken
}

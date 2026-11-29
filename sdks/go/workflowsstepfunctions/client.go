package workflowsstepfunctions

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	executions "cloud.google.com/go/workflows/executions/apiv1"
	"github.com/google/uuid"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const idempotencyTTL = 90 * 24 * time.Hour

var validStatusFilters = map[string]bool{
	"RUNNING":   true,
	"SUCCEEDED": true,
	"FAILED":    true,
	"TIMED_OUT": true,
	"ABORTED":   true,
}

var gcpToSfnStatus = map[string]string{
	"ACTIVE":    "RUNNING",
	"SUCCEEDED": "SUCCEEDED",
	"FAILED":    "FAILED",
	"CANCELLED": "ABORTED",
}

type ClientOptions struct {
	ProjectID        string
	Region           string
	AWSRegion        string
	AWSAccountID     string
	AutoProvisionDev bool
	SchemaMode       core.SchemaMode
	BoundAuditActor  *core.AuditActor
	NativeClient     *executions.Client
	Transport        WorkflowsTransport
	ClientOptions    []option.ClientOption
}

type idempotencyEntry struct {
	inputHash    string
	executionArn string
	startDate    float64
	createdAt    time.Time
}

type idempotencyStore struct {
	mu      sync.Mutex
	entries map[string]idempotencyEntry
}

type Client struct {
	*core.BridgeClient[*executions.Client]
	projectID        string
	region           string
	awsRegion        string
	awsAccountID     string
	autoProvisionDev bool
	transport        WorkflowsTransport
	ownsClient       bool
	idem             *idempotencyStore
}

func newOfflineExecutionsClient(ctx context.Context, copts []option.ClientOption) (*executions.Client, error) {
	if len(copts) == 0 {
		copts = []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithEndpoint("127.0.0.1:1"),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		}
	}
	return executions.NewClient(ctx, copts...)
}

func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := strings.TrimSpace(opts.ProjectID)
	if proj == "" {
		proj = "e2e-project"
	}
	reg := strings.TrimSpace(opts.Region)
	if reg == "" {
		reg = "us-central1"
	}
	awsReg := strings.TrimSpace(opts.AWSRegion)
	if awsReg == "" {
		awsReg = "us-east-1"
	}
	awsAcct := strings.TrimSpace(opts.AWSAccountID)
	if awsAcct == "" {
		awsAcct = "000000000000"
	}

	native := opts.NativeClient
	owns := false
	if native == nil {
		var err error
		native, err = newOfflineExecutionsClient(ctx, opts.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("workflowsstepfunctions: create offline executions client: %w", err)
		}
		owns = true
	}

	var coreOpts []core.ClientOption
	if opts.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(opts.SchemaMode))
	}
	if opts.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*opts.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(native, coreOpts...)
	if err != nil {
		if owns {
			_ = native.Close()
		}
		return nil, err
	}

	tr := opts.Transport
	if tr == nil {
		tr = NewInMemoryWorkflowsTransport()
	}

	return &Client{
		BridgeClient:     bc,
		projectID:        proj,
		region:           reg,
		awsRegion:        awsReg,
		awsAccountID:     awsAcct,
		autoProvisionDev: opts.AutoProvisionDev,
		transport:        tr,
		ownsClient:       owns,
		idem:             &idempotencyStore{entries: make(map[string]idempotencyEntry)},
	}, nil
}

func (c *Client) Close() error {
	if c.ownsClient && c.Native() != nil {
		return c.Native().Close()
	}
	return nil
}

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		BridgeClient:     c.BridgeClient.WithBoundAuditActor(actor),
		projectID:        c.projectID,
		region:           c.region,
		awsRegion:        c.awsRegion,
		awsAccountID:     c.awsAccountID,
		autoProvisionDev: c.autoProvisionDev,
		transport:        c.transport,
		ownsClient:       false,
		idem:             c.idem,
	}
}

func (c *Client) WithAuditActor(actor core.AuditActor) *Client {
	return c.ForAuditActor(actor)
}

func (c *Client) outgoingHeaders(ctx context.Context, srcOp string) map[string]string {
	audit := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: srcOp})
	headers := map[string]string{
		"X-Bridge-Schema-Mode": string(c.SchemaMode()),
	}
	if audit.RequestReason != "" {
		headers["X-Goog-Request-Reason"] = audit.RequestReason
	}
	if actor, ok := c.EffectiveAuditActor(ctx); ok && actor.OIDCToken != "" {
		headers["Authorization"] = "Bearer " + actor.OIDCToken
	}
	return headers
}

func (c *Client) workflowIDFromSmARN(smARN string) (string, error) {
	s := strings.TrimSpace(smARN)
	if s == "" {
		return "", &BridgeError{Code: "ValidationException", Message: "stateMachineArn must not be empty", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	if strings.HasPrefix(s, "arn:") {
		if _, after, ok := strings.Cut(s, ":stateMachine:"); ok && after != "" {
			return after, nil
		}
	}
	if idx := strings.LastIndex(s, "/workflows/"); idx >= 0 {
		tail := s[idx+len("/workflows/"):]
		wfID, _, _ := strings.Cut(tail, "/")
		if wfID != "" {
			return wfID, nil
		}
	}
	return s, nil
}

func (c *Client) smARN(workflowID string) string {
	return fmt.Sprintf("arn:aws:states:%s:%s:stateMachine:%s", c.awsRegion, c.awsAccountID, workflowID)
}

func (c *Client) execARN(workflowID, execID string) string {
	return fmt.Sprintf("arn:aws:states:%s:%s:execution:%s:%s", c.awsRegion, c.awsAccountID, workflowID, execID)
}

func (c *Client) workflowPath(workflowID string) string {
	return fmt.Sprintf("projects/%s/locations/%s/workflows/%s", c.projectID, c.region, workflowID)
}

func (c *Client) execPathFromARN(executionARN string) (execPath, wfID, execID, canonARN string, err error) {
	s := strings.TrimSpace(executionARN)
	if s == "" {
		return "", "", "", "", &BridgeError{Code: "ExecutionDoesNotExist", Message: "executionArn must not be empty", StatusCode: 400, ErrorOrigin: "gcp-workflows", Sentinel: ErrExecutionDoesNotExist}
	}
	if strings.HasPrefix(s, "projects/") && strings.Contains(s, "/executions/") {
		parts := strings.Split(s, "/")
		if len(parts) >= 8 {
			return s, parts[5], parts[7], c.execARN(parts[5], parts[7]), nil
		}
	}
	if strings.HasPrefix(s, "arn:") {
		if _, tail, ok := strings.Cut(s, ":execution:"); ok {
			if wf, eid, hasColon := strings.Cut(tail, ":"); hasColon && wf != "" && eid != "" {
				return c.workflowPath(wf) + "/executions/" + eid, wf, eid, s, nil
			}
		}
	}
	return "", "", "", "", &BridgeError{Code: "ExecutionDoesNotExist", Message: "Invalid executionArn: " + executionARN, StatusCode: 400, ErrorOrigin: "gcp-workflows", Sentinel: ErrExecutionDoesNotExist}
}

func canonicalJSONHash(raw string) (string, error) {
	var parsed any
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&parsed); err != nil {
		return "", &BridgeError{Code: "InvalidExecutionInput", Message: "Invalid State Machine Execution Input: " + err.Error(), StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidExecutionInput}
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return "", &BridgeError{Code: "InvalidExecutionInput", Message: "Invalid State Machine Execution Input: trailing tokens", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidExecutionInput}
	}
	canonical, err := json.Marshal(parsed)
	if err != nil {
		return "", &BridgeError{Code: "InvalidExecutionInput", Message: err.Error(), StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidExecutionInput}
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func parseISOTime(raw string) float64 {
	if strings.TrimSpace(raw) == "" {
		return float64(time.Now().UnixMilli()) / 1000.0
	}
	if t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(raw)); err == nil {
		return float64(t.UnixMilli()) / 1000.0
	}
	return float64(time.Now().UnixMilli()) / 1000.0
}

func decodeB64URL(tok string) ([]byte, error) {
	if b, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(tok, "=")); err == nil {
		return b, nil
	}
	return base64.URLEncoding.DecodeString(tok)
}

func decodeTaskToken(taskToken string) (execARN, callbackID string, err error) {
	raw := strings.TrimSpace(taskToken)
	if raw == "" {
		return "", "", &BridgeError{Code: "InvalidToken", Message: "taskToken must not be empty", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
	}
	if strings.HasPrefix(raw, "{") {
		var obj map[string]any
		if uerr := json.Unmarshal([]byte(raw), &obj); uerr != nil {
			return "", "", &BridgeError{Code: "InvalidToken", Message: "Malformed JSON taskToken", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
		}
		cb, _ := obj["callbackId"].(string)
		ea, _ := obj["execArn"].(string)
		if ea == "" {
			ea, _ = obj["executionArn"].(string)
		}
		if cb != "" || ea != "" {
			return ea, cb, nil
		}
	}
	decodedBytes, derr := decodeB64URL(raw)
	if derr != nil {
		return "", "", &BridgeError{Code: "InvalidToken", Message: "Malformed base64url taskToken", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
	}
	decoded := string(decodedBytes)
	if strings.HasPrefix(decoded, "{") {
		var obj map[string]any
		if uerr := json.Unmarshal(decodedBytes, &obj); uerr != nil {
			return "", "", &BridgeError{Code: "InvalidToken", Message: "Malformed taskToken JSON", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
		}
		cb, _ := obj["callbackId"].(string)
		ea, _ := obj["execArn"].(string)
		if ea == "" {
			ea, _ = obj["executionArn"].(string)
		}
		if cb == "" && ea == "" {
			return "", "", &BridgeError{Code: "InvalidToken", Message: "taskToken missing execArn and callbackId", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
		}
		return ea, cb, nil
	}
	if (strings.HasPrefix(decoded, "arn:aws:states:") && strings.Contains(decoded, ":execution:")) ||
		(strings.HasPrefix(decoded, "projects/") && strings.Contains(decoded, "/executions/")) {
		return decoded, "", nil
	}
	return "", "", &BridgeError{Code: "InvalidToken", Message: "Unrecognized taskToken format", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
}

type StartExecutionInput struct {
	StateMachineArn string
	Name            string
	Input           string
	TraceHeader     string
}

func (c *Client) StartExecution(ctx context.Context, in StartExecutionInput) (map[string]any, error) {
	wfID, err := c.workflowIDFromSmARN(in.StateMachineArn)
	if err != nil {
		return nil, err
	}
	rawInput := in.Input
	if rawInput == "" {
		rawInput = "{}"
	}
	inputHash, err := canonicalJSONHash(rawInput)
	if err != nil {
		return nil, err
	}
	execName := strings.TrimSpace(in.Name)
	if execName == "" {
		execName = "exec-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	}
	now := time.Now().UTC()
	idemKey := c.smARN(wfID) + "::" + execName

	c.idem.mu.Lock()
	if prev, ok := c.idem.entries[idemKey]; ok && now.Sub(prev.createdAt) <= idempotencyTTL {
		if prev.inputHash != inputHash {
			c.idem.mu.Unlock()
			return nil, &BridgeError{
				Code:        "ExecutionAlreadyExists",
				Message:     fmt.Sprintf("Execution Already Exists: %s with different input", execName),
				StatusCode:  400,
				ErrorOrigin: "bridge-idempotency",
				Sentinel:    ErrExecutionAlreadyExists,
			}
		}
		c.idem.mu.Unlock()
		return map[string]any{"executionArn": prev.executionArn, "startDate": prev.startDate}, nil
	}
	c.idem.mu.Unlock()

	headers := c.outgoingHeaders(ctx, "sfn.StartExecution")
	resp, err := c.transport.CreateExecution(ctx, c.workflowPath(wfID), rawInput, "CALL_LOG_LEVEL_UNSPECIFIED", headers)
	if err != nil {
		return nil, err
	}
	execID := execName
	if idx := strings.LastIndex(resp.Name, "/executions/"); idx >= 0 {
		execID = resp.Name[idx+len("/executions/"):]
	}
	execArn := c.execARN(wfID, execID)
	startDate := parseISOTime(resp.StartTime)

	c.idem.mu.Lock()
	c.idem.entries[idemKey] = idempotencyEntry{
		inputHash:    inputHash,
		executionArn: execArn,
		startDate:    startDate,
		createdAt:    now,
	}
	c.idem.mu.Unlock()

	out := map[string]any{
		"executionArn": execArn,
		"startDate":    startDate,
	}
	if resp.CallbackID != "" {
		tokBytes, _ := json.Marshal(map[string]string{
			"execArn":     execArn,
			"callbackId":  resp.CallbackID,
			"callbackUrl": resp.CallbackURL,
		})
		out["taskToken"] = base64.RawURLEncoding.EncodeToString(tokBytes)
	}
	if c.SchemaMode() == core.StrictEnvelope {
		out["_bridgeMeta"] = map[string]any{
			"gcpExecutionName": resp.Name,
			"schemaMode":       string(c.SchemaMode()),
		}
	}
	return out, nil
}

func (c *Client) StartSyncExecution(ctx context.Context, in StartExecutionInput) (map[string]any, error) {
	wfID, err := c.workflowIDFromSmARN(in.StateMachineArn)
	if err != nil {
		return nil, err
	}
	rawInput := in.Input
	if rawInput == "" {
		rawInput = "{}"
	}
	if _, err := canonicalJSONHash(rawInput); err != nil {
		return nil, err
	}
	explicitName := strings.TrimSpace(in.Name)
	execName := explicitName
	if execName == "" {
		execName = "sync-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	}

	headers := c.outgoingHeaders(ctx, "sfn.StartSyncExecution")
	resp, err := c.transport.CreateExecution(ctx, c.workflowPath(wfID), rawInput, "LOG_ERRORS_ONLY", headers)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(30 * time.Second)
	backoff := 10 * time.Millisecond
	for resp.State == "ACTIVE" && time.Now().Before(deadline) {
		time.Sleep(backoff)
		if backoff < 200*time.Millisecond {
			backoff *= 2
		}
		resp, err = c.transport.GetExecution(ctx, resp.Name, headers)
		if err != nil {
			return nil, err
		}
	}

	execID := execName
	if idx := strings.LastIndex(resp.Name, "/executions/"); idx >= 0 {
		execID = resp.Name[idx+len("/executions/"):]
	}
	outName := explicitName
	if outName == "" {
		outName = execID
	}
	status := "TIMED_OUT"
	if resp.State != "ACTIVE" {
		if mapped, ok := gcpToSfnStatus[resp.State]; ok {
			status = mapped
		} else {
			status = "FAILED"
		}
	}
	arg := resp.Argument
	if arg == "" {
		arg = rawInput
	}
	out := map[string]any{
		"executionArn":    c.execARN(wfID, execID),
		"stateMachineArn": c.smARN(wfID),
		"name":            outName,
		"status":          status,
		"startDate":       parseISOTime(resp.StartTime),
		"stopDate":        parseISOTime(resp.EndTime),
		"input":           arg,
		"output":          resp.Result,
	}
	if resp.ErrorCode != "" {
		out["error"] = resp.ErrorCode
		out["cause"] = resp.ErrorCause
	}
	return out, nil
}

func (c *Client) DescribeExecution(ctx context.Context, executionArn string) (map[string]any, error) {
	execPath, wfID, execID, canonArn, err := c.execPathFromARN(executionArn)
	if err != nil {
		return nil, err
	}
	headers := c.outgoingHeaders(ctx, "sfn.DescribeExecution")
	resp, err := c.transport.GetExecution(ctx, execPath, headers)
	if err != nil {
		return nil, err
	}
	status := gcpToSfnStatus[resp.State]
	if status == "" {
		status = "FAILED"
	}
	arg := resp.Argument
	if arg == "" {
		arg = "{}"
	}
	out := map[string]any{
		"executionArn":    canonArn,
		"stateMachineArn": c.smARN(wfID),
		"name":            execID,
		"status":          status,
		"startDate":       parseISOTime(resp.StartTime),
		"input":           arg,
	}
	if resp.EndTime != "" {
		out["stopDate"] = parseISOTime(resp.EndTime)
	}
	if resp.Result != "" {
		out["output"] = resp.Result
	}
	if resp.ErrorCode != "" {
		out["error"] = resp.ErrorCode
		out["cause"] = resp.ErrorCause
	}
	if c.SchemaMode() == core.StrictEnvelope {
		out["_bridgeMeta"] = map[string]any{
			"gcpExecutionName": resp.Name,
			"gcpState":         resp.State,
		}
	}
	return out, nil
}

func (c *Client) GetExecutionHistory(ctx context.Context, executionArn string, maxResults int, reverseOrder, includeExecutionData bool) (map[string]any, error) {
	execPath, _, _, _, err := c.execPathFromARN(executionArn)
	if err != nil {
		return nil, err
	}
	headers := c.outgoingHeaders(ctx, "sfn.GetExecutionHistory")
	execDoc, err := c.transport.GetExecution(ctx, execPath, headers)
	if err != nil {
		return nil, err
	}
	steps, err := c.transport.ListStepEntries(ctx, execPath, headers)
	if err != nil {
		return nil, err
	}

	var events []map[string]any
	evID := 1
	startedDetails := map[string]any{}
	if includeExecutionData {
		startedDetails["input"] = execDoc.Argument
	}
	events = append(events, map[string]any{
		"id":                           evID,
		"previousEventId":              0,
		"type":                         "ExecutionStarted",
		"timestamp":                    parseISOTime(execDoc.StartTime),
		"executionStartedEventDetails": startedDetails,
	})

	for _, step := range steps {
		evID++
		events = append(events, map[string]any{
			"id":                       evID,
			"previousEventId":          evID - 1,
			"type":                     "TaskStateEntered",
			"timestamp":                parseISOTime(step.CreateTime),
			"stateEnteredEventDetails": map[string]any{"name": step.Step},
		})
		if step.State == "STATE_SUCCEEDED" || step.State == "STATE_FAILED" || step.State == "STATE_CANCELLED" {
			evID++
			events = append(events, map[string]any{
				"id":                      evID,
				"previousEventId":         evID - 1,
				"type":                    "TaskStateExited",
				"timestamp":               parseISOTime(step.UpdateTime),
				"stateExitedEventDetails": map[string]any{"name": step.Step},
			})
		}
	}

	switch execDoc.State {
	case "SUCCEEDED":
		evID++
		details := map[string]any{}
		if includeExecutionData {
			details["output"] = execDoc.Result
		}
		events = append(events, map[string]any{
			"id":                             evID,
			"previousEventId":                evID - 1,
			"type":                           "ExecutionSucceeded",
			"timestamp":                      parseISOTime(execDoc.EndTime),
			"executionSucceededEventDetails": details,
		})
	case "FAILED":
		evID++
		errCode := execDoc.ErrorCode
		if errCode == "" {
			errCode = "ExecutionFailed"
		}
		events = append(events, map[string]any{
			"id":              evID,
			"previousEventId": evID - 1,
			"type":            "ExecutionFailed",
			"timestamp":       parseISOTime(execDoc.EndTime),
			"executionFailedEventDetails": map[string]any{
				"error": errCode,
				"cause": execDoc.ErrorCause,
			},
		})
	case "CANCELLED":
		evID++
		events = append(events, map[string]any{
			"id":                           evID,
			"previousEventId":              evID - 1,
			"type":                         "ExecutionAborted",
			"timestamp":                    parseISOTime(execDoc.EndTime),
			"executionAbortedEventDetails": map[string]any{},
		})
	}

	if reverseOrder {
		for i, j := 0, len(events)-1; i < j; i, j = i+1, j-1 {
			events[i], events[j] = events[j], events[i]
		}
	}
	if maxResults > 0 && len(events) > maxResults {
		events = events[:maxResults]
	}
	return map[string]any{"events": events}, nil
}

func (c *Client) ListExecutions(ctx context.Context, stateMachineArn, statusFilter string, maxResults int) (map[string]any, error) {
	if statusFilter != "" && !validStatusFilters[statusFilter] {
		return nil, &BridgeError{Code: "ValidationException", Message: "Invalid statusFilter: " + statusFilter, StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	wfID, err := c.workflowIDFromSmARN(stateMachineArn)
	if err != nil {
		return nil, err
	}
	headers := c.outgoingHeaders(ctx, "sfn.ListExecutions")
	raw, err := c.transport.ListExecutions(ctx, c.workflowPath(wfID), headers)
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(raw))
	for _, ex := range raw {
		status := gcpToSfnStatus[ex.State]
		if status == "" {
			status = "FAILED"
		}
		if statusFilter != "" && status != statusFilter {
			continue
		}
		execID := ex.Name
		if idx := strings.LastIndex(ex.Name, "/executions/"); idx >= 0 {
			execID = ex.Name[idx+len("/executions/"):]
		}
		item := map[string]any{
			"executionArn":    c.execARN(wfID, execID),
			"stateMachineArn": c.smARN(wfID),
			"name":            execID,
			"status":          status,
			"startDate":       parseISOTime(ex.StartTime),
		}
		if ex.EndTime != "" {
			item["stopDate"] = parseISOTime(ex.EndTime)
		}
		items = append(items, item)
	}
	if maxResults > 0 && len(items) > maxResults {
		items = items[:maxResults]
	}
	return map[string]any{"executions": items}, nil
}

func (c *Client) StopExecution(ctx context.Context, executionArn, _, _ string) (map[string]any, error) {
	execPath, _, _, _, err := c.execPathFromARN(executionArn)
	if err != nil {
		return nil, err
	}
	headers := c.outgoingHeaders(ctx, "sfn.StopExecution")
	resp, err := c.transport.CancelExecution(ctx, execPath, headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{"stopDate": parseISOTime(resp.EndTime)}, nil
}

func (c *Client) resolveCallbackID(ctx context.Context, taskToken string, headers map[string]string) (string, error) {
	execArn, cbID, err := decodeTaskToken(taskToken)
	if err != nil {
		return "", err
	}
	if cbID != "" {
		if execArn != "" {
			execPath, _, _, _, perr := c.execPathFromARN(execArn)
			if perr != nil {
				return "", perr
			}
			ex, gerr := c.transport.GetExecution(ctx, execPath, headers)
			if gerr != nil {
				return "", gerr
			}
			if ex.State != "ACTIVE" {
				return "", &BridgeError{Code: "TaskTimedOut", Message: "Execution is already " + ex.State, StatusCode: 400, ErrorOrigin: "gcp-workflows", Sentinel: ErrTaskTimedOut}
			}
		}
		return cbID, nil
	}
	execPath, _, _, _, perr := c.execPathFromARN(execArn)
	if perr != nil {
		return "", perr
	}
	ex, gerr := c.transport.GetExecution(ctx, execPath, headers)
	if gerr != nil {
		return "", gerr
	}
	if ex.State != "ACTIVE" {
		return "", &BridgeError{Code: "TaskTimedOut", Message: "Execution is already " + ex.State, StatusCode: 400, ErrorOrigin: "gcp-workflows", Sentinel: ErrTaskTimedOut}
	}
	if ex.CallbackID == "" {
		return "", &BridgeError{Code: "InvalidToken", Message: "Execution does not have an active callback", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
	}
	return ex.CallbackID, nil
}

func (c *Client) SendTaskSuccess(ctx context.Context, taskToken, output string) (map[string]any, error) {
	var parsed any
	dec := json.NewDecoder(strings.NewReader(output))
	if err := dec.Decode(&parsed); err != nil {
		return nil, &BridgeError{Code: "InvalidOutput", Message: "Invalid JSON output: " + err.Error(), StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidOutput}
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, &BridgeError{Code: "InvalidOutput", Message: "Invalid JSON output: trailing tokens", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidOutput}
	}
	headers := c.outgoingHeaders(ctx, "sfn.SendTaskSuccess")
	cbID, err := c.resolveCallbackID(ctx, taskToken, headers)
	if err != nil {
		return nil, err
	}
	if _, err := c.transport.SendCallback(ctx, cbID, map[string]any{"ok": true, "output": output}, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) SendTaskFailure(ctx context.Context, taskToken, errCode, cause string) (map[string]any, error) {
	if errCode == "" {
		errCode = "TaskFailed"
	}
	headers := c.outgoingHeaders(ctx, "sfn.SendTaskFailure")
	cbID, err := c.resolveCallbackID(ctx, taskToken, headers)
	if err != nil {
		return nil, err
	}
	if _, err := c.transport.SendCallback(ctx, cbID, map[string]any{"ok": false, "error": errCode, "cause": cause}, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) SendTaskHeartbeat(ctx context.Context, taskToken string) (map[string]any, error) {
	headers := c.outgoingHeaders(ctx, "sfn.SendTaskHeartbeat")
	execArn, _, err := decodeTaskToken(taskToken)
	if err != nil {
		return nil, err
	}
	if execArn == "" {
		return nil, &BridgeError{Code: "InvalidToken", Message: "taskToken missing execution reference", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrInvalidToken}
	}
	execPath, _, _, _, err := c.execPathFromARN(execArn)
	if err != nil {
		return nil, err
	}
	if _, err := c.transport.SendHeartbeat(ctx, execPath, headers); err != nil {
		return nil, err
	}
	return map[string]any{}, nil
}

func (c *Client) DescribeStateMachine(ctx context.Context, stateMachineArn string) (map[string]any, error) {
	wfID, err := c.workflowIDFromSmARN(stateMachineArn)
	if err != nil {
		return nil, err
	}
	headers := c.outgoingHeaders(ctx, "sfn.DescribeStateMachine")
	wf, err := c.transport.GetWorkflow(ctx, c.workflowPath(wfID), headers)
	if err != nil {
		return nil, err
	}
	status := wf.State
	if status == "" {
		status = "ACTIVE"
	}
	return map[string]any{
		"stateMachineArn": c.smARN(wfID),
		"name":            wfID,
		"status":          status,
		"definition":      wf.SourceContents,
		"roleArn":         fmt.Sprintf("arn:aws:iam::%s:role/workflows-bridge-role", c.awsAccountID),
		"type":            "STANDARD",
		"creationDate":    parseISOTime(wf.CreateTime),
	}, nil
}

func (c *Client) CreateStateMachine(ctx context.Context, name, definition, _ string) (map[string]any, error) {
	if !c.autoProvisionDev {
		return nil, &BridgeError{
			Code:        "AccessDeniedException",
			Message:     "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/workflows-stepfunctions",
			StatusCode:  400,
			ErrorOrigin: "bridge-cpguard",
			Sentinel:    ErrAccessDenied,
		}
	}
	wfName := strings.TrimSpace(name)
	if wfName == "" {
		return nil, &BridgeError{Code: "ValidationException", Message: "name must not be empty", StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	var parsed any
	if err := json.Unmarshal([]byte(definition), &parsed); err != nil {
		return nil, &BridgeError{Code: "ValidationException", Message: "Invalid state machine definition JSON: " + err.Error(), StatusCode: 400, ErrorOrigin: "bridge-validation", Sentinel: ErrValidation}
	}
	headers := c.outgoingHeaders(ctx, "sfn.CreateStateMachine")
	parent := fmt.Sprintf("projects/%s/locations/%s", c.projectID, c.region)
	wf, err := c.transport.CreateWorkflow(ctx, parent, wfName, definition, "Dev-provisioned workflow", headers)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"stateMachineArn": c.smARN(wfName),
		"creationDate":    parseISOTime(wf.CreateTime),
	}, nil
}

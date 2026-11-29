package workflowsstepfunctions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

var (
	ErrInvalidExecutionInput    = errors.New("workflowsstepfunctions: InvalidExecutionInput")
	ErrExecutionAlreadyExists   = errors.New("workflowsstepfunctions: ExecutionAlreadyExists")
	ErrExecutionDoesNotExist    = errors.New("workflowsstepfunctions: ExecutionDoesNotExist")
	ErrStateMachineDoesNotExist = errors.New("workflowsstepfunctions: StateMachineDoesNotExist")
	ErrInvalidOutput            = errors.New("workflowsstepfunctions: InvalidOutput")
	ErrInvalidToken             = errors.New("workflowsstepfunctions: InvalidToken")
	ErrTaskTimedOut             = errors.New("workflowsstepfunctions: TaskTimedOut")
	ErrAccessDenied             = errors.New("workflowsstepfunctions: AccessDeniedException")
	ErrValidation               = errors.New("workflowsstepfunctions: ValidationException")
)

type BridgeError struct {
	Code        string
	Message     string
	StatusCode  int
	ErrorOrigin string
	Sentinel    error
}

func (e *BridgeError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *BridgeError) Unwrap() error {
	return e.Sentinel
}

type WorkflowExecutionRecord struct {
	Name         string
	State        string
	Argument     string
	Result       string
	StartTime    string
	EndTime      string
	CallLogLevel string
	CallbackID   string
	CallbackURL  string
	ErrorCode    string
	ErrorCause   string
}

type StepEntryRecord struct {
	Step       string
	Routine    string
	State      string
	CreateTime string
	UpdateTime string
}

type WorkflowDefinitionRecord struct {
	Name           string
	State          string
	RevisionID     string
	CreateTime     string
	UpdateTime     string
	Description    string
	SourceContents string
}

type RecordedCall struct {
	Op      string
	Target  string
	Headers map[string]string
}

type WorkflowsTransport interface {
	CreateExecution(ctx context.Context, parent, argument, callLogLevel string, headers map[string]string) (WorkflowExecutionRecord, error)
	GetExecution(ctx context.Context, name string, headers map[string]string) (WorkflowExecutionRecord, error)
	ListExecutions(ctx context.Context, parent string, headers map[string]string) ([]WorkflowExecutionRecord, error)
	CancelExecution(ctx context.Context, name string, headers map[string]string) (WorkflowExecutionRecord, error)
	ListStepEntries(ctx context.Context, parent string, headers map[string]string) ([]StepEntryRecord, error)
	SendCallback(ctx context.Context, callbackID string, payload map[string]any, headers map[string]string) (WorkflowExecutionRecord, error)
	SendHeartbeat(ctx context.Context, executionName string, headers map[string]string) (map[string]any, error)
	GetWorkflow(ctx context.Context, name string, headers map[string]string) (WorkflowDefinitionRecord, error)
	CreateWorkflow(ctx context.Context, parent, workflowID, sourceContents, description string, headers map[string]string) (WorkflowDefinitionRecord, error)
}

type InMemoryWorkflowsTransport struct {
	mu            sync.Mutex
	seq           int
	cbSeq         int
	defaultResult string
	hasDefault    bool
	Calls         []RecordedCall
	workflows     map[string]WorkflowDefinitionRecord
	executions    map[string]WorkflowExecutionRecord
	stepEntries   map[string][]StepEntryRecord
	callbacks     map[string]string
	heartbeats    map[string]string
	NextError     error
}

func NewInMemoryWorkflowsTransport(defaultResult ...string) *InMemoryWorkflowsTransport {
	var def string
	var hasDef bool
	if len(defaultResult) > 0 && defaultResult[0] != "" {
		def = defaultResult[0]
		hasDef = true
	}
	return &InMemoryWorkflowsTransport{
		defaultResult: def,
		hasDefault:    hasDef,
		workflows:     make(map[string]WorkflowDefinitionRecord),
		executions:    make(map[string]WorkflowExecutionRecord),
		stepEntries:   make(map[string][]StepEntryRecord),
		callbacks:     make(map[string]string),
		heartbeats:    make(map[string]string),
	}
}

func cloneHeaders(headers map[string]string) map[string]string {
	out := make(map[string]string, len(headers))
	for k, v := range headers {
		out[k] = v
	}
	return out
}

func utcNow() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func (t *InMemoryWorkflowsTransport) checkErrorLocked() error {
	if t.NextError != nil {
		err := t.NextError
		t.NextError = nil
		return err
	}
	return nil
}

func (t *InMemoryWorkflowsTransport) RegisterWorkflow(projectID, region, workflowID, sourceContents, description string) WorkflowDefinitionRecord {
	t.mu.Lock()
	defer t.mu.Unlock()
	name := fmt.Sprintf("projects/%s/locations/%s/workflows/%s", projectID, region, workflowID)
	now := utcNow()
	wf := WorkflowDefinitionRecord{
		Name:           name,
		State:          "ACTIVE",
		RevisionID:     "000001-a1b",
		CreateTime:     now,
		UpdateTime:     now,
		Description:    description,
		SourceContents: sourceContents,
	}
	t.workflows[name] = wf
	return wf
}

func (t *InMemoryWorkflowsTransport) CreateExecution(_ context.Context, parent, argument, callLogLevel string, headers map[string]string) (WorkflowExecutionRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "createExecution", Target: parent, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return WorkflowExecutionRecord{}, err
	}
	t.seq++
	execID := fmt.Sprintf("exec-%d", t.seq)
	execName := parent + "/executions/" + execID
	now := utcNow()

	wantsCallback := strings.Contains(argument, "waitForCallback") ||
		strings.Contains(argument, "callback") ||
		strings.Contains(argument, "waitForTaskToken")

	steps := []StepEntryRecord{
		{Step: "init_state", Routine: "main", State: "STATE_SUCCEEDED", CreateTime: now, UpdateTime: now},
	}

	var rec WorkflowExecutionRecord
	if wantsCallback {
		t.cbSeq++
		cbID := fmt.Sprintf("cb-%d", t.cbSeq)
		cbURL := fmt.Sprintf("https://workflowexecutions.googleapis.com/v1/%s/callbacks/%s", execName, cbID)
		t.callbacks[cbID] = execName
		steps = append(steps, StepEntryRecord{Step: "await_task_callback", Routine: "main", State: "STATE_IN_PROGRESS", CreateTime: now, UpdateTime: now})
		rec = WorkflowExecutionRecord{
			Name:         execName,
			State:        "ACTIVE",
			Argument:     argument,
			StartTime:    now,
			CallLogLevel: callLogLevel,
			CallbackID:   cbID,
			CallbackURL:  cbURL,
		}
	} else {
		resVal := t.defaultResult
		if !t.hasDefault {
			var parsedArg any
			if err := json.Unmarshal([]byte(argument), &parsedArg); err != nil {
				parsedArg = map[string]any{}
			}
			b, _ := json.Marshal(map[string]any{"status": "completed", "input": parsedArg})
			resVal = string(b)
		}
		steps = append(steps, StepEntryRecord{Step: "complete", Routine: "main", State: "STATE_SUCCEEDED", CreateTime: now, UpdateTime: now})
		rec = WorkflowExecutionRecord{
			Name:         execName,
			State:        "SUCCEEDED",
			Argument:     argument,
			Result:       resVal,
			StartTime:    now,
			EndTime:      now,
			CallLogLevel: callLogLevel,
		}
	}

	t.executions[execName] = rec
	t.stepEntries[execName] = steps
	return rec, nil
}

func (t *InMemoryWorkflowsTransport) GetExecution(_ context.Context, name string, headers map[string]string) (WorkflowExecutionRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "getExecution", Target: name, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return WorkflowExecutionRecord{}, err
	}
	rec, ok := t.executions[name]
	if !ok {
		return WorkflowExecutionRecord{}, &BridgeError{
			Code:        "ExecutionDoesNotExist",
			Message:     "Execution not found: " + name,
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrExecutionDoesNotExist,
		}
	}
	return rec, nil
}

func (t *InMemoryWorkflowsTransport) ListExecutions(_ context.Context, parent string, headers map[string]string) ([]WorkflowExecutionRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "listExecutions", Target: parent, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return nil, err
	}
	prefix := parent + "/executions/"
	var out []WorkflowExecutionRecord
	for k, v := range t.executions {
		if strings.HasPrefix(k, prefix) {
			out = append(out, v)
		}
	}
	return out, nil
}

func (t *InMemoryWorkflowsTransport) CancelExecution(_ context.Context, name string, headers map[string]string) (WorkflowExecutionRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "cancelExecution", Target: name, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return WorkflowExecutionRecord{}, err
	}
	rec, ok := t.executions[name]
	if !ok {
		return WorkflowExecutionRecord{}, &BridgeError{
			Code:        "ExecutionDoesNotExist",
			Message:     "Execution not found: " + name,
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrExecutionDoesNotExist,
		}
	}
	now := utcNow()
	rec.State = "CANCELLED"
	rec.EndTime = now
	t.executions[name] = rec
	t.stepEntries[name] = append(t.stepEntries[name], StepEntryRecord{
		Step: "cancelled", Routine: "main", State: "STATE_CANCELLED", CreateTime: now, UpdateTime: now,
	})
	return rec, nil
}

func (t *InMemoryWorkflowsTransport) ListStepEntries(_ context.Context, parent string, headers map[string]string) ([]StepEntryRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "listStepEntries", Target: parent, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return nil, err
	}
	if _, ok := t.executions[parent]; !ok {
		return nil, &BridgeError{
			Code:        "ExecutionDoesNotExist",
			Message:     "Execution not found: " + parent,
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrExecutionDoesNotExist,
		}
	}
	steps := t.stepEntries[parent]
	out := make([]StepEntryRecord, len(steps))
	copy(out, steps)
	return out, nil
}

func (t *InMemoryWorkflowsTransport) SendCallback(_ context.Context, callbackID string, payload map[string]any, headers map[string]string) (WorkflowExecutionRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "sendCallback", Target: callbackID, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return WorkflowExecutionRecord{}, err
	}
	execName, ok := t.callbacks[callbackID]
	if !ok {
		return WorkflowExecutionRecord{}, &BridgeError{
			Code:        "InvalidToken",
			Message:     "Unknown callback id: " + callbackID,
			StatusCode:  400,
			ErrorOrigin: "bridge-validation",
			Sentinel:    ErrInvalidToken,
		}
	}
	rec, ok := t.executions[execName]
	if !ok {
		return WorkflowExecutionRecord{}, &BridgeError{
			Code:        "ExecutionDoesNotExist",
			Message:     "Execution not found: " + execName,
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrExecutionDoesNotExist,
		}
	}
	if rec.State != "ACTIVE" {
		return WorkflowExecutionRecord{}, &BridgeError{
			Code:        "TaskTimedOut",
			Message:     "Execution is already " + rec.State,
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrTaskTimedOut,
		}
	}
	now := utcNow()
	rec.EndTime = now
	if okVal, hasOk := payload["ok"].(bool); hasOk && !okVal {
		rec.State = "FAILED"
		rec.Result = ""
		errCode, _ := payload["error"].(string)
		if errCode == "" {
			errCode = "TaskFailed"
		}
		cause, _ := payload["cause"].(string)
		rec.ErrorCode = errCode
		rec.ErrorCause = cause
		t.stepEntries[execName] = append(t.stepEntries[execName], StepEntryRecord{
			Step: "await_task_callback", Routine: "main", State: "STATE_FAILED", CreateTime: now, UpdateTime: now,
		})
	} else {
		rec.State = "SUCCEEDED"
		outVal, _ := payload["output"].(string)
		if outVal == "" {
			outVal = "{}"
		}
		rec.Result = outVal
		t.stepEntries[execName] = append(t.stepEntries[execName], StepEntryRecord{
			Step: "await_task_callback", Routine: "main", State: "STATE_SUCCEEDED", CreateTime: now, UpdateTime: now,
		})
	}
	t.executions[execName] = rec
	return rec, nil
}

func (t *InMemoryWorkflowsTransport) SendHeartbeat(_ context.Context, executionName string, headers map[string]string) (map[string]any, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "sendHeartbeat", Target: executionName, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return nil, err
	}
	rec, ok := t.executions[executionName]
	if !ok {
		return nil, &BridgeError{
			Code:        "ExecutionDoesNotExist",
			Message:     "Execution not found: " + executionName,
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrExecutionDoesNotExist,
		}
	}
	if rec.State != "ACTIVE" {
		return nil, &BridgeError{
			Code:        "TaskTimedOut",
			Message:     fmt.Sprintf("Execution %s is not ACTIVE (%s)", executionName, rec.State),
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrTaskTimedOut,
		}
	}
	ts := utcNow()
	t.heartbeats[executionName] = ts
	return map[string]any{"execution": executionName, "heartbeatTime": ts}, nil
}

func (t *InMemoryWorkflowsTransport) GetWorkflow(_ context.Context, name string, headers map[string]string) (WorkflowDefinitionRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Calls = append(t.Calls, RecordedCall{Op: "getWorkflow", Target: name, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return WorkflowDefinitionRecord{}, err
	}
	wf, ok := t.workflows[name]
	if !ok {
		return WorkflowDefinitionRecord{}, &BridgeError{
			Code:        "StateMachineDoesNotExist",
			Message:     "Workflow not found: " + name,
			StatusCode:  400,
			ErrorOrigin: "gcp-workflows",
			Sentinel:    ErrStateMachineDoesNotExist,
		}
	}
	return wf, nil
}

func (t *InMemoryWorkflowsTransport) CreateWorkflow(_ context.Context, parent, workflowID, sourceContents, description string, headers map[string]string) (WorkflowDefinitionRecord, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	name := parent + "/workflows/" + workflowID
	t.Calls = append(t.Calls, RecordedCall{Op: "createWorkflow", Target: name, Headers: cloneHeaders(headers)})
	if err := t.checkErrorLocked(); err != nil {
		return WorkflowDefinitionRecord{}, err
	}
	now := utcNow()
	wf := WorkflowDefinitionRecord{
		Name:           name,
		State:          "ACTIVE",
		RevisionID:     "000001-dev",
		CreateTime:     now,
		UpdateTime:     now,
		Description:    description,
		SourceContents: sourceContents,
	}
	t.workflows[name] = wf
	return wf, nil
}
